"""Offline PDF extractor for Alabama Race-Stratified Turnout (2020G/2024G) & 1986-2026 History.

Targets (zero-WAF ``sos.alabama.gov``):
    1. ``2020 General Election Participation by Race.pdf`` (67 counties x 9 race codes)
    2. ``2024 General Election Participation by Race.pdf`` (67 counties x 9 race codes; handles
       dynamic ``W``/``U`` column order swap vs. 2020!)
    3. County-level ``Official Total Ballots Cast`` PDFs (2024G & 2026G, 67 counties each)
    4. ``Comprehensive Voter Turnout 1986-2026.pdf`` (statewide historical election turnout)
Output:
    Tier C ``voter_aggregate`` Parquet ``al_race_turnout_county.parquet`` +
    ``.sha256.json`` + ``.odcs.json`` readable by :mod:`companions.pdf_ingest` (feeds Mart 7!).
Hard Gates:
    1. Universe completeness: 67/67 AL counties on every county-level PDF.
    2. Numeric reconciliation:
       - Every Participation-by-Race row: sum of 9 race buckets == ``total_ballots_cast`` (exact 0).
       - Sum of 67 counties == reported statewide ``TOTALS`` across all columns (exact 0 / <=1).
"""

from __future__ import annotations

import argparse
from datetime import datetime
from pathlib import Path
import re
from typing import Any
from urllib.parse import urljoin

import httpx
from loguru import logger
import pandas as pd

from companions.pdf_ingest import pdf_extract_paths
from scripts.pdf_extract.common_pdf import (
    STATE_EXPECTED_FIPS,
    NumericReconciliationCheck,
    UniverseCheckResult,
    assert_numeric_reconciliation,
    assert_universe_completeness,
    build_pdf_http_client,
    download_pdf_asset,
    emit_pdf_extract_artifact,
    extract_pdf_layout_text,
    parse_float_pct,
    parse_int_token,
    render_visual_qa_pages,
    resolve_state_county_fips,
)

DATASET_KEY: str = "al_race_turnout_county"
AL_HUB_URL: str = "https://www.sos.alabama.gov/alabama-votes/voter/election-data"

PINNED_AL_PDFS: dict[str, dict[str, Any]] = {
    "race_2020": {
        "year": 2020,
        "election_type": "general",
        "election_date": "2020-11-03",
        "url": (
            "https://www.sos.alabama.gov/sites/default/files/election-data/"
            "2021-06/2020%20General%20Election%20Participation%20by%20Race.pdf"
        ),
        "filename": "al_2020_general_participation_by_race.pdf",
    },
    "race_2024": {
        "year": 2024,
        "election_type": "general",
        "election_date": "2024-11-05",
        "url": (
            "https://www.sos.alabama.gov/sites/default/files/election-data/"
            "2025-10/2024%20General%20Election%20Participation%20by%20Race.pdf"
        ),
        "filename": "al_2024_general_participation_by_race.pdf",
    },
    "ballots_2024": {
        "year": 2024,
        "election_type": "general",
        "election_date": "2024-11-05",
        "url": (
            "https://www.sos.alabama.gov/sites/default/files/election-data/"
            "2025-01/2024GeneralElectionTotalBallotsCast.pdf"
        ),
        "filename": "al_2024_general_total_ballots_cast.pdf",
    },
    "ballots_2026": {
        "year": 2026,
        "election_type": "general",
        "election_date": "2026-11-03",
        "url": (
            "https://www.sos.alabama.gov/sites/default/files/election-data/"
            "2026-11/2026GeneralElectionTotalBallotsCast.pdf"
        ),
        "filename": "al_2026_general_total_ballots_cast.pdf",
    },
    "comprehensive_1986_2026": {
        "url": (
            "https://www.sos.alabama.gov/sites/default/files/election-data/"
            "2026-12/Comprehensive%20Voter%20Turnout%201986-2026.pdf"
        ),
        "filename": "al_comprehensive_voter_turnout_1986_2026.pdf",
    },
}

_RACE_CODE_TO_COL: dict[str, str] = {
    "A": "race_asian",
    "AI": "race_american_indian",
    "B": "race_black",
    "F": "race_federal_only",
    "H": "race_hispanic",
    "K": "race_korean",
    "O": "race_other",
    "W": "race_white",
    "U": "race_not_identified",
}
_RACE_CODE_HEADER_RE = re.compile(
    r"^\s*(A)\s+(AI)\s+(B)\s+(F)\s+(H)\s+(K)\s+(O)\s+(W|U)\s+(U|W)\s*$"
)
_RACE_DATA_ROW_RE = re.compile(
    r"^\s*([A-Za-z][A-Za-z_ .'-]+?)\s+"
    r"([\d,]+)\s+([\d,]+)\s+([\d,]+)\s+([\d,]+)\s+([\d,]+)\s+"
    r"([\d,]+)\s+([\d,]+)\s+([\d,]+)\s+([\d,]+)\s+([\d,]+)\s*$"
)
_BALLOTS_ROW_RE = re.compile(
    r"^\s*([A-Za-z][A-Za-z_ .'-]+?)\s+"
    r"([\d,]+)\s+([\d,]+)\s+([\d,]+)\s+([\d,]+)\s+([\d,]+)\s+"
    r"([\d.]+%)\s+([\d.]+%)\s*$"
)
_ELECTION_HEADING_RE = re.compile(
    r"^\s*(?P<title>(?:Presidential\s+Preference\s+Primary|Primary\s+Election\s+Run-?off|"
    r"Primary\s+Run-?off|Special\s+General\s+Election|Special\s+Primary(?:\s+Run-?off)?|"
    r"General\s+Election|Primary(?:\s+Election)?))"
    r"[\s,\-\u2013]*?"
    r"(?P<date>(?:January|February|March|April|May|June|July|August|September|October|"
    r"November|December)\s+(?:\d{1,2},?\s+)?\d{4})\s*$",
    re.IGNORECASE,
)
_TURNOUT_LINE_RE = re.compile(
    r"(?:(?P<reg>\d{1,3}(?:,\d{3})+)\s+)?"
    r"(?:Total\s+Ballots\s+Cast\s+|Cast\s+)?"
    r"(?P<ballots>\d{1,3}(?:,\d{3})+)\s*"
    r"\(\s*(?P<pct>\d+(?:\.\d+)?)\s*%\s*turnout\s*\)",
    re.IGNORECASE,
)
_PDF_HREF_RE = re.compile(r'href=["\']([^"\']+\.pdf)["\']', re.IGNORECASE)


def _blank_al_row(
    *,
    year: int,
    election_type: str,
    report_type: str,
    election_date: str,
    geo_level: str,
    county_fips: str | None,
    jurisdiction_name: str,
    source_pdf_name: str,
    source_url: str,
) -> dict[str, Any]:
    return {
        "Year": int(year),
        "election_type": election_type,
        "report_type": report_type,
        "election_date": election_date,
        "geo_level": geo_level,
        "State_Abbr": "AL",
        "county_fips_2022": county_fips,
        "jurisdiction_name": jurisdiction_name,
        "registered_voters": None,
        "total_ballots_cast": None,
        "race_asian": None,
        "race_american_indian": None,
        "race_black": None,
        "race_federal_only": None,
        "race_hispanic": None,
        "race_korean": None,
        "race_other": None,
        "race_white": None,
        "race_not_identified": None,
        "straight_party_dem": None,
        "straight_party_rep": None,
        "absentee_ballots": None,
        "turnout_pct": None,
        "absentee_pct": None,
        "source_pdf_name": source_pdf_name,
        "source_url": source_url,
    }


def parse_al_participation_by_race_text(
    text: str,
    *,
    year: int,
    election_type: str = "general",
    election_date: str = "",
    source_pdf_name: str = "",
    source_url: str = "",
) -> tuple[list[dict[str, Any]], dict[str, int], list[NumericReconciliationCheck]]:
    """Parse AL 2020/2024 General Election Participation by Race `pdftotext -layout` text.

    Dynamically reads the ``A AI B F H K O (W U | U W)`` letter code header so the 2020 vs.
    2024 White/Not-Identified column swap is handled without hardcoding.
    """
    pages = text.split("\x0c")
    all_lines = text.replace("\x0c", "\n").splitlines()
    code_order: list[str] | None = None
    header_anchors: list[float] = []
    for line in all_lines[:40]:
        m = _RACE_CODE_HEADER_RE.match(line)
        if m:
            codes = list(m.groups())
            if len(set(codes)) == 9:
                code_order = codes
                header_anchors = [(m.start(i) + m.end(i)) / 2.0 for i in range(1, 10)]
                break
    if code_order is None:
        raise ValueError(
            f"Unable to detect race code header (A..W/U) in AL PDF {source_pdf_name!r}."
        )

    race_cols = [_RACE_CODE_TO_COL[c] for c in code_order]
    rows: list[dict[str, Any]] = []
    reported_totals: dict[str, int] | None = None
    checks: list[NumericReconciliationCheck] = []
    int_tok_re = re.compile(r"\b\d{1,3}(?:,\d{3})*\b|\b\d+\b")

    for page in pages:
        page_lines = page.splitlines()
        # Derive per-page column x-anchors from full 10-token rows on this page (handles
        # font/width shifts between pages, e.g., AL 2024G page 2 Randolph blank F cell).
        col_xs: list[list[float]] = [[] for _ in range(9)]
        for pline in page_lines:
            m_full = _RACE_DATA_ROW_RE.match(pline)
            if m_full:
                for idx_col in range(9):
                    g = idx_col + 3  # groups 3..11 are the 9 race columns
                    col_xs[idx_col].append((m_full.start(g) + m_full.end(g)) / 2.0)
        page_anchors = [
            sorted(xs)[len(xs) // 2] if xs else header_anchors[idx_col]
            for idx_col, xs in enumerate(col_xs)
        ]

        for raw_line in page_lines:
            m = _RACE_DATA_ROW_RE.match(raw_line)
            if m:
                label = m.group(1).strip()
                nums = [parse_int_token(m.group(i)) for i in range(2, 12)]
                if any(v is None for v in nums):
                    continue
                int_nums = [int(v) for v in nums if v is not None]
                total_ballots = int_nums[0]
                race_vals = dict(zip(race_cols, int_nums[1:], strict=True))
            else:
                # Handle rows where an empty 0-count race cell (e.g. Randolph 2024G F col) is blank
                m_lbl = re.match(r"^\s*([A-Za-z][A-Za-z_ .'-]+?)\s+([\d,].*)$", raw_line)
                if not m_lbl:
                    continue
                label = m_lbl.group(1).strip()
                if (
                    label.upper()
                    not in {
                        "TOTAL",
                        "TOTALS",
                        "STATE TOTAL",
                        "STATEWIDE TOTAL",
                    }
                    and resolve_state_county_fips("AL", label) is None
                ):
                    continue
                tail_start = m_lbl.start(2)
                toks: list[tuple[float, int]] = []
                for tm in int_tok_re.finditer(raw_line[tail_start:]):
                    val = parse_int_token(tm.group(0))
                    if val is not None:
                        toks.append((tail_start + (tm.start() + tm.end()) / 2.0, val))
                if not (2 <= len(toks) < 10):
                    continue
                total_ballots = toks[0][1]
                race_toks = toks[1:]
                # Align race_toks monotonically to page_anchors, filling omitted cells with 0
                n_t, n_c = len(race_toks), 9
                inf = 1e12
                dp = [[inf] * (n_c + 1) for _ in range(n_t + 1)]
                par = [[-1] * (n_c + 1) for _ in range(n_t + 1)]
                for j in range(n_c + 1):
                    dp[0][j] = 0.0
                for i in range(1, n_t + 1):
                    tx = race_toks[i - 1][0]
                    for j in range(i, n_c + 1):
                        if dp[i][j - 1] < dp[i][j]:
                            dp[i][j] = dp[i][j - 1]
                            par[i][j] = 0
                        cand = dp[i - 1][j - 1] + abs(tx - page_anchors[j - 1])
                        if cand < dp[i][j]:
                            dp[i][j] = cand
                            par[i][j] = 1
                assigned = [0] * 9
                i, j = n_t, n_c
                while i > 0 and j > 0:
                    if par[i][j] == 1:
                        assigned[j - 1] = race_toks[i - 1][1]
                        i -= 1
                        j -= 1
                    else:
                        j -= 1
                race_vals = dict(zip(race_cols, assigned, strict=True))

            if label.upper() in {"TOTAL", "TOTALS", "STATE TOTAL", "STATEWIDE TOTAL"}:
                reported_totals = {"total_ballots_cast": total_ballots, **race_vals}
                continue

            resolved = resolve_state_county_fips("AL", label)
            if resolved is None:
                raise ValueError(f"Unmapped AL county name {label!r} in {source_pdf_name}.")
            fips, canonical = resolved
            row = _blank_al_row(
                year=year,
                election_type=election_type,
                report_type="participation_by_race",
                election_date=election_date or f"{year}-11-01",
                geo_level="county",
                county_fips=fips,
                jurisdiction_name=canonical,
                source_pdf_name=source_pdf_name,
                source_url=source_url,
            )
            row["total_ballots_cast"] = total_ballots
            row.update(race_vals)
            rows.append(row)

            # Row-level horizontal sum check: sum of all 9 race codes == Total Ballots Cast
            checks.append(
                NumericReconciliationCheck(
                    name=f"al_{year}_race_row_sum_{fips}",
                    computed=sum(race_vals.values()),
                    reported=total_ballots,
                    tolerance=0,
                )
            )

    if reported_totals is None:
        raise ValueError(f"Missing statewide TOTALS row in AL race PDF {source_pdf_name}.")

    # Vertical column-sum checks across all 67 counties vs. reported statewide TOTALS
    for col in ("total_ballots_cast", *race_cols):
        checks.append(
            NumericReconciliationCheck(
                name=f"al_{year}_race_statewide_{col}",
                computed=sum(int(r[col]) for r in rows),
                reported=int(reported_totals[col]),
                tolerance=0,
            )
        )
    return rows, reported_totals, checks


def parse_al_county_ballots_cast_text(
    text: str,
    *,
    year: int,
    election_type: str = "general",
    election_date: str = "",
    source_pdf_name: str = "",
    source_url: str = "",
) -> tuple[list[dict[str, Any]], dict[str, int], list[NumericReconciliationCheck]]:
    """Parse AL 67-county `Official Total Ballots Cast` PDF text + Total row reconciliation."""
    lines = text.replace("\x0c", "\n").splitlines()
    rows: list[dict[str, Any]] = []
    reported_totals: dict[str, int] | None = None

    for raw_line in lines:
        m = _BALLOTS_ROW_RE.match(raw_line)
        if not m:
            continue
        label = m.group(1).strip()
        reg = parse_int_token(m.group(2))
        ballots = parse_int_token(m.group(3))
        dem = parse_int_token(m.group(4))
        rep = parse_int_token(m.group(5))
        absentee = parse_int_token(m.group(6))
        turnout_pct = parse_float_pct(m.group(7))
        abs_pct = parse_float_pct(m.group(8))
        if any(v is None for v in (reg, ballots, dem, rep, absentee)):
            continue
        assert (
            reg is not None
            and ballots is not None
            and dem is not None
            and rep is not None
            and absentee is not None
        )

        if label.upper() in {"TOTAL", "TOTALS"}:
            reported_totals = {
                "registered_voters": reg,
                "total_ballots_cast": ballots,
                "straight_party_dem": dem,
                "straight_party_rep": rep,
                "absentee_ballots": absentee,
            }
            continue

        resolved = resolve_state_county_fips("AL", label)
        if resolved is None:
            raise ValueError(f"Unmapped AL county {label!r} in {source_pdf_name}.")
        fips, canonical = resolved
        row = _blank_al_row(
            year=year,
            election_type=election_type,
            report_type="county_ballots_cast",
            election_date=election_date or f"{year}-11-01",
            geo_level="county",
            county_fips=fips,
            jurisdiction_name=canonical,
            source_pdf_name=source_pdf_name,
            source_url=source_url,
        )
        row["registered_voters"] = reg
        row["total_ballots_cast"] = ballots
        row["straight_party_dem"] = dem
        row["straight_party_rep"] = rep
        row["absentee_ballots"] = absentee
        row["turnout_pct"] = turnout_pct
        row["absentee_pct"] = abs_pct
        rows.append(row)

    if reported_totals is None:
        raise ValueError(f"Missing statewide Total row in AL ballots PDF {source_pdf_name}.")

    checks = [
        NumericReconciliationCheck(
            name=f"al_{year}_ballots_statewide_{col}",
            computed=sum(int(r[col]) for r in rows),
            reported=int(reported_totals[col]),
            tolerance=1,
        )
        for col in (
            "registered_voters",
            "total_ballots_cast",
            "straight_party_dem",
            "straight_party_rep",
            "absentee_ballots",
        )
    ]
    return rows, reported_totals, checks


def _normalize_al_election_type(title: str) -> str:
    low = title.lower()
    if "special" in low and "general" in low:
        return "special_general"
    if "special" in low and "run" in low:
        return "special_primary_runoff"
    if "special" in low:
        return "special_primary"
    if "run" in low:
        return "primary_runoff"
    if "general" in low:
        return "general"
    if "presidential" in low:
        return "presidential_primary"
    return "primary"


def _normalize_al_date(date_text: str) -> tuple[int, str]:
    clean = re.sub(r"\s+", " ", date_text).strip().replace(",", "")
    for fmt in ("%B %d %Y", "%B %Y"):
        try:
            dt = datetime.strptime(clean, fmt)
            iso = dt.strftime("%Y-%m-%d") if fmt == "%B %d %Y" else dt.strftime("%Y-%m")
            return dt.year, iso
        except ValueError:
            continue
    m_yr = re.search(r"\b(19\d{2}|20\d{2})\b", clean)
    if not m_yr:
        raise ValueError(f"Cannot parse year from AL election date {date_text!r}.")
    return int(m_yr.group(1)), clean


def parse_al_comprehensive_turnout_text(
    text: str,
    *,
    source_pdf_name: str = "",
    source_url: str = "",
) -> list[dict[str, Any]]:
    """Parse AL `Comprehensive Voter Turnout 1986-2026.pdf` statewide historical elections."""
    lines = text.replace("\x0c", "\n").splitlines()
    blocks: list[tuple[str, str, list[str]]] = []
    cur_title: str | None = None
    cur_date: str | None = None
    cur_lines: list[str] = []

    for line in lines:
        m_hdr = _ELECTION_HEADING_RE.match(line)
        if m_hdr:
            if cur_title is not None and cur_date is not None:
                blocks.append((cur_title, cur_date, cur_lines))
            cur_title = m_hdr.group("title").strip()
            cur_date = m_hdr.group("date").strip()
            cur_lines = []
        elif cur_title is not None:
            cur_lines.append(line)
    if cur_title is not None and cur_date is not None:
        blocks.append((cur_title, cur_date, cur_lines))

    seen_keys: set[tuple[int, str, str]] = set()
    rows: list[dict[str, Any]] = []
    for title, date_str, blines in blocks:
        year, iso_date = _normalize_al_date(date_str)
        etype = _normalize_al_election_type(title)
        key = (year, etype, iso_date)
        if key in seen_keys:
            continue

        reg_val: int | None = None
        ballots_val: int | None = None
        pct_val: float | None = None
        dem_val: int | None = None
        rep_val: int | None = None

        for bline in blines:
            if ballots_val is None:
                m_turn = _TURNOUT_LINE_RE.search(bline)
                if m_turn:
                    if m_turn.group("reg"):
                        reg_val = parse_int_token(m_turn.group("reg"))
                    ballots_val = parse_int_token(m_turn.group("ballots"))
                    pct_val = float(m_turn.group("pct"))
                    continue
            if reg_val is None:
                m_left_reg = re.match(
                    r"^\s*(\d{1,3}(?:,\d{3}){2})\s+(?:Democratic|Republican|Total)", bline
                )
                if m_left_reg:
                    reg_val = parse_int_token(m_left_reg.group(1))
            if dem_val is None:
                m_dem = re.search(r"\bDemocrat(?:ic)?\s+(\d{1,3}(?:,\d{3})+)", bline, re.IGNORECASE)
                if m_dem:
                    dem_val = parse_int_token(m_dem.group(1))
            if rep_val is None:
                m_rep = re.search(r"\bRepublican\s+(\d{1,3}(?:,\d{3})+)", bline, re.IGNORECASE)
                if m_rep:
                    rep_val = parse_int_token(m_rep.group(1))

        if ballots_val is None:
            continue

        seen_keys.add(key)
        row = _blank_al_row(
            year=year,
            election_type=etype,
            report_type="statewide_comprehensive_turnout",
            election_date=iso_date,
            geo_level="statewide",
            county_fips=None,
            jurisdiction_name="Alabama Statewide",
            source_pdf_name=source_pdf_name,
            source_url=source_url,
        )
        row["registered_voters"] = reg_val
        row["total_ballots_cast"] = ballots_val
        row["turnout_pct"] = pct_val
        row["straight_party_dem"] = dem_val
        row["straight_party_rep"] = rep_val
        rows.append(row)

    return rows


def discover_al_pdf_urls(
    *,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> dict[str, dict[str, Any]]:
    """Discover latest AL PDF links from `sos.alabama.gov` (falling back to pinned URLs)."""
    resolved = {k: dict(v) for k, v in PINNED_AL_PDFS.items()}
    if offline:
        return resolved
    own = client is None
    active = build_pdf_http_client(transport=transport, offline=offline) if own else client
    assert active is not None
    try:
        resp = active.get(AL_HUB_URL, timeout=60.0)
        resp.raise_for_status()
        for href in _PDF_HREF_RE.findall(resp.text):
            full = urljoin(AL_HUB_URL, href)
            low = full.lower()
            if "2020" in low and "participation" in low and "race" in low:
                resolved["race_2020"]["url"] = full
            elif "2024" in low and "participation" in low and "race" in low:
                resolved["race_2024"]["url"] = full
            elif "2024generalelectiontotalballotscast" in low:
                resolved["ballots_2024"]["url"] = full
            elif "2026generalelectiontotalballotscast" in low:
                resolved["ballots_2026"]["url"] = full
            elif "comprehensive" in low and "turnout" in low and "1986" in low:
                resolved["comprehensive_1986_2026"]["url"] = full
    except Exception as exc:
        logger.warning(f"AL hub discovery fell back to pinned URLs: {exc}")
    finally:
        if own:
            active.close()
    return resolved


def extract_al_race_turnout(
    *,
    data_dir: Path | None = None,
    offline: bool = False,
    transport: httpx.BaseTransport | None = None,
    render_qa: bool = True,
) -> dict[str, Any]:
    """Download/parse AL Race Participation + Turnout PDFs, reconcile 67 counties, emit Parquet."""
    paths = pdf_extract_paths(data_dir)
    raw_al_dir = paths.raw_dir / "al_race_turnout"
    qa_dir = paths.raw_dir / "visual_qa" / "al_race_turnout"

    targets = discover_al_pdf_urls(transport=transport, offline=offline)
    all_rows: list[dict[str, Any]] = []
    raw_hashes: dict[str, str] = {}
    source_urls: list[str] = []
    universe_results: list[UniverseCheckResult] = []
    recon_checks: list[NumericReconciliationCheck] = []
    qa_pages: list[str] = []
    extractor_tool = "pdftotext -layout (poppler)"

    with build_pdf_http_client(transport=transport, offline=offline) as client:
        for key in ("race_2020", "race_2024"):
            cfg = targets[key]
            url = str(cfg["url"])
            source_urls.append(url)
            pdf_path, sha = download_pdf_asset(
                url,
                raw_al_dir / str(cfg["filename"]),
                expected_kind="pdf",
                client=client,
                offline=offline,
            )
            raw_hashes[pdf_path.name] = sha
            text, extractor_tool = extract_pdf_layout_text(pdf_path)
            rows, _, checks = parse_al_participation_by_race_text(
                text,
                year=int(cfg["year"]),
                election_type=str(cfg["election_type"]),
                election_date=str(cfg["election_date"]),
                source_pdf_name=pdf_path.name,
                source_url=url,
            )
            universe_results.append(
                assert_universe_completeness(
                    [str(r["county_fips_2022"]) for r in rows],
                    STATE_EXPECTED_FIPS["AL"],
                    label=f"AL {cfg['year']}G Participation by Race",
                )
            )
            recon_checks.extend(checks)
            all_rows.extend(rows)
            if render_qa:
                qa_pages.extend(
                    render_visual_qa_pages(
                        pdf_path,
                        qa_dir,
                        prefix=f"al_{cfg['year']}_race",
                        pages=(1, 2),
                        relative_to=paths.raw_dir,
                    )
                )

        for key in ("ballots_2024", "ballots_2026"):
            cfg = targets[key]
            url = str(cfg["url"])
            source_urls.append(url)
            pdf_path, sha = download_pdf_asset(
                url,
                raw_al_dir / str(cfg["filename"]),
                expected_kind="pdf",
                client=client,
                offline=offline,
            )
            raw_hashes[pdf_path.name] = sha
            text, extractor_tool = extract_pdf_layout_text(pdf_path)
            rows, _, checks = parse_al_county_ballots_cast_text(
                text,
                year=int(cfg["year"]),
                election_type=str(cfg["election_type"]),
                election_date=str(cfg["election_date"]),
                source_pdf_name=pdf_path.name,
                source_url=url,
            )
            universe_results.append(
                assert_universe_completeness(
                    [str(r["county_fips_2022"]) for r in rows],
                    STATE_EXPECTED_FIPS["AL"],
                    label=f"AL {cfg['year']}G Official Total Ballots Cast",
                )
            )
            recon_checks.extend(checks)
            all_rows.extend(rows)

        comp_cfg = targets["comprehensive_1986_2026"]
        comp_url = str(comp_cfg["url"])
        source_urls.append(comp_url)
        comp_path, comp_sha = download_pdf_asset(
            comp_url,
            raw_al_dir / str(comp_cfg["filename"]),
            expected_kind="pdf",
            client=client,
            offline=offline,
        )
        raw_hashes[comp_path.name] = comp_sha
        comp_text, extractor_tool = extract_pdf_layout_text(comp_path)
        comp_rows = parse_al_comprehensive_turnout_text(
            comp_text,
            source_pdf_name=comp_path.name,
            source_url=comp_url,
        )
        all_rows.extend(comp_rows)

        # Cross-check 2024G & 2026G Comprehensive Turnout statewide totals vs. 67-county sums!
        comp_by_year = {(r["Year"], r["election_type"]): r["total_ballots_cast"] for r in comp_rows}
        for yr in (2024, 2026):
            county_sum = sum(
                int(r["total_ballots_cast"])
                for r in all_rows
                if r["report_type"] == "county_ballots_cast" and r["Year"] == yr
            )
            if (yr, "general") in comp_by_year and comp_by_year[(yr, "general")] is not None:
                recon_checks.append(
                    NumericReconciliationCheck(
                        name=f"al_{yr}g_county_ballots_vs_comprehensive_statewide",
                        computed=county_sum,
                        reported=int(comp_by_year[(yr, "general")]),
                        tolerance=1,
                    )
                )

    recon_report = assert_numeric_reconciliation(recon_checks, context=DATASET_KEY)
    df = pd.DataFrame(all_rows).sort_values(
        ["Year", "report_type", "election_type", "election_date", "geo_level", "jurisdiction_name"],
        kind="mergesort",
    )
    pq_path, rec_path, odcs_path = emit_pdf_extract_artifact(
        df,
        dataset_key=DATASET_KEY,
        data_dir=data_dir,
        source_urls=source_urls,
        raw_pdf_sha256=raw_hashes,
        extractor_tool=extractor_tool,
        universe_results=universe_results,
        reconciliation_results=recon_report,
        visual_qa_pages=qa_pages,
        extra_meta={
            "comprehensive_statewide_elections": len(comp_rows),
        },
    )
    return {
        "dataset_key": DATASET_KEY,
        "rows": len(df),
        "counties_verified": {u.label: u.observed_count for u in universe_results},
        "reconciliation_checks_count": len(recon_report),
        "parquet_path": str(pq_path),
        "receipt_path": str(rec_path),
        "odcs_path": str(odcs_path),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Extract AL Race Participation & Turnout PDFs.")
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument("--offline", action="store_true")
    parser.add_argument("--no-qa", action="store_true")
    args = parser.parse_args(argv)
    summary = extract_al_race_turnout(
        data_dir=args.data_dir,
        offline=args.offline,
        render_qa=not args.no_qa,
    )
    logger.info(f"AL extraction complete: {summary['rows']} rows -> {summary['parquet_path']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
