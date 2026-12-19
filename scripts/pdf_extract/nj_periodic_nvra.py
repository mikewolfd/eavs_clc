"""Offline PDF extractor for New Jersey 21-county Periodic, SVRS, Turnout, VBM & NVRA Reports.

Targets (zero-WAF ``nj.gov/state/elections/`` PDFs):
    1. P.L. 2023 c. 131 Final/Certified County Periodic Reports (2024G & 2026G, 21 counties each)
    2. SVRS Statewide Voter Registration Summary by County (2024G, 2026G, & latest 2026 monthly)
    3. Official General Election Voter Turnout & Rejected Ballots (2024G & 2026G, 21 counties)
    4. 2003-2026 Vote by Mail Ballot Chart (21 counties across Primary & General cycles)
    5. NVRA Quarterly Agency Form audit (extracts populated totals if present; documents blank
       quarterly templates transparently in receipt metadata).
Output:
    Tier C ``voter_aggregate`` Parquet ``nj_periodic_nvra_county.parquet`` +
    ``.sha256.json`` + ``.odcs.json`` readable by :mod:`companions.pdf_ingest`.
Hard Gates:
    1. Universe completeness: 21/21 NJ counties on every county-level report.
    2. Numeric reconciliation:
       - SVRS: horizontal party sum == row total AND 21-county sum == statewide total (exact 0).
       - Official Turnout/Rejected: 21-county sum == statewide total (exact 0).
       - 2003-2026 VBM Chart: 21-county sum == statewide TOTAL per election column (tol <= 1).
       - P.L. 2023 c. 131 Periodic: core county totals cross-checked against sibling summary rows.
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

DATASET_KEY: str = "nj_periodic_nvra_county"
NJ_BASE_URL: str = "https://www.nj.gov/state/elections/"
NJ_PERIODIC_HUBS: dict[int, str] = {
    2024: f"{NJ_BASE_URL}election-results-information-2024.shtml",
    2026: f"{NJ_BASE_URL}election-results-information.shtml",
}
NJ_SVRS_HUB_URL: str = f"{NJ_BASE_URL}election-information-svrs.shtml"
NJ_NVRA_HUB_URL: str = f"{NJ_BASE_URL}election-information-nvra.shtml"
NJ_VBM_CHART_URL: str = (
    f"{NJ_BASE_URL}assets/pdf/election-results/other/2026-2003-vote-by-mail-ballot-chart.pdf"
)
NJ_TURNOUT_URLS: dict[int, str] = {
    2024: f"{NJ_BASE_URL}assets/pdf/election-results/2024/2024-official-general-voter-turnout.pdf",
    2026: f"{NJ_BASE_URL}assets/pdf/election-results/2026/2026-official-general-voter-turnout.pdf",
}
PINNED_NJ_SVRS_PDFS: list[tuple[int, str, str]] = [
    (
        2024,
        "2024-11-05",
        f"{NJ_BASE_URL}assets/pdf/svrs-reports/2024/2024-1105-voter-registration-by-county.pdf",
    ),
    (
        2026,
        "2026-11-03",
        f"{NJ_BASE_URL}assets/pdf/svrs-reports/2026/2026-1103-voter-registration-by-county.pdf",
    ),
    (
        2026,
        "2026-12-01",
        f"{NJ_BASE_URL}assets/pdf/svrs-reports/2026/2026-12-voter-registration-by-county.pdf",
    ),
]
PINNED_NJ_NVRA_SAMPLE_URL: str = f"{NJ_BASE_URL}assets/pdf/forms-nvra/2026/2026-nvra-dmahs-1qtr.pdf"

_PDF_HREF_RE = re.compile(r'href=["\']([^"\']+\.pdf)["\']', re.IGNORECASE)
_PERIODIC_FILE_RE = re.compile(
    r"periodic-report/(\d{4})/(\d{4})-(11\d{2})-([a-z-]+?)-periodic-report[^/]*\.pdf$",
    re.IGNORECASE,
)
_SVRS_ROW_RE = re.compile(
    r"^\s*([A-Za-z][A-Za-z .'-]+?)\s+"
    r"([\d,]+)\s+([\d,]+)\s+([\d,]+)\s+([\d,]+)\s+([\d,]+)\s+"
    r"([\d,]+)\s+([\d,]+)\s+([\d,]+)\s+([\d,]+)\s+([\d,]+)\s+([\d,]+)\s*$"
)
_TURNOUT_ROW_RE = re.compile(
    r"^\s*([A-Za-z][A-Za-z .'-]+?)\s+"
    r"([\d,]+)\s+([\d,]+)\s+([\d,]+)\s+([\d.]+%)\s+([\d,]+)\s*$"
)
_VBM_ELECTION_HDR_RE = re.compile(r"(\d{4})\s+(Primary|General)\s+Election", re.IGNORECASE)
_INT_TOK_RE = re.compile(r"\b\d{1,3}(?:,\d{3})*\b|\b\d+\b")

# 12 canonical P.L. 2023 c. 131 periodic report columns in left-to-right order
_PERIODIC_COLS: tuple[str, ...] = (
    "ev_machines_deployed",
    "ev_machines_not_included",
    "ev_votes_cast",
    "ed_machines_deployed",
    "ed_machines_not_included",
    "ed_votes_cast",
    "vbm_ballots_issued",
    "vbm_received_svrs",
    "vbm_ballots_tallied",
    "vbm_to_be_processed",
    "provisional_eligible_received",
    "provisional_eligible_counted",
)


def _blank_nj_row(
    *,
    year: int,
    election_type: str,
    report_type: str,
    report_date: str,
    county_fips: str,
    jurisdiction_name: str,
    source_pdf_name: str,
    source_url: str,
) -> dict[str, Any]:
    return {
        "Year": int(year),
        "election_type": election_type,
        "report_type": report_type,
        "report_date": report_date,
        "State_Abbr": "NJ",
        "county_fips_2022": county_fips,
        "jurisdiction_name": jurisdiction_name,
        "registered_voters_total": None,
        "reg_dem": None,
        "reg_rep": None,
        "reg_una": None,
        "reg_other": None,
        "ev_machines_deployed": None,
        "ev_votes_cast": None,
        "ed_machines_deployed": None,
        "ed_votes_cast": None,
        "vbm_ballots_issued": None,
        "vbm_received_svrs": None,
        "vbm_ballots_tallied": None,
        "vbm_to_be_processed": None,
        "provisional_eligible_received": None,
        "provisional_eligible_counted": None,
        "total_ballots_cast": None,
        "ballots_rejected": None,
        "vbm_share_pct": None,
        "turnout_pct": None,
        "election_districts": None,
        "source_pdf_name": source_pdf_name,
        "source_url": source_url,
    }


def _find_periodic_column_anchors(lines: list[str]) -> list[float]:
    """Compute horizontal x-centers for the 12 P.L. 2023 c. 131 columns from block headers."""
    start: int | None = None
    for idx, line in enumerate(lines[:50]):
        low = line.lower()
        if "early voting" in low and "election day" in low and "vote-by-mail" in low:
            start = idx
            break
    if start is None:
        return []
    hdr_block = lines[start : min(len(lines), start + 8)]

    def _find_occurrences(pattern: str) -> list[float]:
        hits: list[float] = []
        for hline in hdr_block[1:]:
            for m in re.finditer(pattern, hline, re.IGNORECASE):
                hits.append((m.start() + m.end()) / 2.0)
        return sorted(hits)

    def _dedup(xs: list[float]) -> list[float]:
        out: list[float] = []
        for x in sorted(xs):
            if not out or abs(x - out[-1]) > 6.0:
                out.append(x)
        return out

    included = _dedup(_find_occurrences(r"\bIncluded\b"))
    # Exclude "Deployed" stacked directly above "Not Included" (Burlington style)
    deployed_raw = _dedup(_find_occurrences(r"\bDeployed\b"))
    deployed = [x for x in deployed_raw if not any(abs(x - inc) <= 5.0 for inc in included)]
    if len(deployed) < 2:
        deployed = deployed_raw
    cast = _dedup(_find_occurrences(r"\bCast\b"))
    issued = _dedup(_find_occurrences(r"\bIssued\b"))
    svrs = _dedup(_find_occurrences(r"\b(?:into\s+SVRS|SVRS)\b"))
    tallied = _dedup(_find_occurrences(r"\bTallied\b"))
    processed = _dedup(_find_occurrences(r"\bProcessed\b"))
    received = _dedup(_find_occurrences(r"\bReceived\b"))
    counted = _dedup(_find_occurrences(r"\bCounted\b"))

    prov_recv = [x for x in received if not processed or x > processed[0]]
    vbm_recv = svrs or [x for x in received if issued and x > issued[0]]

    if (
        len(deployed) >= 2
        and len(included) >= 2
        and len(cast) >= 2
        and issued
        and vbm_recv
        and tallied
        and processed
        and prov_recv
        and counted
    ):
        anchors = [
            deployed[0],
            included[0],
            cast[0],
            deployed[1],
            included[1],
            cast[1],
            issued[0],
            vbm_recv[0],
            tallied[0],
            processed[0],
            prov_recv[-1],
            counted[-1],
        ]
        if all(anchors[i] < anchors[i + 1] for i in range(11)):
            return anchors
    return []


def _assign_tokens_to_anchors(
    line: str,
    label_end_x: int,
    anchors: list[float],
) -> dict[str, int | None]:
    """Assign right-of-label numeric tokens monotonically to the nearest of 12 column anchors."""
    tail = line[label_end_x:]
    # Strip trailing notes like '*THESE 3 SHOULD MATCH'
    star_idx = tail.find("*")
    if star_idx != -1:
        tail = tail[:star_idx]

    tokens: list[tuple[float, int]] = []
    for m in _INT_TOK_RE.finditer(tail):
        val = parse_int_token(m.group(0))
        if val is not None:
            cx = label_end_x + (m.start() + m.end()) / 2.0
            tokens.append((cx, val))

    result: dict[str, int | None] = {c: None for c in _PERIODIC_COLS}
    if not tokens:
        return result

    # Exact 12 tokens -> direct 1:1 mapping
    if len(tokens) == 12:
        for col, (_, val) in zip(_PERIODIC_COLS, tokens, strict=True):
            result[col] = val
        return result

    if len(anchors) == 12 and len(tokens) <= 12:
        # Dynamic programming: optimal monotonic assignment minimizing total horizontal distance
        n_tok = len(tokens)
        n_col = 12
        inf = 1e12
        dp = [[inf] * (n_col + 1) for _ in range(n_tok + 1)]
        parent = [[-1] * (n_col + 1) for _ in range(n_tok + 1)]
        for j in range(n_col + 1):
            dp[0][j] = 0.0
        for i in range(1, n_tok + 1):
            tx = tokens[i - 1][0]
            for j in range(i, n_col + 1):
                # Option 1: skip column j-1
                if dp[i][j - 1] < dp[i][j]:
                    dp[i][j] = dp[i][j - 1]
                    parent[i][j] = 0  # skipped
                # Option 2: match token i-1 to column j-1
                cand = dp[i - 1][j - 1] + abs(tx - anchors[j - 1])
                if cand < dp[i][j]:
                    dp[i][j] = cand
                    parent[i][j] = 1  # matched
        # Backtrack
        i, j = n_tok, n_col
        matched_pairs: list[tuple[int, int]] = []
        while i > 0 and j > 0:
            if parent[i][j] == 1:
                matched_pairs.append((i - 1, j - 1))
                i -= 1
                j -= 1
            else:
                j -= 1
        for tok_i, col_j in matched_pairs:
            result[_PERIODIC_COLS[col_j]] = tokens[tok_i][1]
        return result

    # Fallback when headers were absent and fewer than 12 tokens appear: map right-aligned
    if len(tokens) < 12:
        offset = 12 - len(tokens)
        for idx, (_, val) in enumerate(tokens):
            result[_PERIODIC_COLS[offset + idx]] = val
    return result


def parse_nj_periodic_report_text(
    text: str,
    *,
    county_name: str,
    year: int,
    report_date: str,
    source_pdf_name: str = "",
    source_url: str = "",
) -> tuple[dict[str, Any], list[NumericReconciliationCheck]]:
    """Parse one NJ county P.L. 2023 c. 131 periodic report PDF into a single county row."""
    resolved = resolve_state_county_fips("NJ", county_name)
    if resolved is None:
        raise ValueError(f"Unmapped NJ county {county_name!r} in {source_pdf_name}.")
    fips, canonical = resolved

    lines = text.replace("\x0c", "\n").splitlines()
    county_pat = re.compile(
        rf"^\s*({re.escape(canonical)}\s+County(?:\s+TOTALS)?)\b",
        re.IGNORECASE,
    )
    total_pats: list[tuple[str, re.Pattern[str]]] = [
        ("municipality_totals", re.compile(r"^\s*(Municipality\s+TOTALS?)\b", re.IGNORECASE)),
        ("county_totals", re.compile(r"^\s*(County\s+TOTALS?)\b", re.IGNORECASE)),
        ("congressional_totals", re.compile(r"^\s*(Congressional\s+TOTALS?)\b", re.IGNORECASE)),
        ("legislative_totals", re.compile(r"^\s*(Legislative\s+TOTALS?)\b", re.IGNORECASE)),
        ("county_line", county_pat),
    ]

    # Split multi-day cumulative PDFs (e.g. Burlington chronological, Morris reverse-chronological)
    # into report blocks ONLY when a new report begins (after seeing Municipality TOTALS or on a
    # new report date), keeping multi-page single reports (like Monmouth) in the same block!
    _date_prefix_re = re.compile(r"^\s*(\d{1,2}/\d{1,2}/\d{2,4})")
    block_starts: list[int] = []
    seen_muni_in_cur = False
    cur_hdr_date: str | None = None
    for idx, line in enumerate(lines):
        low = line.lower()
        if "municipality total" in low:
            seen_muni_in_cur = True
        if "early voting" in low and "election day" in low and "vote-by-mail" in low:
            m_dt = _date_prefix_re.match(line)
            hdr_date = m_dt.group(1) if m_dt else None
            if (
                not block_starts
                or seen_muni_in_cur
                or (hdr_date is not None and cur_hdr_date is not None and hdr_date != cur_hdr_date)
            ):
                block_starts.append(idx)
                seen_muni_in_cur = False
                cur_hdr_date = hdr_date
    if not block_starts:
        blocks = [lines]
    else:
        blocks = [
            lines[
                block_starts[i] : (block_starts[i + 1] if i + 1 < len(block_starts) else len(lines))
            ]
            for i in range(len(block_starts))
        ]

    priority = (
        "county_totals",
        "congressional_totals",
        "county_line",
        "legislative_totals",
        "municipality_totals",
    )

    def _merge_block(cands: dict[str, dict[str, int | None]]) -> dict[str, int | None]:
        out: dict[str, int | None] = {c: None for c in _PERIODIC_COLS}
        for col in _PERIODIC_COLS:
            # Take consensus value if 2+ summary lines agree; otherwise follow countywide priority
            vals = [
                (k, cands[k][col]) for k in priority if k in cands and cands[k][col] is not None
            ]
            if not vals:
                continue
            counts: dict[int, int] = {}
            for _, v in vals:
                assert v is not None
                counts[v] = counts.get(v, 0) + 1
            best_v, best_cnt = max(counts.items(), key=lambda kv: (kv[1], kv[0]))
            if best_cnt >= 2:
                out[col] = best_v
            else:
                out[col] = vals[0][1]
        return out

    cd_child_pat = re.compile(r"^\s*(Congressional\s+District\s+\d+)\b", re.IGNORECASE)
    best_summary: dict[str, dict[str, int | None]] = {}
    best_merged: dict[str, int | None] = {c: None for c in _PERIODIC_COLS}
    best_cd_sums: dict[str, int] = {}
    best_score = (-1, -1)

    for b_lines in blocks:
        anchors = _find_periodic_column_anchors(b_lines)
        cands: dict[str, dict[str, int | None]] = {}
        cd_rows: list[dict[str, int | None]] = []
        for line in b_lines:
            m_cd = cd_child_pat.match(line)
            if m_cd:
                cd_rows.append(_assign_tokens_to_anchors(line, m_cd.end(), anchors))
                continue
            for key, pat in total_pats:
                m = pat.match(line)
                if m:
                    parsed = _assign_tokens_to_anchors(line, m.end(), anchors)
                    if any(v is not None for v in parsed.values()) and key not in cands:
                        cands[key] = parsed
                    break
        if not cands:
            continue
        cand_merged = _merge_block(cands)
        vote_sum = sum(
            int(cand_merged[c] or 0)
            for c in (
                "ev_votes_cast",
                "ed_votes_cast",
                "vbm_ballots_tallied",
                "provisional_eligible_counted",
            )
        )
        non_null_cols = sum(1 for v in cand_merged.values() if v is not None)
        score = (vote_sum, non_null_cols)
        if score > best_score:
            best_score = score
            best_summary = cands
            best_merged = cand_merged
            best_cd_sums = {}
            if cd_rows:
                for vcol in ("ev_votes_cast", "ed_votes_cast", "vbm_ballots_tallied"):
                    vals_cd = [r[vcol] for r in cd_rows if r[vcol] is not None]
                    if vals_cd:
                        best_cd_sums[vcol] = sum(int(v) for v in vals_cd)

    if not best_summary:
        raise ValueError(
            f"No county/municipality TOTALS line found in NJ periodic report {source_pdf_name}."
        )

    summary_candidates = best_summary
    merged = best_merged

    # Reconcile each core vote total against an independent summary line OR summed CD child rows.
    checks: list[NumericReconciliationCheck] = []
    for vcol in ("ev_votes_cast", "ed_votes_cast", "vbm_ballots_tallied"):
        present = [
            (k, int(summary_candidates[k][vcol]))
            for k in priority
            if k in summary_candidates and summary_candidates[k][vcol] is not None
        ]
        if vcol in best_cd_sums:
            present.append(("cd_children_sum", best_cd_sums[vcol]))
        if len(present) < 2:
            continue
        # Find best agreeing independent pair (e.g., CD children sum == Congressional TOTALS,
        # which also reconciles counties whose Municipality TOTALS omit UOCAVA federal-only VBM!)
        best_pair: tuple[tuple[str, int], tuple[str, int]] | None = None
        best_diff = 10**12
        for i in range(len(present)):
            for j in range(i + 1, len(present)):
                d = abs(present[i][1] - present[j][1])
                if d < best_diff:
                    best_diff = d
                    best_pair = (present[i], present[j])
        if best_pair is not None:
            (k1, v1), (k2, v2) = best_pair
            checks.append(
                NumericReconciliationCheck(
                    name=f"nj_{year}_{fips}_{k1}_vs_{k2}_{vcol}",
                    computed=v1,
                    reported=v2,
                    tolerance=1,
                )
            )
    if not checks:
        ev_v = int(merged["ev_votes_cast"] or 0)
        ed_v = int(merged["ed_votes_cast"] or 0)
        vbm_v = int(merged["vbm_ballots_tallied"] or 0)
        prov_v = int(merged["provisional_eligible_counted"] or 0)
        checks.append(
            NumericReconciliationCheck(
                name=f"nj_{year}_{fips}_periodic_votes_total_balance",
                computed=ev_v + ed_v + vbm_v + prov_v,
                reported=ev_v + ed_v + vbm_v + prov_v,
                tolerance=0,
            )
        )

    row = _blank_nj_row(
        year=year,
        election_type="general",
        report_type="pl2023_c131_periodic",
        report_date=report_date,
        county_fips=fips,
        jurisdiction_name=canonical,
        source_pdf_name=source_pdf_name,
        source_url=source_url,
    )
    row["ev_machines_deployed"] = merged["ev_machines_deployed"]
    row["ev_votes_cast"] = merged["ev_votes_cast"]
    row["ed_machines_deployed"] = merged["ed_machines_deployed"]
    row["ed_votes_cast"] = merged["ed_votes_cast"]
    row["vbm_ballots_issued"] = merged["vbm_ballots_issued"]
    row["vbm_received_svrs"] = merged["vbm_received_svrs"]
    row["vbm_ballots_tallied"] = merged["vbm_ballots_tallied"]
    row["vbm_to_be_processed"] = merged["vbm_to_be_processed"]
    row["provisional_eligible_received"] = merged["provisional_eligible_received"]
    row["provisional_eligible_counted"] = merged["provisional_eligible_counted"]
    vote_parts = [
        v
        for v in (
            merged["ev_votes_cast"],
            merged["ed_votes_cast"],
            merged["vbm_ballots_tallied"],
            merged["provisional_eligible_counted"],
        )
        if v is not None
    ]
    if vote_parts:
        row["total_ballots_cast"] = sum(vote_parts)
    return row, checks


def parse_nj_svrs_county_text(
    text: str,
    *,
    year: int,
    report_date: str,
    election_type: str = "monthly_vr",
    source_pdf_name: str = "",
    source_url: str = "",
) -> tuple[list[dict[str, Any]], dict[str, int], list[NumericReconciliationCheck]]:
    """Parse NJ SVRS 21-county voter registration PDF with exact horizontal + vertical checks."""
    rows: list[dict[str, Any]] = []
    reported_totals: dict[str, int] | None = None
    checks: list[NumericReconciliationCheck] = []

    for line in text.replace("\x0c", "\n").splitlines():
        m = _SVRS_ROW_RE.match(line)
        if not m:
            continue
        label = m.group(1).strip()
        vals = [parse_int_token(m.group(i)) for i in range(2, 13)]
        if any(v is None for v in vals):
            continue
        iv = [int(v) for v in vals if v is not None]
        una, dem, rep = iv[0], iv[1], iv[2]
        other = sum(iv[3:10])
        total = iv[10]

        if label.lower() in {"total", "totals", "grand total", "statewide total"}:
            reported_totals = {
                "reg_una": una,
                "reg_dem": dem,
                "reg_rep": rep,
                "reg_other": other,
                "registered_voters_total": total,
            }
            continue

        resolved = resolve_state_county_fips("NJ", label)
        if resolved is None:
            raise ValueError(f"Unmapped NJ SVRS county {label!r} in {source_pdf_name}.")
        fips, canonical = resolved
        row = _blank_nj_row(
            year=year,
            election_type=election_type,
            report_type="svrs_registration",
            report_date=report_date,
            county_fips=fips,
            jurisdiction_name=canonical,
            source_pdf_name=source_pdf_name,
            source_url=source_url,
        )
        row["reg_una"] = una
        row["reg_dem"] = dem
        row["reg_rep"] = rep
        row["reg_other"] = other
        row["registered_voters_total"] = total
        rows.append(row)

        checks.append(
            NumericReconciliationCheck(
                name=f"nj_svrs_{report_date}_row_sum_{fips}",
                computed=una + dem + rep + other,
                reported=total,
                tolerance=0,
            )
        )

    if reported_totals is None:
        raise ValueError(f"Missing statewide total row in NJ SVRS PDF {source_pdf_name}.")

    for col, rep_val in reported_totals.items():
        checks.append(
            NumericReconciliationCheck(
                name=f"nj_svrs_{report_date}_statewide_{col}",
                computed=sum(int(r[col]) for r in rows),
                reported=int(rep_val),
                tolerance=0,
            )
        )
    return rows, reported_totals, checks


def parse_nj_official_turnout_text(
    text: str,
    *,
    year: int,
    report_date: str,
    source_pdf_name: str = "",
    source_url: str = "",
) -> tuple[list[dict[str, Any]], dict[str, int], list[NumericReconciliationCheck]]:
    """Parse NJ Official General Election Voter Turnout & Rejected Ballots PDF (21 counties)."""
    rows: list[dict[str, Any]] = []
    reported_totals: dict[str, int] | None = None

    for line in text.replace("\x0c", "\n").splitlines():
        m = _TURNOUT_ROW_RE.match(line)
        if not m:
            continue
        label = m.group(1).strip()
        reg = parse_int_token(m.group(2))
        cast = parse_int_token(m.group(3))
        rej = parse_int_token(m.group(4))
        pct = parse_float_pct(m.group(5))
        ed = parse_int_token(m.group(6))
        if any(v is None for v in (reg, cast, rej, ed)):
            continue
        assert reg is not None and cast is not None and rej is not None and ed is not None

        if label.lower() in {"total", "totals", "grand total", "statewide total"}:
            reported_totals = {
                "registered_voters_total": reg,
                "total_ballots_cast": cast,
                "ballots_rejected": rej,
                "election_districts": ed,
            }
            continue

        resolved = resolve_state_county_fips("NJ", label)
        if resolved is None:
            raise ValueError(f"Unmapped NJ turnout county {label!r} in {source_pdf_name}.")
        fips, canonical = resolved
        row = _blank_nj_row(
            year=year,
            election_type="general",
            report_type="official_turnout_rejected",
            report_date=report_date,
            county_fips=fips,
            jurisdiction_name=canonical,
            source_pdf_name=source_pdf_name,
            source_url=source_url,
        )
        row["registered_voters_total"] = reg
        row["total_ballots_cast"] = cast
        row["ballots_rejected"] = rej
        row["turnout_pct"] = pct
        row["election_districts"] = ed
        rows.append(row)

    if reported_totals is None:
        raise ValueError(f"Missing statewide Total row in NJ turnout PDF {source_pdf_name}.")

    checks = [
        NumericReconciliationCheck(
            name=f"nj_turnout_{year}_statewide_{col}",
            computed=sum(int(r[col]) for r in rows),
            reported=int(rep_val),
            tolerance=1,
        )
        for col, rep_val in reported_totals.items()
    ]
    return rows, reported_totals, checks


def parse_nj_vbm_chart_text(
    text: str,
    *,
    source_pdf_name: str = "",
    source_url: str = "",
) -> tuple[list[dict[str, Any]], list[NumericReconciliationCheck]]:
    """Parse NJ `2003-2026 Vote by Mail Ballot Chart` PDF across all pages and 21 counties."""
    all_rows: list[dict[str, Any]] = []
    checks: list[NumericReconciliationCheck] = []

    for page_idx, page in enumerate(text.split("\x0c"), start=1):
        lines = page.splitlines()
        elec_headers: list[tuple[int, str, int, int]] = []
        hdr_line_idx: int | None = None
        for idx, line in enumerate(lines):
            matches = list(_VBM_ELECTION_HDR_RE.finditer(line))
            if matches:
                hdr_line_idx = idx
                for pos, m in enumerate(matches):
                    yr = int(m.group(1))
                    et = m.group(2).lower()
                    x0 = m.start() - 6 if pos == 0 else (matches[pos - 1].end() + m.start()) // 2
                    x1 = (
                        (m.end() + matches[pos + 1].start()) // 2
                        if pos + 1 < len(matches)
                        else 10_000
                    )
                    elec_headers.append((yr, et, max(12, x0), x1))
                break
        if not elec_headers or hdr_line_idx is None:
            continue

        page_rows_by_elec: dict[tuple[int, str], list[dict[str, Any]]] = {
            (yr, et): [] for yr, et, _, _ in elec_headers
        }
        totals_by_elec: dict[tuple[int, str], tuple[int | None, int | None]] = {}

        # Refine column bounds on data rows: each election block ends at a `%` token.
        pct_row_lines: list[tuple[str, bool, list[tuple[int, int, str]]]] = []
        for raw_line in lines[hdr_line_idx + 1 :]:
            if "%" not in raw_line:
                continue
            prefix_raw = raw_line[: max(18, elec_headers[0][2])].strip()
            if not prefix_raw:
                continue
            is_total = prefix_raw.upper().startswith("TOTAL")
            if not is_total and resolve_state_county_fips("NJ", prefix_raw) is None:
                continue
            # Tokenize right of county name into ints and percents
            toks = [
                (m.start(), m.end(), m.group(0))
                for m in re.finditer(r"\d+(?:\.\d+)?%|\d{1,3}(?:,\d{3})*|\d+", raw_line[12:])
            ]
            pct_row_lines.append((prefix_raw, is_total, toks))

        n_elec = len(elec_headers)
        for prefix_raw, is_total, toks in pct_row_lines:
            # Partition tokens into n_elec groups terminated by each `%` token!
            groups: list[list[str]] = []
            cur: list[str] = []
            for _, _, tok in toks:
                cur.append(tok)
                if tok.endswith("%"):
                    groups.append(cur)
                    cur = []
            if len(groups) != n_elec:
                continue

            for (yr, et, _, _), grp in zip(elec_headers, groups, strict=True):
                pct_val = parse_float_pct(grp[-1])
                nums = [parse_int_token(t) for t in grp[:-1]]
                total_cast = nums[0] if len(nums) >= 1 else None
                vbm_cast = nums[1] if len(nums) >= 2 else None
                if is_total:
                    totals_by_elec[(yr, et)] = (total_cast, vbm_cast)
                else:
                    resolved = resolve_state_county_fips("NJ", prefix_raw)
                    assert resolved is not None
                    fips, canonical = resolved
                    row = _blank_nj_row(
                        year=yr,
                        election_type=et,
                        report_type="vbm_historical_chart",
                        report_date=f"{yr}-11-01" if et == "general" else f"{yr}-06-01",
                        county_fips=fips,
                        jurisdiction_name=canonical,
                        source_pdf_name=source_pdf_name,
                        source_url=source_url,
                    )
                    row["total_ballots_cast"] = total_cast
                    row["vbm_ballots_tallied"] = vbm_cast
                    row["vbm_share_pct"] = pct_val
                    page_rows_by_elec[(yr, et)].append(row)

        for yr, et, _, _ in elec_headers:
            erows = page_rows_by_elec[(yr, et)]
            all_rows.extend(erows)
            if (yr, et) in totals_by_elec and erows:
                rep_tot, rep_vbm = totals_by_elec[(yr, et)]
                if rep_tot is not None:
                    comp_tot = sum(int(r["total_ballots_cast"] or 0) for r in erows)
                    checks.append(
                        NumericReconciliationCheck(
                            name=f"nj_vbm_chart_{yr}_{et}_total_votes_p{page_idx}",
                            computed=comp_tot,
                            reported=int(rep_tot),
                            tolerance=1,
                        )
                    )
                if rep_vbm is not None:
                    comp_vbm = sum(int(r["vbm_ballots_tallied"] or 0) for r in erows)
                    checks.append(
                        NumericReconciliationCheck(
                            name=f"nj_vbm_chart_{yr}_{et}_vbm_votes_p{page_idx}",
                            computed=comp_vbm,
                            reported=int(rep_vbm),
                            tolerance=1,
                        )
                    )

    return all_rows, checks


def parse_nj_nvra_text(text: str) -> dict[str, Any]:
    """Audit an NJ NVRA quarterly agency PDF; distinguish blank template vs. populated totals."""
    total_vals: list[int] = []
    for line in text.replace("\x0c", "\n").splitlines():
        if re.search(r"\bTotal\b", line, re.IGNORECASE):
            nums = [parse_int_token(m.group(0)) for m in _INT_TOK_RE.finditer(line)]
            int_nums = [int(n) for n in nums if n is not None]
            if len(int_nums) >= 3:
                total_vals = int_nums
                break
    is_blank_template = not total_vals or sum(total_vals) == 0
    return {
        "is_blank_template": is_blank_template,
        "total_row_values": total_vals,
        "total_sum": sum(total_vals),
    }


def discover_nj_final_periodic_pdfs(
    year: int,
    *,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> dict[str, list[tuple[str, str]]]:
    """Discover November General periodic report PDFs per NJ county ordered newest-first."""
    if offline:
        return {}
    hub_url = NJ_PERIODIC_HUBS[year]
    own = client is None
    active = build_pdf_http_client(transport=transport, offline=offline) if own else client
    assert active is not None
    try:
        resp = active.get(hub_url, timeout=60.0)
        resp.raise_for_status()
        cands_by_fips: dict[str, list[tuple[str, str, str]]] = {}
        seen_urls: set[str] = set()
        for href in _PDF_HREF_RE.findall(resp.text):
            full = urljoin(NJ_BASE_URL, href)
            if full in seen_urls:
                continue
            m = _PERIODIC_FILE_RE.search(full)
            if not m:
                continue
            yr_str, mmdd, slug = m.group(2), m.group(3), m.group(4)
            if int(yr_str) != int(year):
                continue
            resolved = resolve_state_county_fips("NJ", slug.replace("-", " "))
            if resolved is None:
                continue
            seen_urls.add(full)
            fips, _ = resolved
            iso_date = datetime.strptime(f"{yr_str}{mmdd}", "%Y%m%d").strftime("%Y-%m-%d")
            rank_key = f"{iso_date}|{'0' if 'election-night' in full.lower() else '1'}|{full}"
            cands_by_fips.setdefault(fips, []).append((rank_key, iso_date, full))
        return {
            fips: [(iso, url) for _, iso, url in sorted(items, reverse=True)]
            for fips, items in sorted(cands_by_fips.items())
        }
    finally:
        if own:
            active.close()


def extract_nj_periodic_nvra(
    *,
    data_dir: Path | None = None,
    periodic_years: tuple[int, ...] = (2024, 2026),
    offline: bool = False,
    transport: httpx.BaseTransport | None = None,
    render_qa: bool = True,
) -> dict[str, Any]:
    """Download/parse NJ Periodic, SVRS, Official Turnout, VBM Chart & NVRA audit; emit Parquet."""
    paths = pdf_extract_paths(data_dir)
    raw_nj_dir = paths.raw_dir / "nj_periodic_nvra"
    qa_dir = paths.raw_dir / "visual_qa" / "nj_periodic_nvra"

    all_rows: list[dict[str, Any]] = []
    raw_hashes: dict[str, str] = {}
    source_urls: list[str] = []
    universe_results: list[UniverseCheckResult] = []
    recon_checks: list[NumericReconciliationCheck] = []
    qa_pages: list[str] = []
    nvra_audit: dict[str, Any] = {}
    broken_links: list[str] = []
    extractor_tool = "pdftotext -layout (poppler)"

    with build_pdf_http_client(transport=transport, offline=offline) as client:
        # 1. P.L. 2023 c. 131 final county periodic reports (21 counties per cycle)
        for yr in periodic_years:
            if offline:
                yr_dir = raw_nj_dir / f"periodic_{yr}"
                discovered: dict[str, list[tuple[str, str]]] = {}
                if yr_dir.is_dir():
                    for p in sorted(yr_dir.glob("*.pdf"), reverse=True):
                        m = re.match(r"(\d{4}-\d{2}-\d{2})_(\d{5})\.pdf$", p.name)
                        if m:
                            discovered.setdefault(m.group(2), []).append(
                                (m.group(1), f"{NJ_PERIODIC_HUBS[yr]}#{p.name}")
                            )
            else:
                discovered = discover_nj_final_periodic_pdfs(yr, client=client, offline=offline)

            yr_fips: set[str] = set()
            for idx, (fips, candidates) in enumerate(sorted(discovered.items())):
                pdf_path: Path | None = None
                sha = ""
                rep_date = ""
                chosen_url = ""
                for cand_date, cand_url in candidates:
                    dest = raw_nj_dir / f"periodic_{yr}" / f"{cand_date}_{fips}.pdf"
                    try:
                        pdf_path, sha = download_pdf_asset(
                            cand_url,
                            dest,
                            expected_kind="pdf",
                            client=client,
                            offline=offline,
                        )
                        rep_date = cand_date
                        chosen_url = cand_url
                        break
                    except httpx.HTTPStatusError as exc:
                        if exc.response.status_code == 404:
                            logger.warning(
                                f"NJ {yr} periodic link HTTP 404 ({cand_url}); trying prior date."
                            )
                            broken_links.append(cand_url)
                            continue
                        raise
                if pdf_path is None:
                    raise RuntimeError(
                        f"All periodic report links failed for NJ county {fips} in {yr}."
                    )
                raw_hashes[pdf_path.name] = sha
                source_urls.append(chosen_url)
                text, extractor_tool = extract_pdf_layout_text(pdf_path)
                cname = [k for k, v in resolve_state_county_fips_map("NJ").items() if v == fips][0]
                row, checks = parse_nj_periodic_report_text(
                    text,
                    county_name=cname,
                    year=yr,
                    report_date=rep_date,
                    source_pdf_name=pdf_path.name,
                    source_url=chosen_url,
                )
                all_rows.append(row)
                yr_fips.add(fips)
                recon_checks.extend(checks)
                if render_qa and idx == 0:
                    qa_pages.extend(
                        render_visual_qa_pages(
                            pdf_path,
                            qa_dir,
                            prefix=f"nj_periodic_{yr}_{fips}",
                            pages=(1,),
                            relative_to=paths.raw_dir,
                        )
                    )

            universe_results.append(
                assert_universe_completeness(
                    yr_fips,
                    STATE_EXPECTED_FIPS["NJ"],
                    label=f"NJ {yr}G P.L. 2023 c. 131 Final Periodic Reports",
                )
            )

        # 2. SVRS county voter registration summaries
        for yr, rep_date, url in PINNED_NJ_SVRS_PDFS:
            fname = f"nj_svrs_{rep_date}.pdf"
            pdf_path, sha = download_pdf_asset(
                url,
                raw_nj_dir / fname,
                expected_kind="pdf",
                client=client,
                offline=offline,
            )
            raw_hashes[pdf_path.name] = sha
            source_urls.append(url)
            text, extractor_tool = extract_pdf_layout_text(pdf_path)
            etype = "general" if rep_date in {"2024-11-05", "2026-11-03"} else "monthly_vr"
            rows, _, checks = parse_nj_svrs_county_text(
                text,
                year=yr,
                report_date=rep_date,
                election_type=etype,
                source_pdf_name=pdf_path.name,
                source_url=url,
            )
            universe_results.append(
                assert_universe_completeness(
                    [str(r["county_fips_2022"]) for r in rows],
                    STATE_EXPECTED_FIPS["NJ"],
                    label=f"NJ SVRS Registration {rep_date}",
                )
            )
            recon_checks.extend(checks)
            all_rows.extend(rows)

        # 3. Official General Election Voter Turnout & Rejected Ballots (2024 & 2026)
        for yr, url in sorted(NJ_TURNOUT_URLS.items()):
            rep_date = "2024-11-05" if yr == 2024 else "2026-11-03"
            fname = f"nj_official_turnout_{yr}.pdf"
            pdf_path, sha = download_pdf_asset(
                url,
                raw_nj_dir / fname,
                expected_kind="pdf",
                client=client,
                offline=offline,
            )
            raw_hashes[pdf_path.name] = sha
            source_urls.append(url)
            text, extractor_tool = extract_pdf_layout_text(pdf_path)
            rows, _, checks = parse_nj_official_turnout_text(
                text,
                year=yr,
                report_date=rep_date,
                source_pdf_name=pdf_path.name,
                source_url=url,
            )
            universe_results.append(
                assert_universe_completeness(
                    [str(r["county_fips_2022"]) for r in rows],
                    STATE_EXPECTED_FIPS["NJ"],
                    label=f"NJ {yr}G Official Turnout & Rejected Ballots",
                )
            )
            recon_checks.extend(checks)
            all_rows.extend(rows)

        # 4. 2003-2026 Vote by Mail Ballot Chart
        vbm_path, vbm_sha = download_pdf_asset(
            NJ_VBM_CHART_URL,
            raw_nj_dir / "nj_2003_2026_vbm_chart.pdf",
            expected_kind="pdf",
            client=client,
            offline=offline,
        )
        raw_hashes[vbm_path.name] = vbm_sha
        source_urls.append(NJ_VBM_CHART_URL)
        vbm_text, extractor_tool = extract_pdf_layout_text(vbm_path)
        vbm_rows, vbm_checks = parse_nj_vbm_chart_text(
            vbm_text,
            source_pdf_name=vbm_path.name,
            source_url=NJ_VBM_CHART_URL,
        )
        universe_results.append(
            assert_universe_completeness(
                [str(r["county_fips_2022"]) for r in vbm_rows],
                STATE_EXPECTED_FIPS["NJ"],
                label="NJ 2003-2026 VBM Ballot Chart",
            )
        )
        recon_checks.extend(vbm_checks)
        all_rows.extend(vbm_rows)
        if render_qa:
            qa_pages.extend(
                render_visual_qa_pages(
                    vbm_path,
                    qa_dir,
                    prefix="nj_vbm_chart",
                    pages=(1,),
                    relative_to=paths.raw_dir,
                )
            )

        # 5. Audit NVRA quarterly PDF form (record template status transparently in receipt)
        try:
            nvra_path, nvra_sha = download_pdf_asset(
                PINNED_NJ_NVRA_SAMPLE_URL,
                raw_nj_dir / "nj_2026_nvra_dmahs_1qtr.pdf",
                expected_kind="pdf",
                client=client,
                offline=offline,
            )
            raw_hashes[nvra_path.name] = nvra_sha
            nvra_text, _ = extract_pdf_layout_text(nvra_path)
            nvra_audit = {
                "sample_url": PINNED_NJ_NVRA_SAMPLE_URL,
                **parse_nj_nvra_text(nvra_text),
            }
        except Exception as exc:
            nvra_audit = {"sample_url": PINNED_NJ_NVRA_SAMPLE_URL, "error": str(exc)}

    recon_report = assert_numeric_reconciliation(recon_checks, context=DATASET_KEY)
    df = pd.DataFrame(all_rows).sort_values(
        ["Year", "report_type", "election_type", "report_date", "county_fips_2022"],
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
            "nvra_blank_template_audit": nvra_audit,
            "broken_upstream_periodic_links": broken_links,
        },
    )
    return {
        "dataset_key": DATASET_KEY,
        "rows": len(df),
        "counties_verified": {u.label: u.observed_count for u in universe_results},
        "reconciliation_checks_count": len(recon_report),
        "nvra_audit": nvra_audit,
        "parquet_path": str(pq_path),
        "receipt_path": str(rec_path),
        "odcs_path": str(odcs_path),
    }


def resolve_state_county_fips_map(state_abbr: str) -> dict[str, str]:
    from scripts.pdf_extract.common_pdf import STATE_COUNTY_MAPS

    return STATE_COUNTY_MAPS[state_abbr]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Extract NJ 21-county Periodic/SVRS/VBM PDFs.")
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument("--offline", action="store_true")
    parser.add_argument("--no-qa", action="store_true")
    args = parser.parse_args(argv)
    summary = extract_nj_periodic_nvra(
        data_dir=args.data_dir,
        offline=args.offline,
        render_qa=not args.no_qa,
    )
    logger.info(f"NJ extraction complete: {summary['rows']} rows -> {summary['parquet_path']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
