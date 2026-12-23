"""Tier A (Results) + Tier C (PII-streamed Absentee) connector for Maine.

1. **Tier A (``companions/``):** Relocated ``maine.gov/sos/elections-voting/election-results-data``
   ``FINAL.xlsx`` town-level election results parsed via ``calamine`` across all 16 Maine counties
   (``23001``-``23031``) plus UOCAVA/statewide entries.
2. **Tier C (``companions_local/``):** Zero-WAF direct stream of ``11-3-26 AB Voter File
   (FINAL).txt`` (pipe-delimited) that drops voter names/IDs/addresses on the fly, aggregates to
   town/county x party x ballot/request/issued/received/status/rejection counts, writes PII-free
   Parquet + ``.sha256.json`` + ODCS contract, and **shreds the raw PII file immediately** in a
   ``finally`` block.
"""

from __future__ import annotations

import argparse
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
import csv
from dataclasses import dataclass
from hashlib import sha256
import os
from pathlib import Path
import re
import tempfile
from typing import Any
from urllib.parse import unquote, urljoin

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa

from companions.common import (
    CompanionPaths,
    assert_disk_headroom,
    assert_tier_a_url_safe,
    fetch_with_content_guard,
    paths_for,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import (
    DatasetSpec,
    RelationshipSpec,
    build_odcs_contract_from_parquet,
    write_odcs_contract,
)
from companions.state_admin._helpers import (
    build_state_admin_spec,
    detect_text_encoding,
    read_excel_calamine,
    safe_shred_raw_file,
)
from eavs.download import blocked_network_transport
from eavs.io import apply_arrow_schema, clean_opt_str_scalar, file_sha256, write_text_atomic

CONNECTOR_NAME: str = "state_admin_me"
SUBDIR_TIER_A: str = "state_admin/me_results"
SUBDIR_TIER_C: str = "state_admin/me_absentee"

# Maine CDN returns empty/blocked responses to custom script UAs; send explicit browser UA.
ME_BROWSER_USER_AGENT: str = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

ME_RESULTS_INDEX_URL: str = "https://www.maine.gov/sos/elections-voting/election-results-data"
ME_VOTER_DATA_URL: str = "https://www.maine.gov/sos/elections-voting/voter-data"
ME_AB_DEFAULT_URL: str = (
    "https://www.maine.gov/sos/sites/maine.gov.sos/files/inline-files/"
    "11-3-26%20AB%20Voter%20File%20%28FINAL%29.txt"
)

# Official 16 Maine counties (23001..23031) keyed by 3-letter SOS abbreviation and full name.
ME_COUNTY_CODE_TO_FIPS: dict[str, str] = {
    "AND": "23001",
    "ARO": "23003",
    "CUM": "23005",
    "FRA": "23007",
    "HAN": "23009",
    "KEN": "23011",
    "KNO": "23013",
    "LIN": "23015",
    "OXF": "23017",
    "PEN": "23019",
    "PIS": "23021",
    "SAG": "23023",
    "SOM": "23025",
    "WAL": "23027",
    "WAS": "23029",
    "YOR": "23031",
}
ME_COUNTY_NAME_TO_FIPS: dict[str, str] = {
    "ANDROSCOGGIN": "23001",
    "AROOSTOOK": "23003",
    "CUMBERLAND": "23005",
    "FRANKLIN": "23007",
    "HANCOCK": "23009",
    "KENNEBEC": "23011",
    "KNOX": "23013",
    "LINCOLN": "23015",
    "OXFORD": "23017",
    "PENOBSCOT": "23019",
    "PISCATAQUIS": "23021",
    "SAGADAHOC": "23023",
    "SOMERSET": "23025",
    "WALDO": "23027",
    "WASHINGTON": "23029",
    "YORK": "23031",
}

_FINAL_XLSX_RE = re.compile(r"href=['\"]([^'\"]*FINAL\.xlsx?)['\"]", re.IGNORECASE)
_AB_LINK_RE = re.compile(r"href=['\"]([^'\"]*AB[^'\"]*\.txt)['\"]", re.IGNORECASE)
_ME_ABSENTEE_FOOTER_RE = re.compile(r"^\s*total\b", re.IGNORECASE)
_ME_ABSENTEE_COLON_TOTAL_RE = re.compile(r":\s*\d+")
_ME_MUNI_PAREN_RE = re.compile(r"\s*\([^)]*\)\s*")
_ME_MUNI_SUFFIX_RE = re.compile(
    r"\s+(?:CITY|TOWN|PLANTATION|PLT|TOWNSHIP|TWP|UNORG(?:ANIZED)?(?:\s+TERRITORY)?|UT)$",
    re.IGNORECASE,
)
_ME_VALID_COUNTY_FIPS: frozenset[str] = frozenset(ME_COUNTY_CODE_TO_FIPS.values())
_ME_NON_COUNTY_MUNICIPALITIES: frozenset[str] = frozenset({"UOCAVA", "UOCAVA ME", "STATEWIDE"})
_ME_PII_COLS: frozenset[str] = frozenset(
    {
        "voter record #",
        "voter_id",
        "voter id",
        "last name",
        "first name",
        "middle name",
        "voter name",
        "res address",
        "street address",
        "mail address",
        "dob",
    }
)

ME_RESULTS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("contest_name", pa.string()),
    ("county_code", pa.string()),
    ("county_fips_2022", pa.string()),
    ("municipality", pa.string()),
    ("candidate_name", pa.string()),
    ("party", pa.string()),
    ("votes", pa.int64()),
    ("blanks", pa.int64()),
    ("total_ballots_cast", pa.int64()),
)

ME_ABSENTEE_SUMMARY_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("municipality", pa.string()),
    ("county_code", pa.string()),
    ("county_fips_2022", pa.string()),
    ("party", pa.string()),
    ("ballot_type", pa.string()),
    ("req_type", pa.string()),
    ("issued_type", pa.string()),
    ("rec_type", pa.string()),
    ("ballot_status", pa.string()),
    ("challenge_flag", pa.string()),
    ("rejection_reason", pa.string()),
    ("ballot_count", pa.int64()),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "me_election_results": build_state_admin_spec(
        dataset_id="st_me_election_results",
        table_name="me_election_results",
        tier="A",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=("Year", "contest_name", "county_code", "municipality", "candidate_name"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description="Maine 16 counties (23001-23031); UOCAVA/statewide rows nullable.",
            ),
        ),
        description="Maine SOS graduated zero-WAF FINAL.xlsx town-level election results.",
    ),
    "me_absentee_summary": build_state_admin_spec(
        dataset_id="st_me_absentee_summary",
        table_name="me_absentee_summary",
        tier="C",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=(
            "Year",
            "municipality",
            "county_code",
            "party",
            "ballot_type",
            "req_type",
            "issued_type",
            "rec_type",
            "ballot_status",
            "challenge_flag",
            "rejection_reason",
        ),
        caveats=(
            "Stream-aggregated from Maine AB Voter File (pipe-delimited) dropping Voter Record # "
            "and any voter names/addresses; temporary raw PII file shredded immediately.",
        ),
        description="Maine town x ballot_status x rejection_reason absentee ballot summary.",
    ),
}


@dataclass(frozen=True)
class MeResultsBuildResult:
    """Tier A artifacts produced by `build_me_results`."""

    paths: CompanionPaths
    results_parquet: Path
    row_counts: dict[str, int]


@dataclass(frozen=True)
class MeAbsenteeBuildResult:
    """Tier C artifacts produced by `build_me_absentee_stream`."""

    paths: CompanionPaths
    absentee_parquet: Path
    absentee_receipt: Path
    absentee_odcs: Path
    raw_row_count: int
    raw_shredded: bool
    row_counts: dict[str, int]


def map_me_county_fips(code_or_name: object) -> str | None:
    """Map 3-letter Maine county code (`AND`..`YOR`) or full name to 5-digit FIPS.

    Numeric commissioner district codes (`'1'`..`'7'`) and blank tokens return ``None``.
    """
    cleaned = clean_opt_str_scalar(code_or_name)
    if not cleaned:
        return None
    up = cleaned.upper().strip()
    if up.isdigit():
        return None
    if up in ME_COUNTY_CODE_TO_FIPS:
        return ME_COUNTY_CODE_TO_FIPS[up]
    if up in ME_COUNTY_NAME_TO_FIPS:
        return ME_COUNTY_NAME_TO_FIPS[up]
    if len(up) >= 3 and up[:3] in ME_COUNTY_CODE_TO_FIPS:
        return ME_COUNTY_CODE_TO_FIPS[up[:3]]
    return None


def normalize_me_municipality_name(name: object) -> str:
    """Normalize a Maine municipality/township name for deterministic county matching."""
    cleaned = clean_opt_str_scalar(name)
    if not cleaned:
        return ""
    up = _ME_MUNI_PAREN_RE.sub(" ", cleaned.upper())
    up = re.sub(r"[^A-Z0-9\s]", " ", up)
    up = re.sub(r"\s+", " ", up).strip()
    up = re.sub(r"^SAINT\s+", "ST ", up)
    up = re.sub(r"^MOUNT\s+", "MT ", up)
    up = re.sub(r"\bPLANTATION\b", "PLT", up)
    up = re.sub(r"\bTOWNSHIP\b", "TWP", up)
    return re.sub(r"\s+", " ", up).strip()


def _build_normalized_me_town_map(
    town_to_county: Mapping[str, str],
) -> tuple[dict[str, str], dict[str, str]]:
    """Build exact-normalized and unambiguous suffix-stripped Maine town -> FIPS maps."""
    exact_map: dict[str, str] = {}
    exact_ambig: set[str] = set()
    bare_map: dict[str, str] = {}
    bare_ambig: set[str] = set()
    for raw_name, raw_fips in town_to_county.items():
        fips = clean_opt_str_scalar(raw_fips)
        if not fips or fips not in _ME_VALID_COUNTY_FIPS:
            continue
        norm = normalize_me_municipality_name(raw_name)
        if not norm or norm in _ME_NON_COUNTY_MUNICIPALITIES:
            continue
        if norm not in exact_ambig:
            prev = exact_map.get(norm)
            if prev is not None and prev != fips:
                del exact_map[norm]
                exact_ambig.add(norm)
            else:
                exact_map[norm] = fips
        bare = _ME_MUNI_SUFFIX_RE.sub("", norm).strip()
        if bare and bare != norm and bare not in bare_ambig:
            prev_b = bare_map.get(bare)
            if prev_b is not None and prev_b != fips:
                del bare_map[bare]
                bare_ambig.add(bare)
            else:
                bare_map[bare] = fips
    return exact_map, bare_map


def clean_me_absentee_summary_frame(
    df: pd.DataFrame,
    *,
    town_to_county: Mapping[str, str] | None = None,
) -> pd.DataFrame:
    """Strip Maine absentee summary footer rows and fill missing ``county_fips_2022`` by town.

    Guards two verified defects in Maine's pipe-delimited AB Voter File:
    1. Drops statewide summary footer lines (``county_code == ""`` or ``municipality`` matching
       ``^Total\\b`` case-insensitive, such as ``'Total Issued: 325586'`` and
       ``'Total Returned & Accepted: 316580'``) so downstream rollups never double-count.
    2. Maps ``municipality -> county_fips_2022`` deterministically via ``town_to_county`` when
       ``county_fips_2022`` is null, NEVER mapping numeric ``county_code`` (``'1'..'7'``
       commissioner districts) to counties.
    """
    if df.empty:
        return df.copy()

    work = df.copy()
    muni_s = (
        work["municipality"].astype("string").str.strip().fillna("")
        if "municipality" in work.columns
        else pd.Series("", index=work.index, dtype="string")
    )
    cc_s = (
        work["county_code"].astype("string").str.strip().fillna("")
        if "county_code" in work.columns
        else pd.Series("", index=work.index, dtype="string")
    )

    is_total_footer = muni_s.str.match(_ME_ABSENTEE_FOOTER_RE, na=False)
    is_blank_cc_footer = (cc_s == "") & (
        (muni_s == "") | muni_s.str.contains(_ME_ABSENTEE_COLON_TOTAL_RE, na=False)
    )
    is_blank_muni = muni_s == ""
    keep_mask = ~(is_total_footer | is_blank_cc_footer | is_blank_muni)
    work = work.loc[keep_mask].reset_index(drop=True)

    if work.empty:
        return work

    if "county_fips_2022" not in work.columns:
        work["county_fips_2022"] = pd.Series(
            [None] * len(work), index=work.index, dtype=pd.ArrowDtype(pa.string())
        )

    # Clear any invalid non-Maine county FIPS values without ever mapping numeric commissioner
    # district codes ('1'..'7') to counties.
    cur_fips = [
        v if (v := clean_opt_str_scalar(raw)) in _ME_VALID_COUNTY_FIPS else None
        for raw in work["county_fips_2022"].tolist()
    ]

    if town_to_county and "municipality" in work.columns:
        exact_map, bare_map = _build_normalized_me_town_map(town_to_county)
        filled: list[str | None] = []
        for fips_val, raw_muni in zip(cur_fips, work["municipality"].tolist(), strict=True):
            if fips_val is not None:
                filled.append(fips_val)
                continue
            norm = normalize_me_municipality_name(raw_muni)
            if not norm or norm in _ME_NON_COUNTY_MUNICIPALITIES:
                filled.append(None)
                continue
            hit = exact_map.get(norm)
            if hit is None:
                bare = _ME_MUNI_SUFFIX_RE.sub("", norm).strip()
                hit = exact_map.get(bare) or bare_map.get(bare)
            filled.append(hit)
        cur_fips = filled

    work["county_fips_2022"] = pd.Series(
        cur_fips, index=work.index, dtype=pd.ArrowDtype(pa.string())
    )
    return work


def discover_me_final_xlsx_links(html: str, *, base_url: str = ME_RESULTS_INDEX_URL) -> list[str]:
    """Discover graduated zero-WAF `FINAL.xlsx` links on Maine SOS election results page."""
    seen: set[str] = set()
    out: list[str] = []
    for rel in _FINAL_XLSX_RE.findall(html):
        full = urljoin(base_url, rel)
        if full not in seen:
            seen.add(full)
            out.append(full)
    return out


def discover_me_ab_voter_file_url(html: str, *, base_url: str = ME_VOTER_DATA_URL) -> str:
    """Find the pipe-delimited Maine AB Voter File `.txt` URL from `/voter-data`."""
    matches = _AB_LINK_RE.findall(html)
    if not matches:
        return ME_AB_DEFAULT_URL
    return urljoin(base_url, matches[0])


def _parse_int(val: object) -> int | None:
    s = clean_opt_str_scalar(val)
    if s is None or s in {"-", "--", "N/A"}:
        return None
    cleaned = s.replace(",", "").strip()
    try:
        return int(float(cleaned))
    except ValueError:
        return None


def parse_me_final_xlsx(
    xlsx_path: Path,
    *,
    contest_name: str | None = None,
    year: int = 2026,
) -> pd.DataFrame:
    """Parse single- or multi-district Maine SOS `FINAL.xlsx` workbooks via `calamine`."""
    raw = read_excel_calamine(xlsx_path, sheet_name=0, header=None)
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), ME_RESULTS_SCHEMA)

    rows = [
        tuple(clean_opt_str_scalar(v) for v in vals)
        for vals in raw.itertuples(index=False, name=None)
    ]
    eff_contest = contest_name or unquote(xlsx_path.stem).replace(" - FINAL", "").strip()
    records: list[dict[str, Any]] = []

    dist_col: int | None = None
    cty_col: int = 0
    muni_col: int = 1
    name_row: list[str | None] = []
    party_row: list[str | None] = []
    blank_col: int | None = None
    tbc_col: int | None = None
    cand_cols: list[int] = []

    def _configure_block(
        header_names: Sequence[str | None],
        parties: Sequence[str | None],
        *,
        d_col: int | None,
        c_col: int,
        m_col: int,
    ) -> None:
        nonlocal dist_col, cty_col, muni_col, name_row, party_row, blank_col, tbc_col, cand_cols
        dist_col, cty_col, muni_col = d_col, c_col, m_col
        name_row = list(header_names)
        party_row = list(parties)
        blank_col = next((i for i, n in enumerate(name_row) if (n or "").upper() == "BLANK"), None)
        tbc_col = next(
            (
                i
                for i, n in enumerate(name_row)
                if (n or "").upper() in {"TBC", "TOTAL BALLOTS CAST"}
            ),
            None,
        )
        skip = {c_col, m_col}
        if d_col is not None:
            skip.add(d_col)
        if blank_col is not None:
            skip.add(blank_col)
        if tbc_col is not None:
            skip.add(tbc_col)
        cand_cols = [i for i, n in enumerate(name_row) if i not in skip and n]

    idx = 0
    n_rows = len(rows)
    while idx < n_rows:
        vals = rows[idx]
        c0 = (vals[0] if len(vals) > 0 else None) or ""
        c1 = (vals[1] if len(vals) > 1 else None) or ""
        c2 = (vals[2] if len(vals) > 2 else None) or ""
        u0, u1, u2 = c0.upper(), c1.upper(), c2.upper()

        # Pattern B1: repeating multi-district header ['DIST', 'CTY', 'MUNICIPALITY', Cand1, ...]
        if u0 == "DIST" and u1 in {"CTY", "COUNTY"} and "MUNICIP" in u2:
            parties = rows[idx + 2] if idx + 2 < n_rows else [None] * len(vals)
            _configure_block(vals, parties, d_col=0, c_col=1, m_col=2)
            idx += 3
            continue

        # Pattern B2: repeating multi-county header ['CTY', 'MUNICIPALITY', Cand1, ...]
        if u0 in {"CTY", "COUNTY"} and "MUNICIP" in u1 and any(vals[2:]):
            parties = rows[idx + 2] if idx + 2 < n_rows else [None] * len(vals)
            _configure_block(vals, parties, d_col=None, c_col=0, m_col=1)
            idx += 3
            continue

        # Pattern A: statewide header where candidates are in row idx-3, parties in idx-1,
        # and ['COUNTY', 'Municipality'] sits on row idx.
        if u0 in {"CTY", "COUNTY"} and "MUNICIP" in u1:
            names = rows[max(0, idx - 3)] if idx >= 3 else rows[0]
            parties = rows[idx - 1] if idx >= 1 else [None] * len(names)
            _configure_block(names, parties, d_col=None, c_col=0, m_col=1)
            idx += 1
            continue

        if not cand_cols:
            idx += 1
            continue

        ccode = vals[cty_col] if cty_col < len(vals) else None
        muni = vals[muni_col] if muni_col < len(vals) else None
        dist_val = vals[dist_col] if dist_col is not None and dist_col < len(vals) else None
        if not muni and not ccode:
            idx += 1
            continue
        up_combined = f"{ccode or ''} {muni or ''}".upper()
        if "TOTAL" in up_combined or up_combined.strip() in {
            "COUNTY MUNICIPALITY",
            "CTY MUNICIPALITY",
        }:
            idx += 1
            continue

        fips = map_me_county_fips(ccode)
        blanks = (
            _parse_int(vals[blank_col]) if blank_col is not None and blank_col < len(vals) else None
        )
        tbc = _parse_int(vals[tbc_col]) if tbc_col is not None and tbc_col < len(vals) else None
        row_contest = f"{eff_contest} - District {dist_val}" if dist_val else eff_contest
        for ci in cand_cols:
            if ci >= len(vals):
                continue
            votes = _parse_int(vals[ci])
            if votes is None:
                continue
            records.append(
                {
                    "Year": int(year),
                    "State_Abbr": "ME",
                    "contest_name": row_contest,
                    "county_code": (ccode or "").upper(),
                    "county_fips_2022": fips,
                    "municipality": muni or "",
                    "candidate_name": str(name_row[ci]),
                    "party": party_row[ci] if ci < len(party_row) else None,
                    "votes": votes,
                    "blanks": blanks,
                    "total_ballots_cast": tbc,
                }
            )
        idx += 1

    return apply_arrow_schema(pd.DataFrame(records), ME_RESULTS_SCHEMA)


def stream_aggregate_me_absentee_file(
    raw_txt_path: Path,
    *,
    year: int = 2026,
    town_to_county: Mapping[str, str] | None = None,
    voter_record_callback: Callable[[dict[str, str]], None] | None = None,
) -> tuple[pd.DataFrame, int]:
    """Stream pipe-delimited ME AB Voter File, dropping all PII columns on the fly."""
    enc = detect_text_encoding(raw_txt_path)
    counts: Counter[tuple[str, ...]] = Counter()
    raw_rows = 0

    with Path(raw_txt_path).open("r", encoding=enc, errors="replace", newline="") as fh:
        reader = csv.reader(fh, delimiter="|")
        header = next(reader, None)
        if not header:
            return apply_arrow_schema(pd.DataFrame(), ME_ABSENTEE_SUMMARY_SCHEMA), 0
        h_idx = {col.strip().lower(): i for i, col in enumerate(header)}

        def _col(row: Sequence[str], *names: str) -> str:
            for nm in names:
                idx = h_idx.get(nm)
                if idx is not None and idx < len(row):
                    return row[idx].strip()
            return ""

        for row in reader:
            if not row:
                continue
            muni = _col(row, "res municipality", "municipality")
            ccode = _col(row, "cc", "county")
            # Skip statewide summary footer rows (e.g., 'Total Issued: 325586') before counting.
            if (
                not muni
                or _ME_ABSENTEE_FOOTER_RE.match(muni)
                or (ccode == "" and _ME_ABSENTEE_COLON_TOTAL_RE.search(muni))
            ):
                continue
            raw_rows += 1
            party = _col(row, "p", "party")
            btype = _col(row, "ballot type")
            req_t = _col(row, "req type")
            iss_t = _col(row, "issued type")
            rec_t = _col(row, "rec type")
            status = _col(row, "status")
            ch = _col(row, "ch")
            rej = _col(row, "rej")

            if voter_record_callback is not None:
                # Pass ONLY strictly minimal fields needed by optional private HMAC panel writer.
                voter_record_callback(
                    {
                        "voter_id": _col(row, "voter record #", "voter_id"),
                        "municipality": muni,
                        "county_code": ccode,
                        "party": party,
                        "ballot_type": btype,
                        "ballot_status": status,
                        "rejection_reason": rej,
                    }
                )

            key = (muni, ccode.upper(), party, btype, req_t, iss_t, rec_t, status, ch, rej)
            counts[key] += 1

    records = [
        {
            "Year": int(year),
            "State_Abbr": "ME",
            "municipality": k[0],
            "county_code": k[1],
            "county_fips_2022": map_me_county_fips(k[1]),
            "party": k[2],
            "ballot_type": k[3],
            "req_type": k[4],
            "issued_type": k[5],
            "rec_type": k[6],
            "ballot_status": k[7],
            "challenge_flag": k[8],
            "rejection_reason": k[9],
            "ballot_count": cnt,
        }
        for k, cnt in sorted(counts.items())
    ]
    cleaned = clean_me_absentee_summary_frame(pd.DataFrame(records), town_to_county=town_to_county)
    return apply_arrow_schema(cleaned, ME_ABSENTEE_SUMMARY_SCHEMA), raw_rows


def build_me_results(
    data_dir: Path | None = None,
    *,
    results_index_url: str = ME_RESULTS_INDEX_URL,
    max_files: int = 5,
    year: int = 2026,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> MeResultsBuildResult:
    """Tier A builder for Maine SOS graduated zero-WAF `FINAL.xlsx` election results."""
    assert_tier_a_url_safe(results_index_url)
    paths = paths_for(data_dir, tier="A", subdir=SUBDIR_TIER_A)
    assert_disk_headroom(paths.external_dir)

    idx_html = paths.raw_dir / "me_election_results_data.html"
    eff_transport = blocked_network_transport() if offline else transport
    headers = {"User-Agent": ME_BROWSER_USER_AGENT}

    with httpx.Client(
        headers=headers, follow_redirects=True, timeout=60.0, transport=eff_transport
    ) as client:
        if offline:
            if not idx_html.is_file():
                raise FileNotFoundError(
                    f"Offline mode (--skip-downloads): missing cached {idx_html}."
                )
            html = idx_html.read_text(encoding="utf-8")
        else:
            r = client.get(results_index_url)
            r.raise_for_status()
            html = r.text
            write_text_atomic(html, idx_html)

        links = discover_me_final_xlsx_links(html, base_url=results_index_url)[:max_files]
        frames: list[pd.DataFrame] = []
        shas: dict[str, str] = {}
        used_urls: list[str] = [results_index_url]
        for xurl in links:
            assert_tier_a_url_safe(xurl)
            safe_name = re.sub(r"[^A-Za-z0-9._-]+", "_", unquote(xurl.rsplit("/", 1)[-1]))
            dest = paths.raw_dir / safe_name
            _, xsha = fetch_with_content_guard(
                xurl,
                dest,
                tier="A",
                expected_kind="xlsx",
                client=client,
                offline=offline,
                label=f"ME Results {safe_name}",
            )
            shas[safe_name] = xsha
            used_urls.append(xurl)
            contest_label = (
                unquote(xurl.rsplit("/", 1)[-1]).removesuffix(".xlsx").replace(" - FINAL", "")
            )
            frames.append(parse_me_final_xlsx(dest, contest_name=contest_label, year=year))

    combined = (
        pd.concat(frames, ignore_index=True)
        if frames
        else apply_arrow_schema(pd.DataFrame(), ME_RESULTS_SCHEMA)
    )
    combined = apply_arrow_schema(combined, ME_RESULTS_SCHEMA)

    pq_path, _ = write_parquet_with_receipt(
        combined,
        paths.external_dir / "me_election_results.parquet",
        source_urls=used_urls,
        entity_grain="voter_aggregate",
        tier="A",
        raw_sha256=shas,
        extra_meta={"connector": CONNECTOR_NAME, "file_count": len(links)},
    )
    write_odcs_contract(
        build_odcs_contract_from_parquet(pq_path, DATASET_SPECS["me_election_results"]),
        pq_path.with_suffix(".odcs.json"),
    )
    counts = {"me_election_results": len(combined)}
    logger.success(f"Built Maine Tier A election results: {counts}")
    return MeResultsBuildResult(paths=paths, results_parquet=pq_path, row_counts=counts)


_ME_HTML_WAF_MARKERS: tuple[bytes, ...] = (
    b"<html",
    b"<!doctype html",
    b"cf-mitigated",
    b"incapsula",
    b"radware captcha",
    b"access denied",
    b"just a moment...",
)


def _validate_me_ab_bytes(path: Path, *, content_type: str = "") -> None:
    """Fail closed on empty or soft-200 HTML/WAF payloads before streaming Maine AB text."""
    if "html" in content_type.lower():
        raise ValueError(
            f"Rejected HTML response (Content-Type={content_type!r}) for Maine AB voter file."
        )
    if path.stat().st_size == 0:
        raise ValueError(f"Downloaded empty 0-byte Maine AB voter file at {path}.")
    with path.open("rb") as fh:
        head = fh.read(512)
    head_nobom = head[3:] if head.startswith(b"\xef\xbb\xbf") else head
    head_low = head_nobom.lstrip().lower()
    if any(marker in head_low for marker in _ME_HTML_WAF_MARKERS):
        raise ValueError(f"Rejected soft-200 HTML/WAF challenge in Maine AB voter file ({path}).")
    first_line = head_nobom.splitlines()[0] if head_nobom.splitlines() else b""
    if b"|" not in first_line:
        raise ValueError(
            f"Expected pipe-delimited Maine AB voter file header, got {first_line[:64]!r}."
        )


def build_me_absentee_stream(
    data_dir: Path | None = None,
    *,
    ab_url: str = ME_AB_DEFAULT_URL,
    local_raw_path: Path | None = None,
    shred_local_raw: bool = False,
    year: int = 2026,
    town_to_county: Mapping[str, str] | None = None,
    voter_record_callback: Callable[[dict[str, str]], None] | None = None,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> MeAbsenteeBuildResult:
    """Tier C PII-streaming aggregator for Maine AB Voter File.

    Downloaded transient files are always shredded immediately. Caller-supplied ``local_raw_path``
    files are preserved by default (``shred_local_raw=False``) and refused if outside ``raw_dir``.
    """
    paths = paths_for(data_dir, tier="C", subdir=SUBDIR_TIER_C)
    assert_disk_headroom(paths.external_dir)
    out_pq = paths.external_dir / "me_absentee_summary.parquet"

    if offline and local_raw_path is None:
        receipt = verify_parquet_receipt(out_pq)
        return MeAbsenteeBuildResult(
            paths=paths,
            absentee_parquet=out_pq,
            absentee_receipt=out_pq.with_name(f"{out_pq.name}.sha256.json"),
            absentee_odcs=out_pq.with_suffix(".odcs.json"),
            raw_row_count=int((receipt.get("extra_meta") or {}).get("raw_row_count", 0)),
            raw_shredded=True,
            row_counts={"me_absentee_summary": int(receipt["row_count"])},
        )

    tmp_path: Path | None = None
    shredded = False
    try:
        if local_raw_path is not None:
            src_path = Path(local_raw_path)
            if not src_path.is_file():
                raise FileNotFoundError(f"Missing local Maine AB voter file: {src_path}")
            _validate_me_ab_bytes(src_path)
            raw_sha = file_sha256(src_path)
            src_urls = [ab_url]
        else:
            eff_transport = blocked_network_transport() if offline else transport
            paths.raw_dir.mkdir(parents=True, exist_ok=True)
            hasher = sha256()
            with httpx.Client(
                headers={"User-Agent": ME_BROWSER_USER_AGENT},
                follow_redirects=True,
                timeout=120.0,
                transport=eff_transport,
            ) as client:
                with client.stream("GET", ab_url) as resp:
                    resp.raise_for_status()
                    resp_ctype = str(resp.headers.get("content-type", ""))
                    if "html" in resp_ctype.lower():
                        raise ValueError(
                            f"Rejected HTML response (Content-Type={resp_ctype!r}) from {ab_url}."
                        )
                    with tempfile.NamedTemporaryFile(
                        dir=paths.raw_dir,
                        prefix=".me_ab_pii_transient_",
                        suffix=".txt",
                        delete=False,
                    ) as tf:
                        tmp_path = Path(tf.name)
                        if os.name == "posix":
                            os.chmod(tmp_path, 0o600)
                        for chunk in resp.iter_bytes():
                            tf.write(chunk)
                            hasher.update(chunk)
            assert tmp_path is not None
            _validate_me_ab_bytes(tmp_path, content_type=resp_ctype)
            src_path = tmp_path
            raw_sha = hasher.hexdigest()
            src_urls = [ab_url]

        agg_df, raw_rows = stream_aggregate_me_absentee_file(
            src_path,
            year=year,
            town_to_county=town_to_county,
            voter_record_callback=voter_record_callback,
        )
    finally:
        # Shred transient downloaded raw PII file unconditionally; gate local_raw_path to raw_dir.
        if tmp_path is not None:
            shredded = safe_shred_raw_file(tmp_path, allowed_root=paths.raw_dir)
        elif local_raw_path is not None and shred_local_raw:
            shredded = safe_shred_raw_file(local_raw_path, allowed_root=paths.raw_dir)

    pq_path, rec_path = write_parquet_with_receipt(
        agg_df,
        out_pq,
        source_urls=src_urls,
        entity_grain="voter_aggregate",
        tier="C",
        raw_sha256={"me_ab_voter_file.txt": raw_sha},
        extra_meta={
            "connector": CONNECTOR_NAME,
            "raw_row_count": raw_rows,
            "pii_shredded": shredded,
            "dropped_pii_columns": sorted(_ME_PII_COLS),
        },
    )
    odcs_path = write_odcs_contract(
        build_odcs_contract_from_parquet(pq_path, DATASET_SPECS["me_absentee_summary"]),
        pq_path.with_suffix(".odcs.json"),
    )
    counts = {"me_absentee_summary": len(agg_df)}
    logger.success(
        f"Built Maine Tier C absentee summary: {counts} "
        f"(from {raw_rows} raw rows, shredded={shredded})"
    )
    return MeAbsenteeBuildResult(
        paths=paths,
        absentee_parquet=pq_path,
        absentee_receipt=rec_path,
        absentee_odcs=odcs_path,
        raw_row_count=raw_rows,
        raw_shredded=shredded,
        row_counts=counts,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Build ME results (Tier A) & absentee (Tier C).")
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument("--mode", choices=("results", "absentee", "both"), default="both")
    parser.add_argument("--skip-downloads", action="store_true")
    args = parser.parse_args(argv)
    if args.mode in ("results", "both"):
        build_me_results(args.data_dir, offline=args.skip_downloads)
    if args.mode in ("absentee", "both"):
        build_me_absentee_stream(args.data_dir, offline=args.skip_downloads)


if __name__ == "__main__":
    main()

__all__ = [
    "CONNECTOR_NAME",
    "DATASET_SPECS",
    "ME_AB_DEFAULT_URL",
    "ME_ABSENTEE_SUMMARY_SCHEMA",
    "ME_BROWSER_USER_AGENT",
    "ME_COUNTY_CODE_TO_FIPS",
    "ME_COUNTY_NAME_TO_FIPS",
    "ME_RESULTS_INDEX_URL",
    "ME_RESULTS_SCHEMA",
    "ME_VOTER_DATA_URL",
    "SUBDIR_TIER_A",
    "SUBDIR_TIER_C",
    "MeAbsenteeBuildResult",
    "MeResultsBuildResult",
    "build_me_absentee_stream",
    "build_me_results",
    "clean_me_absentee_summary_frame",
    "discover_me_ab_voter_file_url",
    "discover_me_final_xlsx_links",
    "main",
    "map_me_county_fips",
    "normalize_me_municipality_name",
    "parse_me_final_xlsx",
    "stream_aggregate_me_absentee_file",
]
