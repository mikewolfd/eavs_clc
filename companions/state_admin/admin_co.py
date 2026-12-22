"""Tier A zero-key connector for Colorado SOS NVRA/AVR/VR statistics and RLA Audit Center.

Covers 64 Colorado counties (``08001``-``08125``, including Broomfield ``08014``) plus statewide
totals (``County='Colorado'``):
1. ``NovemberStatistics{year}.xlsx``: County ``Status``, horizontally tiled ``Party & Status``
   blocks, and ``Voter Counts by Precinct`` (normalizing float-encoded 10-digit ``PRECINCT`` codes).
2. ``AVRCounts{year}.xlsx``: 11+ monthly sheets packing 3 horizontal daily blocks
   (``Voters Registered by Date``, ``Voters Pre-Registered by Date``, ``Totals by Date``) and
   stopping cleanly at the literal ``end of document`` footer.
3. ``MonthlyTransSourceCounts{year}.xlsx``: Hierarchical PivotTable outline where each county
   subtotal row is followed by 4 child transaction rows (``PREREG NEW``, ``PREREG UPDATE``,
   ``VOTER ELIGIBLE NEW``, ``VOTER ELIGIBLE UPDATE``) in column 0.
4. RLA Audit Center: ``batchCountComparison.csv`` (served with blank HTTP Content-Type) and
   ``{year}GeneralRLAContestList.xlsx`` (with optional ``github.com/nealmcb/auditcenter`` mirror
   base URL for historical cycles).

All Excel workbooks are read exclusively via ``python-calamine`` (zero ``openpyxl``/``xlrd``).
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
import re
from typing import Any

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa

from companions.common import (
    CompanionPaths,
    ConnectorTier,
    EntityGrain,
    fetch_with_content_guard,
    paths_for,
    receipt_path_for,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from companions.state_admin._helpers import (
    build_state_admin_spec,
    detect_text_encoding,
    list_excel_sheets_calamine,
    normalize_county_name,
    parse_int_or_redacted,
    read_excel_calamine,
    scrub_free_text_pii,
    strip_staff_pii_columns,
)
from eavs.io import apply_arrow_schema, clean_opt_str_scalar, file_sha256

CONNECTOR_NAME: str = "state_admin_co"
CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "state_admin/admin_co"
STATE_ABBR: str = "CO"
STATE_FIPS: str = "08"

CO_VR_INDEX_URL: str = (
    "https://www.coloradosos.gov/pubs/elections/VoterRegNumbers/VoterRegNumbers.html"
)
CO_AUDIT_CENTER_URL: str = "https://www.coloradosos.gov/pubs/elections/auditCenter.html"
CO_NEALMCB_MIRROR_BASE_URL: str = "https://raw.githubusercontent.com/nealmcb/auditcenter/main"

CO_NOV_STATS_2026_URL: str = (
    "https://www.coloradosos.gov/pubs/elections/VoterRegNumbers/2026/NovemberStatistics2026.xlsx"
)
CO_AVR_2026_URL: str = (
    "https://www.coloradosos.gov/pubs/elections/VoterRegNumbers/2026/AVRCounts2026.xlsx"
)
CO_TRANS_SOURCE_2026_URL: str = (
    "https://www.coloradosos.gov/pubs/elections/VoterRegNumbers/2026/"
    "MonthlyTransSourceCounts2026.xlsx"
)
CO_RLA_BATCH_2026_URL: str = (
    "https://www.coloradosos.gov/pubs/elections/RLA/2026/general/files/batchCountComparison.csv"
)
CO_RLA_CONTEST_2026_URL: str = (
    "https://www.coloradosos.gov/pubs/elections/RLA/2026/general/files/"
    "2026GeneralRLAContestList.xlsx"
)

# Official 64 Colorado county FIPS codes (Census national_county2020.txt, incl. 08014 Broomfield).
CO_COUNTY_NAME_TO_FIPS: dict[str, str] = {
    "ADAMS": "08001",
    "ALAMOSA": "08003",
    "ARAPAHOE": "08005",
    "ARCHULETA": "08007",
    "BACA": "08009",
    "BENT": "08011",
    "BOULDER": "08013",
    "BROOMFIELD": "08014",
    "CHAFFEE": "08015",
    "CHEYENNE": "08017",
    "CLEAR CREEK": "08019",
    "CONEJOS": "08021",
    "COSTILLA": "08023",
    "CROWLEY": "08025",
    "CUSTER": "08027",
    "DELTA": "08029",
    "DENVER": "08031",
    "DOLORES": "08033",
    "DOUGLAS": "08035",
    "EAGLE": "08037",
    "ELBERT": "08039",
    "EL PASO": "08041",
    "FREMONT": "08043",
    "GARFIELD": "08045",
    "GILPIN": "08047",
    "GRAND": "08049",
    "GUNNISON": "08051",
    "HINSDALE": "08053",
    "HUERFANO": "08055",
    "JACKSON": "08057",
    "JEFFERSON": "08059",
    "KIOWA": "08061",
    "KIT CARSON": "08063",
    "LAKE": "08065",
    "LA PLATA": "08067",
    "LARIMER": "08069",
    "LAS ANIMAS": "08071",
    "LINCOLN": "08073",
    "LOGAN": "08075",
    "MESA": "08077",
    "MINERAL": "08079",
    "MOFFAT": "08081",
    "MONTEZUMA": "08083",
    "MONTROSE": "08085",
    "MORGAN": "08087",
    "OTERO": "08089",
    "OURAY": "08091",
    "PARK": "08093",
    "PHILLIPS": "08095",
    "PITKIN": "08097",
    "PROWERS": "08099",
    "PUEBLO": "08101",
    "RIO BLANCO": "08103",
    "RIO GRANDE": "08105",
    "ROUTT": "08107",
    "SAGUACHE": "08109",
    "SAN JUAN": "08111",
    "SAN MIGUEL": "08113",
    "SEDGWICK": "08115",
    "SUMMIT": "08117",
    "TELLER": "08119",
    "WASHINGTON": "08121",
    "WELD": "08123",
    "YUMA": "08125",
}

_MONTH_NAME_TO_NUM: dict[str, int] = {
    "january": 1,
    "february": 2,
    "march": 3,
    "april": 4,
    "may": 5,
    "june": 6,
    "july": 7,
    "august": 8,
    "september": 9,
    "october": 10,
    "november": 11,
    "december": 12,
}
_CHILD_TRANSACTION_TYPES: frozenset[str] = frozenset(
    {
        "PREREG NEW",
        "PREREG UPDATE",
        "VOTER ELIGIBLE NEW",
        "VOTER ELIGIBLE UPDATE",
    }
)
_SUMMARY_ROW_TOKENS: frozenset[str] = frozenset(
    {"TOTAL", "TOTALS", "GRAND TOTAL", "STATEWIDE", "END OF DOCUMENT"}
)
_DATE_MDY_RE = re.compile(r"(\d{1,2}/\d{1,2}/\d{4})")
_YEAR_RE = re.compile(r"(20\d{2})")

CO_NOV_STATUS_SCHEMA: pa.Schema = pa.schema(
    [
        ("report_year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("active_voters", pa.int64()),
        ("inactive_voters", pa.int64()),
        ("prereg_voters", pa.int64()),
        ("total_voters", pa.int64()),
        ("is_statewide_total", pa.bool_()),
    ]
)

CO_NOV_PARTY_STATUS_SCHEMA: pa.Schema = pa.schema(
    [
        ("report_year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("status_block", pa.string()),
        ("party_code", pa.string()),
        ("voter_count", pa.int64()),
        ("is_statewide_total", pa.bool_()),
    ]
)

CO_NOV_PRECINCT_SCHEMA: pa.Schema = pa.schema(
    [
        ("report_year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("precinct_code", pa.string()),
        ("active_voters", pa.int64()),
        ("inactive_voters", pa.int64()),
        ("total_voters", pa.int64()),
    ]
)

CO_AVR_DAILY_SCHEMA: pa.Schema = pa.schema(
    [
        ("report_year", pa.int64()),
        ("report_month", pa.int64()),
        ("event_date", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("avr_metric", pa.string()),
        ("registration_count", pa.int64()),
        ("is_statewide_total", pa.bool_()),
    ]
)

CO_TRANS_SOURCE_SCHEMA: pa.Schema = pa.schema(
    [
        ("report_year", pa.int64()),
        ("report_month", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("transaction_type", pa.string()),
        ("is_county_subtotal", pa.bool_()),
        ("source_channel", pa.string()),
        ("transaction_count", pa.int64()),
    ]
)

CO_RLA_BATCH_SCHEMA: pa.Schema = pa.schema(
    [
        ("election_year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("scanner_id", pa.string()),
        ("batch_id", pa.string()),
        ("count_per_manifest", pa.int64()),
        ("count_per_cvr_file", pa.int64()),
        ("difference", pa.int64()),
    ]
)

CO_RLA_CONTEST_SCHEMA: pa.Schema = pa.schema(
    [
        ("election_year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("is_statewide", pa.bool_()),
        ("contest_name", pa.string()),
        ("vote_for", pa.int64()),
        ("lowest_winner_votes", pa.int64()),
        ("highest_loser_votes", pa.int64()),
        ("contest_margin", pa.int64()),
        ("diluted_margin", pa.float64()),
        ("risk_limit", pa.float64()),
        ("estimated_cvrs_to_audit", pa.int64()),
        ("total_cvrs", pa.int64()),
        ("remarks", pa.string()),
    ]
)

_CO_BRIDGE_REL = (
    RelationshipSpec(
        from_columns=("county_fips_2022",),
        to_dataset="dim_county_2022",
        to_columns=("county_fips_2022",),
        relationship_type="foreignKey",
        cardinality="many_to_one",
        description="Colorado 64-county FIPS join (includes Broomfield 08014; null for statewide).",
    ),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "co_vr_november_status": build_state_admin_spec(
        dataset_id="state_admin_co_vr_november_status",
        table_name="co_vr_november_status",
        tier=CONNECTOR_TIER,
        primary_key=("report_year", "county_name"),
        relationships=_CO_BRIDGE_REL,
        caveats=(
            "Includes 64 CO counties plus Grand Total row (is_statewide_total=True, "
            "county_fips_2022=null).",
        ),
        description="Colorado SOS November voter registration status counts by county.",
    ),
    "co_vr_november_party_status": build_state_admin_spec(
        dataset_id="state_admin_co_vr_november_party_status",
        table_name="co_vr_november_party_status",
        tier=CONNECTOR_TIER,
        primary_key=("report_year", "county_name", "status_block", "party_code"),
        relationships=_CO_BRIDGE_REL,
        caveats=(
            "Parsed from horizontally tiled status blocks in NovemberStatistics Party & Status.",
        ),
        description="Colorado SOS November voter registration counts by county, status, and party.",
    ),
    "co_vr_november_precinct": build_state_admin_spec(
        dataset_id="state_admin_co_vr_november_precinct",
        table_name="co_vr_november_precinct",
        tier=CONNECTOR_TIER,
        primary_key=("report_year", "county_name", "precinct_code"),
        relationships=_CO_BRIDGE_REL,
        caveats=("Float-formatted 10-digit PRECINCT codes are normalized to 10-char text.",),
        description="Colorado SOS November active and inactive voter counts by 10-digit precinct.",
    ),
    "co_avr_daily": build_state_admin_spec(
        dataset_id="state_admin_co_avr_daily",
        table_name="co_avr_daily",
        tier=CONNECTOR_TIER,
        primary_key=("report_year", "report_month", "event_date", "county_name", "avr_metric"),
        relationships=_CO_BRIDGE_REL,
        caveats=(
            "Unpivots 3 horizontal daily blocks per sheet and stops before 'end of document'.",
        ),
        description="Colorado SOS daily Automatic Voter Registration (AVR) counts by county.",
    ),
    "co_trans_source": build_state_admin_spec(
        dataset_id="state_admin_co_trans_source",
        table_name="co_trans_source",
        tier=CONNECTOR_TIER,
        primary_key=(
            "report_year",
            "report_month",
            "county_name",
            "transaction_type",
            "source_channel",
        ),
        relationships=_CO_BRIDGE_REL,
        caveats=(
            "Preserves PivotTable hierarchy: filter is_county_subtotal=False when summing child "
            "transaction rows to avoid double-counting.",
        ),
        description="Colorado SOS monthly registration transaction source counts by county.",
    ),
    "co_rla_batch_comparison": build_state_admin_spec(
        dataset_id="state_admin_co_rla_batch_comparison",
        table_name="co_rla_batch_comparison",
        tier=CONNECTOR_TIER,
        primary_key=("election_year", "county_name", "scanner_id", "batch_id"),
        relationships=_CO_BRIDGE_REL,
        caveats=("Manifest vs CVR batch count comparison from CO SOS RLA Audit Center.",),
        description="Colorado RLA Audit Center batch manifest vs CVR count comparison.",
    ),
    "co_rla_contest_list": build_state_admin_spec(
        dataset_id="state_admin_co_rla_contest_list",
        table_name="co_rla_contest_list",
        tier=CONNECTOR_TIER,
        primary_key=("election_year", "county_name", "contest_name"),
        relationships=_CO_BRIDGE_REL,
        caveats=("Statewide contests carry county_name='Colorado' and county_fips_2022=null.",),
        description=(
            "Colorado RLA Audit Center audited contest margins, risk limits, and CVR counts."
        ),
    ),
}


@dataclass(frozen=True)
class CoAdminBuildResult:
    """Artifacts and row counts returned by :func:`run_admin_co`."""

    paths: CompanionPaths
    parquets: dict[str, Path]
    receipts: dict[str, Path]
    row_counts: dict[str, int]


def resolve_co_county_fips(county_name: str | None) -> str | None:
    """Resolve a Colorado county label to 5-digit ``08xxx`` FIPS (None for statewide/totals)."""
    norm = normalize_county_name(county_name, state_abbr=STATE_ABBR)
    if not norm or norm in _SUMMARY_ROW_TOKENS or norm == "COLORADO":
        return None
    return CO_COUNTY_NAME_TO_FIPS.get(norm)


def _normalize_co_precinct_code(raw: object) -> str | None:
    """Normalize float/int/text Colorado 10-digit precinct identifier without trailing ``.0``."""
    text = clean_opt_str_scalar(raw)
    if text is None:
        return None
    if re.match(r"^\d+\.0+$", text):
        text = text.split(".", 1)[0]
    digits = re.sub(r"\D", "", text)
    if not digits:
        return None
    return digits.zfill(10) if len(digits) <= 10 else digits


def _parse_sheet_year_month(sheet_name: str, default_year: int) -> tuple[int, int]:
    """Parse ``January_2026`` / ``January 2026`` sheet names into ``(year, month)``."""
    low = sheet_name.strip().lower().replace("_", " ")
    m_yr = _YEAR_RE.search(low)
    year = int(m_yr.group(1)) if m_yr else int(default_year)
    month = 0
    for m_name, m_num in _MONTH_NAME_TO_NUM.items():
        if m_name in low:
            month = m_num
            break
    return year, month


def _parse_int_cell(raw: object) -> int | None:
    text = clean_opt_str_scalar(raw)
    if text is None:
        return None
    cleaned = text.replace(",", "").strip()
    if not cleaned:
        return None
    val = float(cleaned)
    return int(round(val)) if abs(val - round(val)) < 1e-6 else None


def _parse_float_cell(raw: object) -> float | None:
    text = clean_opt_str_scalar(raw)
    if text is None:
        return None
    cleaned = text.replace(",", "").replace("%", "").strip()
    if not cleaned:
        return None
    try:
        return float(cleaned)
    except ValueError:
        return None


def parse_co_november_statistics(
    xlsx_path: Path,
    *,
    report_year: int = 2026,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Parse ``NovemberStatistics{year}.xlsx`` into status, party-by-status, and precinct tables."""
    path = Path(xlsx_path)
    sheets = list_excel_sheets_calamine(path)
    sheets_by_low = {s.strip().lower(): s for s in sheets}

    # 1. Status sheet
    status_rows: list[dict[str, Any]] = []
    if "status" in sheets_by_low:
        raw_st = read_excel_calamine(path, sheet_name=sheets_by_low["status"], header=None)
        hdr_idx = _find_header_row(raw_st, "county")
        if hdr_idx is not None:
            headers = [str(v or "").strip().lower() for v in raw_st.iloc[hdr_idx].tolist()]
            col_map = {h: i for i, h in enumerate(headers) if h}
            for r_idx in range(hdr_idx + 1, len(raw_st)):
                row = raw_st.iloc[r_idx].tolist()
                cname = clean_opt_str_scalar(row[col_map.get("county", 0)])
                if cname is None:
                    continue
                low_c = cname.lower()
                if "end of document" in low_c:
                    break
                is_tot = low_c in {"total", "grand total", "totals", "statewide"}
                fips = None if is_tot else resolve_co_county_fips(cname)
                if not is_tot and fips is None:
                    continue
                status_rows.append(
                    {
                        "report_year": int(report_year),
                        "State_Abbr": STATE_ABBR,
                        "county_fips_2022": fips,
                        "county_name": "STATEWIDE_TOTAL" if is_tot else cname,
                        "active_voters": _parse_int_cell(row[col_map["active"]])
                        if "active" in col_map
                        else None,
                        "inactive_voters": _parse_int_cell(row[col_map["inactive"]])
                        if "inactive" in col_map
                        else None,
                        "prereg_voters": _parse_int_cell(row[col_map["prereg"]])
                        if "prereg" in col_map
                        else None,
                        "total_voters": _parse_int_cell(row[col_map["total"]])
                        if "total" in col_map
                        else None,
                        "is_statewide_total": is_tot,
                    }
                )

    # 2. Party & Status horizontally tiled blocks
    party_rows: list[dict[str, Any]] = []
    if "party & status" in sheets_by_low:
        raw_ps = read_excel_calamine(path, sheet_name=sheets_by_low["party & status"], header=None)
        hdr_idx = _find_header_row(raw_ps, "county")
        if hdr_idx is not None:
            hdr_vals = [str(v or "").strip() for v in raw_ps.iloc[hdr_idx].tolist()]
            block_starts = [i for i, v in enumerate(hdr_vals) if v.lower() == "county"]
            for b_pos, start_col in enumerate(block_starts):
                end_col = (
                    block_starts[b_pos + 1] if b_pos + 1 < len(block_starts) else len(hdr_vals)
                )
                block_label = (
                    clean_opt_str_scalar(raw_ps.iloc[hdr_idx - 1, start_col])
                    if hdr_idx > 0
                    else None
                ) or f"block_{b_pos + 1}"
                party_cols = [
                    (c_idx, hdr_vals[c_idx])
                    for c_idx in range(start_col + 1, end_col)
                    if hdr_vals[c_idx]
                ]
                for r_idx in range(hdr_idx + 1, len(raw_ps)):
                    cname = clean_opt_str_scalar(raw_ps.iloc[r_idx, start_col])
                    if cname is None:
                        continue
                    low_c = cname.lower()
                    if "end of document" in low_c:
                        break
                    is_tot = low_c in {"total", "grand total", "totals", "statewide"}
                    fips = None if is_tot else resolve_co_county_fips(cname)
                    if not is_tot and fips is None:
                        continue
                    for c_idx, p_code in party_cols:
                        cnt = _parse_int_cell(raw_ps.iloc[r_idx, c_idx])
                        if cnt is None:
                            continue
                        party_rows.append(
                            {
                                "report_year": int(report_year),
                                "State_Abbr": STATE_ABBR,
                                "county_fips_2022": fips,
                                "county_name": "STATEWIDE_TOTAL" if is_tot else cname,
                                "status_block": block_label,
                                "party_code": p_code.upper(),
                                "voter_count": cnt,
                                "is_statewide_total": is_tot,
                            }
                        )

    # 3. Voter Counts by Precinct (10-digit float-safe precinct normalization)
    precinct_rows: list[dict[str, Any]] = []
    if "voter counts by precinct" in sheets_by_low:
        raw_pr = read_excel_calamine(
            path, sheet_name=sheets_by_low["voter counts by precinct"], header=None
        )
        hdr_idx = _find_header_row(raw_pr, "county")
        if hdr_idx is not None:
            headers = [str(v or "").strip().lower() for v in raw_pr.iloc[hdr_idx].tolist()]
            col_map = {h: i for i, h in enumerate(headers) if h}
            c_col = col_map.get("county", 0)
            p_col = col_map.get("precinct", 1)
            act_col = col_map.get("active")
            inact_col = col_map.get("inactive")
            tot_col = col_map.get("grand total", col_map.get("total"))
            for r_idx in range(hdr_idx + 1, len(raw_pr)):
                row = raw_pr.iloc[r_idx].tolist()
                cname = clean_opt_str_scalar(row[c_col])
                if cname is None:
                    continue
                low_c = cname.lower()
                if "end of document" in low_c:
                    break
                fips = resolve_co_county_fips(cname)
                pcode = _normalize_co_precinct_code(row[p_col]) if p_col < len(row) else None
                if fips is None or pcode is None:
                    continue
                precinct_rows.append(
                    {
                        "report_year": int(report_year),
                        "State_Abbr": STATE_ABBR,
                        "county_fips_2022": fips,
                        "county_name": cname,
                        "precinct_code": pcode,
                        "active_voters": _parse_int_cell(row[act_col])
                        if act_col is not None
                        else None,
                        "inactive_voters": _parse_int_cell(row[inact_col])
                        if inact_col is not None
                        else None,
                        "total_voters": _parse_int_cell(row[tot_col])
                        if tot_col is not None
                        else None,
                    }
                )

    return (
        apply_arrow_schema(pd.DataFrame(status_rows), CO_NOV_STATUS_SCHEMA),
        apply_arrow_schema(pd.DataFrame(party_rows), CO_NOV_PARTY_STATUS_SCHEMA),
        apply_arrow_schema(pd.DataFrame(precinct_rows), CO_NOV_PRECINCT_SCHEMA),
    )


def _find_header_row(df: pd.DataFrame, target_first_cell: str, max_scan: int = 12) -> int | None:
    tgt = target_first_cell.strip().lower()
    for idx in range(min(len(df), max_scan)):
        val = clean_opt_str_scalar(df.iloc[idx, 0])
        if val is not None and val.lower() == tgt:
            return idx
    return None


def _parse_co_avr_date(header_val: object) -> str | None:
    if isinstance(header_val, (datetime, pd.Timestamp)):
        return header_val.strftime("%Y-%m-%d")
    text = clean_opt_str_scalar(header_val)
    if text is None:
        return None
    m = _DATE_MDY_RE.search(text)
    if m:
        dt = datetime.strptime(m.group(1), "%m/%d/%Y")
        return dt.strftime("%Y-%m-%d")
    if re.match(r"^\d{4}-\d{2}-\d{2}$", text):
        return text
    return None


def parse_co_avr_counts(
    xlsx_path: Path,
    *,
    default_year: int = 2026,
) -> pd.DataFrame:
    """Parse ``AVRCounts{year}.xlsx`` across all monthly sheets and 3 horizontal daily blocks."""
    path = Path(xlsx_path)
    sheets = list_excel_sheets_calamine(path)
    rows: list[dict[str, Any]] = []

    for sh in sheets:
        yr, mo = _parse_sheet_year_month(sh, default_year)
        raw = read_excel_calamine(path, sheet_name=sh, header=None)
        if raw.empty:
            continue
        hdr_idx = _find_header_row(raw, "county")
        if hdr_idx is None:
            continue
        hdr_row = raw.iloc[hdr_idx].tolist()
        block_starts = [
            i for i, v in enumerate(hdr_row) if (clean_opt_str_scalar(v) or "").lower() == "county"
        ]
        for b_pos, start_col in enumerate(block_starts):
            end_col = block_starts[b_pos + 1] if b_pos + 1 < len(block_starts) else len(hdr_row)
            metric_raw = (
                clean_opt_str_scalar(raw.iloc[hdr_idx - 1, start_col]) if hdr_idx > 0 else None
            ) or f"avr_block_{b_pos + 1}"
            date_cols: list[tuple[int, str]] = []
            for c_idx in range(start_col + 1, end_col):
                iso = _parse_co_avr_date(hdr_row[c_idx])
                if iso is not None:
                    date_cols.append((c_idx, iso))

            for r_idx in range(hdr_idx + 1, len(raw)):
                cname = clean_opt_str_scalar(raw.iloc[r_idx, start_col])
                if cname is None:
                    continue
                low_c = cname.lower()
                if "end of document" in low_c:
                    break
                is_tot = low_c in {"total", "grand total", "totals", "statewide"}
                fips = None if is_tot else resolve_co_county_fips(cname)
                if not is_tot and fips is None:
                    continue
                for c_idx, iso_date in date_cols:
                    cnt = _parse_int_cell(raw.iloc[r_idx, c_idx])
                    if cnt is None:
                        continue
                    rows.append(
                        {
                            "report_year": int(yr),
                            "report_month": int(mo),
                            "event_date": iso_date,
                            "State_Abbr": STATE_ABBR,
                            "county_fips_2022": fips,
                            "county_name": "STATEWIDE_TOTAL" if is_tot else cname,
                            "avr_metric": metric_raw,
                            "registration_count": cnt,
                            "is_statewide_total": is_tot,
                        }
                    )

    return apply_arrow_schema(pd.DataFrame(rows), CO_AVR_DAILY_SCHEMA)


def parse_co_trans_source_counts(
    xlsx_path: Path,
    *,
    default_year: int = 2026,
) -> pd.DataFrame:
    """Parse ``MonthlyTransSourceCounts{year}.xlsx`` hierarchical PivotTable outline."""
    path = Path(xlsx_path)
    sheets = list_excel_sheets_calamine(path)
    rows: list[dict[str, Any]] = []

    for sh in sheets:
        yr, mo = _parse_sheet_year_month(sh, default_year)
        raw = read_excel_calamine(path, sheet_name=sh, header=None)
        if raw.empty:
            continue
        hdr_idx = 0
        for idx in range(min(len(raw), 6)):
            v0 = (clean_opt_str_scalar(raw.iloc[idx, 0]) or "").lower()
            if "county" in v0 or "transaction" in v0:
                hdr_idx = idx
                break
        headers = [clean_opt_str_scalar(v) for v in raw.iloc[hdr_idx].tolist()]
        source_cols = [
            (c_idx, h)
            for c_idx, h in enumerate(headers[1:], start=1)
            if h is not None and h.lower() != "grand total"
        ]

        current_county: str | None = None
        current_fips: str | None = None
        for r_idx in range(hdr_idx + 1, len(raw)):
            label = clean_opt_str_scalar(raw.iloc[r_idx, 0])
            if label is None:
                continue
            up = label.upper()
            if "END OF DOCUMENT" in up:
                break
            if up in {"GRAND TOTAL", "TOTAL", "TOTALS"}:
                current_county = "STATEWIDE_TOTAL"
                current_fips = None
                tx_type = "STATEWIDE_TOTAL"
                is_sub = True
            elif up in _CHILD_TRANSACTION_TYPES:
                if current_county is None:
                    continue
                tx_type = up
                is_sub = False
            else:
                fips = resolve_co_county_fips(label)
                if fips is None:
                    continue
                current_county = label
                current_fips = fips
                tx_type = "COUNTY_SUBTOTAL"
                is_sub = True

            for c_idx, channel in source_cols:
                cnt = _parse_int_cell(raw.iloc[r_idx, c_idx])
                if cnt is None:
                    continue
                rows.append(
                    {
                        "report_year": int(yr),
                        "report_month": int(mo),
                        "State_Abbr": STATE_ABBR,
                        "county_fips_2022": current_fips,
                        "county_name": current_county,
                        "transaction_type": tx_type,
                        "is_county_subtotal": is_sub,
                        "source_channel": channel,
                        "transaction_count": cnt,
                    }
                )

    return apply_arrow_schema(pd.DataFrame(rows), CO_TRANS_SOURCE_SCHEMA)


def parse_co_rla_batch_comparison(
    csv_path: Path,
    *,
    election_year: int = 2026,
) -> pd.DataFrame:
    """Parse CO RLA ``batchCountComparison.csv`` into normalized county-keyed Arrow DataFrame."""
    path = Path(csv_path)
    enc = detect_text_encoding(path)
    raw = pd.read_csv(path, dtype=str, encoding=enc, low_memory=False)
    raw.columns = [str(c).strip().lower() for c in raw.columns]
    raw = strip_staff_pii_columns(raw)

    required = {
        "county_name",
        "scanner_id",
        "batch_id",
        "count_per_manifest",
        "count_per_cvr_file",
        "difference",
    }
    missing = sorted(required - set(raw.columns))
    if missing:
        raise ValueError(f"CO RLA batchCountComparison CSV missing column(s): {missing}.")
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), CO_RLA_BATCH_SCHEMA)

    cnames = [clean_opt_str_scalar(v) for v in raw["county_name"].tolist()]
    manifest_vals, _ = parse_int_or_redacted(raw["count_per_manifest"])
    cvr_vals, _ = parse_int_or_redacted(raw["count_per_cvr_file"])
    diff_vals, _ = parse_int_or_redacted(raw["difference"])

    out = pd.DataFrame(
        {
            "election_year": int(election_year),
            "State_Abbr": STATE_ABBR,
            "county_fips_2022": [resolve_co_county_fips(c) for c in cnames],
            "county_name": cnames,
            "scanner_id": [clean_opt_str_scalar(v) for v in raw["scanner_id"].tolist()],
            "batch_id": [clean_opt_str_scalar(v) for v in raw["batch_id"].tolist()],
            "count_per_manifest": manifest_vals,
            "count_per_cvr_file": cvr_vals,
            "difference": diff_vals,
        }
    )
    return apply_arrow_schema(out, CO_RLA_BATCH_SCHEMA)


def parse_co_rla_contest_list(
    xlsx_path: Path,
    *,
    election_year: int = 2026,
) -> pd.DataFrame:
    """Parse ``{year}GeneralRLAContestList.xlsx`` preserving ``County='Colorado'`` statewide."""
    path = Path(xlsx_path)
    raw = read_excel_calamine(path, sheet_name=0, header=None)
    hdr_idx = _find_header_row(raw, "county")
    if hdr_idx is None:
        return apply_arrow_schema(pd.DataFrame(), CO_RLA_CONTEST_SCHEMA)

    headers = [str(v or "").strip().lower() for v in raw.iloc[hdr_idx].tolist()]
    col_map = {h: i for i, h in enumerate(headers) if h}
    rows: list[dict[str, Any]] = []
    for r_idx in range(hdr_idx + 1, len(raw)):
        row = raw.iloc[r_idx].tolist()
        cname = clean_opt_str_scalar(row[col_map.get("county", 0)])
        contest = clean_opt_str_scalar(row[col_map["contest"]]) if "contest" in col_map else None
        if cname is None or contest is None:
            continue
        is_sw = cname.strip().lower() == "colorado"
        fips = None if is_sw else resolve_co_county_fips(cname)
        remarks_raw = (
            clean_opt_str_scalar(row[col_map["remarks"]]) if "remarks" in col_map else None
        )
        rows.append(
            {
                "election_year": int(election_year),
                "State_Abbr": STATE_ABBR,
                "county_fips_2022": fips,
                "county_name": "Colorado" if is_sw else cname,
                "is_statewide": is_sw,
                "contest_name": contest,
                "vote_for": _parse_int_cell(row[col_map["vote for"]])
                if "vote for" in col_map
                else None,
                "lowest_winner_votes": _parse_int_cell(row[col_map["lowest winner"]])
                if "lowest winner" in col_map
                else None,
                "highest_loser_votes": _parse_int_cell(row[col_map["highest loser"]])
                if "highest loser" in col_map
                else None,
                "contest_margin": _parse_int_cell(row[col_map["contest margin"]])
                if "contest margin" in col_map
                else None,
                "diluted_margin": _parse_float_cell(row[col_map["diluted margin"]])
                if "diluted margin" in col_map
                else None,
                "risk_limit": _parse_float_cell(row[col_map["risk limit"]])
                if "risk limit" in col_map
                else None,
                "estimated_cvrs_to_audit": _parse_int_cell(
                    row[col_map["estimated # of cvrs to audit"]]
                )
                if "estimated # of cvrs to audit" in col_map
                else None,
                "total_cvrs": _parse_int_cell(row[col_map["# of cvrs"]])
                if "# of cvrs" in col_map
                else None,
                "remarks": remarks_raw,
            }
        )

    out = pd.DataFrame(rows)
    if not out.empty and "remarks" in out.columns:
        out["remarks"] = scrub_free_text_pii(out["remarks"])
    return apply_arrow_schema(out, CO_RLA_CONTEST_SCHEMA)


def build_nealmcb_mirror_url(
    relative_path: str,
    *,
    mirror_base_url: str = CO_NEALMCB_MIRROR_BASE_URL,
) -> str:
    """Build raw GitHub mirror URL under ``nealmcb/auditcenter`` for historical CO RLA files."""
    clean_rel = relative_path.strip().lstrip("/")
    return f"{mirror_base_url.rstrip('/')}/{clean_rel}"


def _write_or_reuse_offline(
    *,
    table_key: str,
    df: pd.DataFrame | None,
    out_pq: Path,
    source_urls: Sequence[str],
    raw_sha256: Mapping[str, str],
    extra_meta: Mapping[str, Any],
    offline: bool,
) -> tuple[Path, Path, int]:
    if df is None:
        if offline and out_pq.is_file() and receipt_path_for(out_pq).is_file():
            rec = verify_parquet_receipt(out_pq)
            return out_pq, receipt_path_for(out_pq), int(rec["row_count"])
        raise FileNotFoundError(
            f"Offline mode (--skip-downloads): missing cached artifact for {table_key} ({out_pq})."
        )
    pq_path, rec_path = write_parquet_with_receipt(
        df,
        out_pq,
        source_urls=source_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_sha256,
        extra_meta={"connector": CONNECTOR_NAME, "table": table_key, **dict(extra_meta)},
    )
    verify_parquet_receipt(pq_path)
    return pq_path, rec_path, len(df)


def run_admin_co(
    *,
    data_dir: Path | None = None,
    report_year: int = 2026,
    nov_stats_url: str = CO_NOV_STATS_2026_URL,
    avr_url: str = CO_AVR_2026_URL,
    trans_source_url: str = CO_TRANS_SOURCE_2026_URL,
    rla_batch_url: str = CO_RLA_BATCH_2026_URL,
    rla_contest_url: str = CO_RLA_CONTEST_2026_URL,
    datasets: Sequence[str] | None = None,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
    timeout: float = 60.0,
) -> CoAdminBuildResult:
    """Fetch (or read cached) Colorado SOS NVRA/AVR/RLA datasets and emit Parquet + receipts."""
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    selected = set(
        datasets
        if datasets is not None
        else ("nov_stats", "avr", "trans_source", "rla_batch", "rla_contest")
    )

    parquets: dict[str, Path] = {}
    receipts: dict[str, Path] = {}
    row_counts: dict[str, int] = {}

    if "nov_stats" in selected:
        raw_dest = paths.raw_dir / f"NovemberStatistics{report_year}.xlsx"
        nov_path, nov_sha = fetch_with_content_guard(
            nov_stats_url,
            raw_dest,
            tier=CONNECTOR_TIER,
            expected_kind="xlsx",
            transport=transport,
            timeout=timeout,
            offline=offline,
            label=f"CO NovemberStatistics {report_year}",
        )
        st_df, party_df, pct_df = parse_co_november_statistics(nov_path, report_year=report_year)
        for key, df_part in (
            ("co_vr_november_status", st_df),
            ("co_vr_november_party_status", party_df),
            ("co_vr_november_precinct", pct_df),
        ):
            pq_p, rec_p, cnt = _write_or_reuse_offline(
                table_key=key,
                df=df_part,
                out_pq=paths.external_dir / f"{key}.parquet",
                source_urls=[nov_stats_url],
                raw_sha256={nov_path.name: nov_sha},
                extra_meta={"report_year": report_year},
                offline=offline,
            )
            parquets[key], receipts[key], row_counts[key] = pq_p, rec_p, cnt

    if "avr" in selected:
        raw_dest = paths.raw_dir / f"AVRCounts{report_year}.xlsx"
        avr_path, avr_sha = fetch_with_content_guard(
            avr_url,
            raw_dest,
            tier=CONNECTOR_TIER,
            expected_kind="xlsx",
            transport=transport,
            timeout=timeout,
            offline=offline,
            label=f"CO AVRCounts {report_year}",
        )
        avr_df = parse_co_avr_counts(avr_path, default_year=report_year)
        pq_p, rec_p, cnt = _write_or_reuse_offline(
            table_key="co_avr_daily",
            df=avr_df,
            out_pq=paths.external_dir / "co_avr_daily.parquet",
            source_urls=[avr_url],
            raw_sha256={avr_path.name: avr_sha},
            extra_meta={"report_year": report_year},
            offline=offline,
        )
        parquets["co_avr_daily"], receipts["co_avr_daily"], row_counts["co_avr_daily"] = (
            pq_p,
            rec_p,
            cnt,
        )

    if "trans_source" in selected:
        raw_dest = paths.raw_dir / f"MonthlyTransSourceCounts{report_year}.xlsx"
        ts_path, ts_sha = fetch_with_content_guard(
            trans_source_url,
            raw_dest,
            tier=CONNECTOR_TIER,
            expected_kind="xlsx",
            transport=transport,
            timeout=timeout,
            offline=offline,
            label=f"CO MonthlyTransSourceCounts {report_year}",
        )
        ts_df = parse_co_trans_source_counts(ts_path, default_year=report_year)
        pq_p, rec_p, cnt = _write_or_reuse_offline(
            table_key="co_trans_source",
            df=ts_df,
            out_pq=paths.external_dir / "co_trans_source.parquet",
            source_urls=[trans_source_url],
            raw_sha256={ts_path.name: ts_sha},
            extra_meta={"report_year": report_year},
            offline=offline,
        )
        parquets["co_trans_source"], receipts["co_trans_source"], row_counts["co_trans_source"] = (
            pq_p,
            rec_p,
            cnt,
        )

    if "rla_batch" in selected:
        raw_dest = paths.raw_dir / f"batchCountComparison_{report_year}.csv"
        batch_path, batch_sha = fetch_with_content_guard(
            rla_batch_url,
            raw_dest,
            tier=CONNECTOR_TIER,
            expected_kind="csv",
            transport=transport,
            timeout=timeout,
            offline=offline,
            label=f"CO RLA batchCountComparison {report_year}",
        )
        batch_df = parse_co_rla_batch_comparison(batch_path, election_year=report_year)
        pq_p, rec_p, cnt = _write_or_reuse_offline(
            table_key="co_rla_batch_comparison",
            df=batch_df,
            out_pq=paths.external_dir / "co_rla_batch_comparison.parquet",
            source_urls=[rla_batch_url],
            raw_sha256={batch_path.name: batch_sha},
            extra_meta={"election_year": report_year},
            offline=offline,
        )
        key = "co_rla_batch_comparison"
        parquets[key], receipts[key], row_counts[key] = pq_p, rec_p, cnt

    if "rla_contest" in selected:
        raw_dest = paths.raw_dir / f"{report_year}GeneralRLAContestList.xlsx"
        c_path, c_sha = fetch_with_content_guard(
            rla_contest_url,
            raw_dest,
            tier=CONNECTOR_TIER,
            expected_kind="xlsx",
            transport=transport,
            timeout=timeout,
            offline=offline,
            label=f"CO RLA ContestList {report_year}",
        )
        c_df = parse_co_rla_contest_list(c_path, election_year=report_year)
        pq_p, rec_p, cnt = _write_or_reuse_offline(
            table_key="co_rla_contest_list",
            df=c_df,
            out_pq=paths.external_dir / "co_rla_contest_list.parquet",
            source_urls=[rla_contest_url],
            raw_sha256={c_path.name: c_sha},
            extra_meta={"election_year": report_year},
            offline=offline,
        )
        key = "co_rla_contest_list"
        parquets[key], receipts[key], row_counts[key] = pq_p, rec_p, cnt

    logger.success(f"Colorado admin build complete: {row_counts}")
    return CoAdminBuildResult(
        paths=paths,
        parquets=parquets,
        receipts=receipts,
        row_counts=row_counts,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Build Colorado SOS VR/AVR/RLA Parquet tables.")
    parser.add_argument("--data-dir", type=Path, default=None, help="Root data directory.")
    parser.add_argument("--year", type=int, default=2026, help="Report/election year.")
    parser.add_argument(
        "--datasets",
        nargs="+",
        default=None,
        choices=("nov_stats", "avr", "trans_source", "rla_batch", "rla_contest"),
        help="Subset of CO datasets to build.",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Offline mode: fail closed unless cached raw files exist.",
    )
    args = parser.parse_args(argv)
    run_admin_co(
        data_dir=args.data_dir,
        report_year=args.year,
        datasets=args.datasets,
        offline=args.skip_downloads,
    )


__all__ = [
    "CO_AVR_2026_URL",
    "CO_AVR_DAILY_SCHEMA",
    "CO_COUNTY_NAME_TO_FIPS",
    "CO_NEALMCB_MIRROR_BASE_URL",
    "CO_NOV_PARTY_STATUS_SCHEMA",
    "CO_NOV_PRECINCT_SCHEMA",
    "CO_NOV_STATS_2026_URL",
    "CO_NOV_STATUS_SCHEMA",
    "CO_RLA_BATCH_2026_URL",
    "CO_RLA_BATCH_SCHEMA",
    "CO_RLA_CONTEST_2026_URL",
    "CO_RLA_CONTEST_SCHEMA",
    "CO_TRANS_SOURCE_2026_URL",
    "CO_TRANS_SOURCE_SCHEMA",
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "CoAdminBuildResult",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "build_nealmcb_mirror_url",
    "file_sha256",
    "parse_co_avr_counts",
    "parse_co_november_statistics",
    "parse_co_rla_batch_comparison",
    "parse_co_rla_contest_list",
    "parse_co_trans_source_counts",
    "resolve_co_county_fips",
    "run_admin_co",
]

if __name__ == "__main__":
    main()
