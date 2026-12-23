"""Tier A / Tier C connector for Utah Master Aggregated stats & PII-streamed 83 NVRA CSVs.

Maintains strict Tier isolation and zero-retention PII shredding:
- **Tier A (`companions/state_admin/mail_ut/`)**:
  - `Master-Aggregated-Numbers-2023-2026.xlsx` (`python-calamine`, plus optional CSV support):
    harmonizes all 8 election sheets (`P26`, `G25`, `P25`, `G24`, `P24`, `PP24`, `G23`, `P23`,
    skipping `Disclaimer` and `Statewide` totals) covering turnout, mail/drop-box, early &
    Election Day in-person, electronic disability & UOCAVA ballots, signature mismatch, unsigned,
    challenged/uncured, postmark/received-by deadline rejections, provisionals, and SDR!
- **Tier C (`companions_local/state_admin/mail_ut/`)**:
  - **PII-streamed 83 monthly NVRA CSVs** (`https://vote.utah.gov/national-voter-registration-act-nvra-data/`):
    `voters_removed_public_*.csv`, `confirmations_sent_public_*.csv`, and
    `confirmations_received_public_*.csv` contain individual voter names and residential addresses.
    This connector streams each CSV through a bounded temporary file (or HTTP stream), hashes
    raw bytes for the `.sha256.json` provenance receipt, aggregates strictly into
    `(Year, report_month, county_fips_2022, record_category, removal_reason)` counts (dropping
    voter names, addresses, IDs, and DOBs completely!), writes `ut_nvra_monthly_county.parquet`
    + `.sha256.json`, verifies with `verify_parquet_receipt`, and **IMMEDIATELY SHREDS** every
    raw PII file inside a `finally:` block!
  - In `offline=True` mode, verifies and reuses the existing receipt-backed Tier C Parquet
    cleanly even after raw PII files have been shredded.

Normalizes all 29 Utah counties (`49001`..`49057`) fail-closed and enforces strict
`voter_aggregate` PII cleanliness and ODCS v3.2.0 Arrow parity.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable, Mapping, Sequence
import csv
from dataclasses import dataclass
from hashlib import sha256
import os
from pathlib import Path
import re
import tempfile
from typing import Any
from urllib import parse

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa

from companions.common import (
    CompanionPaths,
    ConnectorTier,
    EntityGrain,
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
    list_excel_sheets_calamine,
    normalize_county_name,
    parse_int_or_redacted,
    read_excel_calamine,
    safe_shred_raw_file,
)
from eavs.download import DEFAULT_USER_AGENT, blocked_network_transport
from eavs.io import (
    apply_arrow_schema,
    clean_opt_str_scalar,
    file_sha256,
)

CONNECTOR_NAME: str = "state_admin_mail_ut"
TIER_A: ConnectorTier = "A"
TIER_C: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
SUBDIR: str = "state_admin/mail_ut"

UT_MASTER_AGG_URL: str = (
    "https://vote.utah.gov/wp-content/uploads/2025/12/Master-Aggregated-Numbers-2023-2026.xlsx"
)
UT_NVRA_INDEX_URL: str = "https://vote.utah.gov/national-voter-registration-act-nvra-data/"

DEFAULT_TIMEOUT_SECONDS: float = 60.0

# Complete official Census 5-digit county FIPS map for all 29 Utah counties (49001..49057).
UT_COUNTY_NAME_TO_FIPS: dict[str, str] = {
    "BEAVER": "49001",
    "BOX ELDER": "49003",
    "CACHE": "49005",
    "CARBON": "49007",
    "DAGGETT": "49009",
    "DAVIS": "49011",
    "DUCHESNE": "49013",
    "EMERY": "49015",
    "GARFIELD": "49017",
    "GRAND": "49019",
    "IRON": "49021",
    "JUAB": "49023",
    "KANE": "49025",
    "MILLARD": "49027",
    "MORGAN": "49029",
    "PIUTE": "49031",
    "RICH": "49033",
    "SALT LAKE": "49035",
    "SAN JUAN": "49037",
    "SANPETE": "49039",
    "SEVIER": "49041",
    "SUMMIT": "49043",
    "TOOELE": "49045",
    "UINTAH": "49047",
    "UTAH": "49049",
    "WASATCH": "49051",
    "WASHINGTON": "49053",
    "WAYNE": "49055",
    "WEBER": "49057",
}

_MONTH_ABBR_TO_NUM: dict[str, int] = {
    "JAN": 1,
    "JANUARY": 1,
    "FEB": 2,
    "FEBRUARY": 2,
    "MAR": 3,
    "MARCH": 3,
    "APR": 4,
    "APRIL": 4,
    "MAY": 5,
    "JUN": 6,
    "JUNE": 6,
    "JUL": 7,
    "JULY": 7,
    "AUG": 8,
    "AUGUST": 8,
    "SEP": 9,
    "SEPT": 9,
    "SEPTEMBER": 9,
    "OCT": 10,
    "OCTOBER": 10,
    "NOV": 11,
    "NOVEMBER": 11,
    "DEC": 12,
    "DECEMBER": 12,
}

_UT_SHEET_CODE_RE = re.compile(r"^(PP|P|G)(\d{2})$", re.IGNORECASE)
_UT_NVRA_DATE_TOKEN_RE = re.compile(
    r"(Jan|Feb|Mar|Apr|May|June?|July?|Aug|Sept?|Oct|Nov|Dec)[a-z]*[_-]?(\d{2,4})",
    re.IGNORECASE,
)

_UT_BRIDGE_REL = RelationshipSpec(
    from_columns=("county_fips_2022",),
    to_dataset="dim_county_2022",
    to_columns=("county_fips_2022",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="Utah 29-county foreign key to dim_county_2022 (49001-49057).",
)

UT_MASTER_AGG_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("election_code", pa.string()),
    ("election_type", pa.string()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_name", pa.string()),
    ("voter_turnout_rate", pa.float64()),
    ("active_voters", pa.int64()),
    ("counted_mail_dropbox", pa.int64()),
    ("counted_in_person_early", pa.int64()),
    ("counted_in_person_ed", pa.int64()),
    ("counted_electronic_disability", pa.int64()),
    ("counted_electronic_uocava", pa.int64()),
    ("counted_provisional", pa.int64()),
    ("counted_emergency", pa.int64()),
    ("total_ballots_counted", pa.int64()),
    ("sig_not_match", pa.int64()),
    ("unsigned_ballots", pa.int64()),
    ("other_curable_challenges", pa.int64()),
    ("total_challenged_ballots", pa.int64()),
    ("total_not_cured", pa.int64()),
    ("not_cured_rate", pa.float64()),
    ("disability_affidavit_count", pa.int64()),
    ("rejected_late_deadline", pa.int64()),
    ("rejected_other_non_curable", pa.int64()),
    ("total_rejected_non_curable", pa.int64()),
    ("undeliverable_rate", pa.float64()),
    ("provisional_issued", pa.int64()),
    ("provisional_counted_detail", pa.int64()),
    ("provisional_not_counted", pa.int64()),
    ("provisional_rej_already_voted", pa.int64()),
    ("provisional_rej_insufficient_id", pa.int64()),
    ("provisional_rej_unsigned", pa.int64()),
    ("provisional_rej_residency", pa.int64()),
    ("provisional_rej_incomplete_form", pa.int64()),
    ("provisional_rej_other", pa.int64()),
    ("provisional_counted_rate", pa.float64()),
    ("provisional_same_day_reg", pa.int64()),
)

UT_NVRA_MONTHLY_COUNTY_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("report_month", pa.int64()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_name", pa.string()),
    ("record_category", pa.string()),
    ("removal_reason", pa.string()),
    ("record_count", pa.int64()),
    ("source_filename", pa.string()),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "ut_master_aggregated": build_state_admin_spec(
        dataset_id="st_ut_master_agg_and_party_xlsx",
        table_name="ut_master_aggregated",
        tier=TIER_A,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "election_code", "county_fips_2022"),
        relationships=(_UT_BRIDGE_REL,),
        concept_tags={"total_not_cured": "mail-rejection-count"},
        caveats=(
            "Harmonizes all 2023-2026 Utah Standardized Canvass sheets (P23..P26) via calamine "
            "across all 29 counties (49001-49057), skipping Disclaimer and Statewide rows.",
        ),
        description="Utah Master Aggregated 2023-2026 mail curing, disability, provisional & SDR.",
    ),
    "ut_nvra_monthly_county": build_state_admin_spec(
        dataset_id="st_ut_83_nvra_csvs_pii_stream",
        table_name="ut_nvra_monthly_county",
        tier=TIER_C,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=(
            "Year",
            "report_month",
            "county_fips_2022",
            "record_category",
            "removal_reason",
            "source_filename",
        ),
        relationships=(_UT_BRIDGE_REL,),
        concept_tags={"record_count": "nvra-removal-nonvoting-a12e"},
        caveats=(
            "Tier C PII-streamed aggregation over UT monthly NVRA CSVs (voters_removed, "
            "confirmations_sent, confirmations_received). All voter names/addresses/DOBs/IDs are "
            "strictly dropped in-flight and raw PII CSVs are immediately shredded after hashing.",
        ),
        description=(
            "Utah monthly NVRA removals and confirmations by county (29 counties, PII-free)."
        ),
    ),
}


@dataclass(frozen=True)
class UtMailBuildResult:
    """Outputs and provenance receipts produced by `build_ut_mail`."""

    paths_tier_a: CompanionPaths
    paths_tier_c: CompanionPaths
    artifacts: dict[str, Path]
    receipts: dict[str, Path]
    odcs_contracts: dict[str, Path]
    row_counts: dict[str, int]
    shredded_raw_files: tuple[str, ...]


def map_ut_county_to_fips(name: object) -> str:
    """Map a Utah county name to its 5-digit Census FIPS (`49001`..`49057`), fail closed."""
    cleaned = clean_opt_str_scalar(name)
    if cleaned is None:
        raise ValueError(f"Blank/null UT county name: {name!r}")
    norm = normalize_county_name(cleaned, state_abbr="UT")
    norm = norm.replace("BOXELDER", "BOX ELDER").replace("SALTLAKE", "SALT LAKE")
    norm = norm.replace("SANJUAN", "SAN JUAN")
    fips = UT_COUNTY_NAME_TO_FIPS.get(norm)
    if fips is None:
        raise ValueError(f"Unmatched Utah county name: {name!r} (normalized={norm!r}).")
    return fips


def _parse_ut_sheet_meta(sheet_name: str) -> tuple[int, str, str] | None:
    code = sheet_name.strip().upper()
    m = _UT_SHEET_CODE_RE.match(code)
    if not m:
        return None
    prefix, yr2 = m.group(1), int(m.group(2))
    yr = 2000 + yr2
    etype = {"G": "general", "P": "primary", "PP": "presidential_primary"}[prefix]
    return yr, code, etype


def _to_unit_rate(val: object, *, is_percent_points: bool = False) -> float | None:
    """Normalize a proportion or percentage value to `[0.0, 1.0]`.

    Unconditionally divides by `100.0` when `is_percent_points=True` or the input string
    includes `"%"` (avoiding 100x inflation on `"0.26%"` or `"1.0%"`), and also scales bare
    numeric values `> 1.0`.
    """
    if val is None or pd.isna(val):
        return None
    raw_txt = str(val).strip()
    if not raw_txt:
        return None
    has_pct_sign = "%" in raw_txt
    txt = raw_txt.replace("%", "").replace(",", "").strip()
    if not txt or txt.upper() in {"N/A", "NA", "-", "--", "#DIV/0!", "#VALUE!", "#REF!"}:
        return None
    try:
        fval = float(txt)
    except ValueError:
        return None
    if is_percent_points or has_pct_sign or fval > 1.0:
        return fval / 100.0
    return fval


def _parse_ut_int(val: object) -> int | None:
    txt = clean_opt_str_scalar(val)
    if txt is None:
        return None
    if txt.upper() in {"#DIV/0!", "#VALUE!", "#REF!", "N/A", "NA", "-", "--", "TBD", "PENDING"}:
        return None
    try:
        ser, _ = parse_int_or_redacted(pd.Series([txt]))
        return None if pd.isna(ser.iloc[0]) else int(ser.iloc[0])
    except ValueError:
        return None


def _parse_ut_master_frame(
    df_raw: pd.DataFrame,
    *,
    year: int,
    election_code: str,
    election_type: str,
) -> list[dict[str, Any]]:
    col_map = {re.sub(r"\s+", " ", str(c)).strip().lower(): str(c) for c in df_raw.columns}
    co_col = col_map.get("county")
    if co_col is None:
        return []

    def _find_col(*needles: str, exclude: Sequence[str] = ()) -> str | None:
        for k, orig in col_map.items():
            if any(ex in k for ex in exclude):
                continue
            if all(n in k for n in needles):
                return orig
        return None

    c_turnout = _find_col("voter turnout")
    c_active = _find_col("active voters")
    c_mail = _find_col("mail", "drop box") or _find_col("counted (mail")
    c_early = _find_col("in-person early")
    c_ed = _find_col("in-person", exclude=("early",))
    c_disab_el = _find_col("disability ballots returned electronically")
    c_uocava = _find_col("uocava")
    c_prov_cnt = _find_col("counted (provisional)")
    c_emerg = _find_col("emergency ballots")
    c_tot_cnt = _find_col("total ballots counted")
    c_sig = _find_col("signature does not match")
    c_unsig_mail = _find_col("total unsigned")
    c_oth_cur = _find_col("other curable")
    c_chal = _find_col("total challenged")
    c_not_cur = _find_col("total not cured")
    c_pct_not_cur = _find_col("percentage not cured")
    c_disab_aff = _find_col("disability affidavit")
    c_late = _find_col("returned after")
    c_oth_nc = _find_col("other non-curable")
    c_tot_nc = _find_col("rejected that were not curable")
    c_pct_undel = _find_col("percentage undeliverable")
    c_p_iss = _find_col("provisional ballots issued")
    c_p_cnt = _find_col("provisional ballots counted")
    c_p_nc = _find_col("provisionals not counted")
    c_p_alr = _find_col("already voted")
    c_p_id = _find_col("insufficient id")
    c_p_unsig = _find_col("unsigned", exclude=("total unsigned",))
    c_p_res = _find_col("residency")
    c_p_inc = _find_col("incomplete form")
    c_p_oth = next((orig for k, orig in col_map.items() if k == "other"), None)
    c_p_pct = _find_col("percentage of provisionals counted")
    c_p_sdr = _find_col("same-day registration")

    records: list[dict[str, Any]] = []
    for _, row in df_raw.iterrows():
        raw_co = clean_opt_str_scalar(row[co_col])
        if raw_co is None:
            continue
        # "Grand" alone is Grand County, not a total.
        if raw_co.lower().startswith(("statewide", "total", "grand total", "note", "utah total")):
            continue
        fips = map_ut_county_to_fips(raw_co)
        cname = normalize_county_name(raw_co, state_abbr="UT")
        records.append(
            {
                "Year": year,
                "election_code": election_code,
                "election_type": election_type,
                "State_Abbr": "UT",
                "county_fips_2022": fips,
                "county_name": cname,
                "voter_turnout_rate": _to_unit_rate(row[c_turnout]) if c_turnout else None,
                "active_voters": _parse_ut_int(row[c_active]) if c_active else None,
                "counted_mail_dropbox": _parse_ut_int(row[c_mail]) if c_mail else None,
                "counted_in_person_early": _parse_ut_int(row[c_early]) if c_early else None,
                "counted_in_person_ed": _parse_ut_int(row[c_ed]) if c_ed else None,
                "counted_electronic_disability": (
                    _parse_ut_int(row[c_disab_el]) if c_disab_el else None
                ),
                "counted_electronic_uocava": _parse_ut_int(row[c_uocava]) if c_uocava else None,
                "counted_provisional": _parse_ut_int(row[c_prov_cnt]) if c_prov_cnt else None,
                "counted_emergency": _parse_ut_int(row[c_emerg]) if c_emerg else None,
                "total_ballots_counted": _parse_ut_int(row[c_tot_cnt]) if c_tot_cnt else None,
                "sig_not_match": _parse_ut_int(row[c_sig]) if c_sig else None,
                "unsigned_ballots": _parse_ut_int(row[c_unsig_mail]) if c_unsig_mail else None,
                "other_curable_challenges": _parse_ut_int(row[c_oth_cur]) if c_oth_cur else None,
                "total_challenged_ballots": _parse_ut_int(row[c_chal]) if c_chal else None,
                "total_not_cured": _parse_ut_int(row[c_not_cur]) if c_not_cur else None,
                "not_cured_rate": _to_unit_rate(row[c_pct_not_cur]) if c_pct_not_cur else None,
                "disability_affidavit_count": (
                    _parse_ut_int(row[c_disab_aff]) if c_disab_aff else None
                ),
                "rejected_late_deadline": _parse_ut_int(row[c_late]) if c_late else None,
                "rejected_other_non_curable": _parse_ut_int(row[c_oth_nc]) if c_oth_nc else None,
                "total_rejected_non_curable": _parse_ut_int(row[c_tot_nc]) if c_tot_nc else None,
                "undeliverable_rate": _to_unit_rate(row[c_pct_undel]) if c_pct_undel else None,
                "provisional_issued": _parse_ut_int(row[c_p_iss]) if c_p_iss else None,
                "provisional_counted_detail": _parse_ut_int(row[c_p_cnt]) if c_p_cnt else None,
                "provisional_not_counted": _parse_ut_int(row[c_p_nc]) if c_p_nc else None,
                "provisional_rej_already_voted": _parse_ut_int(row[c_p_alr]) if c_p_alr else None,
                "provisional_rej_insufficient_id": _parse_ut_int(row[c_p_id]) if c_p_id else None,
                "provisional_rej_unsigned": _parse_ut_int(row[c_p_unsig]) if c_p_unsig else None,
                "provisional_rej_residency": _parse_ut_int(row[c_p_res]) if c_p_res else None,
                "provisional_rej_incomplete_form": _parse_ut_int(row[c_p_inc]) if c_p_inc else None,
                "provisional_rej_other": _parse_ut_int(row[c_p_oth]) if c_p_oth else None,
                "provisional_counted_rate": _to_unit_rate(row[c_p_pct]) if c_p_pct else None,
                "provisional_same_day_reg": _parse_ut_int(row[c_p_sdr]) if c_p_sdr else None,
            }
        )
    return records


def parse_ut_master_aggregated(path: Path) -> pd.DataFrame:
    """Parse UT `Master-Aggregated-Numbers-2023-2026.xlsx` (or CSV) via `calamine`."""
    target = Path(path)
    records: list[dict[str, Any]] = []
    if target.suffix.lower() == ".csv":
        enc = detect_text_encoding(target)
        df_csv = pd.read_csv(target, encoding=enc)
        m = re.search(r"(PP|P|G)(\d{2})", target.stem, re.IGNORECASE)
        meta = _parse_ut_sheet_meta(m.group(0)) if m else (2026, "G26", "general")
        assert meta is not None
        records.extend(
            _parse_ut_master_frame(
                df_csv, year=meta[0], election_code=meta[1], election_type=meta[2]
            )
        )
    else:
        for sh in list_excel_sheets_calamine(target):
            meta = _parse_ut_sheet_meta(sh)
            if meta is None:
                continue
            df_sh = read_excel_calamine(target, sheet_name=sh)
            records.extend(
                _parse_ut_master_frame(
                    df_sh, year=meta[0], election_code=meta[1], election_type=meta[2]
                )
            )

    df = pd.DataFrame(records)
    if df.empty:
        return apply_arrow_schema(df, UT_MASTER_AGG_SCHEMA)
    df = df.drop_duplicates(subset=["Year", "election_code", "county_fips_2022"], keep="last")
    df = df.sort_values(["Year", "election_code", "county_fips_2022"], kind="mergesort")
    return apply_arrow_schema(df.reset_index(drop=True), UT_MASTER_AGG_SCHEMA)


def discover_ut_nvra_csv_urls(html_text: str, *, base_url: str = UT_NVRA_INDEX_URL) -> list[str]:
    """Extract sorted unique NVRA monthly CSV URLs from Utah's NVRA data page."""
    raw = re.findall(r'href=["\']([^"\']+\.csv)["\']', html_text, re.IGNORECASE)
    return sorted({parse.urljoin(base_url, u.strip()) for u in raw})


def _classify_ut_nvra_filename(filename: str) -> tuple[str, int, int]:
    low = filename.lower()
    if "removed" in low:
        category = "voters_removed"
    elif "confirmations_sent" in low or "sent" in low:
        category = "confirmations_sent"
    elif "confirmations_received" in low or "received" in low:
        category = "confirmations_received"
    else:
        category = "nvra_other"

    m = _UT_NVRA_DATE_TOKEN_RE.search(filename)
    if m:
        mon = _MONTH_ABBR_TO_NUM[m.group(1).upper()]
        yr_num = int(m.group(2))
        yr = yr_num + 2000 if yr_num < 100 else yr_num
        return category, yr, mon

    m_ym = re.search(r"(20\d{2})[_-](\d{2})", filename)
    if m_ym:
        return category, int(m_ym.group(1)), int(m_ym.group(2))
    return category, 2026, 1


def shred_file_securely(path: Path, *, allowed_root: Path) -> bool:
    """Zero-overwrite and unlink a transient raw PII file strictly inside ``allowed_root``."""
    return safe_shred_raw_file(path, allowed_root=allowed_root, overwrite=True)


def stream_aggregate_ut_nvra_csv(
    csv_path: Path,
    *,
    source_filename: str | None = None,
    shred_after_read: bool = False,
    allowed_root: Path | None = None,
    row_hook: Callable[[Mapping[str, str], dict[str, Any]], None] | None = None,
) -> tuple[pd.DataFrame, str]:
    """Stream-aggregate one UT NVRA PII CSV to county x month x removal_reason.

    Strictly drops individual voter names, street addresses, cities, ZIPs, IDs, and DOBs in-flight.
    Caller-supplied local CSVs are preserved by default (``shred_after_read=False``); setting
    ``shred_after_read=True`` requires ``allowed_root`` and refuses paths outside it.
    """
    if shred_after_read and allowed_root is None:
        raise ValueError("allowed_root is required when shred_after_read=True.")
    target = Path(csv_path)
    fname = source_filename or target.name
    category, file_yr, file_mon = _classify_ut_nvra_filename(fname)

    counts: dict[tuple[int, int, str, str, str, str], int] = {}
    digest = ""
    try:
        digest = file_sha256(target)
        enc = detect_text_encoding(target)
        with target.open("r", encoding=enc, newline="", errors="replace") as fh:
            reader = csv.DictReader(fh)
            if reader.fieldnames is None:
                return apply_arrow_schema(pd.DataFrame(), UT_NVRA_MONTHLY_COUNTY_SCHEMA), digest

            col_lut = {str(c).strip().lower(): str(c) for c in reader.fieldnames}
            co_col = col_lut.get("county")
            reason_col = (
                col_lut.get("removal_reason")
                or col_lut.get("removal reason")
                or col_lut.get("reason")
            )
            priv_col = col_lut.get("privacy status") or col_lut.get("privacy_status")
            date_col = (
                col_lut.get("removed_date")
                or col_lut.get("sent_date")
                or col_lut.get("received_date")
                or col_lut.get("date")
            )
            if co_col is None:
                raise ValueError(
                    f"UT NVRA CSV {fname} missing 'County' column: {list(reader.fieldnames)}"
                )

            for raw_row in reader:
                raw_co = clean_opt_str_scalar(raw_row.get(co_col))
                if raw_co is None:
                    continue
                if raw_co.lower().startswith(("total", "statewide")):
                    continue
                norm_co = normalize_county_name(raw_co, state_abbr="UT")
                if norm_co in {"STATE ELECTIONS", "STATE", "STATE OF UTAH", "LT GOVERNOR"}:
                    fips = "49000"
                    cname = "STATE ELECTIONS"
                else:
                    fips = map_ut_county_to_fips(raw_co)
                    cname = norm_co

                yr, mon = file_yr, file_mon
                if date_col is not None:
                    d_txt = clean_opt_str_scalar(raw_row.get(date_col))
                    if d_txt:
                        ts = pd.to_datetime(d_txt, errors="coerce")
                        if pd.notna(ts):
                            yr, mon = int(ts.year), int(ts.month)

                if reason_col is not None and clean_opt_str_scalar(raw_row.get(reason_col)):
                    reason = str(clean_opt_str_scalar(raw_row.get(reason_col)))
                elif priv_col is not None and clean_opt_str_scalar(raw_row.get(priv_col)):
                    p_status = str(clean_opt_str_scalar(raw_row.get(priv_col))).lower()
                    reason = f"{category}_{re.sub(r'[^a-z0-9]+', '_', p_status).strip('_')}"
                else:
                    reason = category

                key = (yr, mon, fips, cname, category, reason)
                counts[key] = counts.get(key, 0) + 1

                if row_hook is not None:
                    row_hook(
                        raw_row,
                        {
                            "year": yr,
                            "month": mon,
                            "county_fips_2022": fips,
                            "county_name": cname,
                            "record_category": category,
                            "removal_reason": reason,
                            "source_filename": fname,
                        },
                    )
    finally:
        if shred_after_read:
            assert allowed_root is not None
            shred_file_securely(target, allowed_root=allowed_root)

    records = [
        {
            "Year": yr,
            "report_month": mon,
            "State_Abbr": "UT",
            "county_fips_2022": fips,
            "county_name": cname,
            "record_category": cat,
            "removal_reason": rsn,
            "record_count": cnt,
            "source_filename": fname,
        }
        for (yr, mon, fips, cname, cat, rsn), cnt in sorted(counts.items())
    ]
    return apply_arrow_schema(pd.DataFrame(records), UT_NVRA_MONTHLY_COUNTY_SCHEMA), digest


def _stream_download_ut_nvra_and_shred(
    url: str,
    *,
    scratch_dir: Path,
    client: httpx.Client,
    shred_raw: bool = True,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
    row_hook: Callable[[Mapping[str, str], dict[str, Any]], None] | None = None,
) -> tuple[pd.DataFrame, str, str]:
    """Stream one UT NVRA PII CSV to a transient temp file, aggregate it, and shred immediately."""
    fname = Path(parse.urlparse(url).path).name or "ut_nvra.csv"
    scratch_dir.mkdir(parents=True, exist_ok=True)
    tmp_path: Path | None = None
    hasher = sha256()
    try:
        with client.stream("GET", url, timeout=timeout) as resp:
            resp.raise_for_status()
            with tempfile.NamedTemporaryFile(
                dir=scratch_dir,
                prefix=f".pii_{fname}.",
                suffix=".csv.tmp",
                delete=False,
            ) as tmp_fh:
                tmp_path = Path(tmp_fh.name)
                os.chmod(tmp_path, 0o600)
                for chunk in resp.iter_bytes(chunk_size=131_072):
                    if chunk:
                        tmp_fh.write(chunk)
                        hasher.update(chunk)
        assert tmp_path is not None
        df, _ = stream_aggregate_ut_nvra_csv(
            tmp_path,
            source_filename=fname,
            shred_after_read=shred_raw,
            allowed_root=scratch_dir,
            row_hook=row_hook,
        )
        # Guarantee zero transient PII residue when shred_raw=True
        if shred_raw and tmp_path.exists():
            shred_file_securely(tmp_path, allowed_root=scratch_dir)
        tmp_path = None
        return df, hasher.hexdigest(), fname
    except BaseException:
        if tmp_path is not None and tmp_path.exists():
            shred_file_securely(tmp_path, allowed_root=scratch_dir)
        raise


def build_ut_mail(
    data_dir: Path | None = None,
    *,
    master_url: str = UT_MASTER_AGG_URL,
    nvra_index_url: str = UT_NVRA_INDEX_URL,
    nvra_csv_urls: Sequence[str] | None = None,
    nvra_local_csvs: Sequence[Path] | None = None,
    include_master: bool = True,
    include_nvra: bool = True,
    shred_local_raw: bool = False,
    shred_downloaded_raw: bool = True,
    max_nvra_files: int | None = None,
    row_hook: Callable[[Mapping[str, str], dict[str, Any]], None] | None = None,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
) -> UtMailBuildResult:
    """Build UT Tier A Master Aggregated and Tier C PII-streamed (shredded) NVRA Parquets."""
    paths_a = paths_for(data_dir, tier=TIER_A, subdir=SUBDIR)
    paths_c = paths_for(data_dir, tier=TIER_C, subdir=SUBDIR)
    assert_disk_headroom(paths_a.external_dir)

    artifacts: dict[str, Path] = {}
    receipts: dict[str, Path] = {}
    odcs_contracts: dict[str, Path] = {}
    row_counts: dict[str, int] = {}
    shredded_files: list[str] = []

    eff_transport = blocked_network_transport() if offline else transport
    with httpx.Client(
        headers={"User-Agent": DEFAULT_USER_AGENT},
        follow_redirects=True,
        timeout=timeout,
        transport=eff_transport,
    ) as client:
        # 1. Tier A: UT Master Aggregated Numbers 2023-2026
        if include_master:
            assert_tier_a_url_safe(master_url)
            m_path, m_sha = fetch_with_content_guard(
                master_url,
                paths_a.raw_dir / "Master-Aggregated-Numbers-2023-2026.xlsx",
                tier=TIER_A,
                expected_kind="xlsx",
                client=client,
                offline=offline,
                label="UT Master Aggregated 2023-2026 XLSX",
            )
            m_df = parse_ut_master_aggregated(m_path)
            m_spec = DATASET_SPECS["ut_master_aggregated"]
            m_pq, m_rec = write_parquet_with_receipt(
                m_df,
                paths_a.external_dir / f"{m_spec.table_name}.parquet",
                source_urls=[master_url],
                entity_grain=ENTITY_GRAIN,
                tier=TIER_A,
                raw_sha256={m_path.name: m_sha},
                extra_meta={"connector": CONNECTOR_NAME, "table_key": "ut_master_aggregated"},
            )
            m_odcs = write_odcs_contract(
                build_odcs_contract_from_parquet(m_pq, m_spec),
                m_pq.with_suffix(".odcs.json"),
            )
            artifacts["ut_master_aggregated"] = m_pq
            receipts["ut_master_aggregated"] = m_rec
            odcs_contracts["ut_master_aggregated"] = m_odcs
            row_counts["ut_master_aggregated"] = len(m_df)

        # 2. Tier C: UT 83 monthly NVRA PII-streamed CSVs (strictly shredded!)
        if include_nvra:
            n_spec = DATASET_SPECS["ut_nvra_monthly_county"]
            nvra_pq_target = paths_c.external_dir / f"{n_spec.table_name}.parquet"

            if offline and nvra_local_csvs is None:
                # Reuse verified receipt-backed Tier C Parquet after raw PII has been shredded
                rec = verify_parquet_receipt(nvra_pq_target)
                n_odcs = write_odcs_contract(
                    build_odcs_contract_from_parquet(nvra_pq_target, n_spec),
                    nvra_pq_target.with_suffix(".odcs.json"),
                )
                artifacts["ut_nvra_monthly_county"] = nvra_pq_target
                receipts["ut_nvra_monthly_county"] = nvra_pq_target.with_name(
                    f"{nvra_pq_target.name}.sha256.json"
                )
                odcs_contracts["ut_nvra_monthly_county"] = n_odcs
                row_counts["ut_nvra_monthly_county"] = int(rec["row_count"])
            else:
                nvra_frames: list[pd.DataFrame] = []
                nvra_shas: dict[str, str] = {}
                nvra_sources: list[str] = [nvra_index_url]

                if nvra_local_csvs is not None:
                    local_list = list(nvra_local_csvs)
                    if max_nvra_files is not None:
                        local_list = local_list[:max_nvra_files]
                    for lp in local_list:
                        fname = Path(lp).name
                        df_one, digest = stream_aggregate_ut_nvra_csv(
                            Path(lp),
                            source_filename=fname,
                            shred_after_read=shred_local_raw,
                            allowed_root=paths_c.raw_dir if shred_local_raw else None,
                            row_hook=row_hook,
                        )
                        nvra_shas[fname] = digest
                        if shred_local_raw:
                            shredded_files.append(fname)
                        if not df_one.empty:
                            nvra_frames.append(df_one)
                else:
                    if nvra_csv_urls is not None:
                        urls = list(nvra_csv_urls)
                    else:
                        idx_resp = client.get(nvra_index_url, timeout=timeout)
                        idx_resp.raise_for_status()
                        urls = discover_ut_nvra_csv_urls(idx_resp.text, base_url=nvra_index_url)
                    if max_nvra_files is not None:
                        urls = urls[:max_nvra_files]
                    if not urls:
                        raise ValueError(f"No UT NVRA CSV URLs discovered at {nvra_index_url}.")
                    for csv_url in urls:
                        df_one, digest, fname = _stream_download_ut_nvra_and_shred(
                            csv_url,
                            scratch_dir=paths_c.raw_dir / "nvra_transient",
                            client=client,
                            shred_raw=shred_downloaded_raw,
                            timeout=timeout,
                            row_hook=row_hook,
                        )
                        nvra_shas[fname] = digest
                        nvra_sources.append(csv_url)
                        if shred_downloaded_raw:
                            shredded_files.append(fname)
                        if not df_one.empty:
                            nvra_frames.append(df_one)

                nvra_df = (
                    apply_arrow_schema(
                        pd.concat(nvra_frames, ignore_index=True)
                        .groupby(
                            [
                                "Year",
                                "report_month",
                                "State_Abbr",
                                "county_fips_2022",
                                "county_name",
                                "record_category",
                                "removal_reason",
                                "source_filename",
                            ],
                            as_index=False,
                            sort=True,
                        )["record_count"]
                        .sum()
                        .reset_index(drop=True),
                        UT_NVRA_MONTHLY_COUNTY_SCHEMA,
                    )
                    if nvra_frames
                    else apply_arrow_schema(pd.DataFrame(), UT_NVRA_MONTHLY_COUNTY_SCHEMA)
                )

                n_pq, n_rec = write_parquet_with_receipt(
                    nvra_df,
                    nvra_pq_target,
                    source_urls=nvra_sources,
                    entity_grain=ENTITY_GRAIN,
                    tier=TIER_C,
                    raw_sha256=nvra_shas,
                    extra_meta={
                        "connector": CONNECTOR_NAME,
                        "table_key": "ut_nvra_monthly_county",
                        "files_streamed": len(nvra_shas),
                        "shredded_raw_files": bool(
                            shred_local_raw if nvra_local_csvs is not None else shred_downloaded_raw
                        ),
                    },
                )
                verify_parquet_receipt(n_pq)
                n_odcs = write_odcs_contract(
                    build_odcs_contract_from_parquet(n_pq, n_spec),
                    n_pq.with_suffix(".odcs.json"),
                )
                artifacts["ut_nvra_monthly_county"] = n_pq
                receipts["ut_nvra_monthly_county"] = n_rec
                odcs_contracts["ut_nvra_monthly_county"] = n_odcs
                row_counts["ut_nvra_monthly_county"] = len(nvra_df)

    logger.success(
        f"Built UT state_admin master & PII-streamed NVRA artifacts: {row_counts} "
        f"(shredded={len(shredded_files)})"
    )
    return UtMailBuildResult(
        paths_tier_a=paths_a,
        paths_tier_c=paths_c,
        artifacts=artifacts,
        receipts=receipts,
        odcs_contracts=odcs_contracts,
        row_counts=row_counts,
        shredded_raw_files=tuple(shredded_files),
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Fetch UT Master Aggregated XLSX and PII-stream/shred UT 83 NVRA CSVs."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Read cached Master XLSX and verify receipt-backed Tier C NVRA Parquet offline.",
    )
    args = parser.parse_args(argv)
    build_ut_mail(args.data_dir, offline=args.skip_downloads)


if __name__ == "__main__":
    main()


__all__ = [
    "CONNECTOR_NAME",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "SUBDIR",
    "TIER_A",
    "TIER_C",
    "UT_COUNTY_NAME_TO_FIPS",
    "UT_MASTER_AGG_SCHEMA",
    "UT_MASTER_AGG_URL",
    "UT_NVRA_INDEX_URL",
    "UT_NVRA_MONTHLY_COUNTY_SCHEMA",
    "UtMailBuildResult",
    "build_ut_mail",
    "discover_ut_nvra_csv_urls",
    "main",
    "map_ut_county_to_fips",
    "parse_ut_master_aggregated",
    "shred_file_securely",
    "stream_aggregate_ut_nvra_csv",
]
