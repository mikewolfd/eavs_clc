"""Tier A / Tier C connector for Nevada VIVID mail curing, Washoe provisionals, and 2026 VR.

Maintains strict Tier isolation:
- **Tier A (`companions/state_admin/mail_nv/`)**:
  - Washoe County (`32031`) zero-WAF PII-free provisional ballot report CSV
    (`https://www.washoecounty.gov/voters/results/datafiles/2026%20General%20Provisional%20Report.csv`
    — explicitly `%20`-encoded spaces on plural `/voters/` path). Aggregates tracking rows to
    county x status x rejected_reason counts without emitting individual tracking IDs.
- **Tier C (`companions_local/state_admin/mail_nv/`)**:
  - Nevada SOS VIVID county ballot cure/status (`ballot-seed.json`) and daily in-person early
    voting turnout (`turnout-seed.json`) — explicitly skips the defunct 404 legend PDF!
  - Nevada 2026 monthly Voter Registration Excel workbooks (`nv_vr_2026/*.xlsx`, parsed strictly
    via `python-calamine` with `forward_fill_ssrs_headers` on multi-county Assembly Districts).

Normalizes all 17 Nevada jurisdictions (`32001`..`32033` + Carson City independent city `32510`)
fail-closed and enforces `voter_aggregate` PII cleanliness and ODCS v3.2.0 Arrow parity.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
import json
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
    assert_disk_headroom,
    assert_tier_a_url_safe,
    fetch_with_content_guard,
    paths_for,
    receipt_path_for,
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
    forward_fill_ssrs_headers,
    list_excel_sheets_calamine,
    normalize_county_name,
    parse_int_or_redacted,
    read_excel_calamine,
)
from eavs.download import DEFAULT_USER_AGENT, blocked_network_transport
from eavs.io import (
    apply_arrow_schema,
    clean_opt_str_scalar,
    file_sha256,
    safe_rate,
)

CONNECTOR_NAME: str = "state_admin_mail_nv"
TIER_A: ConnectorTier = "A"
TIER_C: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
SUBDIR: str = "state_admin/mail_nv"

NV_VIVID_BALLOT_SEED_URL: str = "https://www.nvsos.gov/vivid/data/ballot-seed.json"
NV_VIVID_TURNOUT_SEED_URL: str = "https://www.nvsos.gov/vivid/data/turnout-seed.json"
NV_WASHOE_PROVISIONAL_URL: str = "https://www.washoecounty.gov/voters/results/datafiles/2026%20General%20Provisional%20Report.csv"
NV_SOS_VR_2026_INDEX_URL: str = (
    "https://www.nvsos.gov/elections/voters/voter-registration-statistics/2026-statistics"
)

DEFAULT_TIMEOUT_SECONDS: float = 60.0

# Complete official Census 5-digit county/independent-city FIPS map for all 17 NV jurisdictions.
NV_COUNTY_NAME_TO_FIPS: dict[str, str] = {
    "CHURCHILL": "32001",
    "CLARK": "32003",
    "DOUGLAS": "32005",
    "ELKO": "32007",
    "ESMERALDA": "32009",
    "EUREKA": "32011",
    "HUMBOLDT": "32013",
    "LANDER": "32015",
    "LINCOLN": "32017",
    "LYON": "32019",
    "MINERAL": "32021",
    "NYE": "32023",
    "PERSHING": "32027",
    "STOREY": "32029",
    "WASHOE": "32031",
    "WHITE PINE": "32033",
    "CARSON CITY": "32510",
}

NV_VALID_FIPS: frozenset[str] = frozenset(NV_COUNTY_NAME_TO_FIPS.values())

_NV_BRIDGE_REL = RelationshipSpec(
    from_columns=("county_fips_2022",),
    to_dataset="dim_county_2022",
    to_columns=("county_fips_2022",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="Nevada 17-county (incl. Carson City 32510) foreign key to dim_county_2022.",
)

NV_VIVID_MAIL_CURE_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_name", pa.string()),
    ("generated_at_utc", pa.string()),
    ("last_updated", pa.string()),
    ("sent_dem", pa.int64()),
    ("sent_rep", pa.int64()),
    ("sent_oth", pa.int64()),
    ("sent_total", pa.int64()),
    ("undeliverable_dem", pa.int64()),
    ("undeliverable_rep", pa.int64()),
    ("undeliverable_oth", pa.int64()),
    ("undeliverable_total", pa.int64()),
    ("received_dem", pa.int64()),
    ("received_rep", pa.int64()),
    ("received_oth", pa.int64()),
    ("received_total", pa.int64()),
    ("accepted_dem", pa.int64()),
    ("accepted_rep", pa.int64()),
    ("accepted_oth", pa.int64()),
    ("accepted_total", pa.int64()),
    ("rejected_dem", pa.int64()),
    ("rejected_rep", pa.int64()),
    ("rejected_oth", pa.int64()),
    ("rejected_total", pa.int64()),
    ("rejected_other_dem", pa.int64()),
    ("rejected_other_rep", pa.int64()),
    ("rejected_other_oth", pa.int64()),
    ("rejected_other_total", pa.int64()),
    ("signature_cure_dem", pa.int64()),
    ("signature_cure_rep", pa.int64()),
    ("signature_cure_oth", pa.int64()),
    ("signature_cure_total", pa.int64()),
    ("successfully_cured_dem", pa.int64()),
    ("successfully_cured_rep", pa.int64()),
    ("successfully_cured_oth", pa.int64()),
    ("successfully_cured_total", pa.int64()),
    ("canceled_dem", pa.int64()),
    ("canceled_rep", pa.int64()),
    ("canceled_oth", pa.int64()),
    ("canceled_total", pa.int64()),
    ("canceled_surr_dem", pa.int64()),
    ("canceled_surr_rep", pa.int64()),
    ("canceled_surr_oth", pa.int64()),
    ("canceled_surr_total", pa.int64()),
    ("mail_return_rate", pa.float64()),
    ("mail_rejection_rate", pa.float64()),
    ("mail_cure_success_rate", pa.float64()),
)

NV_VIVID_DAILY_TURNOUT_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("vote_date", pa.string()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_name", pa.string()),
    ("dem", pa.int64()),
    ("rep", pa.int64()),
    ("other", pa.int64()),
    ("total", pa.int64()),
    ("generated_at_utc", pa.string()),
)

NV_WASHOE_PROVISIONAL_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_name", pa.string()),
    ("status", pa.string()),
    ("rejected_reason", pa.string()),
    ("ballot_count", pa.int64()),
    ("share_of_provisionals", pa.float64()),
)

NV_VR_2026_COUNTY_SPLIT_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("snapshot_date", pa.string()),
    ("State_Abbr", pa.string()),
    ("assembly_district", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_name", pa.string()),
    ("democratic", pa.int64()),
    ("republican", pa.int64()),
    ("independent_american", pa.int64()),
    ("libertarian", pa.int64()),
    ("non_partisan", pa.int64()),
    ("other", pa.int64()),
    ("total", pa.int64()),
    ("source_filename", pa.string()),
)

NV_VR_2026_AD_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("snapshot_date", pa.string()),
    ("State_Abbr", pa.string()),
    ("assembly_district", pa.string()),
    ("democratic", pa.int64()),
    ("republican", pa.int64()),
    ("independent_american", pa.int64()),
    ("libertarian", pa.int64()),
    ("non_partisan", pa.int64()),
    ("other", pa.int64()),
    ("total", pa.int64()),
    ("source_filename", pa.string()),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "nv_vivid_mail_cure": build_state_admin_spec(
        dataset_id="st_nv_vivid_mail_cure",
        table_name="nv_vivid_mail_cure",
        tier=TIER_C,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "county_fips_2022"),
        relationships=(_NV_BRIDGE_REL,),
        concept_tags={"rejected_total": "mail-rejection-count"},
        caveats=(
            "Tier C local browser harvest of Imperva-WAF-protected NV VIVID ballot-seed.json "
            "covering all 17 NV jurisdictions incl. Carson City (32510); defunct 404 legend PDF "
            "is never requested.",
        ),
        description="Nevada VIVID county mail ballot sent, received, rejected, and cure totals.",
    ),
    "nv_vivid_daily_turnout": build_state_admin_spec(
        dataset_id="st_nv_vivid_daily_turnout",
        table_name="nv_vivid_daily_turnout",
        tier=TIER_C,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "vote_date", "county_fips_2022"),
        relationships=(_NV_BRIDGE_REL,),
        caveats=("Tier C local browser harvest of NV VIVID turnout-seed.json daily early voting.",),
        description="Nevada VIVID daily in-person early voting turnout by county and party.",
    ),
    "nv_washoe_provisional_summary": build_state_admin_spec(
        dataset_id="loc_nv_washoe_provisional_summary",
        table_name="nv_washoe_provisional_summary",
        tier=TIER_A,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "county_fips_2022", "status", "rejected_reason"),
        relationships=(_NV_BRIDGE_REL,),
        caveats=(
            "Aggregated from Washoe County PII-free Provisional Report CSV (plural /voters/ URL "
            "with %20 encoding); individual tracking IDs dropped prior to Parquet write.",
        ),
        description="Washoe County (32031) provisional ballot status and rejection reason counts.",
    ),
    "nv_vr_2026_county_split": build_state_admin_spec(
        dataset_id="st_nv_vr_2026_county_split",
        table_name="nv_vr_2026_county_split",
        tier=TIER_C,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("snapshot_date", "assembly_district", "county_fips_2022"),
        relationships=(_NV_BRIDGE_REL,),
        caveats=(
            "Parsed strictly via python-calamine from Tier C local NV SOS 2026 monthly VR "
            "workbooks with forward-filled multi-county Assembly District labels.",
        ),
        description="Nevada 2026 monthly voter registration by county and split Assembly District.",
    ),
    "nv_vr_2026_assembly_district": build_state_admin_spec(
        dataset_id="st_nv_vr_2026_assembly_district",
        table_name="nv_vr_2026_assembly_district",
        tier=TIER_C,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("snapshot_date", "assembly_district"),
        caveats=("All 42 Nevada Assembly Districts from Sheet1 of NV SOS 2026 monthly VR XLSX.",),
        description=(
            "Nevada 2026 monthly voter registration totals across all 42 Assembly Districts."
        ),
    ),
}

_VIVID_METRIC_MAP: tuple[tuple[str, str], ...] = (
    ("sent", "sent"),
    ("undeliverable", "undeliverable"),
    ("received", "received"),
    ("accepted", "accepted"),
    ("rejected", "rejected"),
    ("rejectedOther", "rejected_other"),
    ("signatureCure", "signature_cure"),
    ("successfullyCured", "successfully_cured"),
    ("canceled", "canceled"),
    ("canceledSurr", "canceled_surr"),
)


@dataclass(frozen=True)
class NvMailBuildResult:
    """Outputs and provenance receipts produced by `build_nv_mail`."""

    paths_tier_a: CompanionPaths
    paths_tier_c: CompanionPaths
    artifacts: dict[str, Path]
    receipts: dict[str, Path]
    odcs_contracts: dict[str, Path]
    row_counts: dict[str, int]


def map_nv_county_to_fips(name: object, *, fips_hint: object = None) -> str:
    """Map any of the 17 Nevada counties (incl. Carson City `32510`) to 5-digit FIPS."""
    hint = clean_opt_str_scalar(fips_hint)
    if hint is not None:
        digits = re.sub(r"\D", "", hint.removesuffix(".0")).zfill(5)
        if digits in NV_VALID_FIPS:
            return digits
    cleaned = clean_opt_str_scalar(name)
    if cleaned is None:
        raise ValueError(f"Blank/null NV county name: {name!r}")
    norm = normalize_county_name(cleaned, state_abbr="NV")
    if norm == "CARSON":
        norm = "CARSON CITY"
    fips = NV_COUNTY_NAME_TO_FIPS.get(norm)
    if fips is None:
        raise ValueError(f"Unmatched Nevada county name: {name!r} (normalized={norm!r}).")
    return fips


def _infer_year_from_iso(text: str | None, *, default_year: int = 2026) -> int:
    if text:
        m = re.search(r"(?<!\d)(20\d{2})(?!\d)", text)
        if m:
            return int(m.group(1))
    return default_year


def parse_nv_vivid_ballot_seed(
    payload: Mapping[str, Any],
    *,
    election_year: int | None = None,
) -> pd.DataFrame:
    """Parse NV VIVID `ballot-seed.json` into 17-county mail rejection & cure metrics."""
    rows = payload.get("rows")
    if not isinstance(rows, Sequence):
        raise ValueError("NV VIVID ballot-seed.json missing 'rows' list.")
    generated_at = clean_opt_str_scalar(payload.get("generatedAt"))
    year = election_year or _infer_year_from_iso(generated_at, default_year=2026)

    records: list[dict[str, Any]] = []
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        cname = clean_opt_str_scalar(row.get("county"))
        fips = map_nv_county_to_fips(cname, fips_hint=row.get("countyFips"))
        raw_party = row.get("rawByPartyCode")
        party_map = raw_party if isinstance(raw_party, Mapping) else {}
        rec: dict[str, Any] = {
            "Year": year,
            "State_Abbr": "NV",
            "county_fips_2022": fips,
            "county_name": cname,
            "generated_at_utc": generated_at,
            "last_updated": clean_opt_str_scalar(row.get("lastUpdated")),
        }
        for json_key, col_prefix in _VIVID_METRIC_MAP:
            sub = party_map.get(json_key)
            sub_map = sub if isinstance(sub, Mapping) else {}
            dem = int(sub_map.get("DEM", 0) or 0)
            rep = int(sub_map.get("REP", 0) or 0)
            oth = int(sub_map.get("OTH", 0) or 0)
            rec[f"{col_prefix}_dem"] = dem
            rec[f"{col_prefix}_rep"] = rep
            rec[f"{col_prefix}_oth"] = oth
            rec[f"{col_prefix}_total"] = dem + rep + oth
        records.append(rec)

    df = pd.DataFrame(records)
    if df.empty:
        return apply_arrow_schema(df, NV_VIVID_MAIL_CURE_SCHEMA)

    df["mail_return_rate"] = safe_rate(df["received_total"], df["sent_total"])
    df["mail_rejection_rate"] = safe_rate(df["rejected_total"], df["received_total"])
    cure_denom = df["successfully_cured_total"] + df["signature_cure_total"]
    df["mail_cure_success_rate"] = safe_rate(df["successfully_cured_total"], cure_denom)
    df = df.sort_values(["Year", "county_fips_2022"], kind="mergesort").reset_index(drop=True)
    return apply_arrow_schema(df, NV_VIVID_MAIL_CURE_SCHEMA)


def parse_nv_vivid_turnout_seed(
    payload: Mapping[str, Any],
    *,
    election_year: int | None = None,
) -> pd.DataFrame:
    """Parse NV VIVID `turnout-seed.json` into daily county early-voting turnout."""
    days = payload.get("days")
    if not isinstance(days, Sequence):
        raise ValueError("NV VIVID turnout-seed.json missing 'days' list.")
    generated_at = clean_opt_str_scalar(payload.get("generatedAt"))
    records: list[dict[str, Any]] = []
    for day in days:
        if not isinstance(day, Mapping):
            continue
        vdate = clean_opt_str_scalar(day.get("date"))
        if vdate is None:
            continue
        yr = election_year or _infer_year_from_iso(vdate, default_year=2026)
        day_rows = day.get("rows")
        if not isinstance(day_rows, Sequence):
            continue
        for row in day_rows:
            if not isinstance(row, Mapping):
                continue
            cname = clean_opt_str_scalar(row.get("county"))
            fips = map_nv_county_to_fips(cname, fips_hint=row.get("countyFips"))
            dem = int(row.get("dem", 0) or 0)
            rep = int(row.get("rep", 0) or 0)
            oth = int(row.get("other", 0) or 0)
            tot = int(row.get("total", dem + rep + oth) or 0)
            records.append(
                {
                    "Year": yr,
                    "vote_date": vdate,
                    "State_Abbr": "NV",
                    "county_fips_2022": fips,
                    "county_name": cname,
                    "dem": dem,
                    "rep": rep,
                    "other": oth,
                    "total": tot,
                    "generated_at_utc": generated_at,
                }
            )
    df = pd.DataFrame(records)
    if df.empty:
        return apply_arrow_schema(df, NV_VIVID_DAILY_TURNOUT_SCHEMA)
    df = df.sort_values(["Year", "vote_date", "county_fips_2022"], kind="mergesort").reset_index(
        drop=True
    )
    return apply_arrow_schema(df, NV_VIVID_DAILY_TURNOUT_SCHEMA)


def parse_nv_washoe_provisional_csv(path: Path, *, election_year: int = 2026) -> pd.DataFrame:
    """Aggregate Washoe County PII-free provisional CSV to `(status, rejected_reason)` counts."""
    target = Path(path)
    enc = detect_text_encoding(target)
    raw = pd.read_csv(target, encoding=enc, dtype="string")
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), NV_WASHOE_PROVISIONAL_SCHEMA)

    col_map = {str(c).strip().lower(): str(c) for c in raw.columns}
    status_col = col_map.get("status")
    reason_col = col_map.get("rejected reason") or col_map.get("rejected_reason")
    if status_col is None:
        raise ValueError(f"Washoe provisional CSV missing 'Status' column: {list(raw.columns)}")

    work = pd.DataFrame(
        {
            "status": raw[status_col]
            .fillna("UNKNOWN")
            .astype("string")
            .str.strip()
            .replace("", "UNKNOWN"),
            "rejected_reason": (
                raw[reason_col].fillna("NONE").astype("string").str.strip().replace("", "NONE")
                if reason_col is not None
                else pd.Series(["NONE"] * len(raw), dtype="string")
            ),
        }
    )
    grouped = work.groupby(["status", "rejected_reason"], as_index=False, sort=True).size()
    grouped = grouped.rename(columns={"size": "ballot_count"})
    total_n = int(grouped["ballot_count"].sum())
    grouped["Year"] = election_year
    grouped["State_Abbr"] = "NV"
    grouped["county_fips_2022"] = NV_COUNTY_NAME_TO_FIPS["WASHOE"]
    grouped["county_name"] = "Washoe"
    grouped["share_of_provisionals"] = (
        grouped["ballot_count"] / float(total_n) if total_n > 0 else pd.NA
    )
    grouped = grouped.sort_values(["status", "rejected_reason"], kind="mergesort").reset_index(
        drop=True
    )
    return apply_arrow_schema(grouped, NV_WASHOE_PROVISIONAL_SCHEMA)


def _extract_nv_vr_snapshot_date(raw_sheet: pd.DataFrame) -> str | None:
    for r_idx in range(min(8, len(raw_sheet))):
        for cell in raw_sheet.iloc[r_idx].tolist():
            txt = clean_opt_str_scalar(cell)
            if not txt:
                continue
            m = re.search(r"\b(\d{1,2})/(\d{1,2})/(\d{4})\b", txt)
            if m:
                return f"{int(m.group(3)):04d}-{int(m.group(1)):02d}-{int(m.group(2)):02d}"
    return None


def _find_party_col_indices(header_cells: Sequence[str]) -> dict[str, int]:
    idx: dict[str, int] = {}
    for c_idx, raw_lbl in enumerate(header_cells):
        lbl = re.sub(r"\s+", " ", raw_lbl).strip().lower()
        if not lbl:
            continue
        if "democrat" in lbl:
            idx["democratic"] = c_idx
        elif "republican" in lbl:
            idx["republican"] = c_idx
        elif "independent american" in lbl:
            idx["independent_american"] = c_idx
        elif "libertarian" in lbl:
            idx["libertarian"] = c_idx
        elif "non-partisan" in lbl or "nonpartisan" in lbl:
            idx["non_partisan"] = c_idx
        elif lbl == "other" or lbl.startswith("other "):
            idx["other"] = c_idx
        elif lbl == "total" or lbl.startswith("total "):
            idx["total"] = c_idx
    return idx


def parse_nv_vr_2026_workbook(path: Path) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Parse one NV SOS 2026 monthly VR workbook via `calamine` into (AD_df, county_split_df)."""
    target = Path(path)
    sheets = list_excel_sheets_calamine(target)
    if not sheets:
        return (
            apply_arrow_schema(pd.DataFrame(), NV_VR_2026_AD_SCHEMA),
            apply_arrow_schema(pd.DataFrame(), NV_VR_2026_COUNTY_SPLIT_SCHEMA),
        )

    raw1 = read_excel_calamine(target, sheet_name=sheets[0], header=None)
    snap_date = _extract_nv_vr_snapshot_date(raw1) or target.stem
    yr = _infer_year_from_iso(snap_date, default_year=2026)

    # Parse Sheet1 (Assembly District totals OR county-only table if County header present)
    ad_records: list[dict[str, Any]] = []
    split_records: list[dict[str, Any]] = []

    hdr1_row: int | None = None
    key1_col: int | None = None
    is_county_sheet1 = False
    for r_idx in range(min(12, len(raw1))):
        for c_idx, cell in enumerate(raw1.iloc[r_idx].tolist()):
            lbl = re.sub(r"\s+", " ", str(cell or "")).strip().lower()
            if lbl == "assembly district":
                hdr1_row = r_idx
                key1_col = c_idx
                break
            if lbl == "county":
                hdr1_row = r_idx
                key1_col = c_idx
                is_county_sheet1 = True
                break
        if hdr1_row is not None:
            break

    if hdr1_row is not None and key1_col is not None:
        hdr1_cells = [str(v or "") for v in raw1.iloc[hdr1_row].tolist()]
        pcols1 = _find_party_col_indices(hdr1_cells)
        for r_idx in range(hdr1_row + 1, len(raw1)):
            raw_k = clean_opt_str_scalar(raw1.iloc[r_idx, key1_col])
            if raw_k is None:
                continue
            if raw_k.lower().startswith(("total", "pursuant", "note", "statewide")):
                break
            party_vals: dict[str, int | None] = {}
            for pk in (
                "democratic",
                "republican",
                "independent_american",
                "libertarian",
                "non_partisan",
                "other",
                "total",
            ):
                if pk in pcols1:
                    vals, _ = parse_int_or_redacted(pd.Series([raw1.iloc[r_idx, pcols1[pk]]]))
                    party_vals[pk] = None if pd.isna(vals.iloc[0]) else int(vals.iloc[0])
                else:
                    party_vals[pk] = None
            if is_county_sheet1:
                fips = map_nv_county_to_fips(raw_k)
                split_records.append(
                    {
                        "Year": yr,
                        "snapshot_date": snap_date,
                        "State_Abbr": "NV",
                        "assembly_district": "ALL",
                        "county_fips_2022": fips,
                        "county_name": raw_k,
                        **party_vals,
                        "source_filename": target.name,
                    }
                )
            else:
                ad_code = (
                    raw_k.removesuffix(".0").zfill(2)
                    if raw_k.removesuffix(".0").isdigit()
                    else raw_k
                )
                ad_records.append(
                    {
                        "Year": yr,
                        "snapshot_date": snap_date,
                        "State_Abbr": "NV",
                        "assembly_district": ad_code,
                        **party_vals,
                        "source_filename": target.name,
                    }
                )

    # Parse Sheet2 (split-county Assembly District breakdown) using forward_fill_ssrs_headers
    if len(sheets) >= 2:
        raw2 = read_excel_calamine(target, sheet_name=sheets[1], header=None)
        hdr2_row: int | None = None
        ad2_col: int | None = None
        co2_col: int | None = None
        for r_idx in range(min(10, len(raw2))):
            for c_idx, cell in enumerate(raw2.iloc[r_idx].tolist()):
                lbl = re.sub(r"\s+", " ", str(cell or "")).strip().lower()
                if lbl == "assembly district":
                    hdr2_row = r_idx
                    ad2_col = c_idx
                elif lbl == "county":
                    co2_col = c_idx
            if hdr2_row is not None and co2_col is not None:
                break

        if hdr2_row is not None and ad2_col is not None and co2_col is not None:
            hdr2_cells = [str(v or "") for v in raw2.iloc[hdr2_row].tolist()]
            pcols2 = _find_party_col_indices(hdr2_cells)
            body = raw2.iloc[hdr2_row + 1 :].copy().reset_index(drop=True)
            body.columns = [f"c{i}" for i in range(body.shape[1])]
            ad_cname = f"c{ad2_col}"
            co_cname = f"c{co2_col}"
            body = forward_fill_ssrs_headers(body, [ad_cname])
            for r_idx in range(len(body)):
                co_raw = clean_opt_str_scalar(body.loc[r_idx, co_cname])
                ad_raw = clean_opt_str_scalar(body.loc[r_idx, ad_cname])
                if co_raw is None:
                    continue
                if co_raw.lower().startswith(("total", "pursuant", "note")):
                    continue
                if ad_raw and ad_raw.lower().startswith(("total", "pursuant")):
                    continue
                fips = map_nv_county_to_fips(co_raw)
                ad_code = (
                    ad_raw.removesuffix(".0").zfill(2)
                    if ad_raw and ad_raw.removesuffix(".0").isdigit()
                    else (ad_raw or "UNK")
                )
                party_vals = {}
                for pk in (
                    "democratic",
                    "republican",
                    "independent_american",
                    "libertarian",
                    "non_partisan",
                    "other",
                    "total",
                ):
                    if pk in pcols2:
                        vals, _ = parse_int_or_redacted(
                            pd.Series([body.loc[r_idx, f"c{pcols2[pk]}"]])
                        )
                        party_vals[pk] = None if pd.isna(vals.iloc[0]) else int(vals.iloc[0])
                    else:
                        party_vals[pk] = None
                split_records.append(
                    {
                        "Year": yr,
                        "snapshot_date": snap_date,
                        "State_Abbr": "NV",
                        "assembly_district": ad_code,
                        "county_fips_2022": fips,
                        "county_name": co_raw,
                        **party_vals,
                        "source_filename": target.name,
                    }
                )

    ad_df = (
        apply_arrow_schema(
            pd.DataFrame(ad_records)
            .sort_values(["snapshot_date", "assembly_district"], kind="mergesort")
            .reset_index(drop=True),
            NV_VR_2026_AD_SCHEMA,
        )
        if ad_records
        else apply_arrow_schema(pd.DataFrame(), NV_VR_2026_AD_SCHEMA)
    )
    split_df = (
        apply_arrow_schema(
            pd.DataFrame(split_records)
            .sort_values(
                ["snapshot_date", "assembly_district", "county_fips_2022"], kind="mergesort"
            )
            .reset_index(drop=True),
            NV_VR_2026_COUNTY_SPLIT_SCHEMA,
        )
        if split_records
        else apply_arrow_schema(pd.DataFrame(), NV_VR_2026_COUNTY_SPLIT_SCHEMA)
    )
    return ad_df, split_df


def _emit_nv_table(
    df: pd.DataFrame,
    *,
    table_key: str,
    paths: CompanionPaths,
    source_urls: Sequence[str],
    raw_sha256: Mapping[str, str],
    artifacts: dict[str, Path],
    receipts: dict[str, Path],
    odcs_contracts: dict[str, Path],
    row_counts: dict[str, int],
) -> None:
    spec = DATASET_SPECS[table_key]
    pq_path, rec_path = write_parquet_with_receipt(
        df,
        paths.external_dir / f"{spec.table_name}.parquet",
        source_urls=source_urls,
        entity_grain=ENTITY_GRAIN,
        tier=spec.tier,
        raw_sha256=raw_sha256,
        extra_meta={"connector": CONNECTOR_NAME, "table_key": table_key},
    )
    odcs_path = write_odcs_contract(
        build_odcs_contract_from_parquet(pq_path, spec),
        pq_path.with_suffix(".odcs.json"),
    )
    artifacts[table_key] = pq_path
    receipts[table_key] = rec_path
    odcs_contracts[table_key] = odcs_path
    row_counts[table_key] = len(df)


def _reuse_verified_nv_table(
    *,
    table_key: str,
    paths: CompanionPaths,
    artifacts: dict[str, Path],
    receipts: dict[str, Path],
    odcs_contracts: dict[str, Path],
    row_counts: dict[str, int],
) -> None:
    """Verify and reuse an existing receipt-backed Tier C Parquet in offline mode."""
    spec = DATASET_SPECS[table_key]
    pq_path = paths.external_dir / f"{spec.table_name}.parquet"
    rec = verify_parquet_receipt(pq_path)
    odcs_path = write_odcs_contract(
        build_odcs_contract_from_parquet(pq_path, spec),
        pq_path.with_suffix(".odcs.json"),
    )
    artifacts[table_key] = pq_path
    receipts[table_key] = receipt_path_for(pq_path)
    odcs_contracts[table_key] = odcs_path
    row_counts[table_key] = int(rec["row_count"])


def build_nv_mail(
    data_dir: Path | None = None,
    *,
    vivid_dir: Path | None = None,
    vr_2026_dir: Path | None = None,
    include_washoe: bool = True,
    include_vivid: bool = True,
    include_vr_2026: bool = True,
    washoe_url: str = NV_WASHOE_PROVISIONAL_URL,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
) -> NvMailBuildResult:
    """Build NV Tier A (Washoe provisional) and Tier C (VIVID mail/turnout & 2026 VR) Parquets."""
    paths_a = paths_for(data_dir, tier=TIER_A, subdir=SUBDIR)
    paths_c = paths_for(data_dir, tier=TIER_C, subdir=SUBDIR)
    assert_disk_headroom(paths_a.external_dir)

    artifacts: dict[str, Path] = {}
    receipts: dict[str, Path] = {}
    odcs_contracts: dict[str, Path] = {}
    row_counts: dict[str, int] = {}

    eff_transport = blocked_network_transport() if offline else transport
    with httpx.Client(
        headers={"User-Agent": DEFAULT_USER_AGENT},
        follow_redirects=True,
        timeout=timeout,
        transport=eff_transport,
    ) as client:
        # 1. Tier A: Washoe County PII-free provisional CSV
        if include_washoe:
            assert_tier_a_url_safe(washoe_url)
            washoe_path, washoe_sha = fetch_with_content_guard(
                washoe_url,
                paths_a.raw_dir / "washoe_2026_general_provisional_report.csv",
                tier=TIER_A,
                expected_kind="csv",
                client=client,
                offline=offline,
                label="NV Washoe provisional CSV",
            )
            washoe_df = parse_nv_washoe_provisional_csv(washoe_path, election_year=2026)
            _emit_nv_table(
                washoe_df,
                table_key="nv_washoe_provisional_summary",
                paths=paths_a,
                source_urls=[washoe_url],
                raw_sha256={washoe_path.name: washoe_sha},
                artifacts=artifacts,
                receipts=receipts,
                odcs_contracts=odcs_contracts,
                row_counts=row_counts,
            )

        # 2. Tier C: NV VIVID ballot-seed.json & turnout-seed.json (skip defunct 404 legend PDF!)
        if include_vivid:
            v_root = Path(vivid_dir) if vivid_dir is not None else (paths_c.raw_dir / "nv_vivid")
            ballot_path = v_root / "ballot-seed.json"
            turnout_path = v_root / "turnout-seed.json"
            if offline and (not ballot_path.is_file() or not turnout_path.is_file()):
                _reuse_verified_nv_table(
                    table_key="nv_vivid_mail_cure",
                    paths=paths_c,
                    artifacts=artifacts,
                    receipts=receipts,
                    odcs_contracts=odcs_contracts,
                    row_counts=row_counts,
                )
                _reuse_verified_nv_table(
                    table_key="nv_vivid_daily_turnout",
                    paths=paths_c,
                    artifacts=artifacts,
                    receipts=receipts,
                    odcs_contracts=odcs_contracts,
                    row_counts=row_counts,
                )
            else:
                if not ballot_path.is_file():
                    ballot_path, _ = fetch_with_content_guard(
                        NV_VIVID_BALLOT_SEED_URL,
                        paths_c.raw_dir / "nv_vivid" / "ballot-seed.json",
                        tier=TIER_C,
                        expected_kind="json",
                        client=client,
                        offline=offline,
                        label="NV VIVID ballot-seed.json",
                    )
                if not turnout_path.is_file():
                    turnout_path, _ = fetch_with_content_guard(
                        NV_VIVID_TURNOUT_SEED_URL,
                        paths_c.raw_dir / "nv_vivid" / "turnout-seed.json",
                        tier=TIER_C,
                        expected_kind="json",
                        client=client,
                        offline=offline,
                        label="NV VIVID turnout-seed.json",
                    )

                ballot_df = parse_nv_vivid_ballot_seed(
                    json.loads(ballot_path.read_text(encoding="utf-8"))
                )
                turnout_df = parse_nv_vivid_turnout_seed(
                    json.loads(turnout_path.read_text(encoding="utf-8"))
                )
                _emit_nv_table(
                    ballot_df,
                    table_key="nv_vivid_mail_cure",
                    paths=paths_c,
                    source_urls=[NV_VIVID_BALLOT_SEED_URL],
                    raw_sha256={ballot_path.name: file_sha256(ballot_path)},
                    artifacts=artifacts,
                    receipts=receipts,
                    odcs_contracts=odcs_contracts,
                    row_counts=row_counts,
                )
                _emit_nv_table(
                    turnout_df,
                    table_key="nv_vivid_daily_turnout",
                    paths=paths_c,
                    source_urls=[NV_VIVID_TURNOUT_SEED_URL],
                    raw_sha256={turnout_path.name: file_sha256(turnout_path)},
                    artifacts=artifacts,
                    receipts=receipts,
                    odcs_contracts=odcs_contracts,
                    row_counts=row_counts,
                )

        # 3. Tier C: NV 2026 monthly VR Excel workbooks (calamine-only)
        if include_vr_2026:
            vr_root = (
                Path(vr_2026_dir) if vr_2026_dir is not None else (paths_c.raw_dir / "nv_vr_2026")
            )
            workbooks = (
                sorted(
                    p
                    for p in vr_root.iterdir()
                    if p.is_file() and p.suffix.lower() in {".xlsx", ".xls", ".xlsm"}
                )
                if vr_root.is_dir()
                else []
            )
            if not workbooks and offline:
                _reuse_verified_nv_table(
                    table_key="nv_vr_2026_assembly_district",
                    paths=paths_c,
                    artifacts=artifacts,
                    receipts=receipts,
                    odcs_contracts=odcs_contracts,
                    row_counts=row_counts,
                )
                _reuse_verified_nv_table(
                    table_key="nv_vr_2026_county_split",
                    paths=paths_c,
                    artifacts=artifacts,
                    receipts=receipts,
                    odcs_contracts=odcs_contracts,
                    row_counts=row_counts,
                )
            elif not workbooks:
                raise FileNotFoundError(
                    f"Missing NV 2026 monthly VR Excel workbooks in {vr_root} "
                    f"(Tier C local browser harvest required)."
                )
            else:
                ad_frames: list[pd.DataFrame] = []
                split_frames: list[pd.DataFrame] = []
                vr_shas: dict[str, str] = {}
                for wb in workbooks:
                    vr_shas[wb.name] = file_sha256(wb)
                    adf, sdf = parse_nv_vr_2026_workbook(wb)
                    if not adf.empty:
                        ad_frames.append(adf)
                    if not sdf.empty:
                        split_frames.append(sdf)

                all_ad = (
                    apply_arrow_schema(
                        pd.concat(ad_frames, ignore_index=True)
                        .drop_duplicates(subset=["snapshot_date", "assembly_district"], keep="last")
                        .sort_values(["snapshot_date", "assembly_district"], kind="mergesort")
                        .reset_index(drop=True),
                        NV_VR_2026_AD_SCHEMA,
                    )
                    if ad_frames
                    else apply_arrow_schema(pd.DataFrame(), NV_VR_2026_AD_SCHEMA)
                )
                all_split = (
                    apply_arrow_schema(
                        pd.concat(split_frames, ignore_index=True)
                        .drop_duplicates(
                            subset=["snapshot_date", "assembly_district", "county_fips_2022"],
                            keep="last",
                        )
                        .sort_values(
                            ["snapshot_date", "assembly_district", "county_fips_2022"],
                            kind="mergesort",
                        )
                        .reset_index(drop=True),
                        NV_VR_2026_COUNTY_SPLIT_SCHEMA,
                    )
                    if split_frames
                    else apply_arrow_schema(pd.DataFrame(), NV_VR_2026_COUNTY_SPLIT_SCHEMA)
                )
                _emit_nv_table(
                    all_ad,
                    table_key="nv_vr_2026_assembly_district",
                    paths=paths_c,
                    source_urls=[NV_SOS_VR_2026_INDEX_URL],
                    raw_sha256=vr_shas,
                    artifacts=artifacts,
                    receipts=receipts,
                    odcs_contracts=odcs_contracts,
                    row_counts=row_counts,
                )
                _emit_nv_table(
                    all_split,
                    table_key="nv_vr_2026_county_split",
                    paths=paths_c,
                    source_urls=[NV_SOS_VR_2026_INDEX_URL],
                    raw_sha256=vr_shas,
                    artifacts=artifacts,
                    receipts=receipts,
                    odcs_contracts=odcs_contracts,
                    row_counts=row_counts,
                )

    logger.success(f"Built NV state_admin mail/provisional/VR artifacts: {row_counts}")
    return NvMailBuildResult(
        paths_tier_a=paths_a,
        paths_tier_c=paths_c,
        artifacts=artifacts,
        receipts=receipts,
        odcs_contracts=odcs_contracts,
        row_counts=row_counts,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Normalize NV VIVID mail/cure, Washoe provisional CSV, and NV 2026 VR Excels."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument(
        "--vivid-dir", type=Path, default=None, help="Local directory holding NV VIVID JSON seeds."
    )
    parser.add_argument(
        "--vr-2026-dir", type=Path, default=None, help="Local directory holding NV 2026 VR Excels."
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Read cached raw files offline with zero HTTP requests.",
    )
    args = parser.parse_args(argv)
    build_nv_mail(
        args.data_dir,
        vivid_dir=args.vivid_dir,
        vr_2026_dir=args.vr_2026_dir,
        offline=args.skip_downloads,
    )


if __name__ == "__main__":
    main()


__all__ = [
    "CONNECTOR_NAME",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "NV_COUNTY_NAME_TO_FIPS",
    "NV_SOS_VR_2026_INDEX_URL",
    "NV_VALID_FIPS",
    "NV_VIVID_BALLOT_SEED_URL",
    "NV_VIVID_DAILY_TURNOUT_SCHEMA",
    "NV_VIVID_MAIL_CURE_SCHEMA",
    "NV_VIVID_TURNOUT_SEED_URL",
    "NV_VR_2026_AD_SCHEMA",
    "NV_VR_2026_COUNTY_SPLIT_SCHEMA",
    "NV_WASHOE_PROVISIONAL_SCHEMA",
    "NV_WASHOE_PROVISIONAL_URL",
    "SUBDIR",
    "TIER_A",
    "TIER_C",
    "NvMailBuildResult",
    "build_nv_mail",
    "main",
    "map_nv_county_to_fips",
    "parse_nv_vivid_ballot_seed",
    "parse_nv_vivid_turnout_seed",
    "parse_nv_vr_2026_workbook",
    "parse_nv_washoe_provisional_csv",
]
