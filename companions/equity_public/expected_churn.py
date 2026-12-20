"""IRS SOI County Migration (Tier A) + CDC WONDER 18+ Mortality (Tier C) -> Expected-Churn Ceilings.

Powers Mart 3's residualized NVRA list-maintenance / purge detector by combining two independent
demographic churn channels at ``(county_fips_2022, Year)`` grain:

1. **IRS SOI County-to-County Migration (``2016-2024``, cycles ``1617``..``2324``):**
   - Zero-key downloads from ``https://www.irs.gov/pub/irs-soi/countyoutflow{yy1}{yy2}.csv`` and
     ``countyinflow{yy1}{yy2}.csv``.
   - **Encoding trap guard:** ``2324`` files carry a UTF-8 BOM (``utf-8-sig``) whereas ``2122`` /
     ``2223`` use ``latin-1`` (e.g., ``Doña Ana County`` crashes strict UTF-8 decoding). Every file
     is decoded with ``utf-8-sig`` and clean fallback to ``latin-1``.
   - Extracts exact IRS summary codes (``96/000`` Total Migration US+Foreign, ``97/000`` US,
     ``97/001`` Same State, ``97/003`` Different State, ``98/000`` Foreign, plus non-migrant
     ``y1 == y2``), skips statewide ``countyfips == '000'`` rows, masks IRS ``-1`` suppression
     sentinels to null, and computes ``implied_out_migration_rate``.
2. **CDC WONDER Provisional Adult 18+ Mortality TSV (``2018-2026``):**
   - Reads a user/environment-supplied local CDC WONDER TSV export (zero hardcoded host paths!).
   - Strips the CDC WONDER ``"---"`` metadata/caveat footer block, skips summary ``Notes`` rows,
     handles ``"Suppressed"`` / ``"Unreliable"`` cells cleanly, flags provisional & partial years,
     and normalizes 5-digit ``county_fips_2022`` + ``Year`` + ``deaths_18plus``.
3. **Expected-Churn Ceiling Combiner:**
   - Joins county IRS out-migration + CDC 18+ deaths + optional county CVAP/population denominator
     to emit ``expected_churn_county_year.parquet`` (``expected_natural_churn_count``,
     ``expected_natural_churn_rate``, ``migration_outflow_count``, ``adult_deaths_count``).
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
import csv
from dataclasses import dataclass
import io
from pathlib import Path
import re
from typing import Any

import httpx
from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa

from companions.common import (
    CompanionPaths,
    ConnectorTier,
    EntityGrain,
    fetch_with_content_guard,
    paths_for,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from eavs.fips import STATE_FIPS_TO_ABBR, load_historical_overrides
from eavs.io import apply_arrow_schema, file_sha256, parse_nonneg_int

CONNECTOR_NAME: str = "equity_public_expected_churn"
CONNECTOR_TIER: ConnectorTier = "A"
CDC_WONDER_TIER: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "equity_public/expected_churn"

IRS_SOI_BASE_URL: str = "https://www.irs.gov/pub/irs-soi"
ALL_IRS_MIGRATION_CYCLES: tuple[str, ...] = (
    "1617",
    "1718",
    "1819",
    "1920",
    "2021",
    "2122",
    "2223",
    "2324",
)
DEFAULT_IRS_MIGRATION_CYCLES: tuple[str, ...] = ("2122", "2223", "2324")

IRS_MIGRATION_PARQUET_FILENAME: str = "irs_soi_county_migration.parquet"
CDC_MORTALITY_PARQUET_FILENAME: str = "cdc_wonder_adult_mortality.parquet"
EXPECTED_CHURN_PARQUET_FILENAME: str = "expected_churn_county_year.parquet"

_IRS_NON_COUNTY_STATE_CODES: frozenset[str] = frozenset({"57", "58", "59", "96", "97", "98"})
_CYCLE_RE = re.compile(r"^(\d{2})(\d{2})$")
_YEAR_4DIGIT_RE = re.compile(r"\b(19\d{2}|20\d{2})\b")

IRS_SOI_MIGRATION_SCHEMA: pa.Schema = pa.schema(
    [
        ("county_fips_2022", pa.string()),
        ("state_fips", pa.string()),
        ("State_Abbr", pa.string()),
        ("irs_cycle", pa.string()),
        ("from_year", pa.int64()),
        ("Year", pa.int64()),
        ("nonmigrant_returns", pa.int64()),
        ("nonmigrant_exemptions", pa.int64()),
        ("nonmigrant_agi_thousands", pa.int64()),
        ("outflow_returns", pa.int64()),
        ("outflow_exemptions", pa.int64()),
        ("outflow_agi_thousands", pa.int64()),
        ("outflow_us_returns", pa.int64()),
        ("outflow_us_exemptions", pa.int64()),
        ("outflow_same_state_returns", pa.int64()),
        ("outflow_same_state_exemptions", pa.int64()),
        ("outflow_diff_state_returns", pa.int64()),
        ("outflow_diff_state_exemptions", pa.int64()),
        ("outflow_foreign_returns", pa.int64()),
        ("outflow_foreign_exemptions", pa.int64()),
        ("inflow_returns", pa.int64()),
        ("inflow_exemptions", pa.int64()),
        ("inflow_agi_thousands", pa.int64()),
        ("inflow_us_returns", pa.int64()),
        ("inflow_us_exemptions", pa.int64()),
        ("inflow_foreign_returns", pa.int64()),
        ("inflow_foreign_exemptions", pa.int64()),
        ("base_returns", pa.int64()),
        ("base_exemptions", pa.int64()),
        ("net_migration_returns", pa.int64()),
        ("net_migration_exemptions", pa.int64()),
        ("implied_out_migration_rate", pa.float64()),
        ("implied_out_migration_exemption_rate", pa.float64()),
        ("implied_in_migration_rate", pa.float64()),
    ]
)

CDC_WONDER_MORTALITY_SCHEMA: pa.Schema = pa.schema(
    [
        ("county_fips_2020", pa.string()),
        ("state_fips", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_name", pa.string()),
        ("Year", pa.int64()),
        ("year_label", pa.string()),
        ("deaths_18plus", pa.int64()),
        ("is_suppressed", pa.bool_()),
        ("is_unreliable", pa.bool_()),
        ("is_provisional", pa.bool_()),
        ("is_partial_year", pa.bool_()),
    ]
)

EXPECTED_CHURN_COUNTY_YEAR_SCHEMA: pa.Schema = pa.schema(
    [
        ("county_fips_2022", pa.string()),
        ("state_fips", pa.string()),
        ("State_Abbr", pa.string()),
        ("Year", pa.int64()),
        ("irs_cycle", pa.string()),
        ("irs_outflow_returns", pa.int64()),
        ("irs_outflow_exemptions", pa.int64()),
        ("irs_nonmigrant_returns", pa.int64()),
        ("irs_base_exemptions", pa.int64()),
        ("implied_out_migration_rate", pa.float64()),
        ("cvap_denominator", pa.int64()),
        ("denominator_population", pa.float64()),
        ("denominator_source", pa.string()),
        ("migration_outflow_count", pa.float64()),
        ("adult_deaths_count", pa.float64()),
        ("expected_natural_churn_count", pa.float64()),
        ("expected_natural_churn_rate", pa.float64()),
        ("expected_mortality_rate", pa.float64()),
        ("churn_components_complete", pa.bool_()),
        ("is_mortality_suppressed", pa.bool_()),
        ("is_mortality_provisional", pa.bool_()),
        ("is_mortality_partial_year", pa.bool_()),
        ("ct_bitemporal_unbridged", pa.bool_()),
        ("mortality_geo_bridge_method", pa.string()),
    ]
)

_DIM_STATE_FK = RelationshipSpec(
    from_columns=("State_Abbr",),
    to_dataset="dim_state",
    to_columns=("State_Abbr",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="Foreign key to single-PK dim_state.",
)
_DIM_COUNTY_2022_FK = RelationshipSpec(
    from_columns=("county_fips_2022",),
    to_dataset="dim_county_2022",
    to_columns=("county_fips_2022",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="Foreign key to single-PK dim_county_2022.",
)
_DIM_COUNTY_2020_FK = RelationshipSpec(
    from_columns=("county_fips_2020",),
    to_dataset="dim_county_2020",
    to_columns=("county_fips_2020",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="Foreign key to single-PK dim_county_2020.",
)
_CT_LEGACY_FIPS: frozenset[str] = frozenset(
    {"09001", "09003", "09005", "09007", "09009", "09011", "09013", "09015"}
)
_CT_PLANNING_REGION_FIPS: frozenset[str] = frozenset(
    {"09110", "09120", "09130", "09140", "09150", "09160", "09170", "09180", "09190"}
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "irs_soi_county_migration": DatasetSpec(
        dataset_id="equity_public_irs_soi_county_migration",
        table_name="irs_soi_county_migration",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("county_fips_2022", "Year"),
        relationships=(_DIM_COUNTY_2022_FK, _DIM_STATE_FK),
        concept_tags={"Year": "calendar-year", "state_fips": "state-fips"},
        physical_name=IRS_MIGRATION_PARQUET_FILENAME,
        description=(
            "IRS Statistics of Income (SOI) county-level annual migration inflows, outflows, "
            "non-migrants, and implied out-migration rates (2016-2024 tax cycles)."
        ),
        caveats=(
            "IRS SOI migration reflects tax-filing households (returns n1) and exemptions (n2), "
            "under-representing non-filers; IRS -1 suppression sentinels are masked to null.",
            "Files across cycles mix UTF-8-SIG (2324) and Latin-1 (2122/2223) encodings.",
        ),
        tags=("equity_public", "irs_soi", "migration"),
    ),
    "cdc_wonder_adult_mortality": DatasetSpec(
        dataset_id="equity_public_cdc_wonder_adult_mortality",
        table_name="cdc_wonder_adult_mortality",
        tier=CDC_WONDER_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("county_fips_2020", "Year"),
        relationships=(_DIM_COUNTY_2020_FK, _DIM_STATE_FK),
        concept_tags={"Year": "calendar-year", "state_fips": "state-fips"},
        physical_name=CDC_MORTALITY_PARQUET_FILENAME,
        description=(
            "CDC WONDER county-by-year adult (age 18+) mortality counts parsed from local "
            "WONDER TSV export with footer stripping and Suppressed/Unreliable handling."
        ),
        caveats=(
            "CDC WONDER Provisional Mortality reports Connecticut using legacy 2020 county FIPS "
            "(09001-09015) and Oglala Lakota SD using legacy 46113 across 2018-2026 rather than "
            "2022+ Planning Regions (09110-09190) / 46102; county key is county_fips_2020 "
            "(urn:ddk:geography:concept:county-fips-2020); bridge via bridge_county_2020_2022.",
            "2025 is provisional and 2026 is provisional and partial; cells with <10 deaths "
            "may be suppressed or omitted by WONDER confidentiality rules.",
        ),
        tags=("equity_public", "cdc_wonder", "mortality"),
    ),
    "expected_churn_county_year": DatasetSpec(
        dataset_id="equity_public_expected_churn_county_year",
        table_name="expected_churn_county_year",
        tier=CDC_WONDER_TIER,
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        primary_key=("county_fips_2022", "Year"),
        relationships=(_DIM_COUNTY_2022_FK, _DIM_STATE_FK),
        concept_tags={
            "Year": "calendar-year",
            "state_fips": "state-fips",
            "cvap_denominator": "cvap-adult-citizen",
        },
        physical_name=EXPECTED_CHURN_PARQUET_FILENAME,
        description=(
            "Expected natural adult voter-roll churn ceiling combining Tier A county IRS "
            "out-migration and Tier C CDC WONDER adult (18+) mortality scaled against CVAP/base "
            "population to support Mart 3 residualized NVRA purge anomaly detection."
        ),
        caveats=(
            "Written under Tier C (companions_local/) because it combines Tier A IRS SOI with "
            "Tier C local CDC WONDER mortality.",
            "Bridges 1:1 historical county FIPS renames/merges (e.g. Shannon 46113 -> Oglala "
            "Lakota 46102, Bedford City 51515 -> 51019) via historical_geo_overrides.csv and "
            "never aliases CT legacy county_fips_2020 (09001-09015) into county_fips_2022; CT "
            "mortality is either allocated via an explicit ct_bridge_df or flagged "
            "ct_bitemporal_unbridged=True.",
            "When cvap_denominator is supplied, migration_outflow_count scales "
            "implied_out_migration_rate * cvap_denominator; otherwise falls back to IRS "
            "outflow_exemptions (recorded in denominator_source).",
            "expected_natural_churn_count requires both migration and mortality channels "
            "(churn_components_complete=True) so partial years do not understate ceilings.",
        ),
        tags=("equity_public", "expected_churn", "mart3"),
    ),
}


@dataclass(frozen=True)
class ExpectedChurnBuildResult:
    """Outputs and diagnostics from :func:`run_expected_churn`."""

    paths: CompanionPaths
    cdc_paths: CompanionPaths
    irs_parquet: Path
    irs_receipt: Path
    cdc_parquet: Path | None
    cdc_receipt: Path | None
    expected_churn_parquet: Path
    expected_churn_receipt: Path
    irs_rows: int
    cdc_rows: int
    expected_churn_rows: int


def parse_irs_cycle(cycle: str) -> tuple[str, int, int]:
    """Validate an IRS SOI migration cycle string (e.g. ``'2324'``) -> ``('2324', 2023, 2024)``."""
    clean = str(cycle).strip()
    match = _CYCLE_RE.match(clean)
    if match is None:
        raise ValueError(
            f"Invalid IRS SOI migration cycle {cycle!r}; expected 4 digits like '2324'."
        )
    y1 = 2000 + int(match.group(1))
    y2 = 2000 + int(match.group(2))
    if y2 != y1 + 1:
        raise ValueError(f"IRS SOI migration cycle must span consecutive years, got {cycle!r}.")
    return clean, y1, y2


def irs_outflow_url(cycle: str, *, base_url: str = IRS_SOI_BASE_URL) -> str:
    clean, _, _ = parse_irs_cycle(cycle)
    return f"{base_url.rstrip('/')}/countyoutflow{clean}.csv"


def irs_inflow_url(cycle: str, *, base_url: str = IRS_SOI_BASE_URL) -> str:
    clean, _, _ = parse_irs_cycle(cycle)
    return f"{base_url.rstrip('/')}/countyinflow{clean}.csv"


def decode_irs_bytes(raw_bytes: bytes) -> tuple[str, str]:
    """Decode IRS SOI CSV bytes with ``utf-8-sig`` first and clean fallback to ``latin-1``."""
    try:
        return raw_bytes.decode("utf-8-sig"), "utf-8-sig"
    except UnicodeDecodeError:
        text = raw_bytes.decode("latin-1")
        if text.startswith("\ufeff"):
            text = text[1:]
        return text, "latin-1"


def _parse_irs_int(raw_val: str, *, allow_negative_agi: bool = False) -> int | None:
    text = raw_val.strip().replace(",", "")
    if not text:
        return None
    try:
        val = int(text)
    except ValueError:
        try:
            fval = float(text)
        except ValueError:
            return None
        if not np.isfinite(fval):
            return None
        val = int(round(fval))
    # IRS uses -1 for suppressed cells across n1, n2, and agi.
    if val == -1:
        return None
    if not allow_negative_agi and val < 0:
        return None
    return val


def _norm_fips_part(raw_val: str, width: int) -> str | None:
    text = raw_val.strip()
    if text.endswith(".0"):
        text = text[:-2]
    digits = re.sub(r"\D", "", text)
    if not digits or len(digits) > width:
        return None
    return digits.zfill(width)


def parse_irs_soi_cycle_files(
    cycle: str,
    *,
    outflow_path: Path,
    inflow_path: Path | None = None,
) -> pd.DataFrame:
    """Parse one IRS SOI cycle's outflow (+ optional inflow) CSVs into county-year migration."""
    clean_cycle, from_year, to_year = parse_irs_cycle(cycle)
    records: dict[str, dict[str, Any]] = {}

    def _get_rec(county5: str) -> dict[str, Any]:
        rec = records.get(county5)
        if rec is None:
            st = county5[:2]
            rec = {
                "county_fips_2022": county5,
                "state_fips": st,
                "State_Abbr": STATE_FIPS_TO_ABBR.get(st),
                "irs_cycle": clean_cycle,
                "from_year": from_year,
                "Year": to_year,
                "nonmigrant_returns": None,
                "nonmigrant_exemptions": None,
                "nonmigrant_agi_thousands": None,
                "outflow_returns": None,
                "outflow_exemptions": None,
                "outflow_agi_thousands": None,
                "outflow_us_returns": None,
                "outflow_us_exemptions": None,
                "outflow_same_state_returns": None,
                "outflow_same_state_exemptions": None,
                "outflow_diff_state_returns": None,
                "outflow_diff_state_exemptions": None,
                "outflow_foreign_returns": None,
                "outflow_foreign_exemptions": None,
                "inflow_returns": None,
                "inflow_exemptions": None,
                "inflow_agi_thousands": None,
                "inflow_us_returns": None,
                "inflow_us_exemptions": None,
                "inflow_foreign_returns": None,
                "inflow_foreign_exemptions": None,
            }
            records[county5] = rec
        return rec

    def _read_irs_table(path: Path, *, direction: str) -> None:
        text, _enc = decode_irs_bytes(Path(path).read_bytes())
        reader = csv.reader(io.StringIO(text, newline=""))
        header = next(reader, None)
        if not header:
            raise ValueError(f"Empty IRS SOI {direction} CSV: {path}")
        idx = {col.strip().lower(): i for i, col in enumerate(header)}
        required = {"y1_statefips", "y1_countyfips", "y2_statefips", "y2_countyfips", "n1", "n2"}
        missing = sorted(required - set(idx))
        if missing:
            raise ValueError(f"IRS SOI {direction} CSV {path} missing columns: {missing}.")

        i_y1s = idx["y1_statefips"]
        i_y1c = idx["y1_countyfips"]
        i_y2s = idx["y2_statefips"]
        i_y2c = idx["y2_countyfips"]
        i_n1 = idx["n1"]
        i_n2 = idx["n2"]
        i_agi = idx.get("agi")
        min_len = max(i_y1s, i_y1c, i_y2s, i_y2c, i_n1, i_n2) + 1

        for row in reader:
            if not row or len(row) < min_len:
                continue
            y1s = _norm_fips_part(row[i_y1s], 2)
            y1c = _norm_fips_part(row[i_y1c], 3)
            y2s = _norm_fips_part(row[i_y2s], 2)
            y2c = _norm_fips_part(row[i_y2c], 3)
            if not (y1s and y1c and y2s and y2c):
                continue

            if direction == "outflow":
                focal_s, focal_c = y1s, y1c
                other_s, other_c = y2s, y2c
            else:
                focal_s, focal_c = y2s, y2c
                other_s, other_c = y1s, y1c

            # Skip state totals (countyfips == '000') and non-county summary origins/destinations.
            if focal_c == "000" or focal_s in _IRS_NON_COUNTY_STATE_CODES:
                continue
            county5 = focal_s + focal_c

            n1 = _parse_irs_int(row[i_n1])
            n2 = _parse_irs_int(row[i_n2])
            agi = (
                _parse_irs_int(row[i_agi], allow_negative_agi=True)
                if (i_agi is not None and i_agi < len(row))
                else None
            )

            if other_s == focal_s and other_c == focal_c:
                rec = _get_rec(county5)
                if rec["nonmigrant_returns"] is None:
                    rec["nonmigrant_returns"] = n1
                if rec["nonmigrant_exemptions"] is None:
                    rec["nonmigrant_exemptions"] = n2
                if rec["nonmigrant_agi_thousands"] is None:
                    rec["nonmigrant_agi_thousands"] = agi
            elif other_s == "96" and other_c == "000":
                rec = _get_rec(county5)
                if direction == "outflow":
                    rec["outflow_returns"] = n1
                    rec["outflow_exemptions"] = n2
                    rec["outflow_agi_thousands"] = agi
                else:
                    rec["inflow_returns"] = n1
                    rec["inflow_exemptions"] = n2
                    rec["inflow_agi_thousands"] = agi
            elif other_s == "97" and other_c == "000":
                rec = _get_rec(county5)
                if direction == "outflow":
                    rec["outflow_us_returns"] = n1
                    rec["outflow_us_exemptions"] = n2
                else:
                    rec["inflow_us_returns"] = n1
                    rec["inflow_us_exemptions"] = n2
            elif direction == "outflow" and other_s == "97" and other_c == "001":
                rec = _get_rec(county5)
                rec["outflow_same_state_returns"] = n1
                rec["outflow_same_state_exemptions"] = n2
            elif direction == "outflow" and other_s == "97" and other_c == "003":
                rec = _get_rec(county5)
                rec["outflow_diff_state_returns"] = n1
                rec["outflow_diff_state_exemptions"] = n2
            elif other_s == "98" and other_c == "000":
                rec = _get_rec(county5)
                if direction == "outflow":
                    rec["outflow_foreign_returns"] = n1
                    rec["outflow_foreign_exemptions"] = n2
                else:
                    rec["inflow_foreign_returns"] = n1
                    rec["inflow_foreign_exemptions"] = n2

    _read_irs_table(outflow_path, direction="outflow")
    if inflow_path is not None:
        _read_irs_table(inflow_path, direction="inflow")

    rows: list[dict[str, Any]] = []
    for county5 in sorted(records):
        rec = records[county5]
        nm_r = rec["nonmigrant_returns"]
        nm_e = rec["nonmigrant_exemptions"]
        out_r = rec["outflow_returns"]
        out_e = rec["outflow_exemptions"]
        in_r = rec["inflow_returns"]
        in_e = rec["inflow_exemptions"]

        base_r = (nm_r + out_r) if (nm_r is not None and out_r is not None) else None
        base_e = (nm_e + out_e) if (nm_e is not None and out_e is not None) else None
        in_base_r = (nm_r + in_r) if (nm_r is not None and in_r is not None) else None

        rec["base_returns"] = base_r
        rec["base_exemptions"] = base_e
        rec["net_migration_returns"] = (
            (in_r - out_r) if (in_r is not None and out_r is not None) else None
        )
        rec["net_migration_exemptions"] = (
            (in_e - out_e) if (in_e is not None and out_e is not None) else None
        )
        rec["implied_out_migration_rate"] = (
            float(out_r) / float(base_r)
            if (out_r is not None and base_r and base_r > 0)
            else np.nan
        )
        rec["implied_out_migration_exemption_rate"] = (
            float(out_e) / float(base_e)
            if (out_e is not None and base_e and base_e > 0)
            else np.nan
        )
        rec["implied_in_migration_rate"] = (
            float(in_r) / float(in_base_r)
            if (in_r is not None and in_base_r and in_base_r > 0)
            else np.nan
        )
        rows.append(rec)

    return apply_arrow_schema(pd.DataFrame(rows), IRS_SOI_MIGRATION_SCHEMA)


def parse_cdc_wonder_tsv(tsv_path: Path) -> pd.DataFrame:
    """Parse local CDC WONDER adult 18+ mortality TSV, stripping ``---`` footer & Suppressed."""
    source_path = Path(tsv_path)
    text, _enc = decode_irs_bytes(source_path.read_bytes())
    reader = csv.reader(io.StringIO(text, newline=""), delimiter="\t")
    header = next(reader, None)
    if not header:
        raise ValueError(f"Empty CDC WONDER TSV: {source_path}")

    norm_cols = [col.strip().lower() for col in header]
    notes_idx: int | None = norm_cols.index("notes") if "notes" in norm_cols else None

    county_code_idx: int | None = None
    county_name_idx: int | None = None
    year_code_idx: int | None = None
    year_label_idx: int | None = None
    deaths_idx: int | None = None

    for i, col in enumerate(norm_cols):
        if "county" in col and "code" in col and county_code_idx is None:
            county_code_idx = i
        elif "county" in col and "code" not in col and county_name_idx is None:
            county_name_idx = i
        elif col == "year code":
            year_code_idx = i
        elif col == "year":
            year_label_idx = i
        elif col == "deaths":
            deaths_idx = i

    if county_code_idx is None:
        raise ValueError(
            f"CDC WONDER TSV {source_path} missing county code column; header={header!r}."
        )
    if year_code_idx is None and year_label_idx is None:
        raise ValueError(
            f"CDC WONDER TSV {source_path} missing Year / Year Code column; header={header!r}."
        )
    if deaths_idx is None:
        raise ValueError(f"CDC WONDER TSV {source_path} missing Deaths column; header={header!r}.")

    rows: list[dict[str, Any]] = []
    seen_keys: set[tuple[str, int]] = set()

    for row in reader:
        if not row:
            continue
        first_cell = row[0].strip()
        if first_cell == "---":
            break
        if notes_idx is not None and notes_idx < len(row):
            note_val = row[notes_idx].strip()
            if note_val == "---":
                break
            if note_val != "":
                # Skip CDC WONDER "Total" or footnote rows.
                continue

        if len(row) <= max(county_code_idx, deaths_idx):
            continue

        raw_fips = row[county_code_idx].strip()
        if not raw_fips:
            continue
        fips5 = _norm_fips_part(raw_fips, 5)
        if fips5 is None:
            continue

        raw_yr_label = (
            row[year_label_idx].strip()
            if (year_label_idx is not None and year_label_idx < len(row))
            else ""
        )
        raw_yr_code = (
            row[year_code_idx].strip()
            if (year_code_idx is not None and year_code_idx < len(row))
            else raw_yr_label
        )
        yr_match = _YEAR_4DIGIT_RE.search(raw_yr_code) or _YEAR_4DIGIT_RE.search(raw_yr_label)
        if yr_match is None:
            continue
        year_val = int(yr_match.group(1))

        key = (fips5, year_val)
        if key in seen_keys:
            raise ValueError(
                f"Duplicate CDC WONDER (county_fips_2020, Year) key {key!r} in {source_path}."
            )
        seen_keys.add(key)

        raw_deaths = row[deaths_idx].strip()
        low_deaths = raw_deaths.lower()
        is_suppressed = low_deaths == "suppressed"
        is_unreliable = low_deaths == "unreliable"
        deaths_val: int | None = None
        if raw_deaths and not is_suppressed and not is_unreliable:
            cleaned_d = raw_deaths.replace(",", "")
            if cleaned_d.isdigit():
                deaths_val = int(cleaned_d)

        low_yr_label = (raw_yr_label or raw_yr_code).lower()
        is_provisional = "provisional" in low_yr_label
        is_partial = "partial" in low_yr_label

        st_fips = fips5[:2]
        cty_name = (
            row[county_name_idx].strip() or None
            if (county_name_idx is not None and county_name_idx < len(row))
            else None
        )
        rows.append(
            {
                "county_fips_2020": fips5,
                "state_fips": st_fips,
                "State_Abbr": STATE_FIPS_TO_ABBR.get(st_fips),
                "county_name": cty_name,
                "Year": year_val,
                "year_label": raw_yr_label or str(year_val),
                "deaths_18plus": deaths_val,
                "is_suppressed": is_suppressed,
                "is_unreliable": is_unreliable,
                "is_provisional": is_provisional,
                "is_partial_year": is_partial,
            }
        )

    df = apply_arrow_schema(pd.DataFrame(rows), CDC_WONDER_MORTALITY_SCHEMA)
    if not df.empty:
        df = df.sort_values(["county_fips_2020", "Year"], kind="mergesort").reset_index(drop=True)
    return df


def _load_cvap_denominator_map(
    cvap_df_or_path: pd.DataFrame | Path | None,
) -> dict[str, int]:
    """Extract ``county_fips_2022 -> adult citizen population`` map from DataFrame or Parquet."""
    if cvap_df_or_path is None:
        return {}
    df = (
        pd.read_parquet(Path(cvap_df_or_path))
        if isinstance(cvap_df_or_path, (Path, str))
        else cvap_df_or_path
    )
    if df.empty:
        return {}
    work = df.copy()
    if "lnnumber" in work.columns:
        work = work.loc[pd.to_numeric(work["lnnumber"], errors="coerce") == 1]

    fips_col = next(
        (c for c in ("county_fips_2022", "county_fips", "geo_fips") if c in work.columns),
        None,
    )
    val_col = next(
        (
            c
            for c in ("total_cvap_est", "cvap_5yr_est", "cvap_est", "cvap_denominator")
            if c in work.columns
        ),
        None,
    )
    if fips_col is None or val_col is None:
        raise ValueError(
            f"CVAP denominator input missing county FIPS or CVAP estimate column: "
            f"cols={list(work.columns)}."
        )

    out: dict[str, int] = {}
    int64_max = (1 << 63) - 1
    for fips_raw, est_raw in zip(work[fips_col].tolist(), work[val_col].tolist(), strict=True):
        if fips_raw is None or pd.isna(fips_raw):
            continue
        fips5 = _norm_fips_part(str(fips_raw), 5)
        if not fips5 or est_raw is None or pd.isna(est_raw):
            continue
        if isinstance(est_raw, (bool, np.bool_)):
            raise ValueError(
                f"CVAP denominator for {fips5!r} must be an exact integer count, got {est_raw!r}."
            )
        if isinstance(est_raw, (int, np.integer)):
            ival = int(est_raw)
            if ival <= 0:
                continue
            if ival > int64_max:
                raise ValueError(f"CVAP denominator for {fips5!r} exceeds int64 range: {ival!r}.")
            out[fips5] = ival
            continue
        if isinstance(est_raw, (float, np.floating)):
            if not np.isfinite(est_raw) or est_raw <= 0:
                continue
        ival = parse_nonneg_int(est_raw, field_name="cvap_denominator", context=f"county {fips5}")
        if ival is None or ival <= 0:
            continue
        if ival > int64_max:
            raise ValueError(f"CVAP denominator for {fips5!r} exceeds int64 range: {ival!r}.")
        out[fips5] = ival
    return out


def _historical_county_rename_map() -> dict[str, str]:
    """Return 1:1 2020->2022 county FIPS rename/merge map (e.g. 46113->46102, 51515->51019)."""
    overrides = load_historical_overrides()
    out: dict[str, str] = {}
    for rec in overrides.to_dict(orient="records"):
        c20 = str(rec.get("county_fips_2020") or "").strip()
        c22 = str(rec.get("county_fips_2022") or "").strip()
        if len(c20) == 5 and c20.isdigit() and len(c22) == 5 and c22.isdigit() and c20 != c22:
            out[c20] = c22
    return out


def _bridge_cdc_mortality_to_2022(
    cdc_df: pd.DataFrame,
    *,
    ct_bridge_df: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Bridge CDC WONDER ``county_fips_2020`` mortality onto ``county_fips_2022`` cleanly.

    - Applies exact 1:1 historical county renames/merges (``46113 -> 46102``, ``51515 -> 51019``).
    - Never aliases CT legacy counties (``09001-09015``) as ``county_fips_2022``:
      allocates via ``ct_bridge_df`` shares when provided, otherwise excludes unbridged legacy CT
      rows so downstream CT Planning Regions (``09110-09190``) are explicitly marked
      ``ct_bitemporal_unbridged=True``.
    """
    cdc_fips_col = (
        "county_fips_2020" if "county_fips_2020" in cdc_df.columns else "county_fips_2022"
    )
    rename_map = _historical_county_rename_map()

    non_ct_acc: dict[tuple[str, int], dict[str, Any]] = {}
    ct_legacy_by_yr: dict[int, dict[str, dict[str, Any]]] = {}

    for rec in cdc_df.to_dict(orient="records"):
        raw_f = rec.get(cdc_fips_col)
        raw_yr = rec.get("Year")
        if raw_f is None or pd.isna(raw_f) or raw_yr is None or pd.isna(raw_yr):
            continue
        fips20 = _norm_fips_part(str(raw_f), 5)
        if not fips20:
            continue
        yr = int(raw_yr)
        d_raw = rec.get("deaths_18plus")
        deaths_val = None if (d_raw is None or pd.isna(d_raw)) else float(d_raw)
        is_supp = bool(rec.get("is_suppressed") if not pd.isna(rec.get("is_suppressed")) else False)
        is_prov = bool(
            rec.get("is_provisional") if not pd.isna(rec.get("is_provisional")) else False
        )
        is_part = bool(
            rec.get("is_partial_year") if not pd.isna(rec.get("is_partial_year")) else False
        )

        if fips20 in _CT_LEGACY_FIPS:
            ct_legacy_by_yr.setdefault(yr, {})[fips20] = {
                "deaths": deaths_val,
                "is_suppressed": is_supp,
                "is_provisional": is_prov,
                "is_partial_year": is_part,
            }
            continue

        fips22 = rename_map.get(fips20, fips20)
        method = "renamed_1to1" if fips22 != fips20 else "exact_1to1"
        key = (fips22, yr)
        cur = non_ct_acc.get(key)
        if cur is None:
            non_ct_acc[key] = {
                "county_fips_2022": fips22,
                "Year": yr,
                "adult_deaths_count": deaths_val,
                "is_mortality_suppressed": is_supp,
                "is_mortality_provisional": is_prov,
                "is_mortality_partial_year": is_part,
                "ct_bitemporal_unbridged": False,
                "mortality_geo_bridge_method": method,
                "_any_missing": deaths_val is None,
            }
        else:
            cur["is_mortality_suppressed"] = cur["is_mortality_suppressed"] or is_supp
            cur["is_mortality_provisional"] = cur["is_mortality_provisional"] or is_prov
            cur["is_mortality_partial_year"] = cur["is_mortality_partial_year"] or is_part
            if method == "renamed_1to1":
                cur["mortality_geo_bridge_method"] = "renamed_1to1"
            if deaths_val is None or cur["_any_missing"]:
                cur["_any_missing"] = True
                cur["adult_deaths_count"] = None
            else:
                cur["adult_deaths_count"] = float(cur["adult_deaths_count"]) + deaths_val

    bridged_rows: list[dict[str, Any]] = []
    for cur in non_ct_acc.values():
        cur.pop("_any_missing", None)
        bridged_rows.append(cur)

    # Optionally allocate CT legacy counties (09001-09015) onto 2022 Planning Regions (09110-09190)
    if ct_legacy_by_yr and ct_bridge_df is not None and not ct_bridge_df.empty:
        share_col = next(
            (
                c
                for c in (
                    "voter_share_of_2020_county",
                    "vap_share_of_2020_county",
                    "town_share_of_2020_county",
                    "weight_share",
                )
                if c in ct_bridge_df.columns
            ),
            None,
        )
        if share_col is not None and {"county_fips_2020", "county_fips_2022"}.issubset(
            ct_bridge_df.columns
        ):
            pr_to_parts: dict[str, list[tuple[str, float]]] = {}
            for brec in ct_bridge_df.to_dict(orient="records"):
                c20 = _norm_fips_part(str(brec.get("county_fips_2020") or ""), 5)
                c22 = _norm_fips_part(str(brec.get("county_fips_2022") or ""), 5)
                sh_raw = brec.get(share_col)
                if (
                    c20 in _CT_LEGACY_FIPS
                    and c22 in _CT_PLANNING_REGION_FIPS
                    and sh_raw is not None
                    and not pd.isna(sh_raw)
                ):
                    sh_val = float(sh_raw)
                    if np.isfinite(sh_val) and sh_val > 0.0:
                        pr_to_parts.setdefault(c22, []).append((c20, sh_val))

            for yr, leg_map in sorted(ct_legacy_by_yr.items()):
                for pr_fips, parts in sorted(pr_to_parts.items()):
                    if not parts:
                        continue
                    alloc = 0.0
                    complete_parts = True
                    any_supp = False
                    any_prov = False
                    any_part = False
                    for c20, sh_val in parts:
                        entry = leg_map.get(c20)
                        if entry is None or entry["deaths"] is None:
                            complete_parts = False
                            if entry is not None and entry["is_suppressed"]:
                                any_supp = True
                            continue
                        alloc += float(entry["deaths"]) * sh_val
                        any_supp = any_supp or bool(entry["is_suppressed"])
                        any_prov = any_prov or bool(entry["is_provisional"])
                        any_part = any_part or bool(entry["is_partial_year"])
                    bridged_rows.append(
                        {
                            "county_fips_2022": pr_fips,
                            "Year": yr,
                            "adult_deaths_count": alloc if complete_parts else None,
                            "is_mortality_suppressed": any_supp,
                            "is_mortality_provisional": any_prov,
                            "is_mortality_partial_year": any_part,
                            "ct_bitemporal_unbridged": False,
                            "mortality_geo_bridge_method": "ct_bridge_allocated",
                        }
                    )

    if not bridged_rows:
        return pd.DataFrame(
            columns=[
                "county_fips_2022",
                "Year",
                "adult_deaths_count",
                "is_mortality_suppressed",
                "is_mortality_provisional",
                "is_mortality_partial_year",
                "ct_bitemporal_unbridged",
                "mortality_geo_bridge_method",
            ]
        )
    return pd.DataFrame(bridged_rows)


def build_expected_churn_ceilings(
    irs_df: pd.DataFrame,
    cdc_df: pd.DataFrame | None = None,
    *,
    cvap_denominator: pd.DataFrame | Path | None = None,
    ct_bridge_df: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Join IRS out-migration, bitemporally bridged CDC 18+ mortality, and CVAP denominator."""
    cvap_map = _load_cvap_denominator_map(cvap_denominator)

    irs_cols = [
        "county_fips_2022",
        "Year",
        "irs_cycle",
        "outflow_returns",
        "outflow_exemptions",
        "nonmigrant_returns",
        "base_exemptions",
        "implied_out_migration_rate",
    ]
    left = irs_df[irs_cols].copy() if not irs_df.empty else pd.DataFrame(columns=irs_cols)
    left = left.rename(
        columns={
            "outflow_returns": "irs_outflow_returns",
            "outflow_exemptions": "irs_outflow_exemptions",
            "nonmigrant_returns": "irs_nonmigrant_returns",
            "base_exemptions": "irs_base_exemptions",
        }
    )

    ct_legacy_years: set[int] = set()
    if cdc_df is not None and not cdc_df.empty:
        cdc_fips_col = (
            "county_fips_2020" if "county_fips_2020" in cdc_df.columns else "county_fips_2022"
        )
        ct_leg_mask = cdc_df[cdc_fips_col].astype("string").str.strip().isin(_CT_LEGACY_FIPS)
        if ct_leg_mask.any() and "Year" in cdc_df.columns:
            ct_legacy_years = {
                int(y)
                for y in pd.to_numeric(cdc_df.loc[ct_leg_mask, "Year"], errors="coerce").dropna()
            }
        right = _bridge_cdc_mortality_to_2022(cdc_df, ct_bridge_df=ct_bridge_df)
        merged = pd.merge(left, right, on=["county_fips_2022", "Year"], how="outer")
    else:
        merged = left.copy()
        merged["adult_deaths_count"] = np.nan
        merged["is_mortality_suppressed"] = False
        merged["is_mortality_provisional"] = False
        merged["is_mortality_partial_year"] = False
        merged["ct_bitemporal_unbridged"] = False
        merged["mortality_geo_bridge_method"] = "none"

    if merged.empty:
        return apply_arrow_schema(pd.DataFrame(), EXPECTED_CHURN_COUNTY_YEAR_SCHEMA)

    rows: list[dict[str, Any]] = []
    for rec in merged.to_dict(orient="records"):
        fips5 = str(rec["county_fips_2022"])
        st_fips = fips5[:2]
        out_rate = (
            float(rec["implied_out_migration_rate"])
            if rec.get("implied_out_migration_rate") is not None
            and not pd.isna(rec["implied_out_migration_rate"])
            else np.nan
        )
        irs_out_ex = (
            float(rec["irs_outflow_exemptions"])
            if rec.get("irs_outflow_exemptions") is not None
            and not pd.isna(rec["irs_outflow_exemptions"])
            else np.nan
        )
        irs_base_ex = (
            float(rec["irs_base_exemptions"])
            if rec.get("irs_base_exemptions") is not None
            and not pd.isna(rec["irs_base_exemptions"])
            else np.nan
        )
        deaths = (
            float(rec["adult_deaths_count"])
            if rec.get("adult_deaths_count") is not None and not pd.isna(rec["adult_deaths_count"])
            else np.nan
        )

        cvap_pop_int = cvap_map.get(fips5)
        if cvap_pop_int is not None and cvap_pop_int > 0:
            denom_pop = float(cvap_pop_int)
            denom_src = "cvap_scaled"
            mig_out_cnt = out_rate * denom_pop if np.isfinite(out_rate) else np.nan
        elif np.isfinite(irs_base_ex) and irs_base_ex > 0:
            denom_pop = irs_base_ex
            denom_src = "irs_exemptions_base"
            mig_out_cnt = irs_out_ex
        else:
            denom_pop = np.nan
            denom_src = "unavailable"
            mig_out_cnt = irs_out_ex if np.isfinite(irs_out_ex) else np.nan

        complete = bool(np.isfinite(mig_out_cnt) and np.isfinite(deaths))
        expected_churn_cnt = (mig_out_cnt + deaths) if complete else np.nan
        expected_churn_rate = (
            expected_churn_cnt / denom_pop
            if (complete and np.isfinite(denom_pop) and denom_pop > 0)
            else np.nan
        )
        mort_rate = (
            deaths / denom_pop
            if (np.isfinite(deaths) and np.isfinite(denom_pop) and denom_pop > 0)
            else np.nan
        )

        raw_method = rec.get("mortality_geo_bridge_method")
        bridge_method = None if (raw_method is None or pd.isna(raw_method)) else str(raw_method)
        rec_year = int(rec["Year"])
        is_ct_unbridged = bool(
            fips5 in _CT_PLANNING_REGION_FIPS
            and rec_year in ct_legacy_years
            and bridge_method != "ct_bridge_allocated"
            and not np.isfinite(deaths)
        )
        if bridge_method is None:
            bridge_method = "ct_unbridged" if is_ct_unbridged else "none"

        rows.append(
            {
                "county_fips_2022": fips5,
                "state_fips": st_fips,
                "State_Abbr": STATE_FIPS_TO_ABBR.get(st_fips),
                "Year": int(rec["Year"]),
                "irs_cycle": None if pd.isna(rec.get("irs_cycle")) else str(rec["irs_cycle"]),
                "irs_outflow_returns": (
                    None
                    if rec.get("irs_outflow_returns") is None or pd.isna(rec["irs_outflow_returns"])
                    else int(rec["irs_outflow_returns"])
                ),
                "irs_outflow_exemptions": (
                    None
                    if rec.get("irs_outflow_exemptions") is None
                    or pd.isna(rec["irs_outflow_exemptions"])
                    else int(rec["irs_outflow_exemptions"])
                ),
                "irs_nonmigrant_returns": (
                    None
                    if rec.get("irs_nonmigrant_returns") is None
                    or pd.isna(rec["irs_nonmigrant_returns"])
                    else int(rec["irs_nonmigrant_returns"])
                ),
                "irs_base_exemptions": (
                    None
                    if rec.get("irs_base_exemptions") is None or pd.isna(rec["irs_base_exemptions"])
                    else int(rec["irs_base_exemptions"])
                ),
                "implied_out_migration_rate": out_rate,
                "cvap_denominator": cvap_pop_int,
                "denominator_population": denom_pop,
                "denominator_source": denom_src,
                "migration_outflow_count": mig_out_cnt,
                "adult_deaths_count": deaths,
                "expected_natural_churn_count": expected_churn_cnt,
                "expected_natural_churn_rate": expected_churn_rate,
                "expected_mortality_rate": mort_rate,
                "churn_components_complete": complete,
                "is_mortality_suppressed": bool(
                    rec.get("is_mortality_suppressed")
                    if not pd.isna(rec.get("is_mortality_suppressed"))
                    else False
                ),
                "is_mortality_provisional": bool(
                    rec.get("is_mortality_provisional")
                    if not pd.isna(rec.get("is_mortality_provisional"))
                    else False
                ),
                "is_mortality_partial_year": bool(
                    rec.get("is_mortality_partial_year")
                    if not pd.isna(rec.get("is_mortality_partial_year"))
                    else False
                ),
                "ct_bitemporal_unbridged": is_ct_unbridged,
                "mortality_geo_bridge_method": bridge_method,
            }
        )

    out_df = apply_arrow_schema(pd.DataFrame(rows), EXPECTED_CHURN_COUNTY_YEAR_SCHEMA)
    if not out_df.empty:
        out_df = out_df.sort_values(["county_fips_2022", "Year"], kind="mergesort").reset_index(
            drop=True
        )
    return out_df


def run_expected_churn(
    *,
    data_dir: Path | None = None,
    cycles: Sequence[str] = DEFAULT_IRS_MIGRATION_CYCLES,
    cdc_wonder_tsv: Path | None = None,
    cvap_denominator: pd.DataFrame | Path | None = None,
    ct_bridge_df: pd.DataFrame | None = None,
    include_inflow: bool = True,
    base_url: str = IRS_SOI_BASE_URL,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
    timeout: float = 90.0,
) -> ExpectedChurnBuildResult:
    """Download IRS SOI cycles, optionally parse CDC WONDER TSV, and emit expected churn Parquet."""
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    cdc_paths = paths_for(data_dir, tier=CDC_WONDER_TIER, subdir=CONNECTOR_SUBDIR)
    out_irs = paths.external_dir / IRS_MIGRATION_PARQUET_FILENAME
    out_cdc = cdc_paths.external_dir / CDC_MORTALITY_PARQUET_FILENAME
    out_churn = cdc_paths.external_dir / EXPECTED_CHURN_PARQUET_FILENAME

    validated_cycles = [parse_irs_cycle(c)[0] for c in cycles]
    if not validated_cycles:
        raise ValueError("At least one IRS SOI migration cycle must be specified.")

    # Offline receipt shortcut when reusing existing verified outputs (or when raw CSVs are absent)
    expected_raw_outflows = [paths.raw_dir / f"countyoutflow{c}.csv" for c in validated_cycles]
    all_raw_outflows_present = all(p.is_file() for p in expected_raw_outflows)
    reuse_existing_offline = (
        offline
        and out_churn.is_file()
        and out_irs.is_file()
        and (not all_raw_outflows_present or (cdc_wonder_tsv is None and cvap_denominator is None))
    )
    if reuse_existing_offline:
        irs_rec = verify_parquet_receipt(out_irs)
        cached_cycles = [str(c) for c in ((irs_rec.get("extra_meta") or {}).get("cycles") or [])]
        if cached_cycles == validated_cycles:
            churn_rec = verify_parquet_receipt(out_churn)
            cdc_pq_res: Path | None = None
            cdc_rec_res: Path | None = None
            cdc_cnt = 0
            if out_cdc.is_file():
                cdc_rec = verify_parquet_receipt(out_cdc)
                cdc_pq_res = out_cdc
                cdc_rec_res = out_cdc.with_name(f"{out_cdc.name}.sha256.json")
                cdc_cnt = int(cdc_rec["row_count"])
            logger.info(
                f"Offline mode reused receipt-verified expected-churn Parquets: {out_churn}"
            )
            return ExpectedChurnBuildResult(
                paths=paths,
                cdc_paths=cdc_paths,
                irs_parquet=out_irs,
                irs_receipt=out_irs.with_name(f"{out_irs.name}.sha256.json"),
                cdc_parquet=cdc_pq_res,
                cdc_receipt=cdc_rec_res,
                expected_churn_parquet=out_churn,
                expected_churn_receipt=out_churn.with_name(f"{out_churn.name}.sha256.json"),
                irs_rows=int(irs_rec["row_count"]),
                cdc_rows=cdc_cnt,
                expected_churn_rows=int(churn_rec["row_count"]),
            )
        if not all_raw_outflows_present:
            raise ValueError(
                f"Offline mode cached IRS SOI cycles {cached_cycles!r} do not match requested "
                f"cycles {validated_cycles!r}, and required raw CSV(s) are missing."
            )

    irs_frames: list[pd.DataFrame] = []
    irs_urls: list[str] = []
    irs_shas: dict[str, str] = {}

    for cyc in validated_cycles:
        out_url = irs_outflow_url(cyc, base_url=base_url)
        out_dest = paths.raw_dir / f"countyoutflow{cyc}.csv"
        out_path, out_sha = fetch_with_content_guard(
            out_url,
            out_dest,
            tier=CONNECTOR_TIER,
            expected_kind="csv",
            transport=transport,
            timeout=timeout,
            offline=offline,
            label=f"IRS SOI county outflow {cyc}",
        )
        irs_urls.append(out_url)
        irs_shas[out_path.name] = out_sha

        in_path: Path | None = None
        if include_inflow:
            in_url = irs_inflow_url(cyc, base_url=base_url)
            in_dest = paths.raw_dir / f"countyinflow{cyc}.csv"
            in_path, in_sha = fetch_with_content_guard(
                in_url,
                in_dest,
                tier=CONNECTOR_TIER,
                expected_kind="csv",
                transport=transport,
                timeout=timeout,
                offline=offline,
                label=f"IRS SOI county inflow {cyc}",
            )
            irs_urls.append(in_url)
            irs_shas[in_path.name] = in_sha

        irs_frames.append(
            parse_irs_soi_cycle_files(cyc, outflow_path=out_path, inflow_path=in_path)
        )

    irs_df = (
        apply_arrow_schema(pd.concat(irs_frames, ignore_index=True), IRS_SOI_MIGRATION_SCHEMA)
        if irs_frames
        else apply_arrow_schema(pd.DataFrame(), IRS_SOI_MIGRATION_SCHEMA)
    )
    if not irs_df.empty:
        irs_df = irs_df.sort_values(["county_fips_2022", "Year"], kind="mergesort").reset_index(
            drop=True
        )

    irs_pq, irs_rec_p = write_parquet_with_receipt(
        irs_df,
        out_irs,
        source_urls=irs_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=irs_shas,
        extra_meta={"connector": CONNECTOR_NAME, "cycles": validated_cycles},
    )
    verify_parquet_receipt(irs_pq)

    cdc_df: pd.DataFrame | None = None
    cdc_pq: Path | None = None
    cdc_rec_p: Path | None = None
    combined_shas = dict(irs_shas)
    combined_urls = list(irs_urls)

    if cdc_wonder_tsv is not None:
        tsv_path = Path(cdc_wonder_tsv)
        cdc_sha = file_sha256(tsv_path)
        cdc_df = parse_cdc_wonder_tsv(tsv_path)
        cdc_pq, cdc_rec_p = write_parquet_with_receipt(
            cdc_df,
            out_cdc,
            source_urls=["https://wonder.cdc.gov/mcd-icd10-provisional.html"],
            entity_grain=ENTITY_GRAIN,
            tier=CDC_WONDER_TIER,
            raw_sha256={tsv_path.name: cdc_sha},
            extra_meta={"connector": CONNECTOR_NAME, "source_file": tsv_path.name},
        )
        verify_parquet_receipt(cdc_pq)
        combined_shas[tsv_path.name] = cdc_sha
        combined_urls.append("https://wonder.cdc.gov/mcd-icd10-provisional.html")

    churn_df = build_expected_churn_ceilings(
        irs_df,
        cdc_df,
        cvap_denominator=cvap_denominator,
        ct_bridge_df=ct_bridge_df,
    )
    churn_pq, churn_rec_p = write_parquet_with_receipt(
        churn_df,
        out_churn,
        source_urls=combined_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CDC_WONDER_TIER,
        raw_sha256=combined_shas,
        extra_meta={
            "connector": CONNECTOR_NAME,
            "cycles": validated_cycles,
            "has_cdc_wonder": cdc_df is not None,
            "has_cvap_denominator": cvap_denominator is not None,
            "complete_rows": int(churn_df["churn_components_complete"].sum())
            if not churn_df.empty
            else 0,
        },
    )
    verify_parquet_receipt(churn_pq)

    logger.success(
        f"Expected-churn build complete: irs={len(irs_df)}, "
        f"cdc={len(cdc_df) if cdc_df is not None else 0}, "
        f"expected_churn={len(churn_df)} -> {churn_pq}"
    )
    return ExpectedChurnBuildResult(
        paths=paths,
        cdc_paths=cdc_paths,
        irs_parquet=irs_pq,
        irs_receipt=irs_rec_p,
        cdc_parquet=cdc_pq,
        cdc_receipt=cdc_rec_p,
        expected_churn_parquet=churn_pq,
        expected_churn_receipt=churn_rec_p,
        irs_rows=len(irs_df),
        cdc_rows=len(cdc_df) if cdc_df is not None else 0,
        expected_churn_rows=len(churn_df),
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Build IRS SOI migration + CDC WONDER mortality expected-churn ceilings."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root data directory.")
    parser.add_argument(
        "--cycle",
        action="append",
        default=[],
        help="IRS SOI cycle(s) like 2122, 2223, 2324 (default: 2122, 2223, 2324).",
    )
    parser.add_argument(
        "--cdc-wonder-tsv",
        type=Path,
        default=None,
        help="Optional local CDC WONDER 18+ county-year mortality TSV path.",
    )
    parser.add_argument(
        "--cvap-parquet",
        type=Path,
        default=None,
        help="Optional county CVAP Parquet path for scaling migration rate onto CVAP base.",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Offline mode: verify cached raw or receipt-backed Parquet without network.",
    )
    args = parser.parse_args(argv)
    run_expected_churn(
        data_dir=args.data_dir,
        cycles=args.cycle or DEFAULT_IRS_MIGRATION_CYCLES,
        cdc_wonder_tsv=args.cdc_wonder_tsv,
        cvap_denominator=args.cvap_parquet,
        offline=args.skip_downloads,
    )


__all__ = [
    "ALL_IRS_MIGRATION_CYCLES",
    "CDC_WONDER_MORTALITY_SCHEMA",
    "CDC_WONDER_TIER",
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "DEFAULT_IRS_MIGRATION_CYCLES",
    "ENTITY_GRAIN",
    "EXPECTED_CHURN_COUNTY_YEAR_SCHEMA",
    "IRS_SOI_BASE_URL",
    "IRS_SOI_MIGRATION_SCHEMA",
    "ExpectedChurnBuildResult",
    "build_expected_churn_ceilings",
    "decode_irs_bytes",
    "irs_inflow_url",
    "irs_outflow_url",
    "parse_cdc_wonder_tsv",
    "parse_irs_cycle",
    "parse_irs_soi_cycle_files",
    "run_expected_churn",
]

if __name__ == "__main__":
    main()
