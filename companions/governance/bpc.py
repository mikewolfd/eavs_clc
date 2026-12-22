"""Tier A connector for Bipartisan Policy Center (BPC) election-infrastructure CSVs.

Ingests clean workforce, jurisdiction-population, and ``.gov`` adoption tables
published under ``https://github.com/Bipartisan-Policy-Center`` (or from an
optional local read-only harvest directory):

- ``election-office-websites/dotgov/dotgov_trend_2026.csv``
- ``election-official-job-descriptions/dataset.csv``
- ``election-official-job-descriptions/election_workers_w_pop.csv``
- ``election-official-job-descriptions/leo_population_2023.csv``
- ``voting-equipment/data/weighted_avg_equipment_age_by_state_2026.csv``

Hardened privacy & hygiene gates:
1. **Mandatory HR/staff PII scrubbing BEFORE Parquet write:** Drops any
   dedicated contact ``email``/``phone``/personal-name columns AND regex-scrubs
   ``mailto:``/email addresses and ``tel:``/North-American phone numbers inside
   free-text columns (``description``, ``full_text_preview``, ``link``, etc.)
   with ``[REDACTED_EMAIL]`` and ``[REDACTED_PHONE]``.
2. **Stale & unjoinable file exclusion:** Automatically drops stale V1 EAVS
   releases (e.g. ``2024_EAVS_for_Public_Release_nolabel_V1.csv``) and
   unjoinable ``equipment_ages_by_registered_voters.csv`` files whenever
   encountered.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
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
    normalize_county_fips,
    normalize_state_abbr,
    paths_for,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from eavs.download import blocked_network_transport
from eavs.io import apply_arrow_schema, clean_opt_str, clean_opt_str_scalar, file_sha256

TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "election_office"
AGGREGATE_ENTITY_GRAIN: EntityGrain = "voter_aggregate"
SUBDIR: str = "governance/bpc"

BPC_RAW_BASE: str = "https://raw.githubusercontent.com/Bipartisan-Policy-Center"

BPC_SOURCE_URLS: dict[str, str] = {
    "dotgov_trend": f"{BPC_RAW_BASE}/election-office-websites/main/dotgov/dotgov_trend_2026.csv",
    "job_descriptions": f"{BPC_RAW_BASE}/election-official-job-descriptions/main/dataset.csv",
    "election_workers_w_pop": (
        f"{BPC_RAW_BASE}/election-official-job-descriptions/main/election_workers_w_pop.csv"
    ),
    "leo_population": (
        f"{BPC_RAW_BASE}/election-official-job-descriptions/main/leo_population_2023.csv"
    ),
    "weighted_equipment_age": (
        f"{BPC_RAW_BASE}/voting-equipment/main/data/weighted_avg_equipment_age_by_state_2026.csv"
    ),
}

BPC_RAW_FILENAMES: dict[str, str] = {
    "dotgov_trend": "dotgov_trend_2026.csv",
    "job_descriptions": "dataset.csv",
    "election_workers_w_pop": "election_workers_w_pop.csv",
    "leo_population": "leo_population_2023.csv",
    "weighted_equipment_age": "weighted_avg_equipment_age_by_state_2026.csv",
}

_FILENAME_TO_DATASET_KEY: dict[str, str] = {v.lower(): k for k, v in BPC_RAW_FILENAMES.items()}

# Dedicated contact / PII columns dropped unconditionally from BPC tables.
_BPC_DROP_PII_COL_RE = re.compile(
    r"(^|_)(email|e_?mail|phone|telephone|mobile|cell|fax|contact_?email|contact_?phone|"
    r"hr_?email|hr_?phone|staff_?email|staff_?phone|first_?name|last_?name|middle_?name|"
    r"full_?name|ssn|social_sec|dob|date_?of_?birth|birth_?date|birth_?year|voter_?id)($|_)",
    re.IGNORECASE,
)

_MAILTO_RE = re.compile(
    r"mailto:[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}",
    re.IGNORECASE,
)
_EMAIL_RE = re.compile(
    r"\b[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}\b",
    re.IGNORECASE,
)
_TEL_URI_RE = re.compile(
    r"tel:\+?[\d().\-\s]{7,20}",
    re.IGNORECASE,
)
_PHONE_RE = re.compile(
    r"(?<!\d)(?:\+?1[\s.\-/]?)?"
    r"(?:\(\d{3}\)[\s.\-/]?|\d{3}[\s.\-/])"
    r"\d{3}[\s.\-/]\d{4}"
    r"(?:\s*(?:x|ext\.?|extension)\s*\d{1,6})?(?!\d)",
    re.IGNORECASE,
)

EMAIL_REDACTED_TOKEN: str = "[REDACTED_EMAIL]"
PHONE_REDACTED_TOKEN: str = "[REDACTED_PHONE]"
MAX_PLAUSIBLE_BPC_ANNUAL_SALARY: float = 500_000.0

_STALE_EAVS_V1_RE = re.compile(r"eavs.*v1|2024_eavs_for_public_release", re.IGNORECASE)
_UNJOINABLE_EQUIP_AGES_RE = re.compile(r"equipment_ages", re.IGNORECASE)
_UNNAMED_COL_RE = re.compile(r"^unnamed:\s*\d+$", re.IGNORECASE)

_STATE_NAME_TO_ABBR: dict[str, str] = {
    "ALABAMA": "AL",
    "ALASKA": "AK",
    "AMERICAN SAMOA": "AS",
    "ARIZONA": "AZ",
    "ARKANSAS": "AR",
    "CALIFORNIA": "CA",
    "COLORADO": "CO",
    "CONNECTICUT": "CT",
    "D.C.": "DC",
    "DC": "DC",
    "DELAWARE": "DE",
    "DISTRICT OF COLUMBIA": "DC",
    "FLORIDA": "FL",
    "GEORGIA": "GA",
    "GUAM": "GU",
    "HAWAII": "HI",
    "IDAHO": "ID",
    "ILLINOIS": "IL",
    "INDIANA": "IN",
    "IOWA": "IA",
    "KANSAS": "KS",
    "KENTUCKY": "KY",
    "LOUISIANA": "LA",
    "MAINE": "ME",
    "MARYLAND": "MD",
    "MASSACHUSETTS": "MA",
    "MICHIGAN": "MI",
    "MINNESOTA": "MN",
    "MISSISSIPPI": "MS",
    "MISSOURI": "MO",
    "MONTANA": "MT",
    "NEBRASKA": "NE",
    "NEVADA": "NV",
    "NEW HAMPSHIRE": "NH",
    "NEW JERSEY": "NJ",
    "NEW MEXICO": "NM",
    "NEW YORK": "NY",
    "NORTH CAROLINA": "NC",
    "NORTH DAKOTA": "ND",
    "NORTHERN MARIANA ISLANDS": "MP",
    "OHIO": "OH",
    "OKLAHOMA": "OK",
    "OREGON": "OR",
    "PENNSYLVANIA": "PA",
    "PUERTO RICO": "PR",
    "RHODE ISLAND": "RI",
    "SOUTH CAROLINA": "SC",
    "SOUTH DAKOTA": "SD",
    "TENNESSEE": "TN",
    "TEXAS": "TX",
    "U.S. VIRGIN ISLANDS": "VI",
    "UTAH": "UT",
    "VERMONT": "VT",
    "VIRGIN ISLANDS": "VI",
    "VIRGINIA": "VA",
    "WASHINGTON": "WA",
    "WASHINGTON, D.C.": "DC",
    "WASHINGTON DC": "DC",
    "WEST VIRGINIA": "WV",
    "WISCONSIN": "WI",
    "WYOMING": "WY",
}
_VALID_ABBRS: frozenset[str] = frozenset(_STATE_NAME_TO_ABBR.values())

DOTGOV_TREND_SCHEMA = pa.schema(
    [
        ("Year", pa.int64()),
        ("all_jurisdictions_dotgov_pct", pa.float64()),
        ("county_equivalents_dotgov_pct", pa.float64()),
        ("top20_populous_counties_dotgov_pct", pa.float64()),
    ]
)

JOB_DESCRIPTIONS_SCHEMA = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("state_raw", pa.string()),
        ("posting_date", pa.string()),
        ("job_title", pa.string()),
        ("employer", pa.string()),
        ("description", pa.string()),
        ("link", pa.string()),
        ("salary_low_end", pa.float64()),
        ("salary_high_end", pa.float64()),
        ("salary_mean", pa.float64()),
        ("pay_basis", pa.string()),
        ("classification_experimental", pa.string()),
        ("full_text_preview", pa.string()),
        ("full_text_length", pa.int64()),
        ("full_text_scraped_date", pa.string()),
        ("full_text_file", pa.string()),
        ("is_duplicate_job", pa.bool_()),
    ]
)

WORKERS_W_POP_SCHEMA = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("state_raw", pa.string()),
        ("posting_date", pa.string()),
        ("job_title", pa.string()),
        ("employer", pa.string()),
        ("description", pa.string()),
        ("link", pa.string()),
        ("salary_low_end", pa.float64()),
        ("salary_high_end", pa.float64()),
        ("salary_mean", pa.float64()),
        ("pay_basis", pa.string()),
        ("classification_experimental", pa.string()),
        ("upper_county", pa.string()),
        ("upper_state", pa.string()),
        ("jurisdiction", pa.string()),
        ("total_reg", pa.float64()),
    ]
)

LEO_POPULATION_SCHEMA = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("raw_fips", pa.string()),
        ("jurisdiction", pa.string()),
        ("state_name", pa.string()),
        ("eavs_exact_jname", pa.string()),
        ("eavs_reg", pa.float64()),
        ("nd_reg", pa.float64()),
        ("nh_reg", pa.float64()),
        ("ak_reg", pa.float64()),
        ("mi_reg", pa.float64()),
        ("total_reg", pa.float64()),
    ]
)

WEIGHTED_EQUIP_AGE_SCHEMA = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("state_name", pa.string()),
        ("weighted_years_in_use", pa.float64()),
    ]
)

WORKFORCE_STATE_YEAR_SCHEMA = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("job_posting_count", pa.int64()),
        ("election_official_posting_count", pa.int64()),
        ("top_official_posting_count", pa.int64()),
        ("mean_salary_mean", pa.float64()),
        ("median_salary_mean", pa.float64()),
        ("salary_reported_count", pa.int64()),
    ]
)

_STATE_DIM_REL = RelationshipSpec(
    from_columns=("State_Abbr",),
    to_dataset="dim_state",
    to_columns=("State_Abbr",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="Foreign key to single-PK dim_state (56 EAVS states, DC, and territories).",
)

_COUNTY_2022_DIM_REL = RelationshipSpec(
    from_columns=("county_fips_2022",),
    to_dataset="dim_county_2022",
    to_columns=("county_fips_2022",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description=(
        "Foreign key to single-PK dim_county_2022 (5-digit Census 2022+ county/equivalent FIPS)."
    ),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "bpc_dotgov_trend": DatasetSpec(
        dataset_id="governance_bpc_dotgov_trend",
        table_name="bpc_dotgov_trend",
        tier=TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year",),
        relationships=(),
        concept_tags={"Year": "calendar-year"},
        caveats=(
            "National annual percentage series of U.S. election offices adopting .gov domains; "
            "no state or county breakdown.",
        ),
        description=(
            "Bipartisan Policy Center (BPC) annual .gov domain adoption trend across U.S. "
            "election offices."
        ),
        physical_name="bpc_dotgov_trend.parquet",
        tags=("governance", "bpc", "dotgov", "cybersecurity"),
    ),
    "bpc_job_descriptions": DatasetSpec(
        dataset_id="governance_bpc_job_descriptions",
        table_name="bpc_job_descriptions",
        tier=TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=(),
        relationships=(_STATE_DIM_REL,),
        concept_tags={"Year": "calendar-year"},
        caveats=(
            "Dedicated HR contact columns are dropped and free-text emails/phones are scrubbed "
            "to [REDACTED_EMAIL]/[REDACTED_PHONE] before Parquet emission.",
            "No publisher surrogate primary key; rows represent individual scraped job postings.",
        ),
        description=(
            "PII-scrubbed BPC election official job postings dataset with salary ranges and "
            "role classifications."
        ),
        physical_name="bpc_job_descriptions.parquet",
        tags=("governance", "bpc", "workforce", "job-postings"),
    ),
    "bpc_election_workers_w_pop": DatasetSpec(
        dataset_id="governance_bpc_election_workers_w_pop",
        table_name="bpc_election_workers_w_pop",
        tier=TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=(),
        relationships=(_STATE_DIM_REL,),
        concept_tags={"Year": "calendar-year"},
        caveats=(
            "Dedicated HR contact columns are dropped and free-text emails/phones are scrubbed "
            "before Parquet emission; no guaranteed publisher primary key.",
        ),
        description=(
            "PII-scrubbed BPC election worker job postings linked to jurisdiction registration "
            "size."
        ),
        physical_name="bpc_election_workers_w_pop.parquet",
        tags=("governance", "bpc", "workforce"),
    ),
    "bpc_leo_population": DatasetSpec(
        dataset_id="governance_bpc_leo_population",
        table_name="bpc_leo_population",
        tier=TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=(),
        relationships=(_STATE_DIM_REL, _COUNTY_2022_DIM_REL),
        caveats=(
            "Local Election Official (LEO) jurisdiction registration population table; sub-county "
            "townships/municipalities may share a county_fips_2022 or leave county_fips_2022 null.",
        ),
        description=(
            "BPC Local Election Official (LEO) jurisdiction voter-registration size table with "
            "normalized 5-digit county_fips_2022."
        ),
        physical_name="bpc_leo_population.parquet",
        tags=("governance", "bpc", "leo", "workforce"),
    ),
    "bpc_weighted_equipment_age": DatasetSpec(
        dataset_id="governance_bpc_weighted_equipment_age",
        table_name="bpc_weighted_equipment_age",
        tier=TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=("State_Abbr",),
        relationships=(_STATE_DIM_REL,),
        caveats=(
            "State-level registration-weighted average years in use for voting equipment (2026 "
            "BPC release); unjoinable equipment_ages_by_registered_voters.csv is excluded.",
        ),
        description=("BPC state-level weighted average voting equipment age in years."),
        physical_name="bpc_weighted_equipment_age.parquet",
        tags=("governance", "bpc", "equipment"),
    ),
    "bpc_workforce_state_year": DatasetSpec(
        dataset_id="governance_bpc_workforce_state_year",
        table_name="bpc_workforce_state_year",
        tier=TIER,
        origin="rule",
        entity_grain=AGGREGATE_ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr"),
        relationships=(_STATE_DIM_REL,),
        concept_tags={"Year": "calendar-year"},
        caveats=(
            "Derived state-by-calendar-year workforce posting counts and salary summaries "
            "computed from deduplicated scrubbed BPC job descriptions.",
        ),
        description=(
            "State-by-year aggregate counts and salary statistics of election official job "
            "postings derived from BPC data."
        ),
        physical_name="bpc_workforce_state_year.parquet",
        tags=("governance", "bpc", "workforce", "rollup"),
    ),
}


@dataclass(frozen=True)
class BpcScrubStats:
    """Audit counters for HR/staff PII scrubbing performed on one BPC DataFrame."""

    dropped_columns: tuple[str, ...]
    emails_redacted: int
    phones_redacted: int


@dataclass(frozen=True)
class BpcBuildResult:
    """Outputs, scrub stats, and skipped-file log produced by `build_bpc`."""

    paths: CompanionPaths
    parquets: dict[str, Path]
    receipts: dict[str, Path]
    row_counts: dict[str, int]
    scrub_stats: dict[str, BpcScrubStats]
    skipped_files: dict[str, str]


def is_blocked_bpc_file(path: Path) -> tuple[bool, str | None]:
    """Return `(True, reason)` if `path` is a stale V1 EAVS or unjoinable equipment-ages CSV."""
    name = Path(path).name
    if _STALE_EAVS_V1_RE.search(name):
        return True, "stale_v1_eavs"
    if _UNJOINABLE_EQUIP_AGES_RE.search(name):
        return True, "unjoinable_equipment_ages"
    return False, None


def scrub_bpc_text(text: str) -> tuple[str, int, int]:
    """Redact HR/staff emails and phone numbers from one free-text string."""
    cleaned, n_mailto = _MAILTO_RE.subn(EMAIL_REDACTED_TOKEN, text)
    cleaned, n_email = _EMAIL_RE.subn(EMAIL_REDACTED_TOKEN, cleaned)
    cleaned, n_tel = _TEL_URI_RE.subn(PHONE_REDACTED_TOKEN, cleaned)
    cleaned, n_phone = _PHONE_RE.subn(PHONE_REDACTED_TOKEN, cleaned)
    return cleaned, (n_mailto + n_email), (n_tel + n_phone)


def scrub_bpc_dataframe(df: pd.DataFrame) -> tuple[pd.DataFrame, BpcScrubStats]:
    """Drop contact email/phone columns AND regex-scrub free-text columns before Parquet write."""
    dropped: list[str] = []
    keep_cols: list[str] = []
    for col in df.columns:
        col_str = str(col).strip()
        if _BPC_DROP_PII_COL_RE.search(col_str):
            dropped.append(col_str)
        else:
            keep_cols.append(col)

    out = df.loc[:, keep_cols].copy()
    total_emails = 0
    total_phones = 0

    for col in out.columns:
        dtype = out[col].dtype
        is_text = (
            pd.api.types.is_object_dtype(dtype)
            or pd.api.types.is_string_dtype(dtype)
            or (isinstance(dtype, pd.ArrowDtype) and pa.types.is_string(dtype.pyarrow_dtype))
        )
        if not is_text:
            continue
        new_vals: list[Any] = []
        changed = False
        for val in out[col].tolist():
            if val is None or pd.isna(val):
                new_vals.append(val)
                continue
            if not isinstance(val, str):
                new_vals.append(val)
                continue
            scrubbed, n_em, n_ph = scrub_bpc_text(val)
            if n_em or n_ph:
                total_emails += n_em
                total_phones += n_ph
                changed = True
            new_vals.append(scrubbed)
        if changed:
            out[col] = pd.Series(new_vals, index=out.index, dtype=dtype)

    stats = BpcScrubStats(
        dropped_columns=tuple(dropped),
        emails_redacted=total_emails,
        phones_redacted=total_phones,
    )
    return out, stats


def _map_state_to_abbr(series: pd.Series) -> pd.Series:
    """Map single US state/DC/territory full names or codes to 2-letter `State_Abbr` (else NA)."""
    mapped: list[str | None] = []
    for raw in series.tolist():
        cleaned = clean_opt_str_scalar(raw)
        if cleaned is None:
            mapped.append(None)
            continue
        key = re.sub(r"\s+", " ", cleaned.upper())
        if key in _STATE_NAME_TO_ABBR:
            mapped.append(_STATE_NAME_TO_ABBR[key])
        elif key in _VALID_ABBRS:
            mapped.append(key)
        else:
            mapped.append(None)
    return pd.Series(mapped, index=series.index, dtype=pd.ArrowDtype(pa.string()))


def _parse_bool_col(series: pd.Series) -> pd.Series:
    vals: list[bool | None] = []
    for raw in series.tolist():
        cleaned = clean_opt_str_scalar(raw)
        if cleaned is None:
            vals.append(None)
            continue
        low = cleaned.lower()
        if low in {"true", "1", "yes"}:
            vals.append(True)
        elif low in {"false", "0", "no"}:
            vals.append(False)
        else:
            vals.append(None)
    return pd.Series(vals, index=series.index, dtype=pd.ArrowDtype(pa.bool_()))


def parse_bpc_dotgov_trend(csv_path: Path) -> tuple[pd.DataFrame, BpcScrubStats]:
    """Parse BPC `.gov` election-office website adoption trend CSV."""
    raw = pd.read_csv(Path(csv_path), dtype=str, keep_default_na=True)
    raw.columns = [str(c).strip() for c in raw.columns]
    scrubbed, stats = scrub_bpc_dataframe(raw)

    col_map = {c.lower(): c for c in scrubbed.columns}
    if "year" not in col_map:
        raise ValueError(f"BPC dotgov trend CSV {csv_path} missing 'Year' column.")

    df = pd.DataFrame(
        {
            "Year": pd.to_numeric(scrubbed[col_map["year"]], errors="coerce"),
            "all_jurisdictions_dotgov_pct": (
                pd.to_numeric(scrubbed[col_map["all jurisdictions"]], errors="coerce")
                if "all jurisdictions" in col_map
                else np.nan
            ),
            "county_equivalents_dotgov_pct": (
                pd.to_numeric(scrubbed[col_map["county-equivalents"]], errors="coerce")
                if "county-equivalents" in col_map
                else np.nan
            ),
            "top20_populous_counties_dotgov_pct": (
                pd.to_numeric(scrubbed[col_map["20 most populous counties"]], errors="coerce")
                if "20 most populous counties" in col_map
                else np.nan
            ),
        }
    )
    return apply_arrow_schema(df, DOTGOV_TREND_SCHEMA).reset_index(drop=True), stats


def parse_bpc_job_descriptions(csv_path: Path) -> tuple[pd.DataFrame, BpcScrubStats]:
    """Parse & PII-scrub BPC `election-official-job-descriptions/dataset.csv`."""
    raw = pd.read_csv(Path(csv_path), dtype=str, keep_default_na=True, low_memory=False)
    raw.columns = [str(c).strip() for c in raw.columns]
    raw = raw.drop(columns=[c for c in raw.columns if _UNNAMED_COL_RE.match(c) or c == ""])
    scrubbed, stats = scrub_bpc_dataframe(raw)

    def _opt(name: str) -> pd.Series:
        if name in scrubbed.columns:
            return clean_opt_str(scrubbed[name])
        return pd.Series(
            [pd.NA] * len(scrubbed), index=scrubbed.index, dtype=pd.ArrowDtype(pa.string())
        )

    def _num(name: str) -> pd.Series:
        if name in scrubbed.columns:
            return pd.to_numeric(scrubbed[name], errors="coerce")
        return pd.Series([np.nan] * len(scrubbed), index=scrubbed.index, dtype="float64")

    state_raw = _opt("state")
    df = pd.DataFrame(
        {
            "Year": _num("year"),
            "State_Abbr": _map_state_to_abbr(state_raw),
            "state_raw": state_raw,
            "posting_date": _opt("date"),
            "job_title": _opt("job_title"),
            "employer": _opt("employer"),
            "description": _opt("description"),
            "link": _opt("link"),
            "salary_low_end": _num("salary_low_end"),
            "salary_high_end": _num("salary_high_end"),
            "salary_mean": _num("salary_mean"),
            "pay_basis": _opt("pay_basis"),
            "classification_experimental": _opt("classification_experimental"),
            "full_text_preview": _opt("full_text_preview"),
            "full_text_length": _num("full_text_length"),
            "full_text_scraped_date": _opt("full_text_scraped_date"),
            "full_text_file": _opt("full_text_file"),
            "is_duplicate_job": (
                _parse_bool_col(scrubbed["is_duplicate_job"])
                if "is_duplicate_job" in scrubbed.columns
                else pd.Series([pd.NA] * len(scrubbed), dtype=pd.ArrowDtype(pa.bool_()))
            ),
        }
    )
    return apply_arrow_schema(df, JOB_DESCRIPTIONS_SCHEMA).reset_index(drop=True), stats


def parse_bpc_election_workers_w_pop(csv_path: Path) -> tuple[pd.DataFrame, BpcScrubStats]:
    """Parse & PII-scrub BPC `election_workers_w_pop.csv`."""
    raw = pd.read_csv(Path(csv_path), dtype=str, keep_default_na=True, low_memory=False)
    raw.columns = [str(c).strip() for c in raw.columns]
    raw = raw.drop(columns=[c for c in raw.columns if _UNNAMED_COL_RE.match(c) or c == ""])
    scrubbed, stats = scrub_bpc_dataframe(raw)

    def _opt(name: str) -> pd.Series:
        if name in scrubbed.columns:
            return clean_opt_str(scrubbed[name])
        return pd.Series(
            [pd.NA] * len(scrubbed), index=scrubbed.index, dtype=pd.ArrowDtype(pa.string())
        )

    def _num(name: str) -> pd.Series:
        if name in scrubbed.columns:
            return pd.to_numeric(scrubbed[name], errors="coerce")
        return pd.Series([np.nan] * len(scrubbed), index=scrubbed.index, dtype="float64")

    state_raw = _opt("state_x") if "state_x" in scrubbed.columns else _opt("state")
    state_abbr = _map_state_to_abbr(state_raw)
    if "state_y" in scrubbed.columns and state_abbr.isna().any():
        fallback = _map_state_to_abbr(_opt("state_y"))
        state_abbr = state_abbr.where(state_abbr.notna(), fallback)

    df = pd.DataFrame(
        {
            "Year": _num("year"),
            "State_Abbr": state_abbr,
            "state_raw": state_raw,
            "posting_date": _opt("date"),
            "job_title": _opt("job_title"),
            "employer": _opt("employer"),
            "description": _opt("description"),
            "link": _opt("link"),
            "salary_low_end": _num("salary_low_end"),
            "salary_high_end": _num("salary_high_end"),
            "salary_mean": _num("salary_mean"),
            "pay_basis": _opt("pay_basis"),
            "classification_experimental": _opt("classification_experimental"),
            "upper_county": _opt("upper_county"),
            "upper_state": _opt("upper_state"),
            "jurisdiction": _opt("jurisdiction"),
            "total_reg": _num("total_reg"),
        }
    )
    return apply_arrow_schema(df, WORKERS_W_POP_SCHEMA).reset_index(drop=True), stats


def parse_bpc_leo_population(csv_path: Path) -> tuple[pd.DataFrame, BpcScrubStats]:
    """Parse BPC `leo_population_2023.csv` with normalized 5-digit `county_fips_2022`."""
    raw = pd.read_csv(
        Path(csv_path),
        dtype=str,
        keep_default_na=True,
        na_values=["", "NA", "NaN", "nan"],
        low_memory=False,
    )
    raw.columns = [str(c).strip() for c in raw.columns]
    scrubbed, stats = scrub_bpc_dataframe(raw)

    raw_fips = (
        clean_opt_str(scrubbed["fips"])
        if "fips" in scrubbed.columns
        else pd.Series([pd.NA] * len(scrubbed))
    )
    county_fips = (
        normalize_county_fips(raw_fips)
        if "fips" in scrubbed.columns
        else pd.Series([pd.NA] * len(scrubbed))
    )

    if "postal" in scrubbed.columns:
        state_abbr = normalize_state_abbr(scrubbed["postal"])
    elif "state" in scrubbed.columns:
        state_abbr = _map_state_to_abbr(scrubbed["state"])
    else:
        state_abbr = pd.Series([pd.NA] * len(scrubbed), dtype=pd.ArrowDtype(pa.string()))

    def _opt(name: str) -> pd.Series:
        if name in scrubbed.columns:
            return clean_opt_str(scrubbed[name])
        return pd.Series(
            [pd.NA] * len(scrubbed), index=scrubbed.index, dtype=pd.ArrowDtype(pa.string())
        )

    def _num(name: str) -> pd.Series:
        if name in scrubbed.columns:
            return pd.to_numeric(scrubbed[name], errors="coerce")
        return pd.Series([np.nan] * len(scrubbed), index=scrubbed.index, dtype="float64")

    df = pd.DataFrame(
        {
            "State_Abbr": state_abbr,
            "county_fips_2022": county_fips,
            "raw_fips": raw_fips,
            "jurisdiction": _opt("jurisdiction"),
            "state_name": _opt("state"),
            "eavs_exact_jname": _opt("eavs_exact_jname"),
            "eavs_reg": _num("eavs_reg"),
            "nd_reg": _num("nd_reg"),
            "nh_reg": _num("nh_reg"),
            "ak_reg": _num("ak_reg"),
            "mi_reg": _num("mi_reg"),
            "total_reg": _num("total_reg"),
        }
    )
    return apply_arrow_schema(df, LEO_POPULATION_SCHEMA).reset_index(drop=True), stats


def parse_bpc_weighted_equipment_age(csv_path: Path) -> tuple[pd.DataFrame, BpcScrubStats]:
    """Parse BPC `weighted_avg_equipment_age_by_state_2026.csv`."""
    raw = pd.read_csv(Path(csv_path), dtype=str, keep_default_na=True)
    raw.columns = [str(c).strip() for c in raw.columns]
    scrubbed, stats = scrub_bpc_dataframe(raw)

    col_map = {c.lower(): c for c in scrubbed.columns}
    if "state" not in col_map:
        raise ValueError(f"BPC weighted equipment age CSV {csv_path} missing 'State' column.")
    state_name = clean_opt_str(scrubbed[col_map["state"]])
    val_col = col_map.get("weighted years in use")
    if val_col is None:
        raise ValueError(
            f"BPC weighted equipment age CSV {csv_path} missing 'Weighted Years in Use' column."
        )
    df = pd.DataFrame(
        {
            "State_Abbr": _map_state_to_abbr(state_name),
            "state_name": state_name,
            "weighted_years_in_use": pd.to_numeric(scrubbed[val_col], errors="coerce"),
        }
    )
    return apply_arrow_schema(df, WEIGHTED_EQUIP_AGE_SCHEMA).reset_index(drop=True), stats


def build_bpc_workforce_state_year(jobs_df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate scrubbed BPC job descriptions into a `voter_aggregate` state-year table."""
    if jobs_df.empty:
        return apply_arrow_schema(pd.DataFrame(), WORKFORCE_STATE_YEAR_SCHEMA)
    valid = jobs_df.dropna(subset=["Year", "State_Abbr"]).copy()
    if "is_duplicate_job" in valid.columns:
        valid = valid[~valid["is_duplicate_job"].fillna(False).astype(bool)]
    if valid.empty:
        return apply_arrow_schema(pd.DataFrame(), WORKFORCE_STATE_YEAR_SCHEMA)

    rows: list[dict[str, Any]] = []
    for (year_v, state_v), grp in valid.groupby(["Year", "State_Abbr"], sort=True):
        cls = grp["classification_experimental"].fillna("").astype(str).str.lower()
        sal_raw = pd.to_numeric(grp["salary_mean"], errors="coerce").dropna()
        # Exclude $0 ('not specified') placeholders and hourly-multiplier typos (e.g. TX 2024
        # $20k * 2,080 = $41.6M) so state-year mean/median salaries remain realistic.
        sal = sal_raw.loc[(sal_raw > 0.0) & (sal_raw <= MAX_PLAUSIBLE_BPC_ANNUAL_SALARY)]
        rows.append(
            {
                "Year": int(year_v),
                "State_Abbr": str(state_v),
                "job_posting_count": len(grp),
                "election_official_posting_count": int(
                    cls.isin(["election_official", "top_election_official"]).sum()
                ),
                "top_official_posting_count": int((cls == "top_election_official").sum()),
                "mean_salary_mean": float(sal.mean()) if not sal.empty else np.nan,
                "median_salary_mean": float(sal.median()) if not sal.empty else np.nan,
                "salary_reported_count": int(len(sal)),
            }
        )
    return apply_arrow_schema(pd.DataFrame(rows), WORKFORCE_STATE_YEAR_SCHEMA).reset_index(
        drop=True
    )


def _discover_local_bpc_files(harvest_dir: Path) -> tuple[dict[str, Path], dict[str, str]]:
    """Scan a read-only BPC directory, dropping stale V1 EAVS and unjoinable equipment_ages."""
    root = Path(harvest_dir)
    if not root.is_dir():
        raise FileNotFoundError(f"BPC local harvest directory does not exist: {root}")
    found: dict[str, Path] = {}
    skipped: dict[str, str] = {}
    for csv_path in sorted(root.rglob("*.csv")):
        rel = csv_path.relative_to(root).as_posix()
        blocked, reason = is_blocked_bpc_file(csv_path)
        if blocked and reason is not None:
            logger.warning(f"Dropping blocked BPC file {rel!r} ({reason}).")
            skipped[rel] = reason
            continue
        key = _FILENAME_TO_DATASET_KEY.get(csv_path.name.lower())
        if key is None:
            skipped[rel] = "unsupported_or_unjoinable_table"
            continue
        found[key] = csv_path
    return found, skipped


def build_bpc(
    data_dir: Path | None = None,
    *,
    local_harvest_dir: Path | None = None,
    datasets: Sequence[str] | None = None,
    source_urls: Mapping[str, str] | None = None,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> BpcBuildResult:
    """Ingest, PII-scrub, filter, and write receipt-backed Parquet outputs for BPC."""
    paths = paths_for(data_dir, tier=TIER, subdir=SUBDIR)
    urls = dict(BPC_SOURCE_URLS)
    if source_urls:
        urls.update(source_urls)

    skipped_files: dict[str, str] = {}
    input_paths: dict[str, Path] = {}
    raw_shas: dict[str, str] = {}

    if local_harvest_dir is not None:
        discovered, skipped_files = _discover_local_bpc_files(local_harvest_dir)
        selected_keys = list(datasets) if datasets is not None else sorted(discovered.keys())
        for key in selected_keys:
            if key not in discovered:
                raise FileNotFoundError(
                    f"Requested BPC dataset {key!r} not found in {local_harvest_dir}."
                )
            input_paths[key] = discovered[key]
            raw_shas[key] = file_sha256(discovered[key])
    else:
        selected_keys = list(datasets) if datasets is not None else list(BPC_SOURCE_URLS.keys())
        eff_transport = blocked_network_transport() if offline else transport
        for key in selected_keys:
            if key not in urls:
                raise ValueError(f"Unknown BPC dataset key: {key!r}")
            fname = BPC_RAW_FILENAMES.get(key, f"{key}.csv")
            blocked, reason = is_blocked_bpc_file(Path(fname))
            if blocked and reason is not None:
                skipped_files[fname] = reason
                continue
            dl_path, sha = fetch_with_content_guard(
                urls[key],
                paths.raw_dir / fname,
                tier=TIER,
                expected_kind="csv",
                transport=eff_transport,
                offline=offline,
                label=f"BPC {key}",
            )
            input_paths[key] = dl_path
            raw_shas[key] = sha

    parsers = {
        "dotgov_trend": parse_bpc_dotgov_trend,
        "job_descriptions": parse_bpc_job_descriptions,
        "election_workers_w_pop": parse_bpc_election_workers_w_pop,
        "leo_population": parse_bpc_leo_population,
        "weighted_equipment_age": parse_bpc_weighted_equipment_age,
    }

    parquets: dict[str, Path] = {}
    receipts: dict[str, Path] = {}
    row_counts: dict[str, int] = {}
    scrub_stats: dict[str, BpcScrubStats] = {}
    jobs_df_for_rollup: pd.DataFrame | None = None

    for key, src_path in input_paths.items():
        parser_fn = parsers[key]
        df, stats = parser_fn(src_path)
        scrub_stats[key] = stats
        if key == "job_descriptions":
            jobs_df_for_rollup = df
        elif key == "election_workers_w_pop" and jobs_df_for_rollup is None:
            jobs_df_for_rollup = df

        pq_path, rec_path = write_parquet_with_receipt(
            df,
            paths.external_dir / f"bpc_{key}.parquet",
            source_urls=[urls.get(key, str(src_path))],
            entity_grain=ENTITY_GRAIN,
            tier=TIER,
            raw_sha256={src_path.name: raw_shas[key]},
            extra_meta={
                "dataset_key": key,
                "dropped_pii_columns": list(stats.dropped_columns),
                "emails_redacted": stats.emails_redacted,
                "phones_redacted": stats.phones_redacted,
                "skipped_files": skipped_files,
            },
        )
        parquets[key] = pq_path
        receipts[key] = rec_path
        row_counts[key] = len(df)

    if jobs_df_for_rollup is not None:
        rollup_df = build_bpc_workforce_state_year(jobs_df_for_rollup)
        rollup_src_key = (
            "job_descriptions" if "job_descriptions" in input_paths else "election_workers_w_pop"
        )
        rpq, rrec = write_parquet_with_receipt(
            rollup_df,
            paths.external_dir / "bpc_workforce_state_year.parquet",
            source_urls=[urls.get(rollup_src_key, str(input_paths[rollup_src_key]))],
            entity_grain=AGGREGATE_ENTITY_GRAIN,
            tier=TIER,
            raw_sha256={input_paths[rollup_src_key].name: raw_shas[rollup_src_key]},
            extra_meta={"derived_from": rollup_src_key},
        )
        parquets["workforce_state_year"] = rpq
        receipts["workforce_state_year"] = rrec
        row_counts["workforce_state_year"] = len(rollup_df)

    logger.success(f"Built BPC governance artifacts: {row_counts} (skipped={len(skipped_files)})")
    return BpcBuildResult(
        paths=paths,
        parquets=parquets,
        receipts=receipts,
        row_counts=row_counts,
        scrub_stats=scrub_stats,
        skipped_files=skipped_files,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Ingest and PII-scrub Bipartisan Policy Center election-infrastructure CSVs."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument(
        "--local-harvest-dir",
        type=Path,
        default=None,
        help="Optional read-only local BPC harvest directory instead of GitHub raw fetches.",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Read cached raw CSV files offline with zero HTTP requests.",
    )
    args = parser.parse_args(argv)
    build_bpc(
        args.data_dir,
        local_harvest_dir=args.local_harvest_dir,
        offline=args.skip_downloads,
    )


if __name__ == "__main__":
    main()
