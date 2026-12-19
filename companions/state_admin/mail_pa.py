"""Tier A / Tier C connector for Pennsylvania SURE SODA `$group` mail stats and DOS bulk data.

CRITICAL P0 PII GUARDRAIL:
- All four PA SURE Socrata mail-ballot datasets (`2020G: mcba-yywm`, `2022G: uhfm-zhus`,
  `2024G: 3q5t-ddp8`, `2026G: nbwd-pfn4`) contain individual voter-level rows, with 2020G &
  2022G exposing exact `YYYY-MM-DD` `dateofbirth`!
- This connector enforces a hard fail-closed query guard (`assert_pa_soda_query_pii_safe`)
  requiring server-side SODA `$group` aggregation (`countyname, mailapplicationtype, party,
  ballotreturneddate IS NOT NULL`) and **EXPLICITLY EXCLUDING** `dateofbirth` from every
  `$select`, `$group`, `$where`, `$order`, and emitted Parquet column!
- Supports Tier A server-side `$group` queries (`companions/state_admin/mail_pa/`) AND Tier C
  pre-aggregated local summary CSV ingestion (`companions_local/state_admin/mail_pa/`).
- Also ingests PA Department of State Tier A bulk files (`calamine` + encoding detection):
  - Certified provisional ballots `.xlsx` (fixing upstream `'Elligibility Challenged'` typo and
    normalizing mixed 0-1 vs 0-100 percentage scales strictly to `[0.0, 1.0]`).
  - Weekly `currentvotestats.xlsx` (`Reg Voter` sheet).
  - Precinct headerless `vrstat2026` TXT (UTF-8 / Latin-1 fallback, aggregated to 67 counties).
  - Mail ballot data summary `.xlsx` (`Mail ballot by county`, normalized to `[0.0, 1.0]`).

Normalizes all 67 Pennsylvania counties (`42001`..`42133`) fail-closed and enforces strict
`voter_aggregate` PII cleanliness and ODCS v3.2.0 Arrow parity.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
import csv
from dataclasses import dataclass, replace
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
    fetch_socrata_paginated,
    fetch_with_content_guard,
    paths_for,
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
)
from eavs.download import DEFAULT_USER_AGENT, blocked_network_transport
from eavs.io import (
    apply_arrow_schema,
    clean_opt_str_scalar,
    file_sha256,
    safe_rate,
    write_text_atomic,
)

CONNECTOR_NAME: str = "state_admin_mail_pa"
TIER_A: ConnectorTier = "A"
TIER_C: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
SUBDIR: str = "state_admin/mail_pa"

PA_SURE_SODA_ENDPOINTS: dict[int, str] = {
    2020: "https://data.pa.gov/resource/mcba-yywm.json",
    2022: "https://data.pa.gov/resource/uhfm-zhus.json",
    2024: "https://data.pa.gov/resource/3q5t-ddp8.json",
    2026: "https://data.pa.gov/resource/nbwd-pfn4.json",
}
PA_SURE_STATUS_REASON_YEARS: tuple[int, ...] = (2024, 2026)

PA_DOS_PROVISIONAL_2026P_URL: str = (
    "https://www.pa.gov/content/dam/copapwp-pagov/en/dos/resources/voting-and-elections/"
    "bulk-data/2026-general-primary/certified-provisional-ballots-2026-primary.xlsx"
)
PA_DOS_MAIL_SUMMARY_2026P_URL: str = (
    "https://www.pa.gov/content/dam/copapwp-pagov/en/dos/resources/voting-and-elections/"
    "bulk-data/2026-general-primary/mail-ballot-data-summary-2026-primary.xlsx"
)
PA_DOS_WEEKLY_VR_URL: str = (
    "https://www.pa.gov/content/dam/copapwp-pagov/en/dos/resources/voting-and-elections/"
    "voting-and-election-statistics/currentvotestats.xlsx"
)
PA_DOS_VRSTAT_2026G_URL: str = (
    "https://www.pa.gov/content/dam/copapwp-pagov/en/dos/resources/voting-and-elections/"
    "voting-and-election-statistics/voter-registration-statistics/"
    "vrstat2026_g-9098-_20261110.txt"
)

# Server-side SODA $group query strictly excluding dateofbirth
PA_SODA_SUMMARY_SELECT: str = (
    "countyname, mailapplicationtype, party, "
    "ballotreturneddate IS NOT NULL as ballot_returned, count(*) as ballot_count"
)
PA_SODA_SUMMARY_GROUP: str = (
    "countyname, mailapplicationtype, party, ballotreturneddate IS NOT NULL"
)
PA_SODA_STATUS_SELECT: str = (
    "countyname, party, ballot_application_disposition, disposition_reason, "
    "id_verification_status, ballot_status, ballot_status_reason, count(*) as ballot_count"
)
PA_SODA_STATUS_GROUP: str = (
    "countyname, party, ballot_application_disposition, disposition_reason, "
    "id_verification_status, ballot_status, ballot_status_reason"
)

_FORBIDDEN_PA_PII_RE = re.compile(
    r"(?:^|[^a-z0-9])(?:dateofbirth|date_of_birth|dob|birth_?date|birth_?year|voter_?id|ssn)"
    r"(?:$|[^a-z0-9])",
    re.IGNORECASE,
)

DEFAULT_PAGE_SIZE: int = 50_000
DEFAULT_MAX_PAGES: int = 50
DEFAULT_TIMEOUT_SECONDS: float = 60.0

# Complete official Census 5-digit county FIPS map for all 67 Pennsylvania counties (42001..42133).
PA_COUNTY_NAME_TO_FIPS: dict[str, str] = {
    "ADAMS": "42001",
    "ALLEGHENY": "42003",
    "ARMSTRONG": "42005",
    "BEAVER": "42007",
    "BEDFORD": "42009",
    "BERKS": "42011",
    "BLAIR": "42013",
    "BRADFORD": "42015",
    "BUCKS": "42017",
    "BUTLER": "42019",
    "CAMBRIA": "42021",
    "CAMERON": "42023",
    "CARBON": "42025",
    "CENTRE": "42027",
    "CHESTER": "42029",
    "CLARION": "42031",
    "CLEARFIELD": "42033",
    "CLINTON": "42035",
    "COLUMBIA": "42037",
    "CRAWFORD": "42039",
    "CUMBERLAND": "42041",
    "DAUPHIN": "42043",
    "DELAWARE": "42045",
    "ELK": "42047",
    "ERIE": "42049",
    "FAYETTE": "42051",
    "FOREST": "42053",
    "FRANKLIN": "42055",
    "FULTON": "42057",
    "GREENE": "42059",
    "HUNTINGDON": "42061",
    "INDIANA": "42063",
    "JEFFERSON": "42065",
    "JUNIATA": "42067",
    "LACKAWANNA": "42069",
    "LANCASTER": "42071",
    "LAWRENCE": "42073",
    "LEBANON": "42075",
    "LEHIGH": "42077",
    "LUZERNE": "42079",
    "LYCOMING": "42081",
    "MCKEAN": "42083",
    "MERCER": "42085",
    "MIFFLIN": "42087",
    "MONROE": "42089",
    "MONTGOMERY": "42091",
    "MONTOUR": "42093",
    "NORTHAMPTON": "42095",
    "NORTHUMBERLAND": "42097",
    "PERRY": "42099",
    "PHILADELPHIA": "42101",
    "PIKE": "42103",
    "POTTER": "42105",
    "SCHUYLKILL": "42107",
    "SNYDER": "42109",
    "SOMERSET": "42111",
    "SULLIVAN": "42113",
    "SUSQUEHANNA": "42115",
    "TIOGA": "42117",
    "UNION": "42119",
    "VENANGO": "42121",
    "WARREN": "42123",
    "WASHINGTON": "42125",
    "WAYNE": "42127",
    "WESTMORELAND": "42129",
    "WYOMING": "42131",
    "YORK": "42133",
}

PA_COUNTY_CODE_TO_NAME: dict[int, str] = {
    idx + 1: name
    for idx, (name, _) in enumerate(sorted(PA_COUNTY_NAME_TO_FIPS.items(), key=lambda kv: kv[1]))
}
PA_COUNTY_CODE_TO_FIPS: dict[int, str] = {
    code: PA_COUNTY_NAME_TO_FIPS[name] for code, name in PA_COUNTY_CODE_TO_NAME.items()
}

_PA_BRIDGE_REL = RelationshipSpec(
    from_columns=("county_fips_2022",),
    to_dataset="dim_county_2022",
    to_columns=("county_fips_2022",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="Pennsylvania 67-county foreign key to dim_county_2022 (42001-42133).",
)

PA_SURE_MAIL_SUMMARY_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_name", pa.string()),
    ("mail_application_type", pa.string()),
    ("party", pa.string()),
    ("total_requests", pa.int64()),
    ("total_returned", pa.int64()),
    ("return_rate", pa.float64()),
)

PA_SURE_STATUS_REASONS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_name", pa.string()),
    ("party", pa.string()),
    ("ballot_application_disposition", pa.string()),
    ("disposition_reason", pa.string()),
    ("id_verified", pa.bool_()),
    ("ballot_status", pa.string()),
    ("ballot_status_reason", pa.string()),
    ("ballot_count", pa.int64()),
)

PA_DOS_PROVISIONAL_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("election_type", pa.string()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_name", pa.string()),
    ("provisional_counted", pa.int64()),
    ("provisional_partially_counted", pa.int64()),
    ("provisional_rejected", pa.int64()),
    ("provisional_total", pa.int64()),
    ("provisional_counted_rate", pa.float64()),
    ("provisional_partially_counted_rate", pa.float64()),
    ("provisional_rejected_rate", pa.float64()),
    ("reason_court_order", pa.int64()),
    ("reason_mail_not_returned", pa.int64()),
    ("reason_name_not_on_list", pa.int64()),
    ("reason_id_not_supplied", pa.int64()),
    ("reason_eligibility_challenged", pa.int64()),
    ("reason_not_dr_in_primary", pa.int64()),
    ("reason_sum", pa.int64()),
    ("reason_mail_not_returned_rate", pa.float64()),
)

PA_DOS_WEEKLY_VR_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("snapshot_date", pa.string()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_name", pa.string()),
    ("democratic", pa.int64()),
    ("republican", pa.int64()),
    ("no_affiliation", pa.int64()),
    ("other", pa.int64()),
    ("total_registered", pa.int64()),
)

PA_DOS_VRSTAT_COUNTY_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("election_type", pa.string()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_name", pa.string()),
    ("precinct_count", pa.int64()),
    ("democratic", pa.int64()),
    ("republican", pa.int64()),
    ("libertarian", pa.int64()),
    ("other", pa.int64()),
    ("total_registered", pa.int64()),
)

PA_DOS_MAIL_SUMMARY_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("election_type", pa.string()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_name", pa.string()),
    ("cancelled_ballots", pa.int64()),
    ("recorded_ballots", pa.int64()),
    ("returned_ballots", pa.int64()),
    ("total_ballots", pa.int64()),
    ("cancelled_rate_of_total", pa.float64()),
    ("returned_rate_of_total", pa.float64()),
    ("recorded_rate_of_returned", pa.float64()),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "pa_sure_mail_summary": build_state_admin_spec(
        dataset_id="st_pa_sure_mail_summary",
        table_name="pa_sure_mail_summary",
        tier=TIER_A,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "county_fips_2022", "mail_application_type", "party"),
        relationships=(_PA_BRIDGE_REL,),
        caveats=(
            "P0 PII GUARD: Strictly queried via server-side SODA $group excluding voter-level "
            "dateofbirth across 2020-2026G PA SURE endpoints (mcba-yywm, uhfm-zhus, 3q5t-ddp8, "
            "nbwd-pfn4).",
        ),
        description=(
            "Pennsylvania SURE mail ballot requests and returns by county, app type, and party."
        ),
    ),
    "pa_sure_mail_status_reasons": build_state_admin_spec(
        dataset_id="st_pa_sure_mail_status_reasons",
        table_name="pa_sure_mail_status_reasons",
        tier=TIER_A,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=(
            "Year",
            "county_fips_2022",
            "party",
            "ballot_application_disposition",
            "disposition_reason",
            "id_verified",
            "ballot_status",
            "ballot_status_reason",
        ),
        relationships=(_PA_BRIDGE_REL,),
        concept_tags={"ballot_count": "mail-rejection-count"},
        caveats=(
            "Harmonizes id_verification_status across 2024G (false/true) and 2026G (0/1) into "
            "nullable boolean; strictly excludes voter-level dateofbirth.",
        ),
        description="Pennsylvania SURE 2024G/2026G mail disposition and status reasons by county.",
    ),
    "pa_dos_provisional_county": build_state_admin_spec(
        dataset_id="st_pa_dos_provisional_county",
        table_name="pa_dos_provisional_county",
        tier=TIER_A,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "election_type", "county_fips_2022"),
        relationships=(_PA_BRIDGE_REL,),
        caveats=(
            "Fixes upstream 'Elligibility Challenged' typo and harmonizes mixed 0-1 proportions "
            "(sheet 1) and 0-100 percentages (sheet 4) to [0.0, 1.0] rates.",
        ),
        description=(
            "Pennsylvania DOS certified provisional ballot dispositions & reasons by county."
        ),
    ),
    "pa_dos_weekly_vr": build_state_admin_spec(
        dataset_id="st_pa_dos_weekly_vr",
        table_name="pa_dos_weekly_vr",
        tier=TIER_A,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("snapshot_date", "county_fips_2022"),
        relationships=(_PA_BRIDGE_REL,),
        caveats=("Parsed from PA DOS weekly currentvotestats.xlsx Reg Voter sheet via calamine.",),
        description="Pennsylvania DOS weekly voter registration totals by county and party.",
    ),
    "pa_dos_vrstat_county": build_state_admin_spec(
        dataset_id="st_pa_dos_vrstat_county",
        table_name="pa_dos_vrstat_county",
        tier=TIER_A,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "election_type", "county_fips_2022"),
        relationships=(_PA_BRIDGE_REL,),
        caveats=(
            "Aggregated from headerless PA vrstat precinct CSV (9,098 precincts) using official "
            "readme layout and county codes 01..67 -> 42001..42133.",
        ),
        description="Pennsylvania DOS vrstat precinct voter registration rolled up to 67 counties.",
    ),
    "pa_dos_mail_summary_county": build_state_admin_spec(
        dataset_id="st_pa_dos_mail_summary_county",
        table_name="pa_dos_mail_summary_county",
        tier=TIER_A,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "election_type", "county_fips_2022"),
        relationships=(_PA_BRIDGE_REL,),
        concept_tags={"cancelled_ballots": "mail-rejection-count"},
        caveats=("Normalizes 0-100 upstream percentage columns strictly to [0.0, 1.0] rates.",),
        description="Pennsylvania DOS official mail ballot summary by county.",
    ),
}


@dataclass(frozen=True)
class PaMailBuildResult:
    """Outputs and provenance receipts produced by `build_pa_mail`."""

    paths_tier_a: CompanionPaths
    paths_tier_c: CompanionPaths
    artifacts: dict[str, Path]
    receipts: dict[str, Path]
    odcs_contracts: dict[str, Path]
    row_counts: dict[str, int]


def map_pa_county_to_fips(name_or_code: object) -> str:
    """Map a Pennsylvania county name or numeric code (1..67) to 5-digit FIPS (`42001`..`42133`)."""
    if isinstance(name_or_code, (int, float)) and not pd.isna(name_or_code):
        if float(name_or_code).is_integer() and int(name_or_code) in PA_COUNTY_CODE_TO_FIPS:
            return PA_COUNTY_CODE_TO_FIPS[int(name_or_code)]
    cleaned = clean_opt_str_scalar(name_or_code)
    if cleaned is None:
        raise ValueError(f"Blank/null PA county identifier: {name_or_code!r}")
    if cleaned.isdigit() and int(cleaned) in PA_COUNTY_CODE_TO_FIPS:
        return PA_COUNTY_CODE_TO_FIPS[int(cleaned)]
    norm = normalize_county_name(cleaned, state_abbr="PA")
    norm = norm.replace("MC KEAN", "MCKEAN")
    fips = PA_COUNTY_NAME_TO_FIPS.get(norm)
    if fips is None:
        raise ValueError(f"Unmatched Pennsylvania county: {name_or_code!r} (normalized={norm!r}).")
    return fips


def assert_pa_soda_query_pii_safe(params: Mapping[str, str | int]) -> None:
    """Fail closed if a PA SURE SODA query omits `$group` or touches `dateofbirth` / PII."""
    group_val = str(params.get("$group") or "").strip()
    if not group_val:
        raise ValueError(
            "PA SURE SODA query MUST specify server-side `$group` aggregation; "
            "voter-level row downloads are strictly forbidden."
        )
    for k, v in params.items():
        combined = f"{k}={v}"
        if _FORBIDDEN_PA_PII_RE.search(combined):
            raise ValueError(
                f"PA SURE SODA PII guard blocked forbidden voter-level field in parameter "
                f"{k!r}: {v!r}"
            )


def _normalize_bool_token(raw: object) -> bool | None:
    if raw is None or pd.isna(raw):
        return None
    if isinstance(raw, bool):
        return raw
    txt = str(raw).strip().lower()
    if txt in {"true", "1", "1.0", "t", "yes", "y"}:
        return True
    if txt in {"false", "0", "0.0", "f", "no", "n"}:
        return False
    return None


def _normalize_rate_to_unit_interval(
    raw: object,
    *,
    is_percent_points: bool = False,
) -> float | None:
    """Normalize a proportion or 0-100 percentage-point value strictly to `[0.0, 1.0]`.

    Divides by `100.0` unconditionally whenever `is_percent_points=True` or the input text
    contains `"%"` (preventing 100x inflation on `< 1%` values such as `0.26` or `"0.26%"`
    or `"1.0%"`), and also divides bare numeric values `> 1.0`.
    """
    if raw is None or pd.isna(raw):
        return None
    raw_txt = str(raw).strip()
    if not raw_txt:
        return None
    has_pct_sign = "%" in raw_txt
    txt = raw_txt.replace("%", "").replace(",", "").strip()
    if not txt:
        return None
    val = float(txt)
    if is_percent_points or has_pct_sign or val > 1.0:
        return val / 100.0
    return val


def fetch_pa_sure_soda_summary(
    year: int,
    *,
    endpoint_url: str | None = None,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    page_size: int = DEFAULT_PAGE_SIZE,
    max_pages: int = DEFAULT_MAX_PAGES,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
) -> list[dict[str, Any]]:
    """Fetch server-side `$group` PA SURE mail summary (explicitly excluding `dateofbirth`)."""
    url = endpoint_url or PA_SURE_SODA_ENDPOINTS.get(int(year))
    if not url:
        raise ValueError(
            f"Unsupported PA SURE cycle {year!r}; supported={sorted(PA_SURE_SODA_ENDPOINTS)}."
        )
    assert_tier_a_url_safe(url)
    params: dict[str, str] = {
        "$select": PA_SODA_SUMMARY_SELECT,
        "$group": PA_SODA_SUMMARY_GROUP,
        "$order": "countyname, mailapplicationtype, party",
    }
    assert_pa_soda_query_pii_safe(params)
    return fetch_socrata_paginated(
        url,
        client=client,
        transport=transport,
        params=params,
        page_size=page_size,
        max_pages=max_pages,
        timeout=timeout,
    )


def fetch_pa_sure_soda_status_reasons(
    year: int,
    *,
    endpoint_url: str | None = None,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    page_size: int = DEFAULT_PAGE_SIZE,
    max_pages: int = DEFAULT_MAX_PAGES,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
) -> list[dict[str, Any]]:
    """Fetch server-side `$group` PA SURE 2024G/2026G disposition/status reasons (no DOB)."""
    if int(year) not in PA_SURE_STATUS_REASON_YEARS and endpoint_url is None:
        raise ValueError(
            f"PA SURE status/disposition columns exist only for {PA_SURE_STATUS_REASON_YEARS}, "
            f"got {year!r}."
        )
    url = endpoint_url or PA_SURE_SODA_ENDPOINTS[int(year)]
    assert_tier_a_url_safe(url)
    params: dict[str, str] = {
        "$select": PA_SODA_STATUS_SELECT,
        "$group": PA_SODA_STATUS_GROUP,
        "$order": "countyname, party",
    }
    assert_pa_soda_query_pii_safe(params)
    return fetch_socrata_paginated(
        url,
        client=client,
        transport=transport,
        params=params,
        page_size=page_size,
        max_pages=max_pages,
        timeout=timeout,
    )


def parse_pa_sure_mail_summary(
    raw_rows: Sequence[Mapping[str, Any]],
    *,
    year: int,
) -> pd.DataFrame:
    """Normalize PA SURE `$group` rows (or pre-aggregated summary CSV rows) into county totals."""
    if not raw_rows:
        return apply_arrow_schema(pd.DataFrame(), PA_SURE_MAIL_SUMMARY_SCHEMA)

    # Reject any accidental voter-level dateofbirth field across ALL upstream rows
    checked_keys: set[str] = set()
    for row in raw_rows:
        for k in row:
            ks = str(k)
            if ks not in checked_keys:
                checked_keys.add(ks)
                if _FORBIDDEN_PA_PII_RE.search(ks):
                    raise ValueError(
                        f"P0 PII guard blocked voter-level field {k!r} in PA SURE summary payload!"
                    )

    acc: dict[tuple[str, str, str, str], list[int]] = {}
    for row in raw_rows:
        raw_co = clean_opt_str_scalar(row.get("countyname"))
        if raw_co is None:
            continue
        fips = map_pa_county_to_fips(raw_co)
        cname = normalize_county_name(raw_co, state_abbr="PA")
        app_type = clean_opt_str_scalar(row.get("mailapplicationtype")) or "UNKNOWN"
        party = clean_opt_str_scalar(row.get("party")) or "UNKNOWN"
        key = (fips, cname, app_type, party)
        bucket = acc.setdefault(key, [0, 0])

        if "total_requests" in row:
            req_v, _ = parse_int_or_redacted(pd.Series([row.get("total_requests")]))
            ret_v, _ = parse_int_or_redacted(pd.Series([row.get("total_returned")]))
            req = 0 if pd.isna(req_v.iloc[0]) else int(req_v.iloc[0])
            ret = 0 if pd.isna(ret_v.iloc[0]) else int(ret_v.iloc[0])
            bucket[0] += req
            bucket[1] += ret
        else:
            cnt_v, _ = parse_int_or_redacted(
                pd.Series([row.get("ballot_count") if "ballot_count" in row else row.get("count")])
            )
            cnt = 0 if pd.isna(cnt_v.iloc[0]) else int(cnt_v.iloc[0])
            returned_flag = _normalize_bool_token(row.get("ballot_returned"))
            bucket[0] += cnt
            if returned_flag is True:
                bucket[1] += cnt

    records = [
        {
            "Year": year,
            "State_Abbr": "PA",
            "county_fips_2022": fips,
            "county_name": cname,
            "mail_application_type": app_type,
            "party": party,
            "total_requests": totals[0],
            "total_returned": totals[1],
        }
        for (fips, cname, app_type, party), totals in sorted(acc.items())
    ]
    df = pd.DataFrame(records)
    if df.empty:
        return apply_arrow_schema(df, PA_SURE_MAIL_SUMMARY_SCHEMA)
    df["return_rate"] = safe_rate(df["total_returned"], df["total_requests"])
    return apply_arrow_schema(df, PA_SURE_MAIL_SUMMARY_SCHEMA)


def parse_pa_sure_status_reasons(
    raw_rows: Sequence[Mapping[str, Any]],
    *,
    year: int,
) -> pd.DataFrame:
    """Normalize PA SURE 2024G/2026G disposition/status reasons (harmonizing 0/1 & bool)."""
    if not raw_rows:
        return apply_arrow_schema(pd.DataFrame(), PA_SURE_STATUS_REASONS_SCHEMA)

    checked_keys: set[str] = set()
    for row in raw_rows:
        for k in row:
            ks = str(k)
            if ks not in checked_keys:
                checked_keys.add(ks)
                if _FORBIDDEN_PA_PII_RE.search(ks):
                    raise ValueError(
                        f"P0 PII guard blocked voter-level field {k!r} in PA SURE status payload!"
                    )

    acc: dict[tuple[str, str, str, str, str, bool | None, str, str], int] = {}
    for row in raw_rows:
        raw_co = clean_opt_str_scalar(row.get("countyname"))
        if raw_co is None:
            continue
        fips = map_pa_county_to_fips(raw_co)
        cname = normalize_county_name(raw_co, state_abbr="PA")
        party = clean_opt_str_scalar(row.get("party")) or "UNKNOWN"
        disp = clean_opt_str_scalar(row.get("ballot_application_disposition")) or "UNKNOWN"
        disp_rsn = clean_opt_str_scalar(row.get("disposition_reason")) or "NONE"
        id_ver = _normalize_bool_token(row.get("id_verification_status"))
        b_stat = clean_opt_str_scalar(row.get("ballot_status")) or "UNKNOWN"
        b_rsn = clean_opt_str_scalar(row.get("ballot_status_reason")) or "NONE"
        raw_cnt = row.get("ballot_count") if "ballot_count" in row else row.get("n")
        cnt_v, _ = parse_int_or_redacted(pd.Series([raw_cnt]))
        cnt = 0 if pd.isna(cnt_v.iloc[0]) else int(cnt_v.iloc[0])
        key = (fips, cname, party, disp, disp_rsn, id_ver, b_stat, b_rsn)
        acc[key] = acc.get(key, 0) + cnt

    records = [
        {
            "Year": year,
            "State_Abbr": "PA",
            "county_fips_2022": fips,
            "county_name": cname,
            "party": party,
            "ballot_application_disposition": disp,
            "disposition_reason": disp_rsn,
            "id_verified": id_ver,
            "ballot_status": b_stat,
            "ballot_status_reason": b_rsn,
            "ballot_count": cnt,
        }
        for (fips, cname, party, disp, disp_rsn, id_ver, b_stat, b_rsn), cnt in sorted(
            acc.items(),
            key=lambda kv: (
                kv[0][0],
                kv[0][2],
                kv[0][3],
                kv[0][4],
                str(kv[0][5]),
                kv[0][6],
                kv[0][7],
            ),
        )
    ]
    return apply_arrow_schema(pd.DataFrame(records), PA_SURE_STATUS_REASONS_SCHEMA)


def parse_pa_dos_provisional_xlsx(
    path: Path,
    *,
    year: int = 2026,
    election_type: str = "primary",
) -> pd.DataFrame:
    """Parse PA DOS certified provisional Excel (fixes 'Elligibility' typo & mixed % scales)."""
    target = Path(path)
    sheets = list_excel_sheets_calamine(target)
    tot_sheet = next((s for s in sheets if "provisional totals" in s.lower()), sheets[0])
    rsn_sheet = next(
        (s for s in sheets if "provisional reason" in s.lower() and "by " not in s.lower()), None
    )

    tot_df = read_excel_calamine(target, sheet_name=tot_sheet)
    tot_cols = {re.sub(r"\s+", " ", str(c)).strip().lower(): str(c) for c in tot_df.columns}
    co_col = tot_cols.get("county")
    if co_col is None:
        raise ValueError(
            f"PA provisional totals sheet missing 'County' column: {list(tot_df.columns)}"
        )

    by_fips: dict[str, dict[str, Any]] = {}
    for _, row in tot_df.iterrows():
        raw_co = clean_opt_str_scalar(row[co_col])
        if raw_co is None or raw_co.lower().startswith(("total", "statewide", "grand", "note")):
            continue
        fips = map_pa_county_to_fips(raw_co)
        cname = normalize_county_name(raw_co, state_abbr="PA")

        def _get_int(df_row: pd.Series, cmap: Mapping[str, str], *keys: str) -> int | None:
            for k in keys:
                if k in cmap:
                    v, _ = parse_int_or_redacted(pd.Series([df_row[cmap[k]]]))
                    return None if pd.isna(v.iloc[0]) else int(v.iloc[0])
            return None

        by_fips[fips] = {
            "Year": year,
            "election_type": election_type,
            "State_Abbr": "PA",
            "county_fips_2022": fips,
            "county_name": cname,
            "provisional_counted": _get_int(row, tot_cols, "counted"),
            "provisional_partially_counted": _get_int(row, tot_cols, "partially counted"),
            "provisional_rejected": _get_int(row, tot_cols, "rejected"),
            "provisional_total": _get_int(row, tot_cols, "total"),
            "provisional_counted_rate": _normalize_rate_to_unit_interval(
                row[tot_cols["% counted"]] if "% counted" in tot_cols else None
            ),
            "provisional_partially_counted_rate": _normalize_rate_to_unit_interval(
                row[tot_cols["% partially counted"]] if "% partially counted" in tot_cols else None
            ),
            "provisional_rejected_rate": _normalize_rate_to_unit_interval(
                row[tot_cols["% rejected"]] if "% rejected" in tot_cols else None
            ),
        }

    if rsn_sheet is not None:
        rsn_df = read_excel_calamine(target, sheet_name=rsn_sheet)
        rsn_cols = {re.sub(r"\s+", " ", str(c)).strip().lower(): str(c) for c in rsn_df.columns}
        rco = rsn_cols.get("county")
        if rco is not None:
            for _, row in rsn_df.iterrows():
                raw_co = clean_opt_str_scalar(row[rco])
                if raw_co is None or raw_co.lower().startswith(
                    ("total", "statewide", "grand", "note")
                ):
                    continue
                fips = map_pa_county_to_fips(raw_co)
                rec = by_fips.setdefault(
                    fips,
                    {
                        "Year": year,
                        "election_type": election_type,
                        "State_Abbr": "PA",
                        "county_fips_2022": fips,
                        "county_name": normalize_county_name(raw_co, state_abbr="PA"),
                    },
                )

                def _ri(*cands: str) -> int | None:
                    for k, orig in rsn_cols.items():
                        if any(c in k for c in cands) and not k.startswith("%"):
                            v, _ = parse_int_or_redacted(pd.Series([row[orig]]))
                            return None if pd.isna(v.iloc[0]) else int(v.iloc[0])
                    return None

                rec["reason_court_order"] = _ri("court order")
                rec["reason_mail_not_returned"] = _ri("mail-in or absentee not returned", "mail")
                rec["reason_name_not_on_list"] = _ri("name not on list")
                rec["reason_id_not_supplied"] = _ri("id not supplied")
                # Fix upstream 'Elligibility Challenged' double-l typo
                rec["reason_eligibility_challenged"] = _ri(
                    "elligibility challenged", "eligibility challenged"
                )
                rec["reason_not_dr_in_primary"] = _ri("not d/r")
                rec["reason_sum"] = _ri("sum of provisional reasons")
                pct_mail_col = next(
                    (orig for k, orig in rsn_cols.items() if k.startswith("%") and "mail" in k),
                    None,
                )
                rec["reason_mail_not_returned_rate"] = (
                    _normalize_rate_to_unit_interval(row[pct_mail_col], is_percent_points=True)
                    if pct_mail_col is not None
                    else None
                )

    records = [by_fips[k] for k in sorted(by_fips)]
    return apply_arrow_schema(pd.DataFrame(records), PA_DOS_PROVISIONAL_SCHEMA)


def parse_pa_dos_weekly_vr_xlsx(path: Path) -> pd.DataFrame:
    """Parse PA DOS weekly `currentvotestats.xlsx` (`Reg Voter` sheet) via `calamine`."""
    target = Path(path)
    sheets = list_excel_sheets_calamine(target)
    reg_sheet = next((s for s in sheets if "reg voter" in s.lower()), sheets[0])
    raw = read_excel_calamine(target, sheet_name=reg_sheet, header=None)
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), PA_DOS_WEEKLY_VR_SCHEMA)

    snap_date = target.stem
    for r_idx in range(min(4, len(raw))):
        for cell in raw.iloc[r_idx].tolist():
            txt = clean_opt_str_scalar(cell)
            if txt:
                m = re.search(r"(\d{1,2})/(\d{1,2})/(\d{4})", txt)
                if m:
                    snap_date = f"{int(m.group(3)):04d}-{int(m.group(1)):02d}-{int(m.group(2)):02d}"
                    break

    m_yr = re.search(r"(?<!\d)(20\d{2})(?!\d)", snap_date)
    yr = int(m_yr.group(1)) if m_yr else 2026

    hdr_idx: int | None = None
    for r_idx in range(min(6, len(raw))):
        c0 = (clean_opt_str_scalar(raw.iloc[r_idx, 0]) or "").lower()
        if "county" in c0:
            hdr_idx = r_idx
            break
    if hdr_idx is None:
        raise ValueError(f"Could not find CountyName header row in PA weekly VR {target}.")

    hdr = [re.sub(r"\s+", " ", str(v or "")).strip().lower() for v in raw.iloc[hdr_idx].tolist()]
    col_idx: dict[str, int] = {}
    for c_i, lbl in enumerate(hdr):
        if lbl in {"dem", "democratic"}:
            col_idx["democratic"] = c_i
        elif lbl in {"rep", "republican"}:
            col_idx["republican"] = c_i
        elif "no aff" in lbl or "non-aff" in lbl:
            col_idx["no_affiliation"] = c_i
        elif lbl == "other":
            col_idx["other"] = c_i
        elif "total" in lbl:
            col_idx["total_registered"] = c_i

    records: list[dict[str, Any]] = []
    for r_idx in range(hdr_idx + 1, len(raw)):
        raw_co = clean_opt_str_scalar(raw.iloc[r_idx, 0])
        if raw_co is None:
            continue
        if raw_co.lower().startswith(("total", "statewide", "pa total", "grand")):
            break
        fips = map_pa_county_to_fips(raw_co)
        cname = normalize_county_name(raw_co, state_abbr="PA")
        vals: dict[str, int | None] = {}
        for k in ("democratic", "republican", "no_affiliation", "other", "total_registered"):
            if k in col_idx:
                sv, _ = parse_int_or_redacted(pd.Series([raw.iloc[r_idx, col_idx[k]]]))
                vals[k] = None if pd.isna(sv.iloc[0]) else int(sv.iloc[0])
            else:
                vals[k] = None
        if vals["total_registered"] is None:
            parts = [
                vals[p]
                for p in ("democratic", "republican", "no_affiliation", "other")
                if vals[p] is not None
            ]
            vals["total_registered"] = sum(parts) if parts else None
        records.append(
            {
                "Year": yr,
                "snapshot_date": snap_date,
                "State_Abbr": "PA",
                "county_fips_2022": fips,
                "county_name": cname,
                **vals,
            }
        )
    df = pd.DataFrame(records)
    if df.empty:
        return apply_arrow_schema(df, PA_DOS_WEEKLY_VR_SCHEMA)
    df = df.sort_values(["snapshot_date", "county_fips_2022"], kind="mergesort").reset_index(
        drop=True
    )
    return apply_arrow_schema(df, PA_DOS_WEEKLY_VR_SCHEMA)


def parse_pa_dos_vrstat_txt(path: Path) -> pd.DataFrame:
    """Parse headerless PA DOS precinct `vrstat*.txt` CSV and roll up to 67 counties."""
    target = Path(path)
    enc = detect_text_encoding(target)
    acc: dict[tuple[int, str, str, str], list[int]] = {}

    with target.open("r", encoding=enc, newline="") as fh:
        reader = csv.reader(fh)
        for row in reader:
            if len(row) < 16:
                continue
            yr_txt = str(row[0]).strip().strip('"')
            if not yr_txt.isdigit():
                continue
            yr = int(yr_txt)
            etype = str(row[1]).strip().strip('"').upper() or "G"
            county_code = int(str(row[2]).strip().strip('"'))
            fips = map_pa_county_to_fips(county_code)
            cname = PA_COUNTY_CODE_TO_NAME[county_code]

            # Official readme layout: pairs of (rank, abbr, count) starting at col 4
            party_counts = {"DEM": 0, "REP": 0, "LIB": 0, "OTH": 0}
            for base in (4, 7, 10, 13, 16, 19):
                if base + 2 >= len(row):
                    break
                p_abbr = str(row[base + 1]).strip().strip('"').upper()
                cnt_txt = str(row[base + 2]).strip().strip('"')
                cnt = int(cnt_txt) if cnt_txt.isdigit() else 0
                if p_abbr in party_counts:
                    party_counts[p_abbr] += cnt
                elif cnt > 0:
                    party_counts["OTH"] += cnt

            key = (yr, etype, fips, cname)
            b = acc.setdefault(key, [0, 0, 0, 0, 0])
            b[0] += 1  # precinct count
            b[1] += party_counts["DEM"]
            b[2] += party_counts["REP"]
            b[3] += party_counts["LIB"]
            b[4] += party_counts["OTH"]

    records = [
        {
            "Year": yr,
            "election_type": etype,
            "State_Abbr": "PA",
            "county_fips_2022": fips,
            "county_name": cname,
            "precinct_count": v[0],
            "democratic": v[1],
            "republican": v[2],
            "libertarian": v[3],
            "other": v[4],
            "total_registered": v[1] + v[2] + v[3] + v[4],
        }
        for (yr, etype, fips, cname), v in sorted(acc.items())
    ]
    return apply_arrow_schema(pd.DataFrame(records), PA_DOS_VRSTAT_COUNTY_SCHEMA)


def parse_pa_dos_mail_summary_xlsx(
    path: Path,
    *,
    year: int = 2026,
    election_type: str = "primary",
) -> pd.DataFrame:
    """Parse PA DOS `mail-ballot-data-summary-*.xlsx` (`Mail ballot by county` sheet)."""
    target = Path(path)
    sheets = list_excel_sheets_calamine(target)
    co_sheet = next((s for s in sheets if "by county" in s.lower()), sheets[0])
    df_raw = read_excel_calamine(target, sheet_name=co_sheet)
    cols = {re.sub(r"\s+", " ", str(c)).strip().lower(): str(c) for c in df_raw.columns}
    co_col = cols.get("county")
    if co_col is None:
        raise ValueError(f"PA mail summary sheet missing 'County' column: {list(df_raw.columns)}")

    records: list[dict[str, Any]] = []
    for _, row in df_raw.iterrows():
        raw_co = clean_opt_str_scalar(row[co_col])
        if raw_co is None or raw_co.lower().startswith(("total", "statewide", "grand", "note")):
            continue
        fips = map_pa_county_to_fips(raw_co)
        cname = normalize_county_name(raw_co, state_abbr="PA")

        def _gi(k: str) -> int | None:
            orig = cols.get(k)
            if orig is None:
                return None
            v, _ = parse_int_or_redacted(pd.Series([row[orig]]))
            return None if pd.isna(v.iloc[0]) else int(v.iloc[0])

        def _gr(k: str) -> float | None:
            orig = cols.get(k)
            return (
                _normalize_rate_to_unit_interval(row[orig], is_percent_points=True)
                if orig is not None
                else None
            )

        records.append(
            {
                "Year": year,
                "election_type": election_type,
                "State_Abbr": "PA",
                "county_fips_2022": fips,
                "county_name": cname,
                "cancelled_ballots": _gi("total cancelled ballots"),
                "recorded_ballots": _gi("total recorded ballots"),
                "returned_ballots": _gi("total returned ballots"),
                "total_ballots": _gi("total ballots"),
                "cancelled_rate_of_total": _gr("% cancelled of total ballots"),
                "returned_rate_of_total": _gr("% returned of total ballots"),
                "recorded_rate_of_returned": _gr("% recorded of total returned"),
            }
        )
    df = pd.DataFrame(records)
    if df.empty:
        return apply_arrow_schema(df, PA_DOS_MAIL_SUMMARY_SCHEMA)
    df = df.sort_values(
        ["Year", "election_type", "county_fips_2022"], kind="mergesort"
    ).reset_index(drop=True)
    return apply_arrow_schema(df, PA_DOS_MAIL_SUMMARY_SCHEMA)


def _emit_pa_table(
    df: pd.DataFrame,
    *,
    table_key: str,
    paths: CompanionPaths,
    tier: ConnectorTier,
    source_urls: Sequence[str],
    raw_sha256: Mapping[str, str],
    artifacts: dict[str, Path],
    receipts: dict[str, Path],
    odcs_contracts: dict[str, Path],
    row_counts: dict[str, int],
) -> None:
    spec = replace(DATASET_SPECS[table_key], tier=tier)
    pq_path, rec_path = write_parquet_with_receipt(
        df,
        paths.external_dir / f"{spec.table_name}.parquet",
        source_urls=source_urls,
        entity_grain=ENTITY_GRAIN,
        tier=tier,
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


def build_pa_mail(
    data_dir: Path | None = None,
    *,
    soda_years: Sequence[int] = (2020, 2022, 2024, 2026),
    local_csv_dir: Path | None = None,
    include_soda: bool = True,
    include_dos_bulk: bool = True,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
) -> PaMailBuildResult:
    """Build PA SURE `$group` mail Parquets (Tier A or Tier C local CSVs) and PA DOS bulk tables."""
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
        # 1. PA SURE mail summary & status reasons (server-side $group OR Tier C local CSVs)
        if local_csv_dir is not None:
            lroot = Path(local_csv_dir)
            sum_frames: list[pd.DataFrame] = []
            rsn_frames: list[pd.DataFrame] = []
            csv_shas: dict[str, str] = {}
            for csv_file in sorted(lroot.glob("*.csv")):
                m_yr = re.search(r"(?<!\d)(20\d{2})(?!\d)", csv_file.name)
                if not m_yr:
                    continue
                yr = int(m_yr.group(1))
                csv_shas[csv_file.name] = file_sha256(csv_file)
                enc = detect_text_encoding(csv_file)
                with csv_file.open("r", encoding=enc, newline="") as fh:
                    rows = list(csv.DictReader(fh))
                if "status_reasons" in csv_file.name.lower():
                    rsn_frames.append(parse_pa_sure_status_reasons(rows, year=yr))
                elif "summary" in csv_file.name.lower():
                    sum_frames.append(parse_pa_sure_mail_summary(rows, year=yr))
            if sum_frames:
                sum_df = apply_arrow_schema(
                    pd.concat(sum_frames, ignore_index=True)
                    .sort_values(
                        ["Year", "county_fips_2022", "mail_application_type", "party"],
                        kind="mergesort",
                    )
                    .reset_index(drop=True),
                    PA_SURE_MAIL_SUMMARY_SCHEMA,
                )
                _emit_pa_table(
                    sum_df,
                    table_key="pa_sure_mail_summary",
                    paths=paths_c,
                    tier=TIER_C,
                    source_urls=list(PA_SURE_SODA_ENDPOINTS.values()),
                    raw_sha256=csv_shas,
                    artifacts=artifacts,
                    receipts=receipts,
                    odcs_contracts=odcs_contracts,
                    row_counts=row_counts,
                )
            if rsn_frames:
                rsn_df = apply_arrow_schema(
                    pd.concat(rsn_frames, ignore_index=True).reset_index(drop=True),
                    PA_SURE_STATUS_REASONS_SCHEMA,
                )
                _emit_pa_table(
                    rsn_df,
                    table_key="pa_sure_mail_status_reasons",
                    paths=paths_c,
                    tier=TIER_C,
                    source_urls=[PA_SURE_SODA_ENDPOINTS[y] for y in PA_SURE_STATUS_REASON_YEARS],
                    raw_sha256=csv_shas,
                    artifacts=artifacts,
                    receipts=receipts,
                    odcs_contracts=odcs_contracts,
                    row_counts=row_counts,
                )
        elif include_soda:
            sum_frames = []
            rsn_frames = []
            sum_shas: dict[str, str] = {}
            rsn_shas: dict[str, str] = {}
            sum_urls: list[str] = []
            rsn_urls: list[str] = []

            for yr in sorted({int(y) for y in soda_years}):
                raw_sum_path = paths_a.raw_dir / f"pa_sure_{yr}_summary_group.json"
                if (
                    raw_sum_path.is_file()
                    and raw_sum_path.stat().st_size > 0
                    and (offline or transport is None)
                ):
                    srows = json.loads(raw_sum_path.read_text(encoding="utf-8"))
                elif offline:
                    raise FileNotFoundError(
                        f"Offline mode (--skip-downloads): missing cached {raw_sum_path}."
                    )
                else:
                    srows = fetch_pa_sure_soda_summary(yr, client=client, timeout=timeout)
                    write_text_atomic(json.dumps(srows) + "\n", raw_sum_path)
                sum_shas[raw_sum_path.name] = file_sha256(raw_sum_path)
                sum_urls.append(PA_SURE_SODA_ENDPOINTS[yr])
                sum_frames.append(parse_pa_sure_mail_summary(srows, year=yr))

                if yr in PA_SURE_STATUS_REASON_YEARS:
                    raw_rsn_path = paths_a.raw_dir / f"pa_sure_{yr}_status_group.json"
                    if (
                        raw_rsn_path.is_file()
                        and raw_rsn_path.stat().st_size > 0
                        and (offline or transport is None)
                    ):
                        rrows = json.loads(raw_rsn_path.read_text(encoding="utf-8"))
                    elif offline:
                        raise FileNotFoundError(
                            f"Offline mode (--skip-downloads): missing cached {raw_rsn_path}."
                        )
                    else:
                        rrows = fetch_pa_sure_soda_status_reasons(
                            yr, client=client, timeout=timeout
                        )
                        write_text_atomic(json.dumps(rrows) + "\n", raw_rsn_path)
                    rsn_shas[raw_rsn_path.name] = file_sha256(raw_rsn_path)
                    rsn_urls.append(PA_SURE_SODA_ENDPOINTS[yr])
                    rsn_frames.append(parse_pa_sure_status_reasons(rrows, year=yr))

            sum_df = (
                apply_arrow_schema(
                    pd.concat(sum_frames, ignore_index=True)
                    .sort_values(
                        ["Year", "county_fips_2022", "mail_application_type", "party"],
                        kind="mergesort",
                    )
                    .reset_index(drop=True),
                    PA_SURE_MAIL_SUMMARY_SCHEMA,
                )
                if sum_frames
                else apply_arrow_schema(pd.DataFrame(), PA_SURE_MAIL_SUMMARY_SCHEMA)
            )
            _emit_pa_table(
                sum_df,
                table_key="pa_sure_mail_summary",
                paths=paths_a,
                tier=TIER_A,
                source_urls=sum_urls,
                raw_sha256=sum_shas,
                artifacts=artifacts,
                receipts=receipts,
                odcs_contracts=odcs_contracts,
                row_counts=row_counts,
            )

            if rsn_frames:
                rsn_df = apply_arrow_schema(
                    pd.concat(rsn_frames, ignore_index=True).reset_index(drop=True),
                    PA_SURE_STATUS_REASONS_SCHEMA,
                )
                _emit_pa_table(
                    rsn_df,
                    table_key="pa_sure_mail_status_reasons",
                    paths=paths_a,
                    tier=TIER_A,
                    source_urls=rsn_urls,
                    raw_sha256=rsn_shas,
                    artifacts=artifacts,
                    receipts=receipts,
                    odcs_contracts=odcs_contracts,
                    row_counts=row_counts,
                )

        # 2. PA DOS Tier A Bulk artifacts (provisional, weekly VR, vrstat2026, mail summary)
        if include_dos_bulk:
            prov_path, prov_sha = fetch_with_content_guard(
                PA_DOS_PROVISIONAL_2026P_URL,
                paths_a.raw_dir / "certified-provisional-ballots-2026-primary.xlsx",
                tier=TIER_A,
                expected_kind="xlsx",
                client=client,
                offline=offline,
                label="PA DOS 2026P provisional XLSX",
            )
            prov_df = parse_pa_dos_provisional_xlsx(prov_path, year=2026, election_type="primary")
            _emit_pa_table(
                prov_df,
                table_key="pa_dos_provisional_county",
                paths=paths_a,
                tier=TIER_A,
                source_urls=[PA_DOS_PROVISIONAL_2026P_URL],
                raw_sha256={prov_path.name: prov_sha},
                artifacts=artifacts,
                receipts=receipts,
                odcs_contracts=odcs_contracts,
                row_counts=row_counts,
            )

            wvr_path, wvr_sha = fetch_with_content_guard(
                PA_DOS_WEEKLY_VR_URL,
                paths_a.raw_dir / "currentvotestats.xlsx",
                tier=TIER_A,
                expected_kind="xlsx",
                client=client,
                offline=offline,
                label="PA DOS weekly currentvotestats.xlsx",
            )
            wvr_df = parse_pa_dos_weekly_vr_xlsx(wvr_path)
            _emit_pa_table(
                wvr_df,
                table_key="pa_dos_weekly_vr",
                paths=paths_a,
                tier=TIER_A,
                source_urls=[PA_DOS_WEEKLY_VR_URL],
                raw_sha256={wvr_path.name: wvr_sha},
                artifacts=artifacts,
                receipts=receipts,
                odcs_contracts=odcs_contracts,
                row_counts=row_counts,
            )

            vrs_path, vrs_sha = fetch_with_content_guard(
                PA_DOS_VRSTAT_2026G_URL,
                paths_a.raw_dir / "vrstat2026_g.txt",
                tier=TIER_A,
                expected_kind="text",
                client=client,
                offline=offline,
                label="PA DOS vrstat2026_g TXT",
            )
            vrs_df = parse_pa_dos_vrstat_txt(vrs_path)
            _emit_pa_table(
                vrs_df,
                table_key="pa_dos_vrstat_county",
                paths=paths_a,
                tier=TIER_A,
                source_urls=[PA_DOS_VRSTAT_2026G_URL],
                raw_sha256={vrs_path.name: vrs_sha},
                artifacts=artifacts,
                receipts=receipts,
                odcs_contracts=odcs_contracts,
                row_counts=row_counts,
            )

            msum_path, msum_sha = fetch_with_content_guard(
                PA_DOS_MAIL_SUMMARY_2026P_URL,
                paths_a.raw_dir / "mail-ballot-data-summary-2026-primary.xlsx",
                tier=TIER_A,
                expected_kind="xlsx",
                client=client,
                offline=offline,
                label="PA DOS 2026P mail summary XLSX",
            )
            msum_df = parse_pa_dos_mail_summary_xlsx(msum_path, year=2026, election_type="primary")
            _emit_pa_table(
                msum_df,
                table_key="pa_dos_mail_summary_county",
                paths=paths_a,
                tier=TIER_A,
                source_urls=[PA_DOS_MAIL_SUMMARY_2026P_URL],
                raw_sha256={msum_path.name: msum_sha},
                artifacts=artifacts,
                receipts=receipts,
                odcs_contracts=odcs_contracts,
                row_counts=row_counts,
            )

    logger.success(f"Built PA state_admin mail/provisional/VR artifacts: {row_counts}")
    return PaMailBuildResult(
        paths_tier_a=paths_a,
        paths_tier_c=paths_c,
        artifacts=artifacts,
        receipts=receipts,
        odcs_contracts=odcs_contracts,
        row_counts=row_counts,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Fetch PA SURE $group mail stats (no DOB) and PA DOS bulk administrative files."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument(
        "--local-csv-dir",
        type=Path,
        default=None,
        help="Optional local Tier C directory of pre-aggregated PA SURE CSVs.",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Read cached raw files offline with zero HTTP requests.",
    )
    args = parser.parse_args(argv)
    build_pa_mail(args.data_dir, local_csv_dir=args.local_csv_dir, offline=args.skip_downloads)


if __name__ == "__main__":
    main()


__all__ = [
    "CONNECTOR_NAME",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "PA_COUNTY_CODE_TO_FIPS",
    "PA_COUNTY_CODE_TO_NAME",
    "PA_COUNTY_NAME_TO_FIPS",
    "PA_DOS_MAIL_SUMMARY_2026P_URL",
    "PA_DOS_MAIL_SUMMARY_SCHEMA",
    "PA_DOS_PROVISIONAL_2026P_URL",
    "PA_DOS_PROVISIONAL_SCHEMA",
    "PA_DOS_VRSTAT_2026G_URL",
    "PA_DOS_VRSTAT_COUNTY_SCHEMA",
    "PA_DOS_WEEKLY_VR_SCHEMA",
    "PA_DOS_WEEKLY_VR_URL",
    "PA_SODA_STATUS_GROUP",
    "PA_SODA_STATUS_SELECT",
    "PA_SODA_SUMMARY_GROUP",
    "PA_SODA_SUMMARY_SELECT",
    "PA_SURE_MAIL_SUMMARY_SCHEMA",
    "PA_SURE_SODA_ENDPOINTS",
    "PA_SURE_STATUS_REASONS_SCHEMA",
    "PA_SURE_STATUS_REASON_YEARS",
    "SUBDIR",
    "TIER_A",
    "TIER_C",
    "PaMailBuildResult",
    "assert_pa_soda_query_pii_safe",
    "build_pa_mail",
    "fetch_pa_sure_soda_status_reasons",
    "fetch_pa_sure_soda_summary",
    "main",
    "map_pa_county_to_fips",
    "parse_pa_dos_mail_summary_xlsx",
    "parse_pa_dos_provisional_xlsx",
    "parse_pa_dos_vrstat_txt",
    "parse_pa_dos_weekly_vr_xlsx",
    "parse_pa_sure_mail_summary",
    "parse_pa_sure_status_reasons",
]
