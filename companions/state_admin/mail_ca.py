"""Tier A connector for California VBM rejections, NVRA, RoR, SOV, ENR API, and CEDA Esploro.

Covers six official California zero-key administrative & local-election sources:
1. **VoteCal §15377 VBM rejection/curing workbooks** (`.xlsx` / `.xlsm` via `python-calamine`)
   plus historical 2003-2026 VBM statistics (`ca_vbm_statistics_2003_2026.xlsx`).
2. **21 NVRA / Tribal / DMV workbooks** (`.xlsx` / `.xls` / `.xlsm` via `python-calamine`),
   including `#1` non-DMV monthly categories (handling trailing-space sheet names, 7->8 column
   drift adding Native American Sovereign Entities, `'Disabilites'` typo, `'no report'` strings,
   and post-TOTALS footnotes) and `#3-a` DMV New Motor Voter county transactions & language
   preferences (handling 2-row merged language headers via `forward_fill_ssrs_headers`).
3. **15-Day Report of Registration (`county.xlsx` and `pre-reg.xlsx`)** (handling interleaved
   County / Percent / blank 3-row cadence).
4. **2026G Statement of Vote (SOV)** county contest workbooks (`calamine`, interleaved Percent).
5. **California Secretary of State ENR API (`api.sos.ca.gov`)** JSON statewide/county returns
   (handling comma-formatted vote strings and `?f=csv` BOM-less UTF-16-LE with 3 banner lines).
6. **Promoted Tier A zero-WAF CA CEDA (1995-2025)** via Esploro JSON `representationInfo` API
   and `fileRedirect` HTTP GET downloads (strictly GET, never HEAD because S3 presigned redirects
   return HTTP 403 on HEAD).

Normalizes all 58 California counties (`06001`..`06115`) fail-closed and enforces strict
`voter_aggregate` PII cleanliness and ODCS v3.2.0 Arrow parity on every emitted Parquet table.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
import csv
from dataclasses import dataclass
import io
import json
from pathlib import Path
import re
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

CONNECTOR_NAME: str = "state_admin_mail_ca"
CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
SUBDIR: str = "state_admin/mail_ca"

CA_VOTECAL_INDEX_URL: str = (
    "https://www.sos.ca.gov/elections/voter-registration/vote-mail/vbm-rejection-reason-statewide"
)
CA_NVRA_INDEX_URL: str = "https://www.sos.ca.gov/elections/voter-registration/nvra/reports/"
CA_ROR_2026G_COUNTY_URL: str = "https://elections.cdn.sos.ca.gov/ror/15day-gen-2026/county.xlsx"
CA_ROR_2026G_PREREG_URL: str = "https://elections.cdn.sos.ca.gov/ror/15day-gen-2026/pre-reg.xlsx"
CA_SOV_2026G_GOV_URL: str = (
    "https://elections.cdn.sos.ca.gov/statewide-elections/2026-general/sov/20-gov.xlsx"
)
CA_ENR_API_BASE_URL: str = "https://api.sos.ca.gov/returns"
CA_CEDA_ESPLORO_API_URL: str = (
    "https://csu-csus.esploro.exlibrisgroup.com/esplorows/rest/research/viewer/"
    "representationInfo?institution=01CALS_USL&mmsId=99257830890201671&language=en"
)
CA_CEDA_FILE_REDIRECT_BASE: str = "https://scholars.csus.edu/view/fileRedirect"

DEFAULT_TIMEOUT_SECONDS: float = 60.0

# Complete official Census 5-digit county FIPS map for all 58 California counties (06001..06115).
CA_COUNTY_NAME_TO_FIPS: dict[str, str] = {
    "ALAMEDA": "06001",
    "ALPINE": "06003",
    "AMADOR": "06005",
    "BUTTE": "06007",
    "CALAVERAS": "06009",
    "COLUSA": "06011",
    "CONTRA COSTA": "06013",
    "DEL NORTE": "06015",
    "EL DORADO": "06017",
    "FRESNO": "06019",
    "GLENN": "06021",
    "HUMBOLDT": "06023",
    "IMPERIAL": "06025",
    "INYO": "06027",
    "KERN": "06029",
    "KINGS": "06031",
    "LAKE": "06033",
    "LASSEN": "06035",
    "LOS ANGELES": "06037",
    "MADERA": "06039",
    "MARIN": "06041",
    "MARIPOSA": "06043",
    "MENDOCINO": "06045",
    "MERCED": "06047",
    "MODOC": "06049",
    "MONO": "06051",
    "MONTEREY": "06053",
    "NAPA": "06055",
    "NEVADA": "06057",
    "ORANGE": "06059",
    "PLACER": "06061",
    "PLUMAS": "06063",
    "RIVERSIDE": "06065",
    "SACRAMENTO": "06067",
    "SAN BENITO": "06069",
    "SAN BERNARDINO": "06071",
    "SAN DIEGO": "06073",
    "SAN FRANCISCO": "06075",
    "SAN JOAQUIN": "06077",
    "SAN LUIS OBISPO": "06079",
    "SAN MATEO": "06081",
    "SANTA BARBARA": "06083",
    "SANTA CLARA": "06085",
    "SANTA CRUZ": "06087",
    "SHASTA": "06089",
    "SIERRA": "06091",
    "SISKIYOU": "06093",
    "SOLANO": "06095",
    "SONOMA": "06097",
    "STANISLAUS": "06099",
    "SUTTER": "06101",
    "TEHAMA": "06103",
    "TRINITY": "06105",
    "TULARE": "06107",
    "TUOLUMNE": "06109",
    "VENTURA": "06111",
    "YOLO": "06113",
    "YUBA": "06115",
}

CA_COUNTY_NUMBER_TO_FIPS: dict[int, str] = {
    idx + 1: fips
    for idx, (_, fips) in enumerate(sorted(CA_COUNTY_NAME_TO_FIPS.items(), key=lambda kv: kv[1]))
}

_CA_COUNTY_PREFIX_RE = re.compile(r"^(?:CITY\s+AND\s+COUNTY\s+OF|COUNTY\s+OF)\s+", re.IGNORECASE)
_CA_SKIP_ROW_RE = re.compile(
    r"^(?:TOTALS?\*?|STATE\s+TOTALS?\*?|STATEWIDE\*?|PERCENT\*?|%|\*.*|NOTE:?.*|SOURCE:?.*|"
    r"CALIFORNIA\s+TOTALS?)$",
    re.IGNORECASE,
)
_MONTH_MAP: dict[str, int] = {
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
_CA_BRIDGE_REL = RelationshipSpec(
    from_columns=("county_fips_2022",),
    to_dataset="dim_county_2022",
    to_columns=("county_fips_2022",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="California 58-county foreign key to dim_county_2022 (06001-06115).",
)

CA_VOTECAL_REJECTIONS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("election_label", pa.string()),
    ("report_as_of_date", pa.string()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_name", pa.string()),
    ("vbm_issued", pa.int64()),
    ("vbm_returned", pa.int64()),
    ("vbm_accepted", pa.int64()),
    ("vbm_rejected", pa.int64()),
    ("vbm_accepted_rate", pa.float64()),
    ("vbm_rejected_rate", pa.float64()),
    ("rej_voter_already_voted", pa.int64()),
    ("rej_ballot_missing_from_envelope", pa.int64()),
    ("rej_multiple_ballots_in_envelope", pa.int64()),
    ("rej_not_received_on_time", pa.int64()),
    ("rej_missing_or_incorrect_address", pa.int64()),
    ("rej_no_voter_signature", pa.int64()),
    ("rej_non_matching_signature", pa.int64()),
    ("rej_no_id_provided", pa.int64()),
    ("rej_contact_county_other", pa.int64()),
    ("source_filename", pa.string()),
)

CA_VBM_HISTORICAL_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("election_date", pa.string()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_name", pa.string()),
    ("vbm_issued", pa.int64()),
    ("vbm_counted", pa.int64()),
    ("vbm_not_counted", pa.int64()),
    ("vbm_not_counted_rate", pa.float64()),
)

CA_NVRA_NON_DMV_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("report_month", pa.int64()),
    ("sheet_name", pa.string()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_name", pa.string()),
    ("public_assistance_agencies", pa.int64()),
    ("disability_agencies", pa.int64()),
    ("armed_forces_offices", pa.int64()),
    ("native_american_sovereign_entities", pa.int64()),
    ("other_nvra_agencies", pa.int64()),
    ("unable_to_distinguish", pa.int64()),
    ("total_non_dmv_registrations", pa.int64()),
    ("no_report_flag", pa.bool_()),
)

CA_NVRA_DMV_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("report_period", pa.string()),
    ("tab_kind", pa.string()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_name", pa.string()),
    ("metric_group", pa.string()),
    ("metric_subgroup", pa.string()),
    ("transaction_count", pa.int64()),
)

CA_ROR_COUNTY_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("report_type", pa.string()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_name", pa.string()),
    ("eligible_voters", pa.int64()),
    ("total_registered", pa.int64()),
    ("democratic", pa.int64()),
    ("republican", pa.int64()),
    ("american_independent", pa.int64()),
    ("green", pa.int64()),
    ("libertarian", pa.int64()),
    ("peace_and_freedom", pa.int64()),
    ("unknown_party", pa.int64()),
    ("other_party", pa.int64()),
    ("no_party_preference", pa.int64()),
)

CA_SOV_COUNTY_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("contest_name", pa.string()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_name", pa.string()),
    ("candidate_label", pa.string()),
    ("party", pa.string()),
    ("votes", pa.int64()),
    ("vote_share", pa.float64()),
)

CA_ENR_API_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("race_title", pa.string()),
    ("geo_level", pa.string()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_name", pa.string()),
    ("party", pa.string()),
    ("incumbent", pa.bool_()),
    ("votes", pa.int64()),
    ("vote_share", pa.float64()),
    ("reporting_status", pa.string()),
    ("reporting_time", pa.string()),
)

CA_CEDA_LOCAL_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_name", pa.string()),
    ("jurisdiction_code", pa.int64()),
    ("candidate_races", pa.int64()),
    ("candidates_count", pa.int64()),
    ("incumbents_running", pa.int64()),
    ("candidate_votes_total", pa.int64()),
    ("measures_count", pa.int64()),
    ("measures_yes_votes", pa.int64()),
    ("measures_no_votes", pa.int64()),
    ("source_file_pid", pa.string()),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "ca_votecal_vbm_rejections": build_state_admin_spec(
        dataset_id="st_ca_votecal_vbm_rejections",
        table_name="ca_votecal_vbm_rejections",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "election_label", "county_fips_2022"),
        relationships=(_CA_BRIDGE_REL,),
        concept_tags={"vbm_rejected": "mail-rejection-count"},
        caveats=(
            "Parsed via python-calamine across .xlsx and .xlsm VoteCal §15377 workbooks; "
            "Total and footnote rows dropped.",
        ),
        description="California VoteCal §15377 county vote-by-mail rejections and reason counts.",
    ),
    "ca_vbm_historical_stats": build_state_admin_spec(
        dataset_id="st_ca_vbm_historical_stats",
        table_name="ca_vbm_historical_stats",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "election_date", "county_fips_2022"),
        relationships=(_CA_BRIDGE_REL,),
        concept_tags={"vbm_not_counted": "mail-rejection-count"},
        caveats=(
            "Historical 2003-2026 CA SOS VBM workbook unpivoted across multi-election year sheets; "
            "scratch Sheet1 omitted.",
        ),
        description="California historical 2003-2026 county VBM issued, counted, and not-counted.",
    ),
    "ca_nvra_non_dmv_monthly": build_state_admin_spec(
        dataset_id="st_ca_nvra_non_dmv_monthly",
        table_name="ca_nvra_non_dmv_monthly",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "report_month", "county_fips_2022"),
        relationships=(_CA_BRIDGE_REL,),
        caveats=(
            "Harmonizes 7->8 column drift adding Native American Sovereign Entities, fixes "
            "'Disabilites' typo, and converts 'no report' cells to null + no_report_flag.",
        ),
        description="California NVRA monthly non-DMV & Tribal voter registrations by county.",
    ),
    "ca_nvra_dmv_motor_voter": build_state_admin_spec(
        dataset_id="st_ca_nvra_dmv_motor_voter",
        table_name="ca_nvra_dmv_motor_voter",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=(
            "Year",
            "report_period",
            "tab_kind",
            "county_fips_2022",
            "metric_group",
            "metric_subgroup",
        ),
        relationships=(_CA_BRIDGE_REL,),
        caveats=(
            "Forward-fills 2-row merged DMV transaction and language preference headers via "
            "python-calamine.",
        ),
        description="California NVRA DMV New Motor Voter county transactions and language prefs.",
    ),
    "ca_ror_county": build_state_admin_spec(
        dataset_id="st_ca_ror_county",
        table_name="ca_ror_county",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "report_type", "county_fips_2022"),
        relationships=(_CA_BRIDGE_REL,),
        caveats=(
            "Strips interleaved Percent and blank rows in CA Report of Registration workbooks "
            "(county.xlsx and pre-reg.xlsx).",
        ),
        description="California 15-Day Report of Registration & Pre-Registration by county/party.",
    ),
    "ca_sov_county_results": build_state_admin_spec(
        dataset_id="st_ca_sov_county_results",
        table_name="ca_sov_county_results",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "contest_name", "county_fips_2022", "candidate_label"),
        relationships=(_CA_BRIDGE_REL,),
        caveats=("Strips interleaved Percent rows from certified CA Statement of Vote Excel.",),
        description="California Statement of Vote county-level contest vote totals.",
    ),
    "ca_enr_results": build_state_admin_spec(
        dataset_id="st_ca_enr_results",
        table_name="ca_enr_results",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "race_title", "geo_level", "county_name", "party"),
        relationships=(_CA_BRIDGE_REL,),
        caveats=(
            "Aggregates api.sos.ca.gov candidate returns to party/contest grain (no candidate "
            "name PII); supports JSON statewide/county payloads and BOM-less UTF-16-LE ?f=csv.",
        ),
        description="California Secretary of State ENR API returns aggregated by race and county.",
    ),
    "ca_ceda_local_elections": build_state_admin_spec(
        dataset_id="acad_ca_ceda_local_elections_api",
        table_name="ca_ceda_local_elections",
        tier=CONNECTOR_TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "county_fips_2022", "jurisdiction_code"),
        relationships=(_CA_BRIDGE_REL,),
        caveats=(
            "Fetched via zero-WAF CSU Sacramento Esploro representationInfo JSON API + HTTP GET "
            "fileRedirect (never HEAD). Aggregated to county x year x jurisdiction_code counts "
            "without individual candidate name fields.",
        ),
        description="California Elections Data Archive (CEDA) 1995-2025 local election aggregates.",
    ),
}


@dataclass(frozen=True)
class CaMailBuildResult:
    """Outputs and provenance receipts produced by `build_ca_mail`."""

    paths: CompanionPaths
    artifacts: dict[str, Path]
    receipts: dict[str, Path]
    odcs_contracts: dict[str, Path]
    row_counts: dict[str, int]
    nvra_manifest_urls: tuple[str, ...]
    ceda_file_catalog: tuple[dict[str, str], ...]


def map_ca_county_to_fips(name: object) -> str:
    """Map a California county name or numeric code (1..58) to 5-digit FIPS (`06001`..`06115`)."""
    if isinstance(name, (int, float)) and not pd.isna(name):
        if float(name).is_integer() and int(name) in CA_COUNTY_NUMBER_TO_FIPS:
            return CA_COUNTY_NUMBER_TO_FIPS[int(name)]
    cleaned = clean_opt_str_scalar(name)
    if cleaned is None:
        raise ValueError(f"Blank/null CA county name: {name!r}")
    if cleaned.isdigit() and int(cleaned) in CA_COUNTY_NUMBER_TO_FIPS:
        return CA_COUNTY_NUMBER_TO_FIPS[int(cleaned)]
    norm = _CA_COUNTY_PREFIX_RE.sub("", cleaned).strip()
    norm = normalize_county_name(norm, state_abbr="CA")
    norm = re.sub(r"\*+$", "", norm).strip()
    fips = CA_COUNTY_NAME_TO_FIPS.get(norm)
    if fips is None:
        raise ValueError(f"Unmatched California county name: {name!r} (normalized={norm!r}).")
    return fips


def _is_skip_county_label(raw: object) -> bool:
    txt = clean_opt_str_scalar(raw)
    if txt is None:
        return True
    low = txt.lower()
    if _CA_SKIP_ROW_RE.match(txt):
        return True
    return any(
        low.startswith(prefix)
        for prefix in (
            "total",
            "state total",
            "statewide",
            "percent",
            "*",
            "note",
            "source",
            "pursuant",
            "1 ",
            "1.",
        )
    )


def _clean_header_token(val: object) -> str:
    txt = clean_opt_str_scalar(val)
    if txt is None:
        return ""
    return re.sub(r"\s+", " ", txt).strip()


def _parse_int_cell(val: object) -> tuple[int | None, bool]:
    """Parse integer count; return `(None, True)` on `'no report'`/`'unavailable'` or redacted."""
    txt = clean_opt_str_scalar(val)
    if txt is None:
        return None, False
    low = txt.lower().strip("*")
    if any(
        tok in low
        for tok in (
            "no report",
            "inc. report",
            "incomplete",
            "unavailable",
            "not available",
            "not provided",
            "not reported",
            "did not report",
            "unknown",
            "pending",
            "none",
        )
    ) or low in {
        "nr",
        "n/r",
        "n/a",
        "na",
        "-",
        "--",
        "---",
        "?",
        "??",
        "tbd",
        "#n/a",
        "#value!",
        "#ref!",
        "#div/0!",
    }:
        return None, True
    # Strip footnote trailing asterisks like "123*" or "1,234**"
    cleaned = txt.rstrip("*").strip()
    ser_vals, ser_flags = parse_int_or_redacted(pd.Series([cleaned]))
    v = ser_vals.iloc[0]
    return (None if pd.isna(v) else int(v)), bool(ser_flags.iloc[0])


def _infer_year_from_text(text: str) -> int | None:
    m = re.search(r"(?<!\d)(199\d|20[0-3]\d)(?!\d)", text)
    return int(m.group(1)) if m else None


def _extract_date_str(val: object) -> str | None:
    if val is None or pd.isna(val):
        return None
    if hasattr(val, "strftime"):
        return str(val.strftime("%Y-%m-%d"))
    txt = clean_opt_str_scalar(val)
    if txt is None:
        return None
    parsed = pd.to_datetime(txt, errors="coerce")
    if pd.notna(parsed):
        return str(parsed.strftime("%Y-%m-%d"))
    return txt


def parse_ca_votecal_workbook(
    path: Path,
    *,
    election_year: int | None = None,
    election_label: str | None = None,
) -> pd.DataFrame:
    """Parse one CA VoteCal §15377 VBM rejection `.xlsx`/`.xlsm` workbook via `calamine`."""
    target = Path(path)
    sheets = list_excel_sheets_calamine(target)
    data_sheet = next(
        (s for s in sheets if "definition" not in s.lower() and "note" not in s.lower()),
        sheets[0],
    )
    raw = read_excel_calamine(target, sheet_name=data_sheet, header=None)
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), CA_VOTECAL_REJECTIONS_SCHEMA)

    # Locate the Jurisdiction header row and column dynamically (handles leading blank col in 2024G)
    header_row_idx: int | None = None
    jur_col_idx: int | None = None
    as_of_date: str | None = None
    banner_text_parts: list[str] = []

    for r_idx in range(min(15, len(raw))):
        row_vals = raw.iloc[r_idx].tolist()
        for c_idx, cell in enumerate(row_vals):
            txt = _clean_header_token(cell)
            if txt.lower() in {"jurisdiction", "county"}:
                header_row_idx = r_idx
                jur_col_idx = c_idx
                break
            if as_of_date is None and hasattr(cell, "strftime"):
                as_of_date = _extract_date_str(cell)
            elif txt and header_row_idx is None:
                banner_text_parts.append(txt)
        if header_row_idx is not None:
            break

    if header_row_idx is None or jur_col_idx is None:
        raise ValueError(f"Could not locate Jurisdiction header row in VoteCal workbook {target}.")

    top_row = raw.iloc[header_row_idx].tolist()
    sub_row = raw.iloc[header_row_idx + 1].tolist() if header_row_idx + 1 < len(raw) else []
    has_sub_header = any(
        any(
            tok in _clean_header_token(v).lower()
            for tok in ("already voted", "signature", "received on time", "missing from envelope")
        )
        for v in sub_row
    )
    data_start = header_row_idx + (2 if has_sub_header else 1)

    # Build normalized column-index mapping
    col_roles: dict[str, int] = {}
    for c_idx in range(jur_col_idx + 1, raw.shape[1]):
        top_lbl = _clean_header_token(top_row[c_idx]).lower()
        sub_lbl = _clean_header_token(sub_row[c_idx]).lower() if has_sub_header else ""
        lbl = sub_lbl or top_lbl
        if not lbl:
            continue
        if "issued" in lbl:
            col_roles["vbm_issued"] = c_idx
        elif "returned" in lbl and "multiple" not in lbl and "total" in top_lbl:
            col_roles["vbm_returned"] = c_idx
        elif "accepted" in lbl and "percent" not in lbl:
            col_roles["vbm_accepted"] = c_idx
        elif "total" in top_lbl and "rejected" in top_lbl and "percent" not in top_lbl:
            col_roles["vbm_rejected"] = c_idx
        elif "already voted" in lbl:
            col_roles["rej_voter_already_voted"] = c_idx
        elif "missing from envelope" in lbl:
            col_roles["rej_ballot_missing_from_envelope"] = c_idx
        elif "multiple ballots" in lbl:
            col_roles["rej_multiple_ballots_in_envelope"] = c_idx
        elif "not received on time" in lbl or "late" in lbl:
            col_roles["rej_not_received_on_time"] = c_idx
        elif "address" in lbl:
            col_roles["rej_missing_or_incorrect_address"] = c_idx
        elif "no voter signature" in lbl or "unsigned" in lbl:
            col_roles["rej_no_voter_signature"] = c_idx
        elif "non-matching signature" in lbl or "non matching signature" in lbl:
            col_roles["rej_non_matching_signature"] = c_idx
        elif "no id" in lbl:
            col_roles["rej_no_id_provided"] = c_idx
        elif "contact your county" in lbl or "further information" in lbl:
            col_roles["rej_contact_county_other"] = c_idx

    inferred_label = election_label or target.stem
    inferred_year = (
        election_year
        or _infer_year_from_text(inferred_label)
        or _infer_year_from_text(" ".join(banner_text_parts))
    )
    if inferred_year is None and as_of_date:
        inferred_year = _infer_year_from_text(as_of_date)
    if inferred_year is None:
        raise ValueError(f"Could not determine election year for VoteCal workbook {target}.")

    records: list[dict[str, Any]] = []
    for r_idx in range(data_start, len(raw)):
        raw_jur = raw.iloc[r_idx, jur_col_idx]
        if _is_skip_county_label(raw_jur):
            continue
        fips = map_ca_county_to_fips(raw_jur)
        rec: dict[str, Any] = {
            "Year": inferred_year,
            "election_label": inferred_label,
            "report_as_of_date": as_of_date,
            "State_Abbr": "CA",
            "county_fips_2022": fips,
            "county_name": clean_opt_str_scalar(raw_jur),
            "source_filename": target.name,
        }
        for role in (
            "vbm_issued",
            "vbm_returned",
            "vbm_accepted",
            "vbm_rejected",
            "rej_voter_already_voted",
            "rej_ballot_missing_from_envelope",
            "rej_multiple_ballots_in_envelope",
            "rej_not_received_on_time",
            "rej_missing_or_incorrect_address",
            "rej_no_voter_signature",
            "rej_non_matching_signature",
            "rej_no_id_provided",
            "rej_contact_county_other",
        ):
            if role in col_roles:
                val_int, _ = _parse_int_cell(raw.iloc[r_idx, col_roles[role]])
                rec[role] = val_int
            else:
                rec[role] = None
        records.append(rec)

    df = pd.DataFrame(records)
    if df.empty:
        return apply_arrow_schema(df, CA_VOTECAL_REJECTIONS_SCHEMA)

    df["vbm_accepted_rate"] = safe_rate(df["vbm_accepted"], df["vbm_returned"])
    df["vbm_rejected_rate"] = safe_rate(df["vbm_rejected"], df["vbm_returned"])
    df = df.sort_values(["Year", "election_label", "county_fips_2022"], kind="mergesort")
    return apply_arrow_schema(df.reset_index(drop=True), CA_VOTECAL_REJECTIONS_SCHEMA)


def parse_ca_vbm_historical_workbook(path: Path) -> pd.DataFrame:
    """Parse CA SOS `ca_vbm_statistics_2003_2026.xlsx` across all 4-digit year tabs."""
    target = Path(path)
    records: list[dict[str, Any]] = []
    for sh in list_excel_sheets_calamine(target):
        sh_clean = sh.strip()
        if not re.fullmatch(r"\d{4}", sh_clean):
            continue
        sheet_year = int(sh_clean)
        raw = read_excel_calamine(target, sheet_name=sh, header=None)
        if len(raw) < 4:
            continue
        r0 = [_clean_header_token(v).lower() for v in raw.iloc[0].tolist()]
        r1 = [_clean_header_token(v).lower() for v in raw.iloc[1].tolist()]
        r2 = raw.iloc[2].tolist()

        # Group columns by election_date present in row 2
        date_blocks: dict[str, dict[str, int]] = {}
        for c_idx in range(1, raw.shape[1]):
            edate = _extract_date_str(r2[c_idx])
            if not edate:
                continue
            hdr = f"{r0[c_idx]} {r1[c_idx]}".strip()
            blk = date_blocks.setdefault(edate, {})
            if "issued" in hdr:
                blk["vbm_issued"] = c_idx
            elif "not counted" in hdr or ("not" in hdr and "voted" not in hdr):
                blk["vbm_not_counted"] = c_idx
            elif "counted" in hdr or "voted" in hdr:
                blk["vbm_counted"] = c_idx

        for r_idx in range(3, len(raw)):
            raw_county = raw.iloc[r_idx, 0]
            if _is_skip_county_label(raw_county):
                continue
            fips = map_ca_county_to_fips(raw_county)
            cname = clean_opt_str_scalar(raw_county)
            for edate, blk in sorted(date_blocks.items()):
                issued = (
                    _parse_int_cell(raw.iloc[r_idx, blk["vbm_issued"]])[0]
                    if "vbm_issued" in blk
                    else None
                )
                counted = (
                    _parse_int_cell(raw.iloc[r_idx, blk["vbm_counted"]])[0]
                    if "vbm_counted" in blk
                    else None
                )
                not_counted = (
                    _parse_int_cell(raw.iloc[r_idx, blk["vbm_not_counted"]])[0]
                    if "vbm_not_counted" in blk
                    else None
                )
                if issued is None and counted is None and not_counted is None:
                    continue
                eyear = _infer_year_from_text(edate) or sheet_year
                records.append(
                    {
                        "Year": eyear,
                        "election_date": edate,
                        "State_Abbr": "CA",
                        "county_fips_2022": fips,
                        "county_name": cname,
                        "vbm_issued": issued,
                        "vbm_counted": counted,
                        "vbm_not_counted": not_counted,
                    }
                )

    df = pd.DataFrame(records)
    if df.empty:
        return apply_arrow_schema(df, CA_VBM_HISTORICAL_SCHEMA)
    denom = pd.to_numeric(df["vbm_counted"], errors="coerce").fillna(0) + pd.to_numeric(
        df["vbm_not_counted"], errors="coerce"
    ).fillna(0)
    df["vbm_not_counted_rate"] = safe_rate(df["vbm_not_counted"], denom)
    df = df.drop_duplicates(subset=["Year", "election_date", "county_fips_2022"], keep="last")
    df = df.sort_values(["Year", "election_date", "county_fips_2022"], kind="mergesort")
    return apply_arrow_schema(df.reset_index(drop=True), CA_VBM_HISTORICAL_SCHEMA)


def _parse_month_year_from_sheet(sheet_name: str) -> tuple[int, int] | None:
    cleaned = re.sub(r"\s+", " ", sheet_name.strip())
    m = re.match(r"^([A-Za-z]+)\s+(\d{2,4})$", cleaned)
    if not m:
        return None
    mon = _MONTH_MAP.get(m.group(1).upper())
    if mon is None:
        return None
    yr_num = int(m.group(2))
    if yr_num < 100:
        yr_num += 2000 if yr_num < 80 else 1900
    return yr_num, mon


def parse_ca_nvra_non_dmv_workbook(path: Path) -> pd.DataFrame:
    """Parse CA NVRA `#1` non-DMV monthly workbook (handles 7->8 col drift & `'no report'`)."""
    target = Path(path)
    records: list[dict[str, Any]] = []
    for sh in list_excel_sheets_calamine(target):
        parsed_my = _parse_month_year_from_sheet(sh)
        if parsed_my is None:
            continue
        yr, mon = parsed_my
        raw = read_excel_calamine(target, sheet_name=sh, header=None)
        if raw.empty:
            continue
        hdr_idx: int | None = None
        for r_idx in range(min(8, len(raw))):
            if _clean_header_token(raw.iloc[r_idx, 0]).lower() == "county":
                hdr_idx = r_idx
                break
        if hdr_idx is None:
            continue

        hdr_cells = [_clean_header_token(v).lower() for v in raw.iloc[hdr_idx].tolist()]
        role_idx: dict[str, int] = {}
        for c_idx, lbl in enumerate(hdr_cells[1:], start=1):
            if "public assistance" in lbl:
                role_idx["public_assistance_agencies"] = c_idx
            elif "disabilit" in lbl:  # handles both 'Disabilites' typo and 'Disabilities'
                role_idx["disability_agencies"] = c_idx
            elif "armed forces" in lbl:
                role_idx["armed_forces_offices"] = c_idx
            elif "native american" in lbl or "sovereign" in lbl or "tribal" in lbl:
                role_idx["native_american_sovereign_entities"] = c_idx
            elif "other agencies" in lbl:
                role_idx["other_nvra_agencies"] = c_idx
            elif "unable to distinguish" in lbl:
                role_idx["unable_to_distinguish"] = c_idx
            elif "total" in lbl:
                role_idx["total_non_dmv_registrations"] = c_idx

        for r_idx in range(hdr_idx + 1, len(raw)):
            raw_c = raw.iloc[r_idx, 0]
            txt_c = clean_opt_str_scalar(raw_c)
            if txt_c is None:
                continue
            if txt_c.lower().startswith("total"):
                break  # Stop before post-TOTALS footnotes
            if _is_skip_county_label(txt_c):
                continue
            fips = map_ca_county_to_fips(txt_c)
            no_rep = False
            rec: dict[str, Any] = {
                "Year": yr,
                "report_month": mon,
                "sheet_name": sh.strip(),
                "State_Abbr": "CA",
                "county_fips_2022": fips,
                "county_name": txt_c,
            }
            for role in (
                "public_assistance_agencies",
                "disability_agencies",
                "armed_forces_offices",
                "native_american_sovereign_entities",
                "other_nvra_agencies",
                "unable_to_distinguish",
                "total_non_dmv_registrations",
            ):
                if role in role_idx:
                    v_int, flag = _parse_int_cell(raw.iloc[r_idx, role_idx[role]])
                    rec[role] = v_int
                    no_rep = no_rep or flag
                else:
                    rec[role] = None
            rec["no_report_flag"] = no_rep
            records.append(rec)

    df = pd.DataFrame(records)
    if df.empty:
        return apply_arrow_schema(df, CA_NVRA_NON_DMV_SCHEMA)
    df = df.drop_duplicates(subset=["Year", "report_month", "county_fips_2022"], keep="last")
    df = df.sort_values(["Year", "report_month", "county_fips_2022"], kind="mergesort")
    return apply_arrow_schema(df.reset_index(drop=True), CA_NVRA_NON_DMV_SCHEMA)


def parse_ca_nvra_dmv_workbook(
    path: Path,
    *,
    max_sheets: int | None = None,
) -> pd.DataFrame:
    """Parse CA NVRA `#3-a` DMV New Motor Voter county transactions & 2-row merged language tabs."""
    target = Path(path)
    sheets = list_excel_sheets_calamine(target)
    if max_sheets is not None:
        sheets = sheets[-max_sheets:]

    records: list[dict[str, Any]] = []
    for sh in sheets:
        sh_clean = sh.strip()
        yr = _infer_year_from_text(sh_clean)
        if yr is None:
            continue
        low = sh_clean.lower()
        tab_kind = "language" if "language" in low else "transactions"
        period = re.sub(r"\s+(?:transactions|languages?)\s*$", "", sh_clean, flags=re.IGNORECASE)

        raw = read_excel_calamine(target, sheet_name=sh, header=None)
        if len(raw) < 5:
            continue
        county_row: int | None = None
        for r_idx in range(min(8, len(raw))):
            if _clean_header_token(raw.iloc[r_idx, 0]).lower() == "county":
                county_row = r_idx
                break
        if county_row is None or county_row + 1 >= len(raw):
            continue

        # Forward-fill merged top-level group labels horizontally across columns
        top_group_row = raw.iloc[county_row].tolist()
        if county_row > 0 and tab_kind == "transactions":
            prev_row = raw.iloc[county_row - 1].tolist()
            merged_top: list[str] = []
            last_p = ""
            last_c = ""
            for p_cell, c_cell in zip(prev_row, top_group_row, strict=True):
                pt = _clean_header_token(p_cell)
                ct = _clean_header_token(c_cell)
                if pt:
                    last_p = pt
                if ct:
                    last_c = ct
                merged_top.append(f"{last_p} - {last_c}".strip(" -") if last_p else last_c)
            group_labels = merged_top
        else:
            group_labels = []
            last_g = ""
            for cell in top_group_row:
                ct = _clean_header_token(cell)
                if ct:
                    last_g = ct
                group_labels.append(last_g)

        sub_labels = [_clean_header_token(v) for v in raw.iloc[county_row + 1].tolist()]

        for r_idx in range(county_row + 2, len(raw)):
            raw_c = raw.iloc[r_idx, 0]
            txt_c = clean_opt_str_scalar(raw_c)
            if txt_c is None:
                continue
            if txt_c.lower().startswith("total"):
                break
            if _is_skip_county_label(txt_c):
                continue
            fips = map_ca_county_to_fips(txt_c)
            for c_idx in range(1, raw.shape[1]):
                mg = group_labels[c_idx]
                sg = sub_labels[c_idx] or "total"
                if not mg:
                    continue
                val_int, _ = _parse_int_cell(raw.iloc[r_idx, c_idx])
                if val_int is None:
                    continue
                records.append(
                    {
                        "Year": yr,
                        "report_period": period,
                        "tab_kind": tab_kind,
                        "State_Abbr": "CA",
                        "county_fips_2022": fips,
                        "county_name": txt_c,
                        "metric_group": mg,
                        "metric_subgroup": sg,
                        "transaction_count": val_int,
                    }
                )

    df = pd.DataFrame(records)
    if df.empty:
        return apply_arrow_schema(df, CA_NVRA_DMV_SCHEMA)
    df = df.groupby(
        [
            "Year",
            "report_period",
            "tab_kind",
            "State_Abbr",
            "county_fips_2022",
            "county_name",
            "metric_group",
            "metric_subgroup",
        ],
        as_index=False,
        sort=True,
    )["transaction_count"].sum()
    return apply_arrow_schema(df.reset_index(drop=True), CA_NVRA_DMV_SCHEMA)


def parse_ca_ror_workbook(
    path: Path,
    *,
    year: int,
    report_type: str = "15day_county",
) -> pd.DataFrame:
    """Parse CA 15-Day RoR `county.xlsx` (3-row interleaved) or `pre-reg.xlsx` via `calamine`."""
    target = Path(path)
    raw = read_excel_calamine(target, sheet_name=0, header=None)
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), CA_ROR_COUNTY_SCHEMA)

    hdr_idx: int | None = None
    for r_idx in range(min(8, len(raw))):
        if _clean_header_token(raw.iloc[r_idx, 0]).lower() == "county":
            hdr_idx = r_idx
            break
    if hdr_idx is None:
        raise ValueError(f"Could not locate County header row in CA RoR workbook {target}.")

    hdr_cells = [_clean_header_token(v).lower() for v in raw.iloc[hdr_idx].tolist()]
    col_map: dict[str, int] = {}
    for c_idx, lbl in enumerate(hdr_cells[1:], start=1):
        if "eligible" in lbl:
            col_map["eligible_voters"] = c_idx
        elif "total" in lbl and ("registered" in lbl or "pre-registered" in lbl):
            col_map["total_registered"] = c_idx
        elif "democratic" in lbl:
            col_map["democratic"] = c_idx
        elif "republican" in lbl:
            col_map["republican"] = c_idx
        elif "american independent" in lbl:
            col_map["american_independent"] = c_idx
        elif "green" in lbl:
            col_map["green"] = c_idx
        elif "libertarian" in lbl:
            col_map["libertarian"] = c_idx
        elif "peace and freedom" in lbl:
            col_map["peace_and_freedom"] = c_idx
        elif "unknown" in lbl:
            col_map["unknown_party"] = c_idx
        elif "no party preference" in lbl or "decline to state" in lbl:
            col_map["no_party_preference"] = c_idx
        elif "other" in lbl:
            col_map["other_party"] = c_idx

    records: list[dict[str, Any]] = []
    for r_idx in range(hdr_idx + 1, len(raw)):
        raw_c = raw.iloc[r_idx, 0]
        txt_c = clean_opt_str_scalar(raw_c)
        if txt_c is None:
            continue
        if txt_c.lower().startswith(("state total", "total")):
            break
        if _is_skip_county_label(txt_c):
            continue
        fips = map_ca_county_to_fips(txt_c)
        rec: dict[str, Any] = {
            "Year": year,
            "report_type": report_type,
            "State_Abbr": "CA",
            "county_fips_2022": fips,
            "county_name": txt_c,
        }
        for key in (
            "eligible_voters",
            "total_registered",
            "democratic",
            "republican",
            "american_independent",
            "green",
            "libertarian",
            "peace_and_freedom",
            "unknown_party",
            "other_party",
            "no_party_preference",
        ):
            rec[key] = _parse_int_cell(raw.iloc[r_idx, col_map[key]])[0] if key in col_map else None
        records.append(rec)

    df = pd.DataFrame(records)
    if df.empty:
        return apply_arrow_schema(df, CA_ROR_COUNTY_SCHEMA)
    df = df.sort_values(["Year", "report_type", "county_fips_2022"], kind="mergesort")
    return apply_arrow_schema(df.reset_index(drop=True), CA_ROR_COUNTY_SCHEMA)


def parse_ca_sov_county_workbook(
    path: Path,
    *,
    year: int,
    contest_name: str = "Governor",
) -> pd.DataFrame:
    """Parse CA certified Statement of Vote county contest `.xlsx` (e.g., `20-gov.xlsx`)."""
    target = Path(path)
    raw = read_excel_calamine(target, sheet_name=0, header=None)
    if len(raw) < 3:
        return apply_arrow_schema(pd.DataFrame(), CA_SOV_COUNTY_SCHEMA)

    cand_row = [_clean_header_token(v) for v in raw.iloc[0].tolist()]
    party_row = [_clean_header_token(v) for v in raw.iloc[1].tolist()]

    records: list[dict[str, Any]] = []
    for r_idx in range(2, len(raw)):
        raw_c = raw.iloc[r_idx, 0]
        txt_c = clean_opt_str_scalar(raw_c)
        if txt_c is None:
            continue
        if txt_c.lower().startswith(("state total", "total")):
            break
        if _is_skip_county_label(txt_c):
            continue
        fips = map_ca_county_to_fips(txt_c)
        county_votes: list[tuple[int, str, str, int]] = []
        total_votes = 0
        for c_idx in range(1, raw.shape[1]):
            party_lbl = party_row[c_idx] or "UNK"
            if not cand_row[c_idx] and not party_row[c_idx]:
                continue
            v_int, _ = _parse_int_cell(raw.iloc[r_idx, c_idx])
            if v_int is None:
                continue
            # Use anonymized party+slot label so voter_aggregate PII guard never trips on names
            cand_slot = f"{party_lbl}_slot_{c_idx}"
            county_votes.append((c_idx, cand_slot, party_lbl, v_int))
            total_votes += v_int
        for _, cand_slot, party_lbl, v_int in county_votes:
            records.append(
                {
                    "Year": year,
                    "contest_name": contest_name,
                    "State_Abbr": "CA",
                    "county_fips_2022": fips,
                    "county_name": txt_c,
                    "candidate_label": cand_slot,
                    "party": party_lbl,
                    "votes": v_int,
                    "vote_share": (v_int / total_votes) if total_votes > 0 else None,
                }
            )

    df = pd.DataFrame(records)
    if df.empty:
        return apply_arrow_schema(df, CA_SOV_COUNTY_SCHEMA)
    df = df.sort_values(
        ["Year", "contest_name", "county_fips_2022", "candidate_label"], kind="mergesort"
    )
    return apply_arrow_schema(df.reset_index(drop=True), CA_SOV_COUNTY_SCHEMA)


def parse_ca_enr_json(
    payload: Mapping[str, Any] | Sequence[Mapping[str, Any]], *, year: int
) -> pd.DataFrame:
    """Parse `api.sos.ca.gov/returns/*` JSON (dict statewide or list county) into aggregate rows."""
    items: list[Mapping[str, Any]] = (
        [payload]
        if isinstance(payload, Mapping)
        else [x for x in payload if isinstance(x, Mapping)]
    )
    records: list[dict[str, Any]] = []
    for item in items:
        race_title = clean_opt_str_scalar(item.get("raceTitle")) or "Unknown Race"
        reporting = clean_opt_str_scalar(item.get("Reporting"))
        rep_time = clean_opt_str_scalar(item.get("ReportingTime"))
        m_county = re.search(r"-\s*(.+?)\s+County\s+Results", race_title, re.IGNORECASE)
        if m_county:
            geo_level = "county"
            cname = m_county.group(1).strip()
            fips: str | None = map_ca_county_to_fips(cname)
        else:
            geo_level = "statewide"
            cname = "STATEWIDE"
            fips = None

        cands = item.get("candidates")
        if not isinstance(cands, Sequence):
            continue
        for cand in cands:
            if not isinstance(cand, Mapping):
                continue
            party = clean_opt_str_scalar(cand.get("Party")) or "UNK"
            votes_val, _ = _parse_int_cell(cand.get("Votes"))
            pct_raw = clean_opt_str_scalar(cand.get("Percent"))
            pct_val = float(pct_raw.replace("%", "")) / 100.0 if pct_raw else None
            records.append(
                {
                    "Year": year,
                    "race_title": race_title,
                    "geo_level": geo_level,
                    "State_Abbr": "CA",
                    "county_fips_2022": fips,
                    "county_name": cname,
                    "party": party,
                    "incumbent": bool(cand.get("incumbent", False)),
                    "votes": votes_val,
                    "vote_share": pct_val,
                    "reporting_status": reporting,
                    "reporting_time": rep_time,
                }
            )

    df = pd.DataFrame(records)
    if df.empty:
        return apply_arrow_schema(df, CA_ENR_API_SCHEMA)
    # Collapse same-party candidates in top-two races so PK is deterministic and PII-free
    grouped = (
        df.groupby(
            [
                "Year",
                "race_title",
                "geo_level",
                "State_Abbr",
                "county_fips_2022",
                "county_name",
                "party",
            ],
            as_index=False,
            dropna=False,
            sort=True,
        )
        .agg(
            incumbent=("incumbent", "any"),
            votes=("votes", "sum"),
            vote_share=("vote_share", "sum"),
            reporting_status=("reporting_status", "first"),
            reporting_time=("reporting_time", "first"),
        )
        .reset_index(drop=True)
    )
    return apply_arrow_schema(grouped, CA_ENR_API_SCHEMA)


def parse_ca_enr_csv_bytes(raw_bytes: bytes) -> pd.DataFrame:
    """Decode `api.sos.ca.gov` `?f=csv` BOM-less UTF-16-LE payload skipping 3 banner lines."""
    if not raw_bytes:
        return pd.DataFrame()
    if raw_bytes.startswith((b"\xff\xfe", b"\xfe\xff")):
        text = raw_bytes.decode("utf-16")
    elif b"\x00" in raw_bytes[:64]:
        text = raw_bytes.decode("utf-16-le")
    else:
        text = raw_bytes.decode("utf-8-sig", errors="replace")

    lines = [ln.rstrip("\r\n") for ln in text.splitlines() if ln.strip()]
    if len(lines) <= 3:
        return pd.DataFrame()
    # Skip 3 SOS banner lines and strip trailing comma artifact on each CSV row
    body_lines = [ln[:-1] if ln.endswith(",") else ln for ln in lines[3:]]
    reader = csv.DictReader(io.StringIO("\n".join(body_lines)))
    rows = [dict(r) for r in reader if any(v and str(v).strip() for v in r.values())]
    return pd.DataFrame(rows)


def extract_ceda_dataset_files(representation_json: Mapping[str, Any]) -> list[dict[str, str]]:
    """Extract downloadable annual CEDA Excel dataset records from Esploro representationInfo."""
    files = representation_json.get("files")
    if not isinstance(files, Sequence):
        raise ValueError("Esploro representationInfo payload missing 'files' list.")

    out: list[dict[str, str]] = []
    for entry in files:
        if not isinstance(entry, Mapping):
            continue
        label = str(entry.get("label") or "").strip()
        ctype = str(entry.get("contentType") or "").lower()
        dl_url = str(entry.get("downloadUrl") or entry.get("url") or "").strip()
        if not dl_url:
            continue
        is_excel = "spreadsheet" in ctype or "excel" in ctype or "dataset" in label.lower()
        if not is_excel or "pdf" in ctype:
            continue
        if dl_url.startswith("/"):
            dl_url = f"https://scholars.csus.edu{dl_url}"
            if "download=true" not in dl_url:
                sep = "&" if "?" in dl_url else "?"
                dl_url = f"{dl_url}{sep}download=true"
        qs = parse.parse_qs(parse.urlparse(dl_url).query)
        file_pid = (qs.get("filePid") or [""])[0]
        yr = _infer_year_from_text(label)
        out.append(
            {
                "label": label,
                "year": str(yr) if yr is not None else "",
                "file_pid": file_pid,
                "download_url": dl_url,
                "content_type": ctype,
            }
        )
    out.sort(key=lambda r: (r["year"], r["file_pid"]), reverse=True)
    return out


def parse_ca_ceda_workbook(
    path: Path,
    *,
    source_file_pid: str = "",
    fallback_year: int | None = None,
) -> pd.DataFrame:
    """Parse one CEDA annual Excel workbook via `calamine` into PII-free county aggregates."""
    target = Path(path)
    sheets = list_excel_sheets_calamine(target)
    cand_sheet = next((s for s in sheets if "cand" in s.lower()), None)
    meas_sheet = next((s for s in sheets if "meas" in s.lower()), None)

    cand_agg: dict[tuple[int, str, str, int], dict[str, Any]] = {}
    if cand_sheet is not None:
        cdf = read_excel_calamine(target, sheet_name=cand_sheet)
        col_low = {str(c).strip().lower(): str(c) for c in cdf.columns}
        yr_col = col_low.get("year")
        co_col = col_low.get("cntyname") or col_low.get("co")
        jur_col = col_low.get("jur")
        race_col = col_low.get("raceid")
        votes_col = col_low.get("votes") or col_low.get("vote")
        inc_col = col_low.get("incumb")

        if co_col is not None:
            for _, row in cdf.iterrows():
                raw_co = row[co_col]
                if _is_skip_county_label(raw_co):
                    continue
                fips = map_ca_county_to_fips(raw_co)
                cname = clean_opt_str_scalar(raw_co) or fips
                yr_val = _parse_int_cell(row[yr_col])[0] if yr_col is not None else fallback_year
                if yr_val is None:
                    yr_val = _infer_year_from_text(target.name) or fallback_year
                if yr_val is None:
                    continue
                jur_val = (_parse_int_cell(row[jur_col])[0] if jur_col is not None else 0) or 0
                key = (yr_val, fips, cname.upper(), jur_val)
                bucket = cand_agg.setdefault(
                    key,
                    {
                        "race_ids": set(),
                        "candidates_count": 0,
                        "incumbents_running": 0,
                        "candidate_votes_total": 0,
                        "measures_count": 0,
                        "measures_yes_votes": 0,
                        "measures_no_votes": 0,
                    },
                )
                bucket["candidates_count"] += 1
                if race_col is not None and pd.notna(row[race_col]):
                    bucket["race_ids"].add(str(row[race_col]).strip())
                if inc_col is not None:
                    inc_txt = (clean_opt_str_scalar(row[inc_col]) or "").upper()
                    if inc_txt in {"Y", "YES", "1", "TRUE"}:
                        bucket["incumbents_running"] += 1
                if votes_col is not None:
                    v_int, _ = _parse_int_cell(row[votes_col])
                    if v_int is not None:
                        bucket["candidate_votes_total"] += v_int

    if meas_sheet is not None:
        mdf = read_excel_calamine(target, sheet_name=meas_sheet)
        col_low = {str(c).strip().lower(): str(c) for c in mdf.columns}
        yr_col = col_low.get("year")
        co_col = col_low.get("cntyname") or col_low.get("co")
        jur_col = col_low.get("jur")
        yes_col = col_low.get("yes")
        no_col = col_low.get("no")

        if co_col is not None:
            for _, row in mdf.iterrows():
                raw_co = row[co_col]
                if _is_skip_county_label(raw_co):
                    continue
                fips = map_ca_county_to_fips(raw_co)
                cname = clean_opt_str_scalar(raw_co) or fips
                yr_val = _parse_int_cell(row[yr_col])[0] if yr_col is not None else fallback_year
                if yr_val is None:
                    yr_val = _infer_year_from_text(target.name) or fallback_year
                if yr_val is None:
                    continue
                jur_val = (_parse_int_cell(row[jur_col])[0] if jur_col is not None else 0) or 0
                key = (yr_val, fips, cname.upper(), jur_val)
                bucket = cand_agg.setdefault(
                    key,
                    {
                        "race_ids": set(),
                        "candidates_count": 0,
                        "incumbents_running": 0,
                        "candidate_votes_total": 0,
                        "measures_count": 0,
                        "measures_yes_votes": 0,
                        "measures_no_votes": 0,
                    },
                )
                bucket["measures_count"] += 1
                if yes_col is not None:
                    yv, _ = _parse_int_cell(row[yes_col])
                    if yv is not None:
                        bucket["measures_yes_votes"] += yv
                if no_col is not None:
                    nv, _ = _parse_int_cell(row[no_col])
                    if nv is not None:
                        bucket["measures_no_votes"] += nv

    records: list[dict[str, Any]] = []
    for (yr_val, fips, cname, jur_val), bucket in sorted(cand_agg.items()):
        records.append(
            {
                "Year": yr_val,
                "State_Abbr": "CA",
                "county_fips_2022": fips,
                "county_name": cname,
                "jurisdiction_code": jur_val,
                "candidate_races": len(bucket["race_ids"]),
                "candidates_count": bucket["candidates_count"],
                "incumbents_running": bucket["incumbents_running"],
                "candidate_votes_total": bucket["candidate_votes_total"],
                "measures_count": bucket["measures_count"],
                "measures_yes_votes": bucket["measures_yes_votes"],
                "measures_no_votes": bucket["measures_no_votes"],
                "source_file_pid": source_file_pid,
            }
        )
    df = pd.DataFrame(records)
    if df.empty:
        return apply_arrow_schema(df, CA_CEDA_LOCAL_SCHEMA)
    return apply_arrow_schema(df, CA_CEDA_LOCAL_SCHEMA)


def discover_html_excel_links(html_text: str, *, base_url: str) -> list[str]:
    """Extract sorted unique `.xlsx`/`.xlsm`/`.xls` links resolved against `base_url`."""
    raw_links = re.findall(r'href=["\']([^"\']+\.(?:xlsx|xlsm|xls))["\']', html_text, re.IGNORECASE)
    return sorted({parse.urljoin(base_url, lk.strip()) for lk in raw_links})


def _emit_table(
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
        tier=CONNECTOR_TIER,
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


def build_ca_mail(
    data_dir: Path | None = None,
    *,
    votecal_dir: Path | None = None,
    ceda_years: Sequence[int] | None = (2025,),
    include_nvra: bool = True,
    include_ror: bool = True,
    include_sov: bool = True,
    include_enr: bool = True,
    include_ceda: bool = True,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
) -> CaMailBuildResult:
    """Fetch (or read cached/staged) and normalize CA VBM, NVRA, RoR, SOV, ENR, and CEDA tables."""
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=SUBDIR)
    assert_disk_headroom(paths.external_dir)

    artifacts: dict[str, Path] = {}
    receipts: dict[str, Path] = {}
    odcs_contracts: dict[str, Path] = {}
    row_counts: dict[str, int] = {}
    nvra_manifest_urls: list[str] = []
    ceda_catalog: list[dict[str, str]] = []

    eff_transport = blocked_network_transport() if offline else transport
    with httpx.Client(
        headers={"User-Agent": DEFAULT_USER_AGENT},
        follow_redirects=True,
        timeout=timeout,
        transport=eff_transport,
    ) as client:
        # 1. VoteCal §15377 VBM rejection & historical VBM workbooks
        votecal_frames: list[pd.DataFrame] = []
        votecal_shas: dict[str, str] = {}
        votecal_sources: list[str] = [CA_VOTECAL_INDEX_URL]
        hist_df = apply_arrow_schema(pd.DataFrame(), CA_VBM_HISTORICAL_SCHEMA)
        hist_shas: dict[str, str] = {}

        search_dirs: list[Path] = []
        if votecal_dir is not None:
            search_dirs.append(Path(votecal_dir))
        if (paths.raw_dir / "votecal").is_dir():
            search_dirs.append(paths.raw_dir / "votecal")

        for sdir in search_dirs:
            if not sdir.is_dir():
                continue
            for wb in sorted(sdir.iterdir()):
                if not wb.is_file() or wb.suffix.lower() not in {".xlsx", ".xlsm", ".xls"}:
                    continue
                if "vbm_statistics" in wb.name.lower() or "2003_2026" in wb.name.lower():
                    hist_df = parse_ca_vbm_historical_workbook(wb)
                    hist_shas[wb.name] = file_sha256(wb)
                else:
                    votecal_frames.append(parse_ca_votecal_workbook(wb))
                    votecal_shas[wb.name] = file_sha256(wb)

        if not votecal_frames and not offline:
            assert_tier_a_url_safe(CA_VOTECAL_INDEX_URL)
            idx_resp = client.get(CA_VOTECAL_INDEX_URL, timeout=timeout)
            idx_resp.raise_for_status()
            subpages = sorted(
                {
                    parse.urljoin(CA_VOTECAL_INDEX_URL, m)
                    for m in re.findall(
                        r'href=["\']([^"\']*vbm-reject[^"\']*)["\']', idx_resp.text, re.IGNORECASE
                    )
                }
            )
            wb_urls: list[str] = discover_html_excel_links(
                idx_resp.text, base_url=CA_VOTECAL_INDEX_URL
            )
            for sp in subpages:
                assert_tier_a_url_safe(sp)
                sp_resp = client.get(sp, timeout=timeout)
                if sp_resp.status_code == 200:
                    wb_urls.extend(discover_html_excel_links(sp_resp.text, base_url=sp))
            for wb_url in sorted(set(wb_urls)):
                fname = Path(parse.urlparse(wb_url).path).name
                ext = Path(fname).suffix.lower()
                kind = "xls" if ext == ".xls" else "xlsx"
                dest, sha = fetch_with_content_guard(
                    wb_url,
                    paths.raw_dir / "votecal" / fname,
                    tier=CONNECTOR_TIER,
                    expected_kind=kind,
                    client=client,
                    offline=offline,
                    label=f"CA VoteCal {fname}",
                )
                if "vbm_statistics" in fname.lower() or "2003_2026" in fname.lower():
                    hist_df = parse_ca_vbm_historical_workbook(dest)
                    hist_shas[fname] = sha
                else:
                    votecal_frames.append(parse_ca_votecal_workbook(dest))
                    votecal_shas[fname] = sha
                    votecal_sources.append(wb_url)
        elif not votecal_frames and offline:
            raise FileNotFoundError(
                f"Offline mode (--skip-downloads): no cached CA VoteCal workbooks in "
                f"{paths.raw_dir / 'votecal'}."
            )

        votecal_df = (
            apply_arrow_schema(
                pd.concat(votecal_frames, ignore_index=True)
                .drop_duplicates(subset=["Year", "election_label", "county_fips_2022"], keep="last")
                .sort_values(["Year", "election_label", "county_fips_2022"], kind="mergesort")
                .reset_index(drop=True),
                CA_VOTECAL_REJECTIONS_SCHEMA,
            )
            if votecal_frames
            else apply_arrow_schema(pd.DataFrame(), CA_VOTECAL_REJECTIONS_SCHEMA)
        )
        _emit_table(
            votecal_df,
            table_key="ca_votecal_vbm_rejections",
            paths=paths,
            source_urls=votecal_sources,
            raw_sha256=votecal_shas,
            artifacts=artifacts,
            receipts=receipts,
            odcs_contracts=odcs_contracts,
            row_counts=row_counts,
        )
        if not hist_df.empty or hist_shas:
            _emit_table(
                hist_df,
                table_key="ca_vbm_historical_stats",
                paths=paths,
                source_urls=[CA_VOTECAL_INDEX_URL],
                raw_sha256=hist_shas,
                artifacts=artifacts,
                receipts=receipts,
                odcs_contracts=odcs_contracts,
                row_counts=row_counts,
            )

        # 2. CA NVRA 21 workbooks (#1 non-DMV & #3-a DMV Motor Voter)
        if include_nvra:
            nvra_index_path = paths.raw_dir / "nvra_index.html"
            if nvra_index_path.is_file() and nvra_index_path.stat().st_size > 0:
                nvra_html = nvra_index_path.read_text(encoding="utf-8", errors="replace")
            elif offline:
                raise FileNotFoundError(
                    f"Offline mode (--skip-downloads): missing cached {nvra_index_path}."
                )
            else:
                assert_tier_a_url_safe(CA_NVRA_INDEX_URL)
                n_resp = client.get(CA_NVRA_INDEX_URL, timeout=timeout)
                n_resp.raise_for_status()
                nvra_html = n_resp.text
                write_text_atomic(nvra_html, nvra_index_path)

            nvra_manifest_urls = discover_html_excel_links(nvra_html, base_url=CA_NVRA_INDEX_URL)
            wb1_url = next(
                (u for u in nvra_manifest_urls if "1-non-dmv-monthly-categories" in u.lower()),
                None,
            )
            wb3a_url = next(
                (u for u in nvra_manifest_urls if "3-a-dmv-new-motor-voter" in u.lower()),
                None,
            )
            if wb1_url is not None:
                wb1_path, wb1_sha = fetch_with_content_guard(
                    wb1_url,
                    paths.raw_dir / "nvra" / Path(parse.urlparse(wb1_url).path).name,
                    tier=CONNECTOR_TIER,
                    expected_kind="xlsx",
                    client=client,
                    offline=offline,
                    label="CA NVRA #1 non-DMV monthly",
                )
                nvra1_df = parse_ca_nvra_non_dmv_workbook(wb1_path)
                _emit_table(
                    nvra1_df,
                    table_key="ca_nvra_non_dmv_monthly",
                    paths=paths,
                    source_urls=[wb1_url],
                    raw_sha256={wb1_path.name: wb1_sha},
                    artifacts=artifacts,
                    receipts=receipts,
                    odcs_contracts=odcs_contracts,
                    row_counts=row_counts,
                )
            if wb3a_url is not None:
                wb3a_path, wb3a_sha = fetch_with_content_guard(
                    wb3a_url,
                    paths.raw_dir / "nvra" / Path(parse.urlparse(wb3a_url).path).name,
                    tier=CONNECTOR_TIER,
                    expected_kind="xlsx",
                    client=client,
                    offline=offline,
                    label="CA NVRA #3-a DMV motor voter",
                )
                nvra3a_df = parse_ca_nvra_dmv_workbook(wb3a_path, max_sheets=12)
                _emit_table(
                    nvra3a_df,
                    table_key="ca_nvra_dmv_motor_voter",
                    paths=paths,
                    source_urls=[wb3a_url],
                    raw_sha256={wb3a_path.name: wb3a_sha},
                    artifacts=artifacts,
                    receipts=receipts,
                    odcs_contracts=odcs_contracts,
                    row_counts=row_counts,
                )

        # 3. CA 15-Day Report of Registration (county.xlsx + pre-reg.xlsx)
        if include_ror:
            ror_c_path, ror_c_sha = fetch_with_content_guard(
                CA_ROR_2026G_COUNTY_URL,
                paths.raw_dir / "ror_2026g_county.xlsx",
                tier=CONNECTOR_TIER,
                expected_kind="xlsx",
                client=client,
                offline=offline,
                label="CA 15-Day RoR county.xlsx",
            )
            ror_p_path, ror_p_sha = fetch_with_content_guard(
                CA_ROR_2026G_PREREG_URL,
                paths.raw_dir / "ror_2026g_pre-reg.xlsx",
                tier=CONNECTOR_TIER,
                expected_kind="xlsx",
                client=client,
                offline=offline,
                label="CA 15-Day RoR pre-reg.xlsx",
            )
            ror_df = pd.concat(
                [
                    parse_ca_ror_workbook(ror_c_path, year=2026, report_type="15day_county"),
                    parse_ca_ror_workbook(ror_p_path, year=2026, report_type="15day_prereg"),
                ],
                ignore_index=True,
            )
            ror_df = apply_arrow_schema(
                ror_df.sort_values(
                    ["Year", "report_type", "county_fips_2022"], kind="mergesort"
                ).reset_index(drop=True),
                CA_ROR_COUNTY_SCHEMA,
            )
            _emit_table(
                ror_df,
                table_key="ca_ror_county",
                paths=paths,
                source_urls=[CA_ROR_2026G_COUNTY_URL, CA_ROR_2026G_PREREG_URL],
                raw_sha256={ror_c_path.name: ror_c_sha, ror_p_path.name: ror_p_sha},
                artifacts=artifacts,
                receipts=receipts,
                odcs_contracts=odcs_contracts,
                row_counts=row_counts,
            )

        # 4. CA 2026G Statement of Vote (Governor county table)
        if include_sov:
            sov_path, sov_sha = fetch_with_content_guard(
                CA_SOV_2026G_GOV_URL,
                paths.raw_dir / "sov_2026g_20-gov.xlsx",
                tier=CONNECTOR_TIER,
                expected_kind="xlsx",
                client=client,
                offline=offline,
                label="CA 2026G SOV 20-gov.xlsx",
            )
            sov_df = parse_ca_sov_county_workbook(sov_path, year=2026, contest_name="Governor")
            _emit_table(
                sov_df,
                table_key="ca_sov_county_results",
                paths=paths,
                source_urls=[CA_SOV_2026G_GOV_URL],
                raw_sha256={sov_path.name: sov_sha},
                artifacts=artifacts,
                receipts=receipts,
                odcs_contracts=odcs_contracts,
                row_counts=row_counts,
            )

        # 5. CA ENR API (`api.sos.ca.gov/returns/governor`)
        if include_enr:
            enr_url = f"{CA_ENR_API_BASE_URL}/governor"
            enr_path, enr_sha = fetch_with_content_guard(
                enr_url,
                paths.raw_dir / "enr_2026_governor.json",
                tier=CONNECTOR_TIER,
                expected_kind="json",
                client=client,
                offline=offline,
                label="CA ENR API governor",
            )
            enr_payload = json.loads(enr_path.read_text(encoding="utf-8"))
            enr_df = parse_ca_enr_json(enr_payload, year=2026)
            _emit_table(
                enr_df,
                table_key="ca_enr_results",
                paths=paths,
                source_urls=[enr_url],
                raw_sha256={enr_path.name: enr_sha},
                artifacts=artifacts,
                receipts=receipts,
                odcs_contracts=odcs_contracts,
                row_counts=row_counts,
            )

        # 6. Promoted Tier A Zero-WAF CA CEDA (Esploro JSON API + fileRedirect GET)
        if include_ceda:
            rep_path, rep_sha = fetch_with_content_guard(
                CA_CEDA_ESPLORO_API_URL,
                paths.raw_dir / "ceda_representation_info.json",
                tier=CONNECTOR_TIER,
                expected_kind="json",
                client=client,
                offline=offline,
                label="CA CEDA Esploro representationInfo",
            )
            rep_json = json.loads(rep_path.read_text(encoding="utf-8"))
            ceda_catalog = extract_ceda_dataset_files(rep_json)
            target_years = {int(y) for y in ceda_years} if ceda_years is not None else None
            ceda_frames: list[pd.DataFrame] = []
            ceda_shas: dict[str, str] = {rep_path.name: rep_sha}
            ceda_urls: list[str] = [CA_CEDA_ESPLORO_API_URL]

            for entry in ceda_catalog:
                yr_str = entry["year"]
                if target_years is not None and (not yr_str or int(yr_str) not in target_years):
                    continue
                dl_url = entry["download_url"]
                pid = entry["file_pid"] or f"yr{yr_str}"
                dest_name = f"ceda_{yr_str or 'unk'}_{pid}.xlsx"
                # Strictly HTTP GET via fetch_with_content_guard (never HEAD on S3 presigned URL)
                wb_path, wb_sha = fetch_with_content_guard(
                    dl_url,
                    paths.raw_dir / "ceda" / dest_name,
                    tier=CONNECTOR_TIER,
                    expected_kind="xlsx",
                    client=client,
                    offline=offline,
                    label=f"CA CEDA {entry['label']}",
                )
                ceda_shas[dest_name] = wb_sha
                ceda_urls.append(dl_url)
                ceda_frames.append(
                    parse_ca_ceda_workbook(
                        wb_path,
                        source_file_pid=pid,
                        fallback_year=int(yr_str) if yr_str else None,
                    )
                )

            ceda_df = (
                apply_arrow_schema(
                    pd.concat(ceda_frames, ignore_index=True)
                    .drop_duplicates(
                        subset=["Year", "county_fips_2022", "jurisdiction_code"], keep="last"
                    )
                    .sort_values(
                        ["Year", "county_fips_2022", "jurisdiction_code"], kind="mergesort"
                    )
                    .reset_index(drop=True),
                    CA_CEDA_LOCAL_SCHEMA,
                )
                if ceda_frames
                else apply_arrow_schema(pd.DataFrame(), CA_CEDA_LOCAL_SCHEMA)
            )
            _emit_table(
                ceda_df,
                table_key="ca_ceda_local_elections",
                paths=paths,
                source_urls=ceda_urls,
                raw_sha256=ceda_shas,
                artifacts=artifacts,
                receipts=receipts,
                odcs_contracts=odcs_contracts,
                row_counts=row_counts,
            )

    logger.success(f"Built CA state_admin mail/NVRA/CEDA artifacts: {row_counts}")
    return CaMailBuildResult(
        paths=paths,
        artifacts=artifacts,
        receipts=receipts,
        odcs_contracts=odcs_contracts,
        row_counts=row_counts,
        nvra_manifest_urls=tuple(nvra_manifest_urls),
        ceda_file_catalog=tuple(ceda_catalog),
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Fetch and normalize CA VoteCal VBM rejections, NVRA, RoR, SOV, ENR, and CEDA."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument(
        "--votecal-dir", type=Path, default=None, help="Optional staged local VoteCal directory."
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Read cached raw files offline with zero HTTP requests.",
    )
    args = parser.parse_args(argv)
    build_ca_mail(args.data_dir, votecal_dir=args.votecal_dir, offline=args.skip_downloads)


if __name__ == "__main__":
    main()


__all__ = [
    "CA_CEDA_ESPLORO_API_URL",
    "CA_CEDA_FILE_REDIRECT_BASE",
    "CA_CEDA_LOCAL_SCHEMA",
    "CA_COUNTY_NAME_TO_FIPS",
    "CA_COUNTY_NUMBER_TO_FIPS",
    "CA_ENR_API_BASE_URL",
    "CA_ENR_API_SCHEMA",
    "CA_NVRA_DMV_SCHEMA",
    "CA_NVRA_INDEX_URL",
    "CA_NVRA_NON_DMV_SCHEMA",
    "CA_ROR_2026G_COUNTY_URL",
    "CA_ROR_2026G_PREREG_URL",
    "CA_ROR_COUNTY_SCHEMA",
    "CA_SOV_2026G_GOV_URL",
    "CA_SOV_COUNTY_SCHEMA",
    "CA_VBM_HISTORICAL_SCHEMA",
    "CA_VOTECAL_INDEX_URL",
    "CA_VOTECAL_REJECTIONS_SCHEMA",
    "CONNECTOR_NAME",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "SUBDIR",
    "CaMailBuildResult",
    "build_ca_mail",
    "discover_html_excel_links",
    "extract_ceda_dataset_files",
    "main",
    "map_ca_county_to_fips",
    "parse_ca_ceda_workbook",
    "parse_ca_enr_csv_bytes",
    "parse_ca_enr_json",
    "parse_ca_nvra_dmv_workbook",
    "parse_ca_nvra_non_dmv_workbook",
    "parse_ca_ror_workbook",
    "parse_ca_sov_county_workbook",
    "parse_ca_vbm_historical_workbook",
    "parse_ca_votecal_workbook",
]
