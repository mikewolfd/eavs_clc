"""Tier C (PII-streamed + immediate shred) & Tier A (aggregate-safe) North Carolina S3 connector.

Strict dual-tier isolation under ``state_admin/race_nc``:
- **Tier C (``companions_local/state_admin/race_nc``)** — voter-level PII streams that MUST be
  aggregated strictly in memory/chunks and shredded immediately after verified receipt write:
  1. ``absentee_20241105.zip`` / ``absentee_20261103.zip`` (42 cols): drops ``ncid``,
     ``voter_reg_num``, all voter names, all 3 address blocks, ``relative_request_name`` /
     ``address``, and converts exact age/birth year into ``age_band_5yr`` ONLY.
  2. ``provisional_20241105.txt`` / ``provisional_20261103.txt`` (UTF-16 LE BOM + TAB-delimited,
     23 cols): strips ``full_name``, ``res_addr_*``, ``voter_reg_num``, ``phone_num``, trims
     trailing spaces on ``'voted_dt  '``, and aggregates strictly by demographic/status/reason.
  3. ``RegistrationRepair/RegistrationRepair.csv`` (CR/CRLF line endings): strips ``Full Name``,
     ``Residential Address``, ``Voter Reg #``, ``NCID #`` and aggregates strictly to county counts.
  Every Tier C stream checks :func:`assert_disk_headroom` BEFORE downloading, writes a ZSTD-3
  Parquet + sibling ``.sha256.json`` receipt + ODCS v3.2.0 contract, verifies the receipt via
  :func:`verify_parquet_receipt`, shreds transient raw PII blobs immediately (``shred_raw=True``),
  and supports fail-closed ``offline=True`` reuse via :func:`verify_parquet_receipt`.

- **Tier A (``companions/state_admin/race_nc``)** — pure aggregate-safe S3 publications:
  4. ``Sample Audit Results_2024_General_Election.xlsx`` (sheet ``Export``, via ``calamine``).
  5. ``results_pct_YYYYMMDD.zip`` (precinct mode-split election results: ED, One-Stop/EV, Mail,
     Provisional).
  6. ``DeceasedVoterAudit_*.csv`` (UTF-16 LE BOM with Excel ``sep=,`` directive on Line 0).
  7. Helper parsers for ``absentee_counts_county_*.csv`` (count col literally named ``'0'``) and
     ``absentee_demo_stats_*.csv`` (typo ``'ethncity_desc'`` & trailing-space ``'election_dt'``).
"""

from __future__ import annotations

import argparse
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
import csv
from dataclasses import dataclass
import io
from pathlib import Path
import re
from typing import Any
from urllib import parse
import zipfile

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa

from companions.common import (
    MIN_FREE_DISK_GIB,
    CompanionPaths,
    ConnectorTier,
    EntityGrain,
    assert_disk_headroom,
    assert_entity_grain_pii_clean,
    fetch_with_content_guard,
    paths_for,
    receipt_path_for,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import (
    DatasetSpec,
    RelationshipSpec,
    assert_odcs_arrow_parity,
    build_odcs_contract_from_parquet,
    write_odcs_contract,
)
from companions.state_admin._helpers import (
    build_state_admin_spec,
    detect_text_encoding,
    list_excel_sheets_calamine,
    load_eavs_county_lookup,
    normalize_county_name,
    parse_int_or_redacted,
    read_excel_calamine,
    safe_shred_raw_file,
)
from eavs.io import apply_arrow_schema, file_sha256

CONNECTOR_NAME: str = "state_admin_race_nc"
CONNECTOR_TIER: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "state_admin/race_nc"

NC_S3_BASE_URL: str = "https://s3.amazonaws.com/dl.ncsbe.gov"
NC_ABSENTEE_2024G_URL: str = f"{NC_S3_BASE_URL}/ENRS/2024_11_05/absentee_20241105.zip"
NC_ABSENTEE_2026G_URL: str = f"{NC_S3_BASE_URL}/ENRS/2026_11_03/absentee_20261103.zip"
NC_PROVISIONAL_2024G_URL: str = f"{NC_S3_BASE_URL}/ENRS/2024_11_05/provisional_20241105.txt"
NC_PROVISIONAL_2026G_URL: str = f"{NC_S3_BASE_URL}/ENRS/2026_11_03/provisional_20261103.txt"
NC_REGISTRATION_REPAIR_URL: str = f"{NC_S3_BASE_URL}/RegistrationRepair/RegistrationRepair.csv"

NC_SAMPLE_AUDIT_2024G_URL: str = (
    f"{NC_S3_BASE_URL}/State_Board_Meeting_Docs/2024-11-26/Canvass/"
    "Sample%20Audit%20Results_2024_General_Election.xlsx"
)
NC_PCT_RESULTS_2024G_URL: str = f"{NC_S3_BASE_URL}/ENRS/2024_11_05/results_pct_20241105.zip"
NC_PCT_RESULTS_2026G_URL: str = f"{NC_S3_BASE_URL}/ENRS/2026_11_03/results_pct_20261103.zip"
NC_DECEASED_AUDIT_URL: str = (
    f"{NC_S3_BASE_URL}/Voter_Registration/Deceased_Voter_Audit/DeceasedVoterAudit_20261207.csv"
)
NC_ABSENTEE_COUNTS_2026G_URL: str = (
    f"{NC_S3_BASE_URL}/ENRS/2026_11_03/absentee_counts_county_20261103.csv"
)
NC_ABSENTEE_DEMO_2026G_URL: str = (
    f"{NC_S3_BASE_URL}/ENRS/2026_11_03/absentee_demo_stats_20261103.csv"
)

NC_ABSENTEE_PARQUET: str = "nc_absentee_agg.parquet"
NC_PROVISIONAL_PARQUET: str = "nc_provisional_agg.parquet"
NC_REPAIR_PARQUET: str = "nc_registration_repair_agg.parquet"
NC_DECEASED_PARQUET: str = "nc_deceased_audit.parquet"
NC_SAMPLE_AUDIT_PARQUET: str = "nc_sample_audit_2024g.parquet"
NC_PCT_RESULTS_PARQUET: str = "nc_pct_results_mode.parquet"

# Exhaustive voter-level PII columns explicitly dropped during NC streaming aggregation.
NC_DROPPED_PII_COLUMNS: frozenset[str] = frozenset(
    {
        "ncid",
        "ncid #",
        "ncid_#",
        "voter_reg_num",
        "voter reg #",
        "voter_reg_#",
        "voter_first_name",
        "voter_middle_name",
        "voter_last_name",
        "first_name",
        "middle_name",
        "last_name",
        "full_name",
        "full name",
        "voter_name",
        "voter_street_address",
        "voter_city",
        "voter_state",
        "voter_zip",
        "ballot_mail_street_address",
        "ballot_mail_city",
        "ballot_mail_state",
        "ballot_mail_zip",
        "other_mail_addr1",
        "other_mail_addr2",
        "other_city_state_zip",
        "relative_request_name",
        "relative_request_address",
        "relative_request_city",
        "relative_request_state",
        "relative_request_zip",
        "res_addr_line1",
        "res_addr_line2",
        "res_city_desc",
        "res_state_cd",
        "res_zip_code",
        "residential address",
        "residential_address",
        "phone_num",
        "birth_year",
        "dob",
        "date_of_birth",
        "drivers_lic",
        "ssn",
    }
)

# Authoritative Census 2022 5-digit FIPS for all 100 North Carolina counties (37001..37199).
NC_COUNTY_NAME_TO_FIPS: dict[str, str] = {
    "ALAMANCE": "37001",
    "ALEXANDER": "37003",
    "ALLEGHANY": "37005",
    "ANSON": "37007",
    "ASHE": "37009",
    "AVERY": "37011",
    "BEAUFORT": "37013",
    "BERTIE": "37015",
    "BLADEN": "37017",
    "BRUNSWICK": "37019",
    "BUNCOMBE": "37021",
    "BURKE": "37023",
    "CABARRUS": "37025",
    "CALDWELL": "37027",
    "CAMDEN": "37029",
    "CARTERET": "37031",
    "CASWELL": "37033",
    "CATAWBA": "37035",
    "CHATHAM": "37037",
    "CHEROKEE": "37039",
    "CHOWAN": "37041",
    "CLAY": "37043",
    "CLEVELAND": "37045",
    "COLUMBUS": "37047",
    "CRAVEN": "37049",
    "CUMBERLAND": "37051",
    "CURRITUCK": "37053",
    "DARE": "37055",
    "DAVIDSON": "37057",
    "DAVIE": "37059",
    "DUPLIN": "37061",
    "DURHAM": "37063",
    "EDGECOMBE": "37065",
    "FORSYTH": "37067",
    "FRANKLIN": "37069",
    "GASTON": "37071",
    "GATES": "37073",
    "GRAHAM": "37075",
    "GRANVILLE": "37077",
    "GREENE": "37079",
    "GUILFORD": "37081",
    "HALIFAX": "37083",
    "HARNETT": "37085",
    "HAYWOOD": "37087",
    "HENDERSON": "37089",
    "HERTFORD": "37091",
    "HOKE": "37093",
    "HYDE": "37095",
    "IREDELL": "37097",
    "JACKSON": "37099",
    "JOHNSTON": "37101",
    "JONES": "37103",
    "LEE": "37105",
    "LENOIR": "37107",
    "LINCOLN": "37109",
    "MCDOWELL": "37111",
    "MACON": "37113",
    "MADISON": "37115",
    "MARTIN": "37117",
    "MECKLENBURG": "37119",
    "MITCHELL": "37121",
    "MONTGOMERY": "37123",
    "MOORE": "37125",
    "NASH": "37127",
    "NEW HANOVER": "37129",
    "NORTHAMPTON": "37131",
    "ONSLOW": "37133",
    "ORANGE": "37135",
    "PAMLICO": "37137",
    "PASQUOTANK": "37139",
    "PENDER": "37141",
    "PERQUIMANS": "37143",
    "PERSON": "37145",
    "PITT": "37147",
    "POLK": "37149",
    "RANDOLPH": "37151",
    "RICHMOND": "37153",
    "ROBESON": "37155",
    "ROCKINGHAM": "37157",
    "ROWAN": "37159",
    "RUTHERFORD": "37161",
    "SAMPSON": "37163",
    "SCOTLAND": "37165",
    "STANLY": "37167",
    "STOKES": "37169",
    "SURRY": "37171",
    "SWAIN": "37173",
    "TRANSYLVANIA": "37175",
    "TYRRELL": "37177",
    "UNION": "37179",
    "VANCE": "37181",
    "WAKE": "37183",
    "WARREN": "37185",
    "WASHINGTON": "37187",
    "WATAUGA": "37189",
    "WAYNE": "37191",
    "WILKES": "37193",
    "WILSON": "37195",
    "YADKIN": "37197",
    "YANCEY": "37199",
}

_NC_COUNTY_ALIASES: dict[str, str] = {
    "MC DOWELL": "37111",
    "NEWHANOVER": "37129",
}

_NC_SUMMARY_TOKENS: frozenset[str] = frozenset(
    {"TOTAL", "TOTALS", "STATE TOTAL", "STATEWIDE", "GRAND TOTAL", "NORTH CAROLINA", "COUNTY"}
)

_GEO_REL = (
    RelationshipSpec(
        from_columns=("county_fips_2022",),
        to_dataset="dim_county_2022",
        to_columns=("county_fips_2022",),
        relationship_type="foreignKey",
        cardinality="many_to_one",
        description="Bitemporal county bridge to EAVS jurisdictions (100 North Carolina counties).",
    ),
)

NC_ABSENTEE_AGG_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("election_date", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("race", pa.string()),
        ("ethnicity", pa.string()),
        ("gender", pa.string()),
        ("party", pa.string()),
        ("age_band_5yr", pa.string()),
        ("ballot_req_type", pa.string()),
        ("ballot_rtn_status", pa.string()),
        ("reason", pa.string()),
        ("ballot_count", pa.int64()),
        ("source_file", pa.string()),
    ]
)

NC_PROVISIONAL_AGG_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("election_date", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("race", pa.string()),
        ("ethnicity", pa.string()),
        ("gender", pa.string()),
        ("party", pa.string()),
        ("age_band_5yr", pa.string()),
        ("voting_method", pa.string()),
        ("provisional_status", pa.string()),
        ("reason", pa.string()),
        ("ballot_count", pa.int64()),
        ("source_file", pa.string()),
    ]
)

NC_REPAIR_AGG_SCHEMA: pa.Schema = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("repair_category", pa.string()),
        ("voter_count", pa.int64()),
        ("source_file", pa.string()),
    ]
)

NC_DECEASED_AUDIT_SCHEMA: pa.Schema = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("month_name", pa.string()),
        ("current_yr_removals", pa.int64()),
        ("previous_yr_removals", pa.int64()),
        ("percent_diff", pa.float64()),
        ("source_file", pa.string()),
    ]
)

NC_SAMPLE_AUDIT_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("precinct_or_site", pa.string()),
        ("contest_name", pa.string()),
        ("choice_label", pa.string()),
        ("machine_count", pa.int64()),
        ("hand_count", pa.int64()),
        ("difference", pa.int64()),
        ("source_file", pa.string()),
    ]
)

NC_PCT_RESULTS_MODE_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("election_date", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("precinct", pa.string()),
        ("contest_name", pa.string()),
        ("choice_party", pa.string()),
        ("choice_label", pa.string()),
        ("election_day_votes", pa.int64()),
        ("early_voting_votes", pa.int64()),
        ("absentee_mail_votes", pa.int64()),
        ("provisional_votes", pa.int64()),
        ("total_votes", pa.int64()),
        ("source_file", pa.string()),
    ]
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "nc_absentee_agg": build_state_admin_spec(
        dataset_id="state_admin_nc_absentee_agg",
        table_name="nc_absentee_agg",
        tier="C",
        entity_grain=ENTITY_GRAIN,
        primary_key=(
            "Year",
            "election_date",
            "county_fips_2022",
            "race",
            "ethnicity",
            "gender",
            "party",
            "age_band_5yr",
            "ballot_req_type",
            "ballot_rtn_status",
            "reason",
            "source_file",
        ),
        relationships=_GEO_REL,
        caveats=(
            "Stream-aggregated strictly in memory from NCSBE S3 absentee ZIPs; all voter PII "
            "(ncid, voter_reg_num, names, addresses, relative_request_*, birth years) is dropped "
            "and raw ZIP blobs are shredded immediately after receipt verification.",
        ),
        description=(
            "North Carolina SBE absentee & early ballot aggregate counts by county, race, "
            "ethnicity, gender, party, 5-year age band, request type, return status, and reason."
        ),
    ),
    "nc_provisional_agg": build_state_admin_spec(
        dataset_id="state_admin_nc_provisional_agg",
        table_name="nc_provisional_agg",
        tier="C",
        entity_grain=ENTITY_GRAIN,
        primary_key=(
            "Year",
            "election_date",
            "county_fips_2022",
            "race",
            "ethnicity",
            "gender",
            "party",
            "age_band_5yr",
            "voting_method",
            "provisional_status",
            "reason",
            "source_file",
        ),
        relationships=_GEO_REL,
        caveats=(
            "Parsed from UTF-16 LE BOM TAB-delimited NCSBE provisional TXT files; strips "
            "full_name, res_addr_*, voter_reg_num, and phone_num, trims 'voted_dt  ', and "
            "shreds raw files immediately.",
        ),
        description=(
            "North Carolina SBE provisional ballot aggregate counts by county, demographics, "
            "status, and reason."
        ),
    ),
    "nc_registration_repair_agg": build_state_admin_spec(
        dataset_id="state_admin_nc_registration_repair_agg",
        table_name="nc_registration_repair_agg",
        tier="C",
        entity_grain=ENTITY_GRAIN,
        primary_key=("county_fips_2022", "repair_category", "source_file"),
        relationships=_GEO_REL,
        caveats=(
            "Strips Full Name, Residential Address, Voter Reg #, and NCID # during streaming; "
            "raw PII CSV is shredded immediately.",
        ),
        description=("North Carolina SBE Registration Repair county-level aggregate voter counts."),
    ),
    "nc_deceased_audit": build_state_admin_spec(
        dataset_id="state_admin_nc_deceased_audit",
        table_name="nc_deceased_audit",
        tier="A",
        entity_grain=ENTITY_GRAIN,
        primary_key=("county_fips_2022", "month_name", "source_file"),
        relationships=_GEO_REL,
        caveats=("Parsed from UTF-16 LE BOM CSV with leading Excel 'sep=,' directive on line 0.",),
        description=("North Carolina SBE Deceased Voter Audit monthly county removal counts."),
    ),
    "nc_sample_audit_2024g": build_state_admin_spec(
        dataset_id="state_admin_nc_sample_audit_2024g",
        table_name="nc_sample_audit_2024g",
        tier="A",
        entity_grain=ENTITY_GRAIN,
        primary_key=(
            "Year",
            "county_fips_2022",
            "precinct_or_site",
            "contest_name",
            "choice_label",
        ),
        relationships=_GEO_REL,
        caveats=(
            "Parsed via python-calamine from State_Board_Meeting_Docs/2024-11-26/Canvass/"
            "Sample Audit Results_2024_General_Election.xlsx; 2026G canvass is PDF-only.",
        ),
        description=(
            "North Carolina SBE 2024 General Election hand-to-eye post-election sample audit "
            "machine vs. hand recount totals."
        ),
    ),
    "nc_pct_results_mode": build_state_admin_spec(
        dataset_id="state_admin_nc_pct_results_mode",
        table_name="nc_pct_results_mode",
        tier="A",
        entity_grain=ENTITY_GRAIN,
        primary_key=(
            "Year",
            "election_date",
            "county_fips_2022",
            "precinct",
            "contest_name",
            "choice_party",
            "choice_label",
        ),
        relationships=_GEO_REL,
        caveats=(
            "Precinct-level vote counts split by Election Day, Early Voting (One Stop), "
            "Absentee by Mail, and Provisional modes.",
        ),
        description=(
            "North Carolina SBE precinct-level election results with ballot voting-mode split."
        ),
    ),
}


@dataclass(frozen=True)
class NcRaceBuildResult:
    """Outputs and diagnostics from :func:`run_race_nc`."""

    tier_c_paths: CompanionPaths
    tier_a_paths: CompanionPaths
    absentee_parquet: Path | None
    absentee_receipt: Path | None
    provisional_parquet: Path | None
    provisional_receipt: Path | None
    repair_parquet: Path | None
    repair_receipt: Path | None
    deceased_parquet: Path | None
    deceased_receipt: Path | None
    sample_audit_parquet: Path | None
    sample_audit_receipt: Path | None
    pct_results_parquet: Path | None
    pct_results_receipt: Path | None
    shredded_raw_files: tuple[str, ...]
    row_counts: dict[str, int]


def _clean_text(val: object) -> str:
    if val is None or pd.isna(val):
        return ""
    return re.sub(r"\s+", " ", str(val)).strip()


def resolve_nc_county_fips(
    raw_name: str | None,
    *,
    extra_lookup: Mapping[tuple[str, str], str] | None = None,
) -> tuple[str | None, str]:
    """Resolve an NC county name to its 5-digit FIPS ``37001..37199``."""
    norm = normalize_county_name(raw_name, state_abbr="NC")
    if not norm or norm in _NC_SUMMARY_TOKENS:
        return None, norm
    if norm in NC_COUNTY_NAME_TO_FIPS:
        return NC_COUNTY_NAME_TO_FIPS[norm], norm
    if norm in _NC_COUNTY_ALIASES:
        fips = _NC_COUNTY_ALIASES[norm]
        canon = next(k for k, v in NC_COUNTY_NAME_TO_FIPS.items() if v == fips)
        return fips, canon
    compact = norm.replace(" ", "")
    for key, fips in NC_COUNTY_NAME_TO_FIPS.items():
        if key.replace(" ", "") == compact:
            return fips, key
    if extra_lookup and ("NC", norm) in extra_lookup:
        return extra_lookup[("NC", norm)], norm
    return None, norm


def age_to_band_5yr(
    age_val: object = None,
    *,
    birth_year: object = None,
    reference_year: int | None = None,
) -> str:
    """Convert exact age or birth year into a privacy-preserving 5-year age band."""
    age_num: int | None = None
    if age_val is not None and not pd.isna(age_val):
        txt = _clean_text(age_val)
        if txt:
            try:
                fval = float(txt)
                if 0 < fval < 130:
                    age_num = int(fval)
            except ValueError:
                pass
    if age_num is None and birth_year is not None and reference_year is not None:
        txt = _clean_text(birth_year)
        if txt:
            try:
                by = int(float(txt))
                if 1890 <= by <= reference_year:
                    age_num = reference_year - by
            except ValueError:
                pass
    if age_num is None or age_num < 18:
        return "unknown"
    if age_num <= 19:
        return "18-19"
    if age_num >= 85:
        return "85+"
    lo = (age_num // 5) * 5
    return f"{lo}-{lo + 4}"


def _infer_year_from_date_or_name(date_str: str, filename: str, fallback: int = 2024) -> int:
    for text in (date_str, filename):
        m = re.search(r"(20\d{2})", text)
        if m:
            return int(m.group(1))
    return fallback


def _open_zip_csv_text_stream(zf: zipfile.ZipFile, member: str) -> io.TextIOWrapper:
    """Detect encoding on first 64 KB of a ZIP member and return a streaming text wrapper."""
    with zf.open(member, "r") as probe_fh:
        head = probe_fh.read(65_536)
    if head.startswith((b"\xff\xfe", b"\xfe\xff")):
        enc = "utf-16"
    elif head.startswith(b"\xef\xbb\xbf"):
        enc = "utf-8-sig"
    else:
        try:
            head.decode("utf-8")
            enc = "utf-8"
        except UnicodeDecodeError:
            enc = "latin-1"
    raw_stream = zf.open(member, "r")
    return io.TextIOWrapper(raw_stream, encoding=enc, errors="replace", newline="")


def stream_aggregate_nc_absentee(
    path: Path,
    *,
    extra_lookup: Mapping[tuple[str, str], str] | None = None,
    row_hook: Callable[[dict[str, str]], None] | None = None,
) -> pd.DataFrame:
    """Stream-aggregate NC S3 absentee ZIP/CSV strictly in memory dropping ALL voter PII.

    Never writes uncompressed CSV to disk and never retains ``ncid``, ``voter_reg_num``, names,
    residential/mail/other addresses, ``relative_request_name``/``address``, or exact birth years.
    """
    src = Path(path)
    counts: Counter[tuple[Any, ...]] = Counter()

    def _consume_reader(reader: csv.DictReader[str], source_label: str) -> None:
        if not reader.fieldnames:
            return
        # Map lowercase stripped header -> actual fieldname (explicitly excluding PII cols)
        field_map: dict[str, str] = {}
        for raw_f in reader.fieldnames:
            if raw_f is None:
                continue
            low = raw_f.strip().lower()
            if low in NC_DROPPED_PII_COLUMNS and low not in {"birth_year"}:
                continue
            field_map[low] = raw_f

        def _val(row: dict[str, str], *keys: str) -> str:
            for k in keys:
                actual = field_map.get(k)
                if actual is not None:
                    v = row.get(actual)
                    if v is not None:
                        cleaned = v.replace("\x00", "").strip()
                        if cleaned:
                            return cleaned
            return ""

        for raw_row in reader:
            if row_hook is not None:
                row_hook(raw_row)
            county_raw = _val(raw_row, "county_desc", "county_name", "county")
            fips, cname = resolve_nc_county_fips(county_raw, extra_lookup=extra_lookup)
            if fips is None:
                continue
            elec_dt = _val(raw_row, "election_dt", "election_date")
            yr = _infer_year_from_date_or_name(elec_dt, source_label)
            age_band = age_to_band_5yr(
                _val(raw_row, "age", "voter_age"),
                birth_year=_val(raw_row, "birth_year"),
                reference_year=yr,
            )
            race = (_val(raw_row, "race", "race_desc", "race_code") or "UNDESIGNATED").upper()
            eth = (
                _val(raw_row, "ethnicity", "ethnicity_desc", "ethncity_desc") or "UNDESIGNATED"
            ).upper()
            gender = (_val(raw_row, "gender", "gender_code", "sex") or "U").upper()
            party = (_val(raw_row, "voter_party_code", "party_cd", "party") or "UNA").upper()
            req_type = (_val(raw_row, "ballot_req_type", "abs_request_type") or "UNKNOWN").upper()
            rtn_status = (_val(raw_row, "ballot_rtn_status", "status") or "UNKNOWN").upper()
            reason = (
                _val(raw_row, "ballot_rtn_reason", "spoiled_reason", "reason", "return_reason")
                or "NONE"
            ).upper()
            key = (
                yr,
                elec_dt,
                "NC",
                fips,
                cname,
                race,
                eth,
                gender,
                party,
                age_band,
                req_type,
                rtn_status,
                reason,
                source_label,
            )
            counts[key] += 1

    if zipfile.is_zipfile(src):
        with zipfile.ZipFile(src) as zf:
            members = [
                m
                for m in sorted(zf.namelist())
                if not m.endswith("/") and m.lower().endswith((".csv", ".txt"))
            ]
            for member in members:
                with _open_zip_csv_text_stream(zf, member) as txt_fh:
                    sample = txt_fh.read(4096)
                    txt_fh.seek(0)
                    delim = "\t" if sample.count("\t") > sample.count(",") else ","
                    reader = csv.DictReader(txt_fh, delimiter=delim)
                    _consume_reader(reader, f"{src.name}:{Path(member).name}")
    else:
        enc = detect_text_encoding(src)
        with src.open("r", encoding=enc, errors="replace", newline="") as fh:
            sample = fh.read(4096)
            fh.seek(0)
            delim = "\t" if sample.count("\t") > sample.count(",") else ","
            reader = csv.DictReader(fh, delimiter=delim)
            _consume_reader(reader, src.name)

    if not counts:
        return apply_arrow_schema(pd.DataFrame(), NC_ABSENTEE_AGG_SCHEMA)

    rows = [
        {
            "Year": k[0],
            "election_date": k[1],
            "State_Abbr": k[2],
            "county_fips_2022": k[3],
            "county_name": k[4],
            "race": k[5],
            "ethnicity": k[6],
            "gender": k[7],
            "party": k[8],
            "age_band_5yr": k[9],
            "ballot_req_type": k[10],
            "ballot_rtn_status": k[11],
            "reason": k[12],
            "ballot_count": int(cnt),
            "source_file": k[13],
        }
        for k, cnt in sorted(counts.items())
    ]
    df = apply_arrow_schema(pd.DataFrame(rows), NC_ABSENTEE_AGG_SCHEMA)
    assert_entity_grain_pii_clean(df, entity_grain=ENTITY_GRAIN, context="nc_absentee_agg")
    return df


def stream_aggregate_nc_provisional(
    path: Path,
    *,
    extra_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Stream-aggregate UTF-16 LE BOM TAB-delimited NC provisional TXT dropping ALL voter PII."""
    src = Path(path)
    enc = detect_text_encoding(src)
    counts: Counter[tuple[Any, ...]] = Counter()

    with src.open("r", encoding=enc, errors="replace", newline="") as fh:
        sample = fh.read(4096)
        fh.seek(0)
        delim = "\t" if "\t" in sample.splitlines()[0] else ","
        reader = csv.DictReader(fh, delimiter=delim)
        if reader.fieldnames:
            field_map: dict[str, str] = {}
            for raw_f in reader.fieldnames:
                if raw_f is None:
                    continue
                low = raw_f.strip().lower()
                if low in NC_DROPPED_PII_COLUMNS and low != "birth_year":
                    continue
                field_map[low] = raw_f

            def _val(row: dict[str, str], *keys: str) -> str:
                for k in keys:
                    actual = field_map.get(k)
                    if actual is not None:
                        v = row.get(actual)
                        if v is not None:
                            cleaned = v.replace("\x00", "").strip()
                            if cleaned:
                                return cleaned
                return ""

            for raw_row in reader:
                fips, cname = resolve_nc_county_fips(
                    _val(raw_row, "county_name", "county_desc", "county"),
                    extra_lookup=extra_lookup,
                )
                if fips is None:
                    continue
                elec_dt = _val(raw_row, "election_dt", "voted_dt", "election_date")
                yr = _infer_year_from_date_or_name(elec_dt, src.name)
                age_band = age_to_band_5yr(
                    _val(raw_row, "age", "voter_age"),
                    birth_year=_val(raw_row, "birth_year"),
                    reference_year=yr,
                )
                race = (_val(raw_row, "race", "race_code", "race_desc") or "UNDESIGNATED").upper()
                eth = (_val(raw_row, "ethnicity", "ethnicity_code") or "UNDESIGNATED").upper()
                gender = (_val(raw_row, "gender", "sex") or "U").upper()
                party = (_val(raw_row, "party", "party_cd", "voted_party_cd") or "UNA").upper()
                method = (_val(raw_row, "voting_method", "vtd_method") or "PROVISIONAL").upper()
                status = (
                    _val(raw_row, "pv_status", "status", "provisional_status") or "UNKNOWN"
                ).upper()
                reason = (
                    _val(raw_row, "pv_reason", "reason", "not_counted_reason", "provisional_reason")
                    or "NONE"
                ).upper()
                key = (
                    yr,
                    elec_dt,
                    "NC",
                    fips,
                    cname,
                    race,
                    eth,
                    gender,
                    party,
                    age_band,
                    method,
                    status,
                    reason,
                    src.name,
                )
                counts[key] += 1

    if not counts:
        return apply_arrow_schema(pd.DataFrame(), NC_PROVISIONAL_AGG_SCHEMA)

    rows = [
        {
            "Year": k[0],
            "election_date": k[1],
            "State_Abbr": k[2],
            "county_fips_2022": k[3],
            "county_name": k[4],
            "race": k[5],
            "ethnicity": k[6],
            "gender": k[7],
            "party": k[8],
            "age_band_5yr": k[9],
            "voting_method": k[10],
            "provisional_status": k[11],
            "reason": k[12],
            "ballot_count": int(cnt),
            "source_file": k[13],
        }
        for k, cnt in sorted(counts.items())
    ]
    df = apply_arrow_schema(pd.DataFrame(rows), NC_PROVISIONAL_AGG_SCHEMA)
    assert_entity_grain_pii_clean(df, entity_grain=ENTITY_GRAIN, context="nc_provisional_agg")
    return df


def stream_aggregate_nc_registration_repair(
    path: Path,
    *,
    extra_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Stream-aggregate ``RegistrationRepair.csv`` strictly to county counts dropping ALL PII."""
    src = Path(path)
    enc = detect_text_encoding(src)
    counts: Counter[tuple[str, str, str, str]] = Counter()

    # Handle CR-only line endings cleanly via universal-newline normalization in memory stream
    raw_text = (
        src.read_bytes().decode(enc, errors="replace").replace("\r\n", "\n").replace("\r", "\n")
    )
    reader = csv.DictReader(io.StringIO(raw_text, newline=""))
    if reader.fieldnames:
        field_map = {
            f.strip().lower(): f
            for f in reader.fieldnames
            if f is not None and f.strip().lower() not in NC_DROPPED_PII_COLUMNS
        }
        county_field = (
            field_map.get("county") or field_map.get("county_name") or field_map.get("county_desc")
        )
        cat_field = (
            field_map.get("category")
            or field_map.get("repair_category")
            or field_map.get("reason")
            or field_map.get("status")
        )
        if county_field is not None:
            for raw_row in reader:
                fips, cname = resolve_nc_county_fips(
                    raw_row.get(county_field), extra_lookup=extra_lookup
                )
                if fips is None:
                    continue
                cat = (
                    (raw_row.get(cat_field) or "").strip().upper()
                    if cat_field is not None
                    else "REGISTRATION_REPAIR"
                ) or "REGISTRATION_REPAIR"
                counts[(fips, cname, cat, src.name)] += 1

    if not counts:
        return apply_arrow_schema(pd.DataFrame(), NC_REPAIR_AGG_SCHEMA)
    rows = [
        {
            "State_Abbr": "NC",
            "county_fips_2022": k[0],
            "county_name": k[1],
            "repair_category": k[2],
            "voter_count": int(cnt),
            "source_file": k[3],
        }
        for k, cnt in sorted(counts.items())
    ]
    df = apply_arrow_schema(pd.DataFrame(rows), NC_REPAIR_AGG_SCHEMA)
    assert_entity_grain_pii_clean(df, entity_grain=ENTITY_GRAIN, context="nc_registration_repair")
    return df


def parse_nc_deceased_audit_csv(
    path: Path,
    *,
    extra_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Parse UTF-16 LE BOM ``DeceasedVoterAudit_*.csv`` stripping Excel ``sep=,`` on line 0."""
    src = Path(path)
    enc = detect_text_encoding(src)
    text = src.read_bytes().decode(enc, errors="replace").lstrip("\ufeff")
    lines = text.splitlines()
    if lines and lines[0].strip().lower().startswith("sep="):
        delim = lines[0].strip().split("=", 1)[1] or ","
        body = "\n".join(lines[1:])
    else:
        delim = ","
        body = text

    if not body.strip():
        return apply_arrow_schema(pd.DataFrame(), NC_DECEASED_AUDIT_SCHEMA)

    raw = pd.read_csv(io.StringIO(body), sep=delim, dtype=str, keep_default_na=False)
    raw.columns = [str(c).strip() for c in raw.columns]
    col_low = {c.lower(): c for c in raw.columns}
    county_col = col_low.get("county_name") or col_low.get("county")
    if county_col is None:
        raise ValueError(f"NC Deceased Voter Audit CSV {src} missing county column.")

    records: list[dict[str, Any]] = []
    for row in raw.to_dict(orient="records"):
        fips, cname = resolve_nc_county_fips(row.get(county_col), extra_lookup=extra_lookup)
        if fips is None:
            continue
        month_col = col_low.get("monthname") or col_low.get("month_name") or col_low.get("month")
        cur_col = col_low.get("currentyrremovals") or col_low.get("current_yr_removals")
        prev_col = col_low.get("previousyrremovals") or col_low.get("previous_yr_removals")
        pct_col = col_low.get("percentdiff") or col_low.get("percent_diff")

        cur_val = None
        if cur_col and _clean_text(row.get(cur_col)):
            v, _ = parse_int_or_redacted(pd.Series([_clean_text(row.get(cur_col))]))
            cur_val = None if pd.isna(v.iloc[0]) else int(v.iloc[0])
        prev_val = None
        if prev_col and _clean_text(row.get(prev_col)):
            v, _ = parse_int_or_redacted(pd.Series([_clean_text(row.get(prev_col))]))
            prev_val = None if pd.isna(v.iloc[0]) else int(v.iloc[0])
        pct_val = None
        if pct_col and _clean_text(row.get(pct_col)):
            cleaned_pct = _clean_text(row.get(pct_col)).replace("%", "").replace(",", "")
            try:
                pct_val = float(cleaned_pct)
            except ValueError:
                pct_val = None

        records.append(
            {
                "State_Abbr": "NC",
                "county_fips_2022": fips,
                "county_name": cname,
                "month_name": _clean_text(row.get(month_col)) if month_col else "ALL",
                "current_yr_removals": cur_val,
                "previous_yr_removals": prev_val,
                "percent_diff": pct_val,
                "source_file": src.name,
            }
        )

    if not records:
        return apply_arrow_schema(pd.DataFrame(), NC_DECEASED_AUDIT_SCHEMA)
    df = (
        pd.DataFrame(records)
        .drop_duplicates(subset=["county_fips_2022", "month_name", "source_file"], keep="last")
        .sort_values(["county_fips_2022", "month_name"], kind="mergesort")
        .reset_index(drop=True)
    )
    return apply_arrow_schema(df, NC_DECEASED_AUDIT_SCHEMA)


def parse_nc_sample_audit_xlsx(
    path: Path,
    *,
    year: int = 2024,
    extra_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Parse ``Sample Audit Results_2024_General_Election.xlsx`` (sheet ``Export``) via calamine."""
    src = Path(path)
    sheets = list_excel_sheets_calamine(src)
    target_sheet = next((s for s in sheets if s.strip().lower() == "export"), sheets[0])
    raw = read_excel_calamine(src, sheet_name=target_sheet, dtype=object)
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), NC_SAMPLE_AUDIT_SCHEMA)
    raw.columns = [_clean_text(c) for c in raw.columns]
    low = {c.lower(): c for c in raw.columns}

    def _pick(*cands: str) -> str | None:
        for cand in cands:
            for k, orig in low.items():
                if cand in k:
                    return orig
        return None

    county_col = _pick("county")
    if county_col is None:
        raise ValueError(f"NC Sample Audit XLSX {src} missing county column.")
    site_col = _pick("precinct", "site", "sample", "batch", "vtd")
    contest_col = _pick("contest", "office", "race")
    choice_col = _pick("choice", "candidate", "selection")
    mach_col = _pick("machine", "tabulat", "canvass", "official")
    hand_col = _pick("hand", "eye", "audit count", "manual")
    diff_col = _pick("diff", "variance", "discrep")

    records: list[dict[str, Any]] = []
    for row in raw.to_dict(orient="records"):
        fips, cname = resolve_nc_county_fips(row.get(county_col), extra_lookup=extra_lookup)
        if fips is None:
            continue

        def _int_or_none(col: str | None) -> int | None:
            if col is None:
                return None
            t = _clean_text(row.get(col))
            if not t:
                return None
            v, _ = parse_int_or_redacted(pd.Series([t]))
            return None if pd.isna(v.iloc[0]) else int(v.iloc[0])

        mach = _int_or_none(mach_col)
        hand = _int_or_none(hand_col)
        diff = _int_or_none(diff_col)
        if diff is None and mach is not None and hand is not None:
            diff = hand - mach

        records.append(
            {
                "Year": int(year),
                "State_Abbr": "NC",
                "county_fips_2022": fips,
                "county_name": cname,
                "precinct_or_site": _clean_text(row.get(site_col)) if site_col else "ALL",
                "contest_name": _clean_text(row.get(contest_col)) if contest_col else "UNKNOWN",
                "choice_label": _clean_text(row.get(choice_col)) if choice_col else "TOTAL",
                "machine_count": mach,
                "hand_count": hand,
                "difference": diff,
                "source_file": src.name,
            }
        )

    if not records:
        return apply_arrow_schema(pd.DataFrame(), NC_SAMPLE_AUDIT_SCHEMA)
    df = (
        pd.DataFrame(records)
        .drop_duplicates(
            subset=["Year", "county_fips_2022", "precinct_or_site", "contest_name", "choice_label"],
            keep="last",
        )
        .sort_values(
            ["Year", "county_fips_2022", "precinct_or_site", "contest_name", "choice_label"],
            kind="mergesort",
        )
        .reset_index(drop=True)
    )
    return apply_arrow_schema(df, NC_SAMPLE_AUDIT_SCHEMA)


def parse_nc_pct_results_zip(
    path: Path,
    *,
    extra_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Parse NC S3 ``results_pct_YYYYMMDD.zip`` (or TXT) with mode-split vote tallies."""
    src = Path(path)
    records: list[dict[str, Any]] = []

    def _consume(fh: io.TextIOBase, source_label: str) -> None:
        sample = fh.read(4096)
        fh.seek(0)
        delim = "\t" if "\t" in (sample.splitlines()[0] if sample.splitlines() else "") else ","
        reader = csv.DictReader(fh, delimiter=delim)
        if not reader.fieldnames:
            return
        low = {f.strip().lower(): f for f in reader.fieldnames if f is not None}

        def _get(r: dict[str, str], *keys: str) -> str:
            for k in keys:
                if k in low:
                    return (r.get(low[k]) or "").strip()
            return ""

        def _int(val: str) -> int:
            cleaned = val.replace(",", "").strip()
            if not cleaned:
                return 0
            try:
                return int(float(cleaned))
            except ValueError:
                return 0

        for r in reader:
            fips, cname = resolve_nc_county_fips(
                _get(r, "county", "county_name"), extra_lookup=extra_lookup
            )
            if fips is None:
                continue
            elec_dt = _get(r, "election date", "election_date", "election_dt")
            yr = _infer_year_from_date_or_name(elec_dt, source_label)
            records.append(
                {
                    "Year": yr,
                    "election_date": elec_dt,
                    "State_Abbr": "NC",
                    "county_fips_2022": fips,
                    "county_name": cname,
                    "precinct": _get(r, "precinct", "precinct_abbrv") or "UNKNOWN",
                    "contest_name": _get(r, "contest name", "contest_name") or "UNKNOWN",
                    "choice_party": _get(r, "choice party", "choice_party", "party") or "",
                    "choice_label": _get(r, "choice", "choice_label", "candidate") or "UNKNOWN",
                    "election_day_votes": _int(_get(r, "election day", "election_day")),
                    "early_voting_votes": _int(
                        _get(r, "early voting", "one stop", "early_voting", "one_stop")
                    ),
                    "absentee_mail_votes": _int(
                        _get(r, "absentee by mail", "absentee_by_mail", "mail")
                    ),
                    "provisional_votes": _int(_get(r, "provisional")),
                    "total_votes": _int(_get(r, "total votes", "total_votes", "total")),
                    "source_file": source_label,
                }
            )

    if zipfile.is_zipfile(src):
        with zipfile.ZipFile(src) as zf:
            for m in sorted(zf.namelist()):
                if m.endswith("/") or not m.lower().endswith((".txt", ".csv")):
                    continue
                with _open_zip_csv_text_stream(zf, m) as fh:
                    _consume(fh, f"{src.name}:{Path(m).name}")
    else:
        enc = detect_text_encoding(src)
        with src.open("r", encoding=enc, errors="replace", newline="") as fh:
            _consume(fh, src.name)

    if not records:
        return apply_arrow_schema(pd.DataFrame(), NC_PCT_RESULTS_MODE_SCHEMA)
    df = (
        pd.DataFrame(records)
        .drop_duplicates(
            subset=[
                "Year",
                "election_date",
                "county_fips_2022",
                "precinct",
                "contest_name",
                "choice_party",
                "choice_label",
            ],
            keep="last",
        )
        .sort_values(
            ["Year", "county_fips_2022", "precinct", "contest_name", "choice_label"],
            kind="mergesort",
        )
        .reset_index(drop=True)
    )
    return apply_arrow_schema(df, NC_PCT_RESULTS_MODE_SCHEMA)


def parse_nc_absentee_counts_county_csv(
    path: Path,
    *,
    extra_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Parse aggregate-safe ``absentee_counts_county_*.csv`` (count col literally named ``'0'``)."""
    src = Path(path)
    enc = detect_text_encoding(src)
    df = pd.read_csv(src, dtype=str, encoding=enc, keep_default_na=False)
    df.columns = [str(c).strip() for c in df.columns]
    if "0" in df.columns and "ballot_count" not in df.columns:
        df = df.rename(columns={"0": "ballot_count"})
    if "ethncity_desc" in df.columns and "ethnicity_desc" not in df.columns:
        df = df.rename(columns={"ethncity_desc": "ethnicity_desc"})
    for col in df.columns:
        df[col] = df[col].astype("string").str.strip()
    if "county_name" in df.columns:
        df["county_fips_2022"] = [
            resolve_nc_county_fips(v, extra_lookup=extra_lookup)[0]
            for v in df["county_name"].tolist()
        ]
    if "ballot_count" in df.columns:
        df["ballot_count"] = pd.to_numeric(df["ballot_count"], errors="coerce").astype("Int64")
    assert_entity_grain_pii_clean(df, entity_grain=ENTITY_GRAIN, context=src.name)
    return df


def _emit_nc_table(
    df: pd.DataFrame,
    out_pq: Path,
    spec_key: str,
    *,
    tier: ConnectorTier,
    source_urls: Sequence[str],
    raw_sha256: Mapping[str, str],
    extra_meta: Mapping[str, Any] | None = None,
) -> tuple[Path, Path]:
    pq_path, rec_path = write_parquet_with_receipt(
        df,
        out_pq,
        source_urls=source_urls,
        entity_grain=ENTITY_GRAIN,
        tier=tier,
        raw_sha256=raw_sha256,
        extra_meta={"connector": CONNECTOR_NAME, **dict(extra_meta or {})},
    )
    verify_parquet_receipt(pq_path)
    contract = build_odcs_contract_from_parquet(pq_path, DATASET_SPECS[spec_key])
    assert_odcs_arrow_parity(pq_path, contract)
    write_odcs_contract(contract, pq_path.with_suffix(".odcs.json"))
    return pq_path, rec_path


def _run_tier_c_stream_artifact(
    *,
    paths_c: CompanionPaths,
    out_pq: Path,
    spec_key: str,
    schema: pa.Schema,
    urls: Sequence[str],
    local_paths: Sequence[Path] | None,
    expected_kind: str,
    parser_fn: Callable[[Path], pd.DataFrame],
    transport: httpx.BaseTransport | None,
    offline: bool,
    timeout: float,
    shred_raw: bool,
    min_free_gib: float,
    shredded_log: list[str],
) -> tuple[Path | None, Path | None, int]:
    """Execute one Tier C stream-aggregate-verify-shred workflow with fail-closed offline reuse."""
    if local_paths is not None:
        frames: list[pd.DataFrame] = []
        shas: dict[str, str] = {}
        src_urls = [str(p) for p in local_paths]
        local_shredded = False
        for lp in local_paths:
            p = Path(lp)
            shas[p.name] = file_sha256(p)
            try:
                df_part = parser_fn(p)
                if not df_part.empty:
                    frames.append(df_part)
            finally:
                # Shred only if the file lives inside our transient Tier C raw_dir
                if shred_raw and p.parent.resolve(strict=False).is_relative_to(
                    paths_c.raw_dir.resolve(strict=False)
                ):
                    if safe_shred_raw_file(p, allowed_root=paths_c.raw_dir):
                        shredded_log.append(p.name)
                        local_shredded = True
        merged = (
            apply_arrow_schema(pd.concat(frames, ignore_index=True), schema)
            if frames
            else apply_arrow_schema(pd.DataFrame(), schema)
        )
        pq_path, rec_path = _emit_nc_table(
            merged,
            out_pq,
            spec_key,
            tier="C",
            source_urls=src_urls,
            raw_sha256=shas,
            extra_meta={"shredded_raw": local_shredded},
        )
        return pq_path, rec_path, len(merged)

    if not urls:
        return None, None, 0

    if offline:
        # Fail-closed offline reuse of receipt-verified Parquet (even after raw PII was shredded)
        receipt = verify_parquet_receipt(out_pq)
        return out_pq, receipt_path_for(out_pq), int(receipt["row_count"])

    assert_disk_headroom(paths_c.raw_dir, min_free_gib=min_free_gib)
    frames = []
    shas = {}
    for u in urls:
        fname = parse.unquote(Path(parse.urlparse(u).path).name) or f"{spec_key}.dat"
        dest = paths_c.raw_dir / fname
        downloaded_path: Path | None = None
        try:
            downloaded_path, sha = fetch_with_content_guard(
                u,
                dest,
                tier="C",
                expected_kind=expected_kind,  # type: ignore[arg-type]
                transport=transport,
                timeout=timeout,
                offline=False,
                label=f"NC Tier C {fname}",
            )
            shas[fname] = sha
            df_part = parser_fn(downloaded_path)
            if not df_part.empty:
                frames.append(df_part)
        finally:
            if shred_raw and downloaded_path is not None:
                if safe_shred_raw_file(downloaded_path, allowed_root=paths_c.raw_dir):
                    shredded_log.append(fname)

    merged = (
        apply_arrow_schema(pd.concat(frames, ignore_index=True), schema)
        if frames
        else apply_arrow_schema(pd.DataFrame(), schema)
    )
    pq_path, rec_path = _emit_nc_table(
        merged,
        out_pq,
        spec_key,
        tier="C",
        source_urls=urls,
        raw_sha256=shas,
        extra_meta={"shredded_raw": shred_raw},
    )
    return pq_path, rec_path, len(merged)


def run_race_nc(
    *,
    data_dir: Path | None = None,
    absentee_urls: Sequence[str] | None = None,
    raw_absentee_paths: Sequence[Path] | None = None,
    provisional_urls: Sequence[str] | None = None,
    raw_provisional_paths: Sequence[Path] | None = None,
    repair_url: str | None = None,
    raw_repair_path: Path | None = None,
    deceased_url: str | None = NC_DECEASED_AUDIT_URL,
    raw_deceased_path: Path | None = None,
    sample_audit_url: str | None = NC_SAMPLE_AUDIT_2024G_URL,
    raw_sample_audit_path: Path | None = None,
    pct_results_urls: Sequence[str] | None = None,
    raw_pct_results_paths: Sequence[Path] | None = None,
    shred_raw: bool = True,
    min_free_gib: float = MIN_FREE_DISK_GIB,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
    timeout: float = 120.0,
) -> NcRaceBuildResult:
    """Run NC Tier C PII-streamed aggregations (with immediate shred) and Tier A aggregate pulls."""
    paths_c = paths_for(data_dir, tier="C", subdir=CONNECTOR_SUBDIR)
    paths_a = paths_for(data_dir, tier="A", subdir=CONNECTOR_SUBDIR)
    extra_lookup = load_eavs_county_lookup(paths_c.data_dir)
    shredded: list[str] = []
    row_counts: dict[str, int] = {}

    # --- Tier C PII-streamed artifacts ---
    eff_abs_urls = (
        list(absentee_urls)
        if absentee_urls is not None
        else ([NC_ABSENTEE_2024G_URL] if raw_absentee_paths is None else [])
    )
    abs_pq, abs_rec, abs_n = _run_tier_c_stream_artifact(
        paths_c=paths_c,
        out_pq=paths_c.external_dir / NC_ABSENTEE_PARQUET,
        spec_key="nc_absentee_agg",
        schema=NC_ABSENTEE_AGG_SCHEMA,
        urls=eff_abs_urls,
        local_paths=raw_absentee_paths,
        expected_kind="zip",
        parser_fn=lambda p: stream_aggregate_nc_absentee(p, extra_lookup=extra_lookup),
        transport=transport,
        offline=offline,
        timeout=timeout,
        shred_raw=shred_raw,
        min_free_gib=min_free_gib,
        shredded_log=shredded,
    )
    if abs_pq is not None:
        row_counts["nc_absentee_agg"] = abs_n

    eff_prov_urls = (
        list(provisional_urls)
        if provisional_urls is not None
        else ([NC_PROVISIONAL_2024G_URL] if raw_provisional_paths is None else [])
    )
    prov_pq, prov_rec, prov_n = _run_tier_c_stream_artifact(
        paths_c=paths_c,
        out_pq=paths_c.external_dir / NC_PROVISIONAL_PARQUET,
        spec_key="nc_provisional_agg",
        schema=NC_PROVISIONAL_AGG_SCHEMA,
        urls=eff_prov_urls,
        local_paths=raw_provisional_paths,
        expected_kind="text",
        parser_fn=lambda p: stream_aggregate_nc_provisional(p, extra_lookup=extra_lookup),
        transport=transport,
        offline=offline,
        timeout=timeout,
        shred_raw=shred_raw,
        min_free_gib=min_free_gib,
        shredded_log=shredded,
    )
    if prov_pq is not None:
        row_counts["nc_provisional_agg"] = prov_n

    rep_urls = [repair_url] if repair_url else []
    rep_local = [raw_repair_path] if raw_repair_path is not None else None
    rep_pq, rep_rec, rep_n = _run_tier_c_stream_artifact(
        paths_c=paths_c,
        out_pq=paths_c.external_dir / NC_REPAIR_PARQUET,
        spec_key="nc_registration_repair_agg",
        schema=NC_REPAIR_AGG_SCHEMA,
        urls=rep_urls,
        local_paths=rep_local,
        expected_kind="csv",
        parser_fn=lambda p: stream_aggregate_nc_registration_repair(p, extra_lookup=extra_lookup),
        transport=transport,
        offline=offline,
        timeout=timeout,
        shred_raw=shred_raw,
        min_free_gib=min_free_gib,
        shredded_log=shredded,
    )
    if rep_pq is not None:
        row_counts["nc_registration_repair_agg"] = rep_n

    # --- Tier A aggregate-safe artifacts ---
    dec_pq: Path | None = None
    dec_rec: Path | None = None
    dec_out = paths_a.external_dir / NC_DECEASED_PARQUET
    if raw_deceased_path is not None:
        p = Path(raw_deceased_path)
        df_dec = parse_nc_deceased_audit_csv(p, extra_lookup=extra_lookup)
        dec_pq, dec_rec = _emit_nc_table(
            df_dec,
            dec_out,
            "nc_deceased_audit",
            tier="A",
            source_urls=[deceased_url or str(p)],
            raw_sha256={p.name: file_sha256(p)},
        )
        row_counts["nc_deceased_audit"] = len(df_dec)
    elif deceased_url:
        fname = Path(parse.urlparse(deceased_url).path).name or "DeceasedVoterAudit.csv"
        dest = paths_a.raw_dir / fname
        if offline and not dest.is_file() and dec_out.is_file():
            rec = verify_parquet_receipt(dec_out)
            dec_pq, dec_rec = dec_out, receipt_path_for(dec_out)
            row_counts["nc_deceased_audit"] = int(rec["row_count"])
        else:
            p, sha = fetch_with_content_guard(
                deceased_url,
                dest,
                tier="A",
                expected_kind="text",
                transport=transport,
                timeout=timeout,
                offline=offline,
                label="NC Deceased Voter Audit",
            )
            df_dec = parse_nc_deceased_audit_csv(p, extra_lookup=extra_lookup)
            dec_pq, dec_rec = _emit_nc_table(
                df_dec,
                dec_out,
                "nc_deceased_audit",
                tier="A",
                source_urls=[deceased_url],
                raw_sha256={fname: sha},
            )
            row_counts["nc_deceased_audit"] = len(df_dec)

    aud_pq: Path | None = None
    aud_rec: Path | None = None
    aud_out = paths_a.external_dir / NC_SAMPLE_AUDIT_PARQUET
    if raw_sample_audit_path is not None:
        p = Path(raw_sample_audit_path)
        df_aud = parse_nc_sample_audit_xlsx(p, extra_lookup=extra_lookup)
        aud_pq, aud_rec = _emit_nc_table(
            df_aud,
            aud_out,
            "nc_sample_audit_2024g",
            tier="A",
            source_urls=[sample_audit_url or str(p)],
            raw_sha256={p.name: file_sha256(p)},
        )
        row_counts["nc_sample_audit_2024g"] = len(df_aud)
    elif sample_audit_url:
        fname = (
            parse.unquote(Path(parse.urlparse(sample_audit_url).path).name) or "sample_audit.xlsx"
        )
        dest = paths_a.raw_dir / fname
        if offline and not dest.is_file() and aud_out.is_file():
            rec = verify_parquet_receipt(aud_out)
            aud_pq, aud_rec = aud_out, receipt_path_for(aud_out)
            row_counts["nc_sample_audit_2024g"] = int(rec["row_count"])
        else:
            p, sha = fetch_with_content_guard(
                sample_audit_url,
                dest,
                tier="A",
                expected_kind="xlsx",
                transport=transport,
                timeout=timeout,
                offline=offline,
                label="NC 2024G Sample Audit XLSX",
            )
            df_aud = parse_nc_sample_audit_xlsx(p, extra_lookup=extra_lookup)
            aud_pq, aud_rec = _emit_nc_table(
                df_aud,
                aud_out,
                "nc_sample_audit_2024g",
                tier="A",
                source_urls=[sample_audit_url],
                raw_sha256={fname: sha},
            )
            row_counts["nc_sample_audit_2024g"] = len(df_aud)

    pct_pq: Path | None = None
    pct_rec: Path | None = None
    pct_out = paths_a.external_dir / NC_PCT_RESULTS_PARQUET
    if raw_pct_results_paths is not None or pct_results_urls is not None:
        pct_files: list[tuple[Path, str, str]] = []
        pct_src: list[str] = []
        if raw_pct_results_paths is not None:
            pct_files = [
                (Path(p), file_sha256(Path(p)), Path(p).name) for p in raw_pct_results_paths
            ]
            pct_src = [str(p) for p in raw_pct_results_paths]
        else:
            eff_pct = list(pct_results_urls or ())
            pct_src = eff_pct
            if (
                offline
                and not any(
                    (paths_a.raw_dir / Path(parse.urlparse(u).path).name).is_file() for u in eff_pct
                )
                and pct_out.is_file()
            ):
                rec = verify_parquet_receipt(pct_out)
                pct_pq, pct_rec = pct_out, receipt_path_for(pct_out)
                row_counts["nc_pct_results_mode"] = int(rec["row_count"])
            else:
                for u in eff_pct:
                    fname = Path(parse.urlparse(u).path).name or "results_pct.zip"
                    p, sha = fetch_with_content_guard(
                        u,
                        paths_a.raw_dir / fname,
                        tier="A",
                        expected_kind="zip",
                        transport=transport,
                        timeout=timeout,
                        offline=offline,
                        label=f"NC Pct Results {fname}",
                    )
                    pct_files.append((p, sha, fname))
        if pct_files:
            pframes = [
                parse_nc_pct_results_zip(p, extra_lookup=extra_lookup) for p, _, _ in pct_files
            ]
            df_pct = (
                apply_arrow_schema(
                    pd.concat(pframes, ignore_index=True), NC_PCT_RESULTS_MODE_SCHEMA
                )
                if pframes
                else apply_arrow_schema(pd.DataFrame(), NC_PCT_RESULTS_MODE_SCHEMA)
            )
            pct_pq, pct_rec = _emit_nc_table(
                df_pct,
                pct_out,
                "nc_pct_results_mode",
                tier="A",
                source_urls=pct_src,
                raw_sha256={fn: sha for _, sha, fn in pct_files},
            )
            row_counts["nc_pct_results_mode"] = len(df_pct)

    logger.success(
        f"NC race build complete: rows={row_counts}, shredded_raw={len(shredded)} file(s)"
    )
    return NcRaceBuildResult(
        tier_c_paths=paths_c,
        tier_a_paths=paths_a,
        absentee_parquet=abs_pq,
        absentee_receipt=abs_rec,
        provisional_parquet=prov_pq,
        provisional_receipt=prov_rec,
        repair_parquet=rep_pq,
        repair_receipt=rep_rec,
        deceased_parquet=dec_pq,
        deceased_receipt=dec_rec,
        sample_audit_parquet=aud_pq,
        sample_audit_receipt=aud_rec,
        pct_results_parquet=pct_pq,
        pct_results_receipt=pct_rec,
        shredded_raw_files=tuple(shredded),
        row_counts=row_counts,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Stream-aggregate NC S3 absentee/provisional/repair & Tier A audit tables."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root data directory.")
    parser.add_argument("--include-2026", action="store_true", help="Also stream 2026G S3 files.")
    parser.add_argument(
        "--include-repair", action="store_true", help="Include RegistrationRepair.csv."
    )
    parser.add_argument(
        "--include-pct", action="store_true", help="Include mode-split pct results."
    )
    parser.add_argument("--skip-downloads", action="store_true", help="Offline receipt-only mode.")
    args = parser.parse_args(argv)
    abs_urls = [NC_ABSENTEE_2024G_URL] + ([NC_ABSENTEE_2026G_URL] if args.include_2026 else [])
    prov_urls = [NC_PROVISIONAL_2024G_URL] + (
        [NC_PROVISIONAL_2026G_URL] if args.include_2026 else []
    )
    pct_urls = (
        [NC_PCT_RESULTS_2024G_URL] + ([NC_PCT_RESULTS_2026G_URL] if args.include_2026 else [])
        if args.include_pct
        else None
    )
    run_race_nc(
        data_dir=args.data_dir,
        absentee_urls=abs_urls,
        provisional_urls=prov_urls,
        repair_url=NC_REGISTRATION_REPAIR_URL if args.include_repair else None,
        pct_results_urls=pct_urls,
        offline=args.skip_downloads,
    )


__all__ = [
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "NC_ABSENTEE_2024G_URL",
    "NC_ABSENTEE_2026G_URL",
    "NC_ABSENTEE_AGG_SCHEMA",
    "NC_ABSENTEE_COUNTS_2026G_URL",
    "NC_ABSENTEE_DEMO_2026G_URL",
    "NC_COUNTY_NAME_TO_FIPS",
    "NC_DECEASED_AUDIT_SCHEMA",
    "NC_DECEASED_AUDIT_URL",
    "NC_DROPPED_PII_COLUMNS",
    "NC_PCT_RESULTS_2024G_URL",
    "NC_PCT_RESULTS_2026G_URL",
    "NC_PCT_RESULTS_MODE_SCHEMA",
    "NC_PROVISIONAL_2024G_URL",
    "NC_PROVISIONAL_2026G_URL",
    "NC_PROVISIONAL_AGG_SCHEMA",
    "NC_REGISTRATION_REPAIR_URL",
    "NC_REPAIR_AGG_SCHEMA",
    "NC_S3_BASE_URL",
    "NC_SAMPLE_AUDIT_2024G_URL",
    "NC_SAMPLE_AUDIT_SCHEMA",
    "NcRaceBuildResult",
    "age_to_band_5yr",
    "parse_nc_absentee_counts_county_csv",
    "parse_nc_deceased_audit_csv",
    "parse_nc_pct_results_zip",
    "parse_nc_sample_audit_xlsx",
    "resolve_nc_county_fips",
    "run_race_nc",
    "stream_aggregate_nc_absentee",
    "stream_aggregate_nc_provisional",
    "stream_aggregate_nc_registration_repair",
]

if __name__ == "__main__":
    main()
