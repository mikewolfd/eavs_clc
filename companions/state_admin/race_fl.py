"""Tier A zero-key connector for Florida race-by-party VR, residual votes, and daily VBM/EV TXT.

Covers Florida Division of Elections public aggregate datasets across all 67 counties
(``12001..12133``, preserving ``12027`` DeSoto and ``12086`` Miami-Dade):
1. ``/bookclosing/`` party-by-county-by-race ``.xlsx`` (``calamine``-only): skips 7 banner/blank
   rows (``r0..r6``) before header row 7, trims right-space-padded strings
   (``'Alachua                  '``), and filters out ``Total`` footer rows.
2. 2024G Overvote/Undervote report ``.xlsx`` (``calamine``-only): parses multi-block Summary
   layouts, strips padded ``' NA '`` and redacted cells via :func:`parse_int_or_redacted`, and
   computes county residual-vote totals and rates.
3. Daily public Vote-by-Mail & Early Voting aggregate TSV ``.txt`` feeds: strips commas from
   integers, trims trailing spaces on ``ElectionName``, and filters ``CountyName != 'State Totals'``
   to prevent 2x double-counting.
4. Helper parser for FL precinct-level election result ZIPs (headerless 19-column TSVs with
   duplicate ``*_Recount.txt`` member deduplication across ``LAK``, ``ORA``, ``SUM``).
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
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
    CompanionPaths,
    ConnectorTier,
    EntityGrain,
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
)
from eavs.io import apply_arrow_schema, file_sha256, safe_rate

CONNECTOR_NAME: str = "state_admin_race_fl"
CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "state_admin/race_fl"

FL_BOOKCLOSING_INDEX_URL: str = (
    "https://dos.fl.gov/elections/data-statistics/voter-registration-statistics/bookclosing/"
)
FL_BOOKCLOSING_RACE_URL: str = "https://dos.fl.gov/media/711457/3-party-by-county-by-race.xlsx"
FL_OVER_UNDER_2024G_URL: str = (
    "https://dos.fl.gov/media/709958/01_2024-gen-aggregateresults-overunderreport_redacted.xlsx"
)
FL_DAILY_VBM_EV_INDEX_URL: str = (
    "https://countyfilesvbm-ev.floridados.gov/VoteByMailEarlyVotingReports/PublicStats"
)
FL_DAILY_VBM_VOTED_URL: str = (
    "https://electionfiles.floridados.gov/countyballotreportfiles/Stats_50901_VbmVoted.txt"
)
FL_DAILY_VBM_PROVIDED_URL: str = (
    "https://electionfiles.floridados.gov/countyballotreportfiles/Stats_50901_VbmProvided.txt"
)
FL_PRECINCT_2024G_ZIP_URL: str = "https://dos.fl.gov/media/708761/2024-gen-outputofficial1.zip"
FL_PRECINCT_2026P_ZIP_URL: str = "https://dos.fl.gov/media/711474/2026-pri-outputofficial.zip"

FL_BOOKCLOSING_PARQUET: str = "fl_bookclosing_race_party.parquet"
FL_OVER_UNDER_PARQUET: str = "fl_over_undervote_residual.parquet"
FL_DAILY_VBM_EV_PARQUET: str = "fl_daily_vbm_ev.parquet"

# Authoritative Census 2022 5-digit FIPS for all 67 Florida counties (12001..12133).
FL_COUNTY_NAME_TO_FIPS: dict[str, str] = {
    "ALACHUA": "12001",
    "BAKER": "12003",
    "BAY": "12005",
    "BRADFORD": "12007",
    "BREVARD": "12009",
    "BROWARD": "12011",
    "CALHOUN": "12013",
    "CHARLOTTE": "12015",
    "CITRUS": "12017",
    "CLAY": "12019",
    "COLLIER": "12021",
    "COLUMBIA": "12023",
    "DESOTO": "12027",
    "DIXIE": "12029",
    "DUVAL": "12031",
    "ESCAMBIA": "12033",
    "FLAGLER": "12035",
    "FRANKLIN": "12037",
    "GADSDEN": "12039",
    "GILCHRIST": "12041",
    "GLADES": "12043",
    "GULF": "12045",
    "HAMILTON": "12047",
    "HARDEE": "12049",
    "HENDRY": "12051",
    "HERNANDO": "12053",
    "HIGHLANDS": "12055",
    "HILLSBOROUGH": "12057",
    "HOLMES": "12059",
    "INDIAN RIVER": "12061",
    "JACKSON": "12063",
    "JEFFERSON": "12065",
    "LAFAYETTE": "12067",
    "LAKE": "12069",
    "LEE": "12071",
    "LEON": "12073",
    "LEVY": "12075",
    "LIBERTY": "12077",
    "MADISON": "12079",
    "MANATEE": "12081",
    "MARION": "12083",
    "MARTIN": "12085",
    "MIAMI DADE": "12086",
    "MONROE": "12087",
    "NASSAU": "12089",
    "OKALOOSA": "12091",
    "OKEECHOBEE": "12093",
    "ORANGE": "12095",
    "OSCEOLA": "12097",
    "PALM BEACH": "12099",
    "PASCO": "12101",
    "PINELLAS": "12103",
    "POLK": "12105",
    "PUTNAM": "12107",
    "ST JOHNS": "12109",
    "ST LUCIE": "12111",
    "SANTA ROSA": "12113",
    "SARASOTA": "12115",
    "SEMINOLE": "12117",
    "SUMTER": "12119",
    "SUWANNEE": "12121",
    "TAYLOR": "12123",
    "UNION": "12125",
    "VOLUSIA": "12127",
    "WAKULLA": "12129",
    "WALTON": "12131",
    "WASHINGTON": "12133",
}

FL_COUNTY_CODE_TO_FIPS: dict[str, str] = {
    "ALA": "12001",
    "BAK": "12003",
    "BAY": "12005",
    "BRA": "12007",
    "BRE": "12009",
    "BRO": "12011",
    "CAL": "12013",
    "CHA": "12015",
    "CIT": "12017",
    "CLA": "12019",
    "CLL": "12021",
    "CLM": "12023",
    "DES": "12027",
    "DIX": "12029",
    "DUV": "12031",
    "ESC": "12033",
    "FLA": "12035",
    "FRA": "12037",
    "GAD": "12039",
    "GIL": "12041",
    "GLA": "12043",
    "GUL": "12045",
    "HAM": "12047",
    "HAR": "12049",
    "HEN": "12051",
    "HER": "12053",
    "HIG": "12055",
    "HIL": "12057",
    "HOL": "12059",
    "IND": "12061",
    "JAC": "12063",
    "JEF": "12065",
    "LAF": "12067",
    "LAK": "12069",
    "LEE": "12071",
    "LEO": "12073",
    "LEV": "12075",
    "LIB": "12077",
    "MAD": "12079",
    "MAN": "12081",
    "MRN": "12083",
    "MRT": "12085",
    "DAD": "12086",
    "MON": "12087",
    "NAS": "12089",
    "OKA": "12091",
    "OKE": "12093",
    "ORA": "12095",
    "OSC": "12097",
    "PAL": "12099",
    "PAS": "12101",
    "PIN": "12103",
    "POL": "12105",
    "PUT": "12107",
    "STJ": "12109",
    "STL": "12111",
    "SAN": "12113",
    "SAR": "12115",
    "SEM": "12117",
    "SUM": "12119",
    "SUW": "12121",
    "TAY": "12123",
    "UNI": "12125",
    "VOL": "12127",
    "WAK": "12129",
    "WAL": "12131",
    "WAS": "12133",
}

_FL_COUNTY_ALIASES: dict[str, str] = {
    "DADE": "12086",
    "MIAMIDADE": "12086",
    "DE SOTO": "12027",
    "SAINT JOHNS": "12109",
    "STJOHN": "12109",
    "SAINT LUCIE": "12111",
    "STLUCIE": "12111",
    "SANTAROSA": "12113",
}

_FL_SUMMARY_TOKENS: frozenset[str] = frozenset(
    {
        "TOTAL",
        "TOTALS",
        "STATE TOTAL",
        "STATE TOTALS",
        "STATEWIDE",
        "STATEWIDE TOTAL",
        "GRAND TOTAL",
        "FLORIDA",
        "ALL COUNTIES",
        "COUNTY",
        "COUNTYNAME",
    }
)

_GEO_REL = (
    RelationshipSpec(
        from_columns=("county_fips_2022",),
        to_dataset="dim_county_2022",
        to_columns=("county_fips_2022",),
        relationship_type="foreignKey",
        cardinality="many_to_one",
        description="Bitemporal county bridge to EAVS jurisdictions (67 Florida counties).",
    ),
)

FL_BOOKCLOSING_RACE_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("election_label", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("race_group", pa.string()),
        ("party_group", pa.string()),
        ("registered_voters", pa.int64()),
        ("source_file", pa.string()),
    ]
)

FL_OVER_UNDERVOTE_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("election_type", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("contest_name", pa.string()),
        ("votes_cast", pa.int64()),
        ("overvotes", pa.int64()),
        ("undervotes", pa.int64()),
        ("overvotes_redacted", pa.bool_()),
        ("undervotes_redacted", pa.bool_()),
        ("total_ballots", pa.int64()),
        ("residual_votes", pa.int64()),
        ("residual_vote_rate", pa.float64()),
        ("source_file", pa.string()),
    ]
)

FL_DAILY_VBM_EV_SCHEMA: pa.Schema = pa.schema(
    [
        ("election_number", pa.string()),
        ("election_date", pa.string()),
        ("Year", pa.int64()),
        ("election_name", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("stat_type", pa.string()),
        ("total_rep", pa.int64()),
        ("total_dem", pa.int64()),
        ("total_oth", pa.int64()),
        ("total_npa", pa.int64()),
        ("grand_total", pa.int64()),
        ("compile_date", pa.string()),
        ("source_file", pa.string()),
    ]
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "fl_bookclosing_race_party": build_state_admin_spec(
        dataset_id="state_admin_fl_bookclosing_race_party",
        table_name="fl_bookclosing_race_party",
        tier=CONNECTOR_TIER,
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "election_label", "county_fips_2022", "race_group", "party_group"),
        relationships=_GEO_REL,
        caveats=(
            "FL bookclosing workbooks contain 7 banner/blank rows before headers, right-padded "
            "county names, and a Total footer row that is dropped to avoid 2x double-counting.",
        ),
        description=(
            "Florida Division of Elections book-closing voter registration by county, "
            "self-reported race/ethnicity, and party affiliation (67 counties)."
        ),
    ),
    "fl_over_undervote_residual": build_state_admin_spec(
        dataset_id="state_admin_fl_over_undervote_residual",
        table_name="fl_over_undervote_residual",
        tier=CONNECTOR_TIER,
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "election_type", "county_fips_2022", "contest_name"),
        relationships=_GEO_REL,
        concept_tags={"residual_vote_rate": "residual-vote-rate"},
        caveats=(
            "Small-cell overvote/undervote counts are redacted ('*', '<5', ' NA ') in FL DOS "
            "publications and flagged via overvotes_redacted / undervotes_redacted.",
        ),
        description=(
            "Florida Division of Elections county x contest overvote, undervote, and residual "
            "vote rates from the redacted aggregate results report."
        ),
    ),
    "fl_daily_vbm_ev": build_state_admin_spec(
        dataset_id="state_admin_fl_daily_vbm_ev",
        table_name="fl_daily_vbm_ev",
        tier=CONNECTOR_TIER,
        entity_grain=ENTITY_GRAIN,
        primary_key=("election_number", "county_fips_2022", "stat_type", "compile_date"),
        relationships=_GEO_REL,
        caveats=(
            "Statewide summary rows ('State Totals') are excluded before storage to prevent 2x "
            "double-counting across the 67 counties.",
        ),
        description=(
            "Florida Division of Elections daily public Vote-by-Mail and Early Voting county "
            "aggregate statistics by party."
        ),
    ),
}


@dataclass(frozen=True)
class FlRaceBuildResult:
    """Outputs and diagnostics from :func:`run_race_fl`."""

    paths: CompanionPaths
    bookclosing_parquet: Path | None
    bookclosing_receipt: Path | None
    over_under_parquet: Path | None
    over_under_receipt: Path | None
    daily_vbm_parquet: Path | None
    daily_vbm_receipt: Path | None
    bookclosing_row_count: int
    over_under_row_count: int
    daily_vbm_row_count: int


def _cell_text(val: object) -> str:
    if val is None or pd.isna(val):
        return ""
    return re.sub(r"\s+", " ", str(val)).strip()


def resolve_fl_county_fips(
    raw_name: str | None,
    *,
    extra_lookup: Mapping[tuple[str, str], str] | None = None,
) -> tuple[str | None, str]:
    """Resolve a Florida county name or 3-letter code to 5-digit FIPS ``12001..12133``."""
    cleaned = _cell_text(raw_name)
    if not cleaned:
        return None, ""
    up = cleaned.upper()
    if up in FL_COUNTY_CODE_TO_FIPS:
        fips = FL_COUNTY_CODE_TO_FIPS[up]
        canon = next(k for k, v in FL_COUNTY_NAME_TO_FIPS.items() if v == fips)
        return fips, canon
    norm = normalize_county_name(cleaned, state_abbr="FL")
    if not norm or norm in _FL_SUMMARY_TOKENS:
        return None, norm
    if norm in FL_COUNTY_NAME_TO_FIPS:
        return FL_COUNTY_NAME_TO_FIPS[norm], norm
    if norm in _FL_COUNTY_ALIASES:
        fips = _FL_COUNTY_ALIASES[norm]
        canon = next(k for k, v in FL_COUNTY_NAME_TO_FIPS.items() if v == fips)
        return fips, canon
    compact = norm.replace(" ", "")
    for key, fips in FL_COUNTY_NAME_TO_FIPS.items():
        if key.replace(" ", "") == compact:
            return fips, key
    if extra_lookup and ("FL", norm) in extra_lookup:
        return extra_lookup[("FL", norm)], norm
    return None, norm


def normalize_fl_race(label: str | None) -> str:
    """Normalize Florida book-closing self-reported race/ethnicity categories."""
    text = re.sub(r"[^A-Z0-9]+", " ", _cell_text(label).upper()).strip()
    if not text:
        return "unknown"
    if "AMERICAN INDIAN" in text or "ALASKAN" in text or "NATIVE" in text or "AIAN" in text:
        return "aian"
    if "ASIAN" in text or "PACIFIC" in text or text == "API":
        return "api"
    if "BLACK" in text or "AFRICAN" in text:
        return "black"
    # The header "White, Not Hispanic" is about white voters.
    if "HISP" in re.sub(r"\b(NOT|NON) HISP", "", text):
        return "hispanic"
    if "WHITE" in text:
        return "white"
    if "MULTI" in text or "TWO" in text:
        return "multiracial"
    if "OTHER" in text:
        return "other"
    if "UNKNOWN" in text or "UNDESIG" in text or "NOT GIVEN" in text:
        return "unknown"
    if "TOTAL" in text or text == "ALL":
        return "all"
    return text.lower().replace(" ", "_")


def normalize_fl_party(label: str | None) -> str:
    """Normalize Florida party labels (``rep``, ``dem``, ``other``, ``npa``)."""
    text = re.sub(r"[^A-Z0-9]+", " ", _cell_text(label).upper()).strip()
    if not text:
        return "other"
    if text in {"REP", "R", "REPUBLICAN", "REPUBLICAN PARTY", "REPUBLICAN PARTY OF FLORIDA"}:
        return "rep"
    if text in {"DEM", "D", "DEMOCRAT", "DEMOCRATIC", "FLORIDA DEMOCRATIC PARTY"}:
        return "dem"
    if "NO PARTY" in text or text in {"NPA", "UNA", "NONE", "NONPARTISAN"}:
        return "npa"
    if "OTHER" in text or "MINOR" in text or text == "OTH":
        return "other"
    if "TOTAL" in text or text == "ALL":
        return "all"
    return "other"


def _parse_int_clean(val: object) -> int | None:
    txt = _cell_text(val)
    if not txt or txt.upper() in {"NA", "N/A", "-"}:
        return None
    vals, _ = parse_int_or_redacted(pd.Series([txt]))
    return None if pd.isna(vals.iloc[0]) else int(vals.iloc[0])


def parse_fl_bookclosing_race_xlsx(
    path: Path,
    *,
    year: int = 2026,
    election_label: str = "2026G_bookclosing",
    extra_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Parse FL ``/bookclosing/`` party-by-county-by-race XLSX (calamine-only).

    Skips the 7-row banner (``r0..r6``) dynamically by locating the header row, strips right-space
    padded county/party strings, drops ``Total`` footer rows, and emits tidy county x race x party.
    """
    src = Path(path)
    sheets = list_excel_sheets_calamine(src)
    records: list[dict[str, Any]] = []

    for sheet in sheets:
        grid = read_excel_calamine(src, sheet_name=sheet, header=None, dtype=object)
        if grid.empty:
            continue

        # Dynamically find header row containing 'County' (typically r7 after r0..r6 banner)
        header_row_idx: int | None = None
        for r_idx in range(min(len(grid), 20)):
            cells_low = [_cell_text(v).lower() for v in grid.iloc[r_idx].tolist()]
            if any(c == "county" or c.startswith("county") for c in cells_low):
                header_row_idx = r_idx
                break
        if header_row_idx is None:
            continue

        headers = [_cell_text(v) for v in grid.iloc[header_row_idx].tolist()]
        low_headers = [h.lower() for h in headers]
        county_idx = next(i for i, h in enumerate(low_headers) if "county" in h)
        party_idx = next((i for i, h in enumerate(low_headers) if "party" in h), None)
        race_idx = next((i for i, h in enumerate(low_headers) if "race" in h), None)

        # Infer party from sheet name when workbook splits parties across sheets
        sheet_party = normalize_fl_party(sheet) if party_idx is None else "all"
        if sheet_party not in {"rep", "dem", "other", "npa"} and party_idx is None:
            sheet_party = "all"

        data_df = grid.iloc[header_row_idx + 1 :].reset_index(drop=True)
        # Forward-fill county when grouped multi-row (e.g., County on first party row only)
        last_county_fips: str | None = None
        last_county_name: str = ""

        for r_idx in range(len(data_df)):
            row_vals = data_df.iloc[r_idx].tolist()
            raw_county = _cell_text(row_vals[county_idx])
            if raw_county:
                up_c = raw_county.upper()
                if up_c in _FL_SUMMARY_TOKENS or up_c.startswith("TOTAL"):
                    last_county_fips = None
                    last_county_name = ""
                    continue
                fips, cname = resolve_fl_county_fips(raw_county, extra_lookup=extra_lookup)
                last_county_fips, last_county_name = fips, cname
            if last_county_fips is None:
                continue

            if party_idx is not None and race_idx is None:
                # Layout A: County | Party | Race_1 | Race_2 | ... | Total
                party_raw = _cell_text(row_vals[party_idx])
                if not party_raw or party_raw.upper().startswith("TOTAL"):
                    continue
                party = normalize_fl_party(party_raw)
                for c_idx, h in enumerate(headers):
                    if c_idx in {county_idx, party_idx} or not h:
                        continue
                    if h.lower().startswith("total") or "grand" in h.lower():
                        continue
                    ival = _parse_int_clean(row_vals[c_idx])
                    if ival is None:
                        continue
                    records.append(
                        {
                            "Year": int(year),
                            "election_label": election_label,
                            "State_Abbr": "FL",
                            "county_fips_2022": last_county_fips,
                            "county_name": last_county_name,
                            "race_group": normalize_fl_race(h),
                            "party_group": party,
                            "registered_voters": ival,
                            "source_file": src.name,
                        }
                    )
            elif race_idx is not None and party_idx is None:
                # Layout B: County | Race | Republican | Democrat | Other | NPA | Total
                race_raw = _cell_text(row_vals[race_idx])
                if not race_raw or race_raw.upper().startswith("TOTAL"):
                    continue
                race = normalize_fl_race(race_raw)
                for c_idx, h in enumerate(headers):
                    if c_idx in {county_idx, race_idx} or not h:
                        continue
                    if h.lower().startswith("total") or "grand" in h.lower():
                        continue
                    ival = _parse_int_clean(row_vals[c_idx])
                    if ival is None:
                        continue
                    records.append(
                        {
                            "Year": int(year),
                            "election_label": election_label,
                            "State_Abbr": "FL",
                            "county_fips_2022": last_county_fips,
                            "county_name": last_county_name,
                            "race_group": race,
                            "party_group": normalize_fl_party(h),
                            "registered_voters": ival,
                            "source_file": src.name,
                        }
                    )
            else:
                # Layout C: One sheet per party (or combined), columns are races
                for c_idx, h in enumerate(headers):
                    if c_idx == county_idx or not h or h.lower().startswith("total"):
                        continue
                    ival = _parse_int_clean(row_vals[c_idx])
                    if ival is None:
                        continue
                    records.append(
                        {
                            "Year": int(year),
                            "election_label": election_label,
                            "State_Abbr": "FL",
                            "county_fips_2022": last_county_fips,
                            "county_name": last_county_name,
                            "race_group": normalize_fl_race(h),
                            "party_group": sheet_party,
                            "registered_voters": ival,
                            "source_file": src.name,
                        }
                    )

    if not records:
        return apply_arrow_schema(pd.DataFrame(), FL_BOOKCLOSING_RACE_SCHEMA)
    df = pd.DataFrame(records)
    df = (
        df.groupby(
            [
                "Year",
                "election_label",
                "State_Abbr",
                "county_fips_2022",
                "county_name",
                "race_group",
                "party_group",
                "source_file",
            ],
            as_index=False,
        )["registered_voters"]
        .sum()
        .sort_values(["Year", "county_fips_2022", "race_group", "party_group"], kind="mergesort")
        .reset_index(drop=True)
    )
    return apply_arrow_schema(df, FL_BOOKCLOSING_RACE_SCHEMA)


def parse_fl_over_undervote_xlsx(
    path: Path,
    *,
    year: int = 2024,
    election_type: str = "general",
    extra_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Parse FL 2024G redacted Overvote/Undervote multi-block Summary XLSX via calamine."""
    src = Path(path)
    sheets = list_excel_sheets_calamine(src)
    records: list[dict[str, Any]] = []

    for sheet in sheets:
        grid = read_excel_calamine(src, sheet_name=sheet, header=None, dtype=object)
        if grid.empty:
            continue
        current_contest = sheet.strip()
        col_map: dict[str, int] | None = None

        for r_idx in range(len(grid)):
            cells = [_cell_text(v) for v in grid.iloc[r_idx].tolist()]
            non_empty = [c for c in cells if c]
            if not non_empty:
                continue
            low_cells = [c.lower() for c in cells]

            # Detect block header row containing County (either single-row or multi-row R6..R9)
            if any(c == "county" or c.startswith("county ") for c in low_cells):
                stacked: list[str] = []
                # Combine up to 3 rows above the County row for FL multi-row Summary blocks
                start_h = max(0, r_idx - 3)
                block_rows = [
                    [_cell_text(v) for v in grid.iloc[hr].tolist()]
                    for hr in range(start_h, r_idx + 1)
                ]
                # Check contest title in County col above header (e.g. R6='President')
                county_pos = next(
                    i for i, c in enumerate(low_cells) if c == "county" or c.startswith("county ")
                )
                for hr_vals in block_rows[:-1]:
                    cand_title = hr_vals[county_pos] if county_pos < len(hr_vals) else ""
                    if (
                        cand_title
                        and cand_title.upper() not in _FL_SUMMARY_TOKENS
                        and not cand_title.upper().startswith(("20", "GENERAL ELECTION", "COUNTY"))
                    ):
                        current_contest = cand_title
                for c_i in range(len(cells)):
                    parts = [row[c_i] for row in block_rows if c_i < len(row) and row[c_i]]
                    stacked.append(" ".join(parts).strip().lower())

                has_ou_signal = any(
                    "over" in s or "under" in s or "ov" in s.split() or "uv" in s.split()
                    for s in stacked
                )
                if has_ou_signal:
                    col_map = {"county": county_pos}
                    for i, sc in enumerate(stacked):
                        if i == county_pos or not sc:
                            continue
                        is_pct = "%" in sc or "pct" in sc
                        if ("contest" in sc or "office" in sc) and "contest" not in col_map:
                            col_map["contest"] = i
                        elif not is_pct and (
                            ("ov" in sc.split() and "total" in sc and "uv" not in sc.split())
                            or ("overvote" in sc and "under" not in sc)
                        ):
                            col_map["over"] = i
                        elif not is_pct and (
                            ("uv" in sc.split() and "total" in sc and "ov" not in sc.split())
                            or ("undervote" in sc and "over" not in sc)
                        ):
                            col_map["under"] = i
                        elif (
                            not is_pct
                            and ("total ballots cast" in sc or ("total" in sc and "ballot" in sc))
                            and "total" not in col_map
                        ):
                            col_map["total"] = i
                        elif not is_pct and "votes cast" in sc and "votes" not in col_map:
                            col_map["votes"] = i
                    # Fallback for simple single-row headers ('Overvotes', 'Undervotes', 'Total')
                    if "over" not in col_map:
                        for i, lc in enumerate(low_cells):
                            if "over" in lc and "%" not in lc and "pct" not in lc:
                                col_map["over"] = i
                                break
                    if "under" not in col_map:
                        for i, lc in enumerate(low_cells):
                            if "under" in lc and "%" not in lc and "pct" not in lc:
                                col_map["under"] = i
                                break
                    if "total" not in col_map:
                        for i, lc in enumerate(low_cells):
                            if "total" in lc and "%" not in lc and "pct" not in lc:
                                col_map["total"] = i
                                break
                    continue

            # Detect multi-block contest title banner (1-2 non-empty cells before a table block)
            if len(non_empty) == 1 and non_empty[0].upper() not in _FL_SUMMARY_TOKENS:
                maybe_fips, _ = resolve_fl_county_fips(non_empty[0], extra_lookup=extra_lookup)
                if maybe_fips is None and not non_empty[0].upper().startswith(
                    ("STATE", "TOTAL", "PAGE", "NOTE")
                ):
                    current_contest = non_empty[0]
                    continue

            if col_map is None or "county" not in col_map:
                continue
            raw_county = cells[col_map["county"]]
            fips, cname = resolve_fl_county_fips(raw_county, extra_lookup=extra_lookup)
            if fips is None:
                continue

            contest = (
                cells[col_map["contest"]]
                if "contest" in col_map and cells[col_map["contest"]]
                else current_contest
            )
            votes_val = _parse_int_clean(cells[col_map["votes"]]) if "votes" in col_map else None
            total_val = _parse_int_clean(cells[col_map["total"]]) if "total" in col_map else None

            over_val, over_red = (None, False)
            if "over" in col_map and cells[col_map["over"]]:
                ov, ored = parse_int_or_redacted(pd.Series([cells[col_map["over"]]]))
                over_val = None if pd.isna(ov.iloc[0]) else int(ov.iloc[0])
                over_red = bool(ored.iloc[0])

            under_val, under_red = (None, False)
            if "under" in col_map and cells[col_map["under"]]:
                uv, ured = parse_int_or_redacted(pd.Series([cells[col_map["under"]]]))
                under_val = None if pd.isna(uv.iloc[0]) else int(uv.iloc[0])
                under_red = bool(ured.iloc[0])

            residual_val: int | None = None
            if over_val is not None and under_val is not None:
                residual_val = over_val + under_val
            elif over_val is not None and not under_red and under_val is None:
                residual_val = over_val
            elif under_val is not None and not over_red and over_val is None:
                residual_val = under_val

            if total_val is None and votes_val is not None and residual_val is not None:
                total_val = votes_val + residual_val

            records.append(
                {
                    "Year": int(year),
                    "election_type": election_type,
                    "State_Abbr": "FL",
                    "county_fips_2022": fips,
                    "county_name": cname,
                    "contest_name": contest,
                    "votes_cast": votes_val,
                    "overvotes": over_val,
                    "undervotes": under_val,
                    "overvotes_redacted": over_red,
                    "undervotes_redacted": under_red,
                    "total_ballots": total_val,
                    "residual_votes": residual_val,
                    "source_file": src.name,
                }
            )

    if not records:
        return apply_arrow_schema(pd.DataFrame(), FL_OVER_UNDERVOTE_SCHEMA)
    df = pd.DataFrame(records)
    df["residual_vote_rate"] = safe_rate(df["residual_votes"], df["total_ballots"])
    df = (
        df.drop_duplicates(
            subset=["Year", "election_type", "county_fips_2022", "contest_name"], keep="first"
        )
        .sort_values(["Year", "contest_name", "county_fips_2022"], kind="mergesort")
        .reset_index(drop=True)
    )
    return apply_arrow_schema(df, FL_OVER_UNDERVOTE_SCHEMA)


def parse_fl_daily_vbm_ev_txt(
    path: Path,
    *,
    extra_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Parse FL daily public VBM/EV aggregate TSV TXT feed.

    Strips commas from integer columns, trims trailing whitespace from ``ElectionName``, and
    excludes ``CountyName == 'State Totals'`` so county sums never double-count 2x.
    """
    src = Path(path)
    enc = detect_text_encoding(src)
    raw = pd.read_csv(
        src,
        sep="\t",
        dtype=str,
        encoding=enc,
        keep_default_na=False,
    )
    raw.columns = [str(c).strip() for c in raw.columns]
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), FL_DAILY_VBM_EV_SCHEMA)

    col_by_low = {c.lower(): c for c in raw.columns}
    required = {"countyname", "grandtotal"}
    missing = sorted(required - set(col_by_low))
    if missing:
        raise ValueError(f"FL daily VBM/EV TXT {src} missing required column(s): {missing}")

    def _get(row_dict: dict[str, Any], key: str) -> str:
        col = col_by_low.get(key)
        return _cell_text(row_dict.get(col)) if col else ""

    records: list[dict[str, Any]] = []
    for row_dict in raw.to_dict(orient="records"):
        raw_county = _get(row_dict, "countyname")
        if not raw_county or raw_county.upper() in _FL_SUMMARY_TOKENS:
            continue
        fips, cname = resolve_fl_county_fips(raw_county, extra_lookup=extra_lookup)
        if fips is None:
            continue
        elec_date = _get(row_dict, "electiondate")
        year_match = re.search(r"(20\d{2})", elec_date) or re.search(
            r"(20\d{2})", _get(row_dict, "electionname")
        )
        year_val = int(year_match.group(1)) if year_match else None
        records.append(
            {
                "election_number": _get(row_dict, "electionnumber"),
                "election_date": elec_date,
                "Year": year_val,
                "election_name": _get(row_dict, "electionname"),
                "State_Abbr": "FL",
                "county_fips_2022": fips,
                "county_name": cname,
                "stat_type": _get(row_dict, "stattype"),
                "total_rep": _parse_int_clean(_get(row_dict, "totalrep")),
                "total_dem": _parse_int_clean(_get(row_dict, "totaldem")),
                "total_oth": _parse_int_clean(_get(row_dict, "totaloth")),
                "total_npa": _parse_int_clean(_get(row_dict, "totalnpa")),
                "grand_total": _parse_int_clean(_get(row_dict, "grandtotal")),
                "compile_date": _get(row_dict, "compiledate"),
                "source_file": src.name,
            }
        )

    if not records:
        return apply_arrow_schema(pd.DataFrame(), FL_DAILY_VBM_EV_SCHEMA)
    df = pd.DataFrame(records)
    df = (
        df.drop_duplicates(
            subset=["election_number", "county_fips_2022", "stat_type", "compile_date"],
            keep="last",
        )
        .sort_values(
            ["election_number", "stat_type", "county_fips_2022", "compile_date"], kind="mergesort"
        )
        .reset_index(drop=True)
    )
    return apply_arrow_schema(df, FL_DAILY_VBM_EV_SCHEMA)


def deduplicate_fl_precinct_zip_members(
    member_names: Sequence[str],
    *,
    prefer_recount: bool = False,
) -> list[str]:
    """Deduplicate per-county FL precinct TXT members when ``*_Recount.txt`` duplicates exist."""
    by_code: dict[str, list[str]] = {}
    for name in sorted(member_names):
        if name.endswith("/") or "__MACOSX" in name or not name.lower().endswith(".txt"):
            continue
        base = Path(name).name
        prefix = base[:3].upper()
        by_code.setdefault(prefix, []).append(name)

    selected: list[str] = []
    for code in sorted(by_code):
        cands = by_code[code]
        if len(cands) == 1:
            selected.append(cands[0])
            continue
        recounts = [m for m in cands if "recount" in Path(m).name.lower()]
        bases = [m for m in cands if "recount" not in Path(m).name.lower()]
        if prefer_recount and recounts:
            selected.append(recounts[-1])
        elif bases:
            selected.append(bases[0])
        else:
            selected.append(cands[0])
    return selected


def parse_fl_precinct_results_zip(
    zip_path: Path,
    *,
    prefer_recount: bool = False,
) -> pd.DataFrame:
    """Parse headerless 19-column FL precinct-level TSV ZIP with recount deduplication."""
    src = Path(zip_path)
    frames: list[pd.DataFrame] = []
    with zipfile.ZipFile(src) as zf:
        members = deduplicate_fl_precinct_zip_members(zf.namelist(), prefer_recount=prefer_recount)
        for member in members:
            raw_bytes = zf.read(member)
            if not raw_bytes.strip():
                continue
            df_m = pd.read_csv(
                io.BytesIO(raw_bytes),
                sep="\t",
                header=None,
                dtype=str,
                encoding="latin-1",
                keep_default_na=False,
            )
            if df_m.shape[1] < 19:
                continue
            county_code = df_m.iloc[:, 0].str.strip().str.upper()
            df_out = pd.DataFrame(
                {
                    "county_code": county_code,
                    "county_fips_2022": county_code.map(FL_COUNTY_CODE_TO_FIPS),
                    "county_name": df_m.iloc[:, 1].str.strip(),
                    "election_number": df_m.iloc[:, 2].str.strip(),
                    "election_date": df_m.iloc[:, 3].str.strip(),
                    "election_name": df_m.iloc[:, 4].str.strip(),
                    "precinct_id": df_m.iloc[:, 5].str.strip(),
                    "contest_name": df_m.iloc[:, 11].str.strip(),
                    "contest_code": df_m.iloc[:, 12].str.strip(),
                    "choice_label": df_m.iloc[:, 14].str.strip(),
                    "party_code": df_m.iloc[:, 15].str.strip(),
                    "votes": pd.to_numeric(df_m.iloc[:, 18].str.replace(",", ""), errors="coerce")
                    .fillna(0)
                    .astype("int64"),
                }
            )
            frames.append(df_out)
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def _emit_table_with_odcs(
    df: pd.DataFrame,
    out_pq: Path,
    spec_key: str,
    *,
    source_urls: Sequence[str],
    raw_sha256: Mapping[str, str],
    extra_meta: Mapping[str, Any] | None = None,
) -> tuple[Path, Path]:
    pq_path, rec_path = write_parquet_with_receipt(
        df,
        out_pq,
        source_urls=source_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_sha256,
        extra_meta={"connector": CONNECTOR_NAME, **dict(extra_meta or {})},
    )
    verify_parquet_receipt(pq_path)
    contract = build_odcs_contract_from_parquet(pq_path, DATASET_SPECS[spec_key])
    assert_odcs_arrow_parity(pq_path, contract)
    write_odcs_contract(contract, pq_path.with_suffix(".odcs.json"))
    return pq_path, rec_path


def run_race_fl(
    *,
    data_dir: Path | None = None,
    bookclosing_url: str | None = FL_BOOKCLOSING_RACE_URL,
    raw_bookclosing_path: Path | None = None,
    over_under_url: str | None = FL_OVER_UNDER_2024G_URL,
    raw_over_under_path: Path | None = None,
    daily_vbm_urls: Sequence[str] | None = None,
    raw_daily_vbm_paths: Sequence[Path] | None = None,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
    timeout: float = 60.0,
) -> FlRaceBuildResult:
    """Download/parse FL bookclosing race XLSX, 2024G Over/Undervote XLSX, and daily VBM/EV TXT."""
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    extra_lookup = load_eavs_county_lookup(paths.data_dir)

    # 1. Bookclosing race-by-party XLSX
    bc_out = paths.external_dir / FL_BOOKCLOSING_PARQUET
    bc_pq: Path | None = None
    bc_rec: Path | None = None
    bc_rows = 0
    if raw_bookclosing_path is not None:
        p = Path(raw_bookclosing_path)
        sha = file_sha256(p)
        bc_df = parse_fl_bookclosing_race_xlsx(p, extra_lookup=extra_lookup)
        bc_pq, bc_rec = _emit_table_with_odcs(
            bc_df,
            bc_out,
            "fl_bookclosing_race_party",
            source_urls=[bookclosing_url or str(p)],
            raw_sha256={p.name: sha},
        )
        bc_rows = len(bc_df)
    elif bookclosing_url:
        fname = Path(parse.urlparse(bookclosing_url).path).name or "3-party-by-county-by-race.xlsx"
        dest = paths.raw_dir / fname
        if offline and not dest.is_file() and bc_out.is_file():
            rec = verify_parquet_receipt(bc_out)
            bc_pq, bc_rec, bc_rows = bc_out, receipt_path_for(bc_out), int(rec["row_count"])
        else:
            p, sha = fetch_with_content_guard(
                bookclosing_url,
                dest,
                tier=CONNECTOR_TIER,
                expected_kind="xlsx",
                transport=transport,
                timeout=timeout,
                offline=offline,
                label="FL Bookclosing Race x Party",
            )
            bc_df = parse_fl_bookclosing_race_xlsx(p, extra_lookup=extra_lookup)
            bc_pq, bc_rec = _emit_table_with_odcs(
                bc_df,
                bc_out,
                "fl_bookclosing_race_party",
                source_urls=[bookclosing_url],
                raw_sha256={p.name: sha},
            )
            bc_rows = len(bc_df)

    # 2. Overvote / Undervote XLSX
    ou_out = paths.external_dir / FL_OVER_UNDER_PARQUET
    ou_pq: Path | None = None
    ou_rec: Path | None = None
    ou_rows = 0
    if raw_over_under_path is not None:
        p = Path(raw_over_under_path)
        sha = file_sha256(p)
        ou_df = parse_fl_over_undervote_xlsx(p, extra_lookup=extra_lookup)
        ou_pq, ou_rec = _emit_table_with_odcs(
            ou_df,
            ou_out,
            "fl_over_undervote_residual",
            source_urls=[over_under_url or str(p)],
            raw_sha256={p.name: sha},
        )
        ou_rows = len(ou_df)
    elif over_under_url:
        fname = Path(parse.urlparse(over_under_url).path).name or "overunderreport.xlsx"
        dest = paths.raw_dir / fname
        if offline and not dest.is_file() and ou_out.is_file():
            rec = verify_parquet_receipt(ou_out)
            ou_pq, ou_rec, ou_rows = ou_out, receipt_path_for(ou_out), int(rec["row_count"])
        else:
            p, sha = fetch_with_content_guard(
                over_under_url,
                dest,
                tier=CONNECTOR_TIER,
                expected_kind="xlsx",
                transport=transport,
                timeout=timeout,
                offline=offline,
                label="FL 2024G Over/Undervote Report",
            )
            ou_df = parse_fl_over_undervote_xlsx(p, extra_lookup=extra_lookup)
            ou_pq, ou_rec = _emit_table_with_odcs(
                ou_df,
                ou_out,
                "fl_over_undervote_residual",
                source_urls=[over_under_url],
                raw_sha256={p.name: sha},
            )
            ou_rows = len(ou_df)

    # 3. Daily VBM/EV TXT feeds
    vbm_out = paths.external_dir / FL_DAILY_VBM_EV_PARQUET
    vbm_pq: Path | None = None
    vbm_rec: Path | None = None
    vbm_rows = 0
    eff_vbm_urls = (
        list(daily_vbm_urls)
        if daily_vbm_urls is not None
        else (
            [FL_DAILY_VBM_VOTED_URL, FL_DAILY_VBM_PROVIDED_URL]
            if raw_daily_vbm_paths is None
            else []
        )
    )
    vbm_files: list[tuple[Path, str, str]] = []
    vbm_src_urls: list[str] = []
    if raw_daily_vbm_paths is not None:
        vbm_files = [(Path(p), file_sha256(Path(p)), Path(p).name) for p in raw_daily_vbm_paths]
        vbm_src_urls = [str(p) for p in raw_daily_vbm_paths]
    elif eff_vbm_urls:
        vbm_src_urls = eff_vbm_urls
        if (
            offline
            and not any(
                (paths.raw_dir / Path(parse.urlparse(u).path).name).is_file() for u in eff_vbm_urls
            )
            and vbm_out.is_file()
        ):
            rec = verify_parquet_receipt(vbm_out)
            vbm_pq, vbm_rec, vbm_rows = vbm_out, receipt_path_for(vbm_out), int(rec["row_count"])
        else:
            for u in eff_vbm_urls:
                fname = Path(parse.urlparse(u).path).name or "Stats_Vbm.txt"
                p, sha = fetch_with_content_guard(
                    u,
                    paths.raw_dir / fname,
                    tier=CONNECTOR_TIER,
                    expected_kind="text",
                    transport=transport,
                    timeout=timeout,
                    offline=offline,
                    label=f"FL Daily VBM/EV {fname}",
                )
                vbm_files.append((p, sha, fname))

    if vbm_files:
        frames = [parse_fl_daily_vbm_ev_txt(p, extra_lookup=extra_lookup) for p, _, _ in vbm_files]
        vbm_df = (
            pd.concat(frames, ignore_index=True)
            if frames
            else apply_arrow_schema(pd.DataFrame(), FL_DAILY_VBM_EV_SCHEMA)
        )
        vbm_df = apply_arrow_schema(vbm_df, FL_DAILY_VBM_EV_SCHEMA)
        vbm_pq, vbm_rec = _emit_table_with_odcs(
            vbm_df,
            vbm_out,
            "fl_daily_vbm_ev",
            source_urls=vbm_src_urls,
            raw_sha256={fn: sha for _, sha, fn in vbm_files},
        )
        vbm_rows = len(vbm_df)

    logger.success(
        f"FL race build complete: bookclosing={bc_rows}, over_under={ou_rows}, daily_vbm={vbm_rows}"
    )
    return FlRaceBuildResult(
        paths=paths,
        bookclosing_parquet=bc_pq,
        bookclosing_receipt=bc_rec,
        over_under_parquet=ou_pq,
        over_under_receipt=ou_rec,
        daily_vbm_parquet=vbm_pq,
        daily_vbm_receipt=vbm_rec,
        bookclosing_row_count=bc_rows,
        over_under_row_count=ou_rows,
        daily_vbm_row_count=vbm_rows,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Build Florida race-by-party VR, residual vote, and daily VBM/EV Parquets."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root data directory.")
    parser.add_argument("--skip-downloads", action="store_true", help="Offline mode.")
    args = parser.parse_args(argv)
    run_race_fl(data_dir=args.data_dir, offline=args.skip_downloads)


__all__ = [
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "FL_BOOKCLOSING_INDEX_URL",
    "FL_BOOKCLOSING_RACE_SCHEMA",
    "FL_BOOKCLOSING_RACE_URL",
    "FL_COUNTY_CODE_TO_FIPS",
    "FL_COUNTY_NAME_TO_FIPS",
    "FL_DAILY_VBM_EV_INDEX_URL",
    "FL_DAILY_VBM_EV_SCHEMA",
    "FL_DAILY_VBM_PROVIDED_URL",
    "FL_DAILY_VBM_VOTED_URL",
    "FL_OVER_UNDERVOTE_SCHEMA",
    "FL_OVER_UNDER_2024G_URL",
    "FL_PRECINCT_2024G_ZIP_URL",
    "FL_PRECINCT_2026P_ZIP_URL",
    "FlRaceBuildResult",
    "deduplicate_fl_precinct_zip_members",
    "normalize_fl_party",
    "normalize_fl_race",
    "parse_fl_bookclosing_race_xlsx",
    "parse_fl_daily_vbm_ev_txt",
    "parse_fl_over_undervote_xlsx",
    "parse_fl_precinct_results_zip",
    "resolve_fl_county_fips",
    "run_race_fl",
]

if __name__ == "__main__":
    main()
