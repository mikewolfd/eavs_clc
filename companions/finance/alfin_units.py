"""Tier C connector for U.S. Census Bureau ALFIN / Census of Governments Individual Unit ZIPs.

Ingests zero-key public-use Individual Unit Finance ZIP archives from
``https://www2.census.gov/programs-surveys/gov-finances/`` spanning both quinquennial
Census of Governments years (``2012``, ``2017``, ``2022``) and annual ALFIN sample survey
years (``2013-2016``, ``2018-2021``, ``2023``).

Live-verified upstream quirks handled explicitly:
1. **Filename & directory heterogeneity:** ``2022_Individual_Unit_File.zip`` uses singular
   ``File`` while ``2023_Individual_Unit_Files.zip`` uses plural ``Files``; ``2013`` uses
   ``2013-individual-unit-file-revised.zip``; ``2016`` uses lowercase ``file``; and
   ``2022-2023`` nest text members inside a top-level folder inside the ZIP.
2. **14-char Census GID (2012-2016) vs. 12-char FIPS PID (2017+):**
   - In ``Fin_GID_2012..2016.txt`` (153-char lines), the leading two digits are alphabetical
     Census state codes (e.g., ``07`` = CT, ``09`` = DC), NOT FIPS state codes; the exact
     5-digit FIPS State+County code lives at offsets ``[113:118]`` and 5-digit FIPS place/MCD
     at ``[118:123]``.
   - In ``Fin_PID_2017+`` (146-char lines), the 12-char ID encodes FIPS state at ``[0:2]``,
     government type at ``[2:3]``, and FIPS county at ``[3:6]`` (already updated retroactively
     to 2022+ CT Planning Regions ``09110-09190``, AK Chugach ``02063``, SD Oglala Lakota
     ``46102``, and VA Bedford County ``51019``).
3. **Bitemporal geography & Connecticut Planning Regions:**
   - Pre-2017 CT municipalities/towns map via ``eavs.fips.load_ct_planning_region_map``
     (10-digit legacy COUSUB -> 2022+ Planning Region ``09110-09190``) while preserving
     ``county_fips_2020`` and an explicit ``ct_vintage_note``. Unbridgeable legacy-only CT
     rows retain ``county_fips_2020`` and leave ``county_fips_2022`` null.
4. **Code 89 COA Scope Guard:** Census Government Finance has NO standalone election function
   code; election spending is pooled inside Code ``89`` (``General Government NEC`` /
   ``Other and Unallocable``, items ``E89``/``F89``/``G89``). Every emitted row is tagged
   ``coa_scope_grade="general_admin_proxy"`` and serves strictly as a county fiscal-capacity
   denominator and calibration input, never as standalone election-only spend.
5. **Population double-counting guard:** County population takes the county government
   (``gov_type == "1"``) population when present, falling back to the sum of municipal and
   township (``gov_type in {"2", "3"}``) populations ONLY in counties without a county
   government (e.g., CT, RI, DC, VA independent cities, consolidated city-counties).
"""

from __future__ import annotations

import argparse
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
import io
from pathlib import Path
import re
from typing import Any
import zipfile

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa

from companions.common import (
    CompanionPaths,
    ConnectorTier,
    EntityGrain,
    assert_disk_headroom,
    assert_entity_grain_pii_clean,
    fetch_with_content_guard,
    paths_for,
    project_allowlist_columns,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import (
    DatasetSpec,
    RelationshipSpec,
    build_odcs_contract_from_parquet,
    write_odcs_contract,
)
from eavs.download import blocked_network_transport
from eavs.fips import (
    STATE_FIPS_TO_ABBR,
    load_ct_planning_region_map,
    load_ct_town_name_map,
)
from eavs.io import apply_arrow_schema, safe_rate

CONNECTOR_NAME: str = "finance_alfin_units"
CONNECTOR_TIER: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
SUBDIR: str = "finance/alfin"

DEFAULT_YEARS: tuple[int, ...] = (2012, 2013, 2014, 2015, 2016, 2017, 2022, 2023)
DEFAULT_TIMEOUT_SECONDS: float = 120.0
SHRED_SIZE_THRESHOLD_MB: float = 45.0

ALFIN_UNIT_URLS: dict[int, str] = {
    2012: (
        "https://www2.census.gov/programs-surveys/gov-finances/datasets/2012/"
        "public-use-datasets/2012_Individual_Unit_File.zip"
    ),
    2013: (
        "https://www2.census.gov/programs-surveys/gov-finances/datasets/2013/"
        "public-use-datasets/2013-individual-unit-file-revised.zip"
    ),
    2014: (
        "https://www2.census.gov/programs-surveys/gov-finances/datasets/2014/"
        "public-use-datasets/2014-individual-unit-file.zip"
    ),
    2015: (
        "https://www2.census.gov/programs-surveys/gov-finances/datasets/2015/"
        "public-use-datasets/2015-individual-unit-file.zip"
    ),
    2016: (
        "https://www2.census.gov/programs-surveys/gov-finances/datasets/2016/"
        "public-use-datasets/2016_Individual_Unit_file.zip"
    ),
    2017: (
        "https://www2.census.gov/programs-surveys/gov-finances/tables/2017/"
        "2017_Individual_Unit_File.zip"
    ),
    2018: (
        "https://www2.census.gov/programs-surveys/gov-finances/tables/2018/"
        "2018_Individual_Unit_File.zip"
    ),
    2019: (
        "https://www2.census.gov/programs-surveys/gov-finances/tables/2019/"
        "2019_Individual_Unit_File.zip"
    ),
    2020: (
        "https://www2.census.gov/programs-surveys/gov-finances/tables/2020/"
        "2020_Individual_Unit_File.zip"
    ),
    2021: (
        "https://www2.census.gov/programs-surveys/gov-finances/tables/2021/"
        "2021_Individual_Unit_File.zip"
    ),
    2022: (
        "https://www2.census.gov/programs-surveys/gov-finances/tables/2022/"
        "2022_Individual_Unit_File.zip"
    ),
    2023: (
        "https://www2.census.gov/programs-surveys/gov-finances/tables/2023/"
        "2023_Individual_Unit_Files.zip"
    ),
}

CT_LEGACY_COUNTY_FIPS: frozenset[str] = frozenset(
    {"09001", "09003", "09005", "09007", "09009", "09011", "09013", "09015"}
)
CT_PLANNING_REGION_FIPS: frozenset[str] = frozenset(
    {"09110", "09120", "09130", "09140", "09150", "09160", "09170", "09180", "09190"}
)
CT_PLANNING_REGION_NAMES: dict[str, str] = {
    "09110": "Capitol",
    "09120": "Greater Bridgeport",
    "09130": "Lower Connecticut River Valley",
    "09140": "Naugatuck Valley",
    "09150": "Northeastern Connecticut",
    "09160": "Northwest Hills",
    "09170": "South Central Connecticut",
    "09180": "Southeastern Connecticut",
    "09190": "Western Connecticut",
}
# CT subordinate boroughs and cities nested inside parent CT towns (excluded from population
# sums to avoid double-counting, and explicitly bridged to 2022+ Planning Regions for 2012-2016).
CT_SUBORDINATE_BOROUGH_TO_PR: dict[str, str] = {
    "BANTAM BOROUGH": "09160",
    "BANTAM": "09160",
    "DANIELSON BOROUGH": "09150",
    "DANIELSON": "09150",
    "FENWICK BOROUGH": "09130",
    "FENWICK": "09130",
    "GROTON CITY": "09180",
    "GROTON LONG POINT ASSOCIATION BOROUGH": "09180",
    "GROTON LONG POINT ASSOCIATION": "09180",
    "GROTON LONG POINT BOROUGH": "09180",
    "JEWETT CITY BOROUGH": "09180",
    "JEWETT CITY": "09180",
    "LITCHFIELD BOROUGH": "09160",
    "NEWTOWN BOROUGH": "09190",
    "STONINGTON BOROUGH": "09180",
    "WOODMONT BOROUGH": "09170",
    "WOODMONT": "09170",
}
NEW_ENGLAND_STATES: frozenset[str] = frozenset({"CT", "MA", "ME", "NH", "RI", "VT"})
HISTORICAL_COUNTY_RENAME_2020_TO_2022: dict[str, str] = {
    "51515": "51019",  # VA Bedford City -> Bedford County (2013)
    "46113": "46102",  # SD Shannon County -> Oglala Lakota County (2015)
    "02270": "02158",  # AK Wade Hampton Census Area -> Kusilvak Census Area (2015)
}
HISTORICAL_COUNTY_SPLIT_2020_ONLY: frozenset[str] = frozenset(
    {
        "02261",  # AK Valdez-Cordova split into Chugach (02063) and Copper River (02066)
    }
)

# Census Finance non-general functions: liquor stores (90) and public utilities (91-94).
_NON_GENERAL_FUNCTIONS: frozenset[str] = frozenset({"90", "91", "92", "93", "94"})
_ASSISTANCE_ITEMS: frozenset[str] = frozenset({"J19", "J67", "J68", "J85"})
_GENERAL_PURPOSE_GOV_TYPES: frozenset[str] = frozenset({"1", "2", "3"})
_FIVE_DIGIT_RE = re.compile(r"^\d{5}$")
_MUNI_SUFFIX_RE = re.compile(
    r"\s+(?:CITY|TOWN|BOROUGH|VILLAGE|TOWNSHIP|CONSOLIDATED GOVERNMENT)$",
    re.IGNORECASE,
)

ALFIN_COUNTY_UNITS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("geo_key", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_fips_2020", pa.string()),
    ("county_name", pa.string()),
    ("ct_vintage_note", pa.string()),
    ("alfin_survey_kind", pa.string()),
    ("coa_scope_grade", pa.string()),
    ("has_county_gov", pa.bool_()),
    ("unit_count_county", pa.int64()),
    ("unit_count_muni_town", pa.int64()),
    ("unit_count_special_school", pa.int64()),
    ("population_est", pa.int64()),
    ("total_general_revenue_usd", pa.float64()),
    ("total_general_expenditure_usd", pa.float64()),
    ("general_operating_expenditure_usd", pa.float64()),
    ("general_capital_expenditure_usd", pa.float64()),
    ("general_debt_interest_usd", pa.float64()),
    ("code_89_total_usd", pa.float64()),
    ("code_89_operating_usd", pa.float64()),
    ("code_89_capital_usd", pa.float64()),
    ("code_89_share_of_general_exp", pa.float64()),
    ("county_gov_general_expenditure_usd", pa.float64()),
    ("county_gov_operating_expenditure_usd", pa.float64()),
    ("county_gov_capital_expenditure_usd", pa.float64()),
    ("county_gov_code_89_total_usd", pa.float64()),
    ("county_gov_code_89_operating_usd", pa.float64()),
    ("county_gov_code_89_capital_usd", pa.float64()),
    ("source_url", pa.string()),
)

ALFIN_COUNTY_UNITS_ALLOWLIST: tuple[str, ...] = tuple(name for name, _ in ALFIN_COUNTY_UNITS_SCHEMA)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "alfin_county_units": DatasetSpec(
        dataset_id="finance_alfin_county_units",
        table_name="alfin_county_units",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        pii_status="no_pii_aggregate",
        primary_key=("Year", "geo_key"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "County-equivalent fiscal context foreign key to single-PK dim_county_2022 "
                    "(2022+ vintage including CT Planning Regions 09110-09190)."
                ),
            ),
        ),
        concept_tags={"Year": "calendar-year"},
        skip_auto_links=("county_fips_2020",),
        caveats=(
            "Census Government Finance pools election administration inside Code 89 "
            "(General Government NEC / Other and Unallocable: E89, F89, G89); every row is "
            "labeled coa_scope_grade='general_admin_proxy' and MUST NOT be treated as "
            "election-only spending without calibration.",
            "Quinquennial Census of Governments years (2012, 2017, 2022) cover the full local "
            "government universe (alfin_survey_kind='census_5yr'), whereas intercensal years "
            "(2013-2016, 2018-2021, 2023) cover the ALFIN sample (alfin_survey_kind="
            "'annual_sample'). In annual_sample years, population_est reflects sampled local "
            "units only rather than full-county Census population.",
            "All raw Census thousands-of-dollars values are converted to exact USD (* 1000.0). "
            "Units present in Fin_GID/Fin_PID with zero matching FinEstDAT expenditure or "
            "revenue lines emit null (NaN) rather than silent $0.00.",
            "Connecticut Planning Regions (09110-09190) are many-to-many with CT's 8 legacy "
            "counties (09001-09015); county_fips_2020 is intentionally null on all CT Planning "
            "Region rows and subordinate CT boroughs are bridged to their parent Planning Region "
            "and excluded from population sums to avoid double-counting.",
            "Census Fin_GID/Fin_PID collapses all 5 New York City boroughs (36005, 36047, 36061, "
            "36081, 36085) into a single municipal row under New York County (36061).",
            "2012-2016 rows retain 5 pre-2019 Valdez-Cordova Census Area (02261) records "
            "dissolved prior to 2020 (so county_fips_2020 opts out of dim_county_2020 auto-link).",
        ),
        description=(
            "County-level U.S. Census ALFIN and Census of Governments general-purpose local "
            "government expenditures, Code 89 General Government NEC operating/capital splits, "
            "and county-government-only fiscal capacity benchmarks."
        ),
        physical_name="alfin_county_units.parquet",
        tags=("finance", "census", "alfin", "general_admin_proxy"),
    ),
}


@dataclass(frozen=True)
class AlfinUnitMeta:
    """Parsed unit metadata from one Census Fin_GID (14-char) or Fin_PID (12-char) record."""

    unit_id: str
    gov_type: str
    state_abbr: str
    county_fips_2022: str | None
    county_fips_2020: str | None
    geo_key: str
    county_name: str
    ct_vintage_note: str | None
    population: int | None
    is_subordinate_ct_borough: bool = False


@dataclass(frozen=True)
class AlfinUnitsBuildResult:
    """Outputs and verification receipts produced by `build_alfin_units`."""

    paths: CompanionPaths
    parquet_path: Path
    receipt_path: Path
    odcs_path: Path
    years_processed: tuple[int, ...]
    row_count: int
    raw_sha256: dict[str, str]
    shredded_files: tuple[str, ...]


def classify_alfin_survey_kind(year: int) -> str:
    """Classify ALFIN year as quinquennial `census_5yr` (years ending in 2/7) or `annual_sample`."""
    return "census_5yr" if (int(year) % 5 == 2) else "annual_sample"


def alfin_zip_url_for_year(year: int) -> str:
    """Return the verified official www2.census.gov Individual Unit Finance ZIP URL for `year`."""
    yr = int(year)
    if yr not in ALFIN_UNIT_URLS:
        supported = ", ".join(str(y) for y in sorted(ALFIN_UNIT_URLS))
        raise ValueError(f"Unsupported ALFIN year {year!r}; supported years: {supported}")
    return ALFIN_UNIT_URLS[yr]


def _resolve_bitemporal_county_fips(
    *,
    state_fips: str,
    county_fips5: str,
    fips_place5: str,
    unit_name: str,
    is_legacy_gid: bool,
    ct_pr_map: Mapping[str, str],
    ct_town_name_map: Mapping[str, str],
) -> tuple[str | None, str | None, str | None, bool]:
    """Resolve `(county_fips_2022, county_fips_2020, ct_vintage_note, is_subordinate_ct_borough)`.

    CT Planning Regions (09110-09190) are many-to-many with CT's 8 legacy counties, so
    `county_fips_2020` is ALWAYS set to None for Planning Region rows.
    """
    if not _FIVE_DIGIT_RE.match(county_fips5):
        return None, None, None, False

    if state_fips == "09":
        unit_up = " ".join(unit_name.strip().upper().split())
        is_sub_borough = unit_up in CT_SUBORDINATE_BOROUGH_TO_PR

        if county_fips5 in CT_PLANNING_REGION_FIPS:
            return (
                county_fips5,
                None,
                "census_pid_native_2022_planning_region",
                is_sub_borough,
            )

        if county_fips5 in CT_LEGACY_COUNTY_FIPS:
            pr_fips: str | None = CT_SUBORDINATE_BOROUGH_TO_PR.get(unit_up)
            if pr_fips is None and len(fips_place5) == 5 and fips_place5.isdigit():
                pr_fips = ct_pr_map.get(f"{county_fips5}{fips_place5}")
            if pr_fips is None and unit_up:
                stem = _MUNI_SUFFIX_RE.sub("", unit_up).strip().upper()
                legacy_cousub = ct_town_name_map.get(stem)
                if legacy_cousub is not None:
                    pr_fips = ct_pr_map.get(legacy_cousub)
            if pr_fips is not None:
                note = (
                    "bridged_ct_gid_town_to_2022_planning_region"
                    if is_legacy_gid
                    else "bridged_ct_town_to_2022_planning_region"
                )
                return pr_fips, None, note, is_sub_borough
            return None, county_fips5, "legacy_ct_county_2020_only_no_1to1_2022_pr", is_sub_borough

    if county_fips5 in HISTORICAL_COUNTY_RENAME_2020_TO_2022:
        return (
            HISTORICAL_COUNTY_RENAME_2020_TO_2022[county_fips5],
            county_fips5,
            f"historical_county_rename_{county_fips5}_to_"
            f"{HISTORICAL_COUNTY_RENAME_2020_TO_2022[county_fips5]}",
            False,
        )

    if county_fips5 in HISTORICAL_COUNTY_SPLIT_2020_ONLY:
        return None, county_fips5, "ak_valdez_cordova_2020_only_split", False

    return county_fips5, county_fips5, None, False


def _parse_opt_int_field(raw: str) -> int | None:
    text = raw.strip()
    if not text:
        return None
    try:
        return int(text)
    except ValueError:
        return None


def parse_alfin_id_lines(
    lines: Iterable[str],
    *,
    year: int,
) -> tuple[dict[str, AlfinUnitMeta], dict[str, int]]:
    """Parse Census `Fin_GID_*.txt` (14-char) or `Fin_PID_*.txt` (12-char) unit metadata."""
    ct_pr_map = load_ct_planning_region_map()
    ct_raw_town_map = load_ct_town_name_map()
    ct_town_name_map: dict[str, str] = {}
    for town_key, cousub in ct_raw_town_map.items():
        ct_town_name_map[town_key] = cousub
        stem = _MUNI_SUFFIX_RE.sub("", town_key).strip().upper()
        if stem:
            ct_town_name_map[stem] = cousub

    units: dict[str, AlfinUnitMeta] = {}
    stats = {
        "total_lines": 0,
        "state_gov_skipped": 0,
        "unmapped_fips_skipped": 0,
        "mapped_local_units": 0,
    }

    for raw_line in lines:
        line = raw_line.rstrip("\r\n")
        if not line.strip():
            continue
        stats["total_lines"] += 1

        # Fin_GID (2012-2016) uses 153-char lines with 14-char GID and FIPS at [113:118].
        # Fin_PID (2017+) uses 146-char lines with 12-char FIPS-prefixed PID.
        is_legacy_gid = (year <= 2016) or (len(line) >= 150)
        if is_legacy_gid:
            unit_id = line[0:14].strip()
            gov_type = line[2:3].strip()
            unit_name = line[14:78].strip()
            county_name = line[78:113].strip()
            fips_state = line[113:115].strip()
            fips_county5 = line[113:118].strip()
            fips_place5 = line[118:123].strip()
            pop_val = _parse_opt_int_field(line[123:132])
        else:
            unit_id = line[0:12].strip()
            gov_type = line[2:3].strip()
            fips_state = line[0:2].strip()
            fips_county3 = line[3:6].strip()
            fips_county5 = f"{fips_state}{fips_county3}"
            unit_name = line[12:76].strip()
            county_name = line[76:111].strip()
            fips_place5 = line[111:116].strip()
            pop_val = _parse_opt_int_field(line[116:125])

        if gov_type == "0":
            stats["state_gov_skipped"] += 1
            continue

        state_abbr = STATE_FIPS_TO_ABBR.get(fips_state)
        if (
            state_abbr is None
            or not _FIVE_DIGIT_RE.match(fips_county5)
            or fips_county5[2:] == "000"
        ):
            stats["unmapped_fips_skipped"] += 1
            continue

        fips_2022, fips_2020, vintage_note, is_sub_ct_borough = _resolve_bitemporal_county_fips(
            state_fips=fips_state,
            county_fips5=fips_county5,
            fips_place5=fips_place5,
            unit_name=unit_name,
            is_legacy_gid=is_legacy_gid,
            ct_pr_map=ct_pr_map,
            ct_town_name_map=ct_town_name_map,
        )
        geo_key = fips_2022 or fips_2020
        if geo_key is None:
            stats["unmapped_fips_skipped"] += 1
            continue

        resolved_county_name = (
            CT_PLANNING_REGION_NAMES[fips_2022]
            if fips_2022 in CT_PLANNING_REGION_NAMES
            else (county_name or unit_name)
        )

        units[unit_id] = AlfinUnitMeta(
            unit_id=unit_id,
            gov_type=gov_type,
            state_abbr=state_abbr,
            county_fips_2022=fips_2022,
            county_fips_2020=fips_2020,
            geo_key=geo_key,
            county_name=resolved_county_name,
            ct_vintage_note=vintage_note,
            population=pop_val,
            is_subordinate_ct_borough=is_sub_ct_borough,
        )
        stats["mapped_local_units"] += 1

    return units, stats


def _find_alfin_members(zf: zipfile.ZipFile) -> tuple[str, str]:
    """Locate the deterministic `(id_member, dat_member)` text files inside an ALFIN ZIP."""
    id_candidates: list[str] = []
    dat_candidates: list[str] = []
    for name in sorted(zf.namelist()):
        if name.endswith("/"):
            continue
        base = Path(name).name.lower()
        if not base.endswith(".txt"):
            continue
        if base.startswith("fin_gid_") or base.startswith("fin_pid_"):
            id_candidates.append(name)
        elif "finestdat" in base:
            dat_candidates.append(name)

    if len(id_candidates) != 1:
        raise ValueError(
            f"Expected exactly 1 Fin_GID/Fin_PID text member in ALFIN ZIP, found: {id_candidates}"
        )
    if len(dat_candidates) != 1:
        raise ValueError(
            f"Expected exactly 1 FinEstDAT text member in ALFIN ZIP, found: {dat_candidates}"
        )
    return id_candidates[0], dat_candidates[0]


def _classify_item_amount(item_code: str) -> tuple[str | None, str | None]:
    """Classify a 3-char Census Finance item code into `(general_bucket, code89_bucket)`."""
    if len(item_code) != 3:
        return None, None
    prefix = item_code[0]
    func = item_code[1:3]

    # General revenue items (excluding liquor store A90 and utility A91-A94)
    if prefix in {"T", "U"}:
        return "gen_rev", None
    if prefix in {"A", "B", "C", "D"} and func not in _NON_GENERAL_FUNCTIONS:
        return "gen_rev", None

    # General expenditure items (excluding liquor store 90 and utilities 91-94)
    if func in _NON_GENERAL_FUNCTIONS:
        return None, None

    if prefix == "E":
        return "gen_oper", ("c89_oper" if func == "89" else None)
    if prefix in {"F", "G"}:
        return "gen_cap", ("c89_cap" if func == "89" else None)
    if item_code == "I89":
        return "gen_debt_int", None
    if item_code in _ASSISTANCE_ITEMS:
        return "gen_other_direct", None
    if prefix in {"L", "M", "Q", "S"}:
        return "gen_intergov", None
    return None, None


def _new_county_bucket(meta: AlfinUnitMeta, *, year: int, source_url: str) -> dict[str, Any]:
    return {
        "Year": int(year),
        "State_Abbr": meta.state_abbr,
        "geo_key": meta.geo_key,
        "county_fips_2022": meta.county_fips_2022,
        "county_fips_2020": meta.county_fips_2020,
        "county_name": meta.county_name,
        "ct_vintage_note": meta.ct_vintage_note,
        "alfin_survey_kind": classify_alfin_survey_kind(year),
        "coa_scope_grade": "general_admin_proxy",
        "has_county_gov": False,
        "unit_count_county": 0,
        "unit_count_muni_town": 0,
        "unit_count_special_school": 0,
        "_county_pop": None,
        "_muni_pops": [],
        "_town_pops": [],
        "_any_rev_seen": False,
        "_any_exp_seen": False,
        "_county_gov_exp_seen": False,
        "total_general_revenue_usd": 0.0,
        "total_general_expenditure_usd": 0.0,
        "general_operating_expenditure_usd": 0.0,
        "general_capital_expenditure_usd": 0.0,
        "general_debt_interest_usd": 0.0,
        "code_89_total_usd": 0.0,
        "code_89_operating_usd": 0.0,
        "code_89_capital_usd": 0.0,
        "county_gov_general_expenditure_usd": 0.0,
        "county_gov_operating_expenditure_usd": 0.0,
        "county_gov_capital_expenditure_usd": 0.0,
        "county_gov_code_89_total_usd": 0.0,
        "county_gov_code_89_operating_usd": 0.0,
        "county_gov_code_89_capital_usd": 0.0,
        "source_url": source_url,
    }


def parse_alfin_zip(
    zip_path: Path,
    *,
    year: int,
    source_url: str = "",
) -> pd.DataFrame:
    """Parse one ALFIN / Census of Governments Individual Unit ZIP to county-level rows."""
    target = Path(zip_path)
    eff_url = source_url or ALFIN_UNIT_URLS.get(int(year), target.name)
    with zipfile.ZipFile(target, "r") as zf:
        id_member, dat_member = _find_alfin_members(zf)
        with zf.open(id_member) as id_fh:
            id_text = io.TextIOWrapper(id_fh, encoding="latin-1", errors="replace")
            units, id_stats = parse_alfin_id_lines(id_text, year=year)

        if not units:
            return apply_arrow_schema(pd.DataFrame(), ALFIN_COUNTY_UNITS_SCHEMA)

        # Register unit counts and population per county_key without double-counting
        # county + sub-county municipal populations.
        buckets: dict[str, dict[str, Any]] = {}
        for meta in units.values():
            b = buckets.get(meta.geo_key)
            if b is None:
                b = _new_county_bucket(meta, year=year, source_url=eff_url)
                buckets[meta.geo_key] = b
            else:
                if b["county_fips_2022"] is None and meta.county_fips_2022 is not None:
                    b["county_fips_2022"] = meta.county_fips_2022
                if b["county_fips_2020"] is None and meta.county_fips_2020 is not None:
                    b["county_fips_2020"] = meta.county_fips_2020
                if b["ct_vintage_note"] is None and meta.ct_vintage_note is not None:
                    b["ct_vintage_note"] = meta.ct_vintage_note

            if meta.gov_type == "1":
                b["has_county_gov"] = True
                b["unit_count_county"] += 1
                if meta.county_name and meta.county_fips_2022 not in CT_PLANNING_REGION_NAMES:
                    b["county_name"] = meta.county_name
                if meta.population is not None:
                    prev = b["_county_pop"]
                    b["_county_pop"] = (
                        meta.population if prev is None else max(prev, meta.population)
                    )
            elif meta.gov_type == "2":
                b["unit_count_muni_town"] += 1
                if meta.population is not None and not meta.is_subordinate_ct_borough:
                    b["_muni_pops"].append(meta.population)
            elif meta.gov_type == "3":
                b["unit_count_muni_town"] += 1
                if meta.population is not None:
                    b["_town_pops"].append(meta.population)
            else:
                b["unit_count_special_school"] += 1

        # Determine ID width from parsed unit keys (14 for Fin_GID 2012-2016, 12 for Fin_PID 2017+)
        sample_id = next(iter(units))
        id_width = len(sample_id)

        with zf.open(dat_member) as dat_fh:
            dat_text = io.TextIOWrapper(dat_fh, encoding="latin-1", errors="replace")
            for raw_line in dat_text:
                line = raw_line.rstrip("\r\n")
                if len(line) < id_width + 15:
                    continue
                uid = line[0:id_width].strip()
                meta = units.get(uid)
                if meta is None or meta.gov_type not in _GENERAL_PURPOSE_GOV_TYPES:
                    continue
                item_code = line[id_width : id_width + 3].strip().upper()
                gen_bucket, c89_bucket = _classify_item_amount(item_code)
                if gen_bucket is None and c89_bucket is None:
                    continue
                amt_raw = line[id_width + 3 : id_width + 15].strip()
                if not amt_raw:
                    continue
                try:
                    amount_usd = float(amt_raw) * 1000.0
                except ValueError:
                    continue

                b = buckets[meta.geo_key]
                is_county_gov = meta.gov_type == "1"

                if gen_bucket == "gen_rev":
                    b["_any_rev_seen"] = True
                    b["total_general_revenue_usd"] += amount_usd
                elif gen_bucket == "gen_oper":
                    b["_any_exp_seen"] = True
                    b["general_operating_expenditure_usd"] += amount_usd
                    b["total_general_expenditure_usd"] += amount_usd
                    if is_county_gov:
                        b["_county_gov_exp_seen"] = True
                        b["county_gov_operating_expenditure_usd"] += amount_usd
                        b["county_gov_general_expenditure_usd"] += amount_usd
                elif gen_bucket == "gen_cap":
                    b["_any_exp_seen"] = True
                    b["general_capital_expenditure_usd"] += amount_usd
                    b["total_general_expenditure_usd"] += amount_usd
                    if is_county_gov:
                        b["_county_gov_exp_seen"] = True
                        b["county_gov_capital_expenditure_usd"] += amount_usd
                        b["county_gov_general_expenditure_usd"] += amount_usd
                elif gen_bucket == "gen_debt_int":
                    b["_any_exp_seen"] = True
                    b["general_debt_interest_usd"] += amount_usd
                    b["total_general_expenditure_usd"] += amount_usd
                    if is_county_gov:
                        b["_county_gov_exp_seen"] = True
                        b["county_gov_general_expenditure_usd"] += amount_usd
                elif gen_bucket in {"gen_other_direct", "gen_intergov"}:
                    b["_any_exp_seen"] = True
                    b["total_general_expenditure_usd"] += amount_usd
                    if is_county_gov:
                        b["_county_gov_exp_seen"] = True
                        b["county_gov_general_expenditure_usd"] += amount_usd

                if c89_bucket == "c89_oper":
                    b["_any_exp_seen"] = True
                    b["code_89_operating_usd"] += amount_usd
                    b["code_89_total_usd"] += amount_usd
                    if is_county_gov:
                        b["_county_gov_exp_seen"] = True
                        b["county_gov_code_89_operating_usd"] += amount_usd
                        b["county_gov_code_89_total_usd"] += amount_usd
                elif c89_bucket == "c89_cap":
                    b["_any_exp_seen"] = True
                    b["code_89_capital_usd"] += amount_usd
                    b["code_89_total_usd"] += amount_usd
                    if is_county_gov:
                        b["_county_gov_exp_seen"] = True
                        b["county_gov_code_89_capital_usd"] += amount_usd
                        b["county_gov_code_89_total_usd"] += amount_usd

    records: list[dict[str, Any]] = []
    for b in buckets.values():
        # Retain counties that have at least one general-purpose government unit in the file.
        if b["unit_count_county"] == 0 and b["unit_count_muni_town"] == 0:
            continue
        muni_pops: list[int] = b["_muni_pops"]
        town_pops: list[int] = b["_town_pops"]
        if b["_county_pop"] is not None:
            pop_est: int | None = int(b["_county_pop"])
        elif muni_pops or town_pops:
            if b["State_Abbr"] in NEW_ENGLAND_STATES:
                # In New England, cities and towns partition territory without overlap
                # (subordinate CT boroughs are already excluded from muni_pops).
                pop_est = int(sum(muni_pops) + sum(town_pops))
            else:
                # Outside New England, townships overlap municipalities and consolidated
                # city-counties (e.g., Louisville Metro, Nashville, Indianapolis) encompass
                # nested suburban cities. Avoid double-counting overlapping layers.
                muni_sum = sum(muni_pops)
                if b["State_Abbr"] != "AK" and len(muni_pops) > 1:
                    max_muni = max(muni_pops)
                    muni_eff = max_muni if max_muni > (muni_sum - max_muni) else muni_sum
                else:
                    muni_eff = muni_sum
                town_sum = sum(town_pops)
                pop_est = int(max(muni_eff, town_sum))
        else:
            pop_est = None

        rec = dict(b)
        rec["population_est"] = pop_est
        if not b["_any_rev_seen"]:
            rec["total_general_revenue_usd"] = float("nan")
        if not b["_any_exp_seen"]:
            rec["total_general_expenditure_usd"] = float("nan")
            rec["general_operating_expenditure_usd"] = float("nan")
            rec["general_capital_expenditure_usd"] = float("nan")
            rec["general_debt_interest_usd"] = float("nan")
            rec["code_89_total_usd"] = float("nan")
            rec["code_89_operating_usd"] = float("nan")
            rec["code_89_capital_usd"] = float("nan")
        if not rec["has_county_gov"] or not b["_county_gov_exp_seen"]:
            rec["county_gov_general_expenditure_usd"] = float("nan")
            rec["county_gov_operating_expenditure_usd"] = float("nan")
            rec["county_gov_capital_expenditure_usd"] = float("nan")
            rec["county_gov_code_89_total_usd"] = float("nan")
            rec["county_gov_code_89_operating_usd"] = float("nan")
            rec["county_gov_code_89_capital_usd"] = float("nan")
        records.append(rec)

    if not records:
        return apply_arrow_schema(pd.DataFrame(), ALFIN_COUNTY_UNITS_SCHEMA)

    df = pd.DataFrame(records)
    df["code_89_share_of_general_exp"] = safe_rate(
        df["code_89_total_usd"], df["total_general_expenditure_usd"]
    )
    projected = project_allowlist_columns(df, ALFIN_COUNTY_UNITS_ALLOWLIST, strict=True)
    projected = projected.sort_values(by=["Year", "geo_key"], kind="mergesort").reset_index(
        drop=True
    )
    logger.info(
        f"Parsed ALFIN {year} ({classify_alfin_survey_kind(year)}): {len(projected)} county rows "
        f"from {id_stats['mapped_local_units']} mapped local units"
    )
    return apply_arrow_schema(projected, ALFIN_COUNTY_UNITS_SCHEMA)


def build_alfin_units(
    data_dir: Path | None = None,
    *,
    years: Sequence[int] = DEFAULT_YEARS,
    output_dir: Path | None = None,
    raw_dir: Path | None = None,
    url_overrides: Mapping[int, str] | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
    offline: bool = False,
    shred_raw_zips: bool = False,
    shred_raw_over_mb: float = SHRED_SIZE_THRESHOLD_MB,
) -> AlfinUnitsBuildResult:
    """Download/parse Census ALFIN Individual Unit ZIPs and emit `alfin_county_units.parquet`."""
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=SUBDIR)
    eff_out_dir = Path(output_dir).resolve() if output_dir is not None else paths.external_dir
    eff_raw_dir = Path(raw_dir).resolve() if raw_dir is not None else paths.raw_dir
    assert_disk_headroom(eff_out_dir)

    ordered_years = tuple(sorted({int(y) for y in years}))
    if not ordered_years:
        raise ValueError("build_alfin_units requires at least one year.")

    eff_transport = blocked_network_transport() if offline else transport
    frames: list[pd.DataFrame] = []
    raw_shas: dict[str, str] = {}
    source_urls: list[str] = []
    downloaded_zips: list[Path] = []

    for yr in ordered_years:
        url = (
            url_overrides[yr]
            if url_overrides and yr in url_overrides
            else alfin_zip_url_for_year(yr)
        )
        source_urls.append(url)
        zip_name = Path(url).name or f"alfin_{yr}.zip"
        zip_path, sha = fetch_with_content_guard(
            url,
            eff_raw_dir / zip_name,
            tier=CONNECTOR_TIER,
            expected_kind="zip",
            transport=eff_transport,
            timeout=timeout,
            offline=offline,
            label=f"ALFIN {yr}",
        )
        raw_shas[zip_name] = sha
        downloaded_zips.append(zip_path)
        frames.append(parse_alfin_zip(zip_path, year=yr, source_url=url))

    combined = (
        pd.concat(frames, ignore_index=True)
        if frames
        else apply_arrow_schema(pd.DataFrame(), ALFIN_COUNTY_UNITS_SCHEMA)
    )
    if not combined.empty:
        dup_mask = combined.duplicated(subset=["Year", "geo_key"], keep=False)
        if dup_mask.any():
            dups = combined.loc[dup_mask, ["Year", "geo_key"]].head(5).to_dict("records")
            raise ValueError(f"ALFIN county units table has duplicate primary keys: {dups}")
        combined = combined.sort_values(by=["Year", "geo_key"], kind="mergesort").reset_index(
            drop=True
        )

    combined = project_allowlist_columns(combined, ALFIN_COUNTY_UNITS_ALLOWLIST, strict=True)
    combined = apply_arrow_schema(combined, ALFIN_COUNTY_UNITS_SCHEMA)
    assert_entity_grain_pii_clean(combined, entity_grain=ENTITY_GRAIN, context="alfin_county_units")

    out_pq, out_rec = write_parquet_with_receipt(
        combined,
        eff_out_dir / "alfin_county_units.parquet",
        source_urls=source_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_shas,
        extra_meta={
            "connector": CONNECTOR_NAME,
            "years": list(ordered_years),
            "coa_scope_grade": "general_admin_proxy",
            "survey_kinds": sorted(
                combined["alfin_survey_kind"].dropna().unique().tolist()
                if not combined.empty
                else []
            ),
            "county_count": int(combined["geo_key"].nunique()) if not combined.empty else 0,
        },
    )
    verify_parquet_receipt(out_pq)
    out_odcs = write_odcs_contract(
        build_odcs_contract_from_parquet(out_pq, DATASET_SPECS["alfin_county_units"]),
        out_pq.with_suffix(".odcs.json"),
    )

    shredded: list[str] = []
    threshold_bytes = int(shred_raw_over_mb * 1024 * 1024)
    for zp in downloaded_zips:
        if zp.is_file() and (shred_raw_zips or zp.stat().st_size > threshold_bytes):
            zp.unlink()
            shredded.append(zp.name)

    logger.success(
        f"Built ALFIN county units: {len(combined)} rows across {len(ordered_years)} years -> "
        f"{out_pq}"
    )
    return AlfinUnitsBuildResult(
        paths=paths,
        parquet_path=out_pq,
        receipt_path=out_rec,
        odcs_path=out_odcs,
        years_processed=ordered_years,
        row_count=len(combined),
        raw_sha256=raw_shas,
        shredded_files=tuple(shredded),
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Harvest U.S. Census ALFIN / Census of Governments Individual Unit ZIPs."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument(
        "--output-dir", type=Path, default=None, help="Override Parquet output dir."
    )
    parser.add_argument("--raw-dir", type=Path, default=None, help="Override raw ZIP staging dir.")
    parser.add_argument(
        "--years",
        type=int,
        nargs="+",
        default=list(DEFAULT_YEARS),
        help="ALFIN survey years to ingest (default: 2012-2017, 2022, 2023).",
    )
    parser.add_argument(
        "--shred-raw-zips",
        action="store_true",
        help="Delete raw ZIP files after Parquet + receipt verification succeeds.",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Read cached raw ZIPs offline with zero HTTP requests.",
    )
    args = parser.parse_args(argv)
    build_alfin_units(
        args.data_dir,
        years=args.years,
        output_dir=args.output_dir,
        raw_dir=args.raw_dir,
        offline=args.skip_downloads,
        shred_raw_zips=args.shred_raw_zips,
    )


if __name__ == "__main__":
    main()


__all__ = [
    "ALFIN_COUNTY_UNITS_ALLOWLIST",
    "ALFIN_COUNTY_UNITS_SCHEMA",
    "ALFIN_UNIT_URLS",
    "CONNECTOR_NAME",
    "CONNECTOR_TIER",
    "CT_PLANNING_REGION_NAMES",
    "CT_SUBORDINATE_BOROUGH_TO_PR",
    "DATASET_SPECS",
    "DEFAULT_YEARS",
    "ENTITY_GRAIN",
    "NEW_ENGLAND_STATES",
    "SUBDIR",
    "AlfinUnitMeta",
    "AlfinUnitsBuildResult",
    "alfin_zip_url_for_year",
    "build_alfin_units",
    "classify_alfin_survey_kind",
    "main",
    "parse_alfin_id_lines",
    "parse_alfin_zip",
]
