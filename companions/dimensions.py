"""Single-column-PK dimension anchors and bitemporal county bridge (`L2` KG spine).

Materializes eight compact, offline-reproducible dimension/bridge Parquet tables under
``data/enriched/companions/dimensions/`` so every Core EAVS table, Companion table, and
Analytical Mart links via clean ``many_to_one`` foreign keys (never M:N joins against
``eavs_geo_bridge``) and activates DDK ``candidate_links()`` / cross-catalog federation:

1. ``dim_state.parquet`` (PK: ``State_Abbr``) — all 56 EAVS states, DC, and territories,
   enriched with NIST SP 1500-100r2 governance metadata (``eavs_reporting_grain``,
   ``admin_authority_grain``, ``has_county_election_admin``).
2. ``dim_county_2020.parquet`` (PK: ``county_fips_2020``) — Census 2020 counties (incl. CT legacy
   ``09001-09015`` and historical overrides ``46113``, ``51515``).
3. ``dim_county_2022.parquet`` (PK: ``county_fips_2022``) — Census 2022+ counties / CT Planning
   Regions (``09110-09190``), enriched with ``is_statistical_county_rollup`` and
   ``eavs_reporting_grain``.
4. ``dim_cd_118.parquet`` (PK: ``cd_geoid_118``) — 118th Congress districts (Census-canonical).
5. ``dim_cd_119.parquet`` (PK: ``cd_geoid_119``) — 119th Congress districts (Census-canonical).
6. ``dim_cd_120.parquet`` (PK: ``cd_geoid_120``) — 120th Congress districts (Census-canonical).
7. ``bridge_county_2020_2022.parquet`` (PK: ``county_fips_2020, county_fips_2022``) — explicit
   bitemporal succession bridge (``unchanged``, ``renamed_1to1``, ``split_m2m_ct_towns``,
   ``merged_bedford``).
8. ``dim_vcu_jurisdiction.parquet`` (PK: ``canonical_geo_id``) — offline-reproducible
   Vote-Counting Unit (VCU) / sub-county jurisdiction dimension covering all EAVS reporting
   entities (CT/MA/ME/NH/RI/VT/WI towns/cities/villages/wards, IL/MO municipal boards,
   multi-county WI municipalities, counties, statewide units, plus optional MI COA local units).

Governance grain enumerations:
- ``eavs_reporting_grain``:
  - ``"municipality"``: CT, MA, ME, NH, RI, VT, WI (sub-county town/MCD EAVS reporters)
  - ``"county_and_board"``: IL, MO (counties plus municipal election boards)
  - ``"statewide"``: AK (single statewide EAVS unit)
  - ``"territory_statewide"``: AS, GU, MP, PR, VI
  - ``"county"``: remaining 39 states + DC (including MI, which rolls EAVS up to 83 counties)
- ``admin_authority_grain``:
  - ``"municipality"``: CT, MA, ME, NH, RI, VT, WI (municipal clerks administer elections)
  - ``"municipality_and_county"``: MI (city/township clerks run registration, absentee, and
    Election Day polling places while county clerks handle ballot printing and county canvassing)
  - ``"mixed"``: IL, MO (county clerks alongside independent municipal election boards)
  - ``"statewide"``: AK
  - ``"territory_statewide"``: AS, GU, MP, PR, VI
  - ``"county"``: remaining 38 states + DC
- ``has_county_election_admin``:
  - ``False`` for CT, MA, ME, NH, RI, VT, WI, AK, and territories (AS, GU, MP, PR, VI)
  - ``True`` for county, mixed (IL/MO), and municipality_and_county (MI) states + DC
"""

from __future__ import annotations

import argparse
from collections.abc import Collection, Sequence
from pathlib import Path
import re
from typing import Any

from loguru import logger
import pandas as pd
import pyarrow as pa

from companions.common import (
    ConnectorTier,
    EntityGrain,
    normalize_county_fips,
    normalize_state_abbr,
    write_parquet_with_receipt,
)
from companions.odcs import (
    CORE_DATASET_SPECS,
    DatasetSpec,
    RelationshipSpec,
    assert_odcs_arrow_parity,
    build_odcs_contract_from_parquet,
)
from eavs.config import resolve_data_dir
from eavs.fips import (
    STATE_ABBR_TO_FIPS,
    STATE_FIPS_TO_ABBR,
    SYNTHETIC_COUNTY_PREFIXES,
    TERRITORY_ABBRS,
    load_historical_overrides,
)
from eavs.io import apply_arrow_schema, clean_opt_str, clean_opt_str_scalar

CONNECTOR_NAME: str = "dimensions"
CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "dimensions"

_CT_TOWN_BRIDGE_ASSET: Path = (
    Path(__file__).resolve().parents[1] / "eavs" / "assets" / "ct_town_planning_region_fips.csv"
)

# NIST SP 1500-100r2 governance vs statistical-container classification sets.
MUNICIPALITY_EAVS_STATES: frozenset[str] = frozenset({"CT", "MA", "ME", "NH", "RI", "VT", "WI"})
COUNTY_AND_BOARD_EAVS_STATES: frozenset[str] = frozenset({"IL", "MO"})
STATEWIDE_EAVS_STATES: frozenset[str] = frozenset({"AK"})
MUNICIPALITY_AND_COUNTY_ADMIN_STATES: frozenset[str] = frozenset({"MI"})
NO_COUNTY_ELECTION_ADMIN_STATES: frozenset[str] = (
    MUNICIPALITY_EAVS_STATES | STATEWIDE_EAVS_STATES | frozenset(TERRITORY_ABBRS)
)
VT_SHIFT_ERRATUM_YEARS: frozenset[int] = frozenset({2014, 2016, 2020, 2024})

EAVS_REPORTING_GRAINS: tuple[str, ...] = (
    "county",
    "municipality",
    "county_and_board",
    "statewide",
    "territory_statewide",
)
ADMIN_AUTHORITY_GRAINS: tuple[str, ...] = (
    "county",
    "municipality",
    "municipality_and_county",
    "mixed",
    "statewide",
    "territory_statewide",
)
VCU_ADMIN_GRAINS: tuple[str, ...] = (
    "town",
    "city",
    "township",
    "village",
    "ward",
    "municipal_board",
    "county",
    "statewide",
    "territory_statewide",
)

_WI_COUNTY_TRAILER_RE = re.compile(r"\s+-\s+.*$")
_MUNI_LEADING_TYPE_RE = re.compile(
    r"^(?:CHARTER\s+TOWNSHIP|TOWNSHIP|TOWN|CITY|VILLAGE|BOROUGH|PLANTATION|MUNICIPALITY)\s+OF\s+"
)
_NH_TRAILING_WARD_ZERO_RE = re.compile(r"\s+00$")
_NH_TRAILING_WARD_POS_RE = re.compile(r"\s+(?:0*[1-9]\d*|WARD\s+0*[1-9]\d*)$")
_MUNI_TRAILING_TYPE_RE = re.compile(
    r"\s+(?:CHARTER\s+TOWNSHIP|TOWNSHIP|TWP|TOWN|CITY|VILLAGE|BOROUGH|PLANTATION|PLT|"
    r"UNORGANIZED\s+TERRITORY|UNORG\s+TERRITORY|UT)$"
)
_APOSTROPHE_RE = re.compile(r"['’`]")
_NON_ALNUM_RE = re.compile(r"[^A-Z0-9]+")

_STATE_FULL_NAMES: dict[str, str] = {
    "AL": "Alabama",
    "AK": "Alaska",
    "AZ": "Arizona",
    "AR": "Arkansas",
    "CA": "California",
    "CO": "Colorado",
    "CT": "Connecticut",
    "DE": "Delaware",
    "DC": "District of Columbia",
    "FL": "Florida",
    "GA": "Georgia",
    "HI": "Hawaii",
    "ID": "Idaho",
    "IL": "Illinois",
    "IN": "Indiana",
    "IA": "Iowa",
    "KS": "Kansas",
    "KY": "Kentucky",
    "LA": "Louisiana",
    "ME": "Maine",
    "MD": "Maryland",
    "MA": "Massachusetts",
    "MI": "Michigan",
    "MN": "Minnesota",
    "MS": "Mississippi",
    "MO": "Missouri",
    "MT": "Montana",
    "NE": "Nebraska",
    "NV": "Nevada",
    "NH": "New Hampshire",
    "NJ": "New Jersey",
    "NM": "New Mexico",
    "NY": "New York",
    "NC": "North Carolina",
    "ND": "North Dakota",
    "OH": "Ohio",
    "OK": "Oklahoma",
    "OR": "Oregon",
    "PA": "Pennsylvania",
    "RI": "Rhode Island",
    "SC": "South Carolina",
    "SD": "South Dakota",
    "TN": "Tennessee",
    "TX": "Texas",
    "UT": "Utah",
    "VT": "Vermont",
    "VA": "Virginia",
    "WA": "Washington",
    "WV": "West Virginia",
    "WI": "Wisconsin",
    "WY": "Wyoming",
    "AS": "American Samoa",
    "GU": "Guam",
    "MP": "Northern Mariana Islands",
    "PR": "Puerto Rico",
    "VI": "U.S. Virgin Islands",
}

_CT_LEGACY_COUNTIES: dict[str, str] = {
    "09001": "Fairfield County",
    "09003": "Hartford County",
    "09005": "Litchfield County",
    "09007": "Middlesex County",
    "09009": "New Haven County",
    "09011": "New London County",
    "09013": "Tolland County",
    "09015": "Windham County",
}

_CT_PLANNING_REGIONS: dict[str, str] = {
    "09110": "Capitol Planning Region",
    "09120": "Greater Bridgeport Planning Region",
    "09130": "Lower Connecticut River Valley Planning Region",
    "09140": "Naugatuck Valley Planning Region",
    "09150": "Northeastern Connecticut Planning Region",
    "09160": "Northwest Hills Planning Region",
    "09170": "South Central Connecticut Planning Region",
    "09180": "Southeastern Connecticut Planning Region",
    "09190": "Western Connecticut Planning Region",
}

_NONVOTING_CD_STATES: frozenset[str] = frozenset({"11", "60", "66", "69", "72", "78"})

# Canonical 2020 Census apportionment seat counts across all 50 states (435 voting districts;
# single-seat states AK/DE/ND/SD/VT/WY use Census at-large code "00").
_APPORTIONMENT_2020_SEATS: dict[str, int] = {
    "01": 7,  # AL
    "02": 1,  # AK (at-large: 0200)
    "04": 9,  # AZ
    "05": 4,  # AR
    "06": 52,  # CA
    "08": 8,  # CO
    "09": 5,  # CT
    "10": 1,  # DE (at-large: 1000)
    "12": 28,  # FL
    "13": 14,  # GA
    "15": 2,  # HI
    "16": 2,  # ID
    "17": 17,  # IL
    "18": 9,  # IN
    "19": 4,  # IA
    "20": 4,  # KS
    "21": 6,  # KY
    "22": 6,  # LA
    "23": 2,  # ME
    "24": 8,  # MD
    "25": 9,  # MA
    "26": 13,  # MI
    "27": 8,  # MN
    "28": 4,  # MS
    "29": 8,  # MO
    "30": 2,  # MT
    "31": 3,  # NE
    "32": 4,  # NV
    "33": 2,  # NH
    "34": 12,  # NJ
    "35": 3,  # NM
    "36": 26,  # NY
    "37": 14,  # NC
    "38": 1,  # ND (at-large: 3800)
    "39": 15,  # OH
    "40": 5,  # OK
    "41": 6,  # OR
    "42": 17,  # PA
    "44": 2,  # RI
    "45": 7,  # SC
    "46": 1,  # SD (at-large: 4600)
    "47": 9,  # TN
    "48": 38,  # TX
    "49": 4,  # UT
    "50": 1,  # VT (at-large: 5000)
    "51": 11,  # VA
    "53": 10,  # WA
    "54": 2,  # WV
    "55": 8,  # WI
    "56": 1,  # WY (at-large: 5600)
}

_NONVOTING_DELEGATE_DISTRICTS: dict[str, str] = {
    "11": "Delegate District (at Large)",  # DC -> 1198
    "60": "Delegate District (at Large)",  # AS -> 6098
    "66": "Delegate District (at Large)",  # GU -> 6698
    "69": "Delegate District (at Large)",  # MP -> 6998
    "72": "Resident Commissioner District (at Large)",  # PR -> 7298
    "78": "Delegate District (at Large)",  # VI -> 7898
}

DIM_STATE_SCHEMA: pa.Schema = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("state_fips", pa.string()),
        ("state_full", pa.string()),
        ("ocd_id", pa.string()),
        ("is_territory", pa.bool_()),
        ("eavs_reporting_grain", pa.string()),
        ("admin_authority_grain", pa.string()),
        ("has_county_election_admin", pa.bool_()),
    ]
)

DIM_COUNTY_2020_SCHEMA: pa.Schema = pa.schema(
    [
        ("county_fips_2020", pa.string()),
        ("state_fips", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_name", pa.string()),
        ("is_ct_legacy_county", pa.bool_()),
        ("is_historical_override", pa.bool_()),
    ]
)

DIM_COUNTY_2022_SCHEMA: pa.Schema = pa.schema(
    [
        ("county_fips_2022", pa.string()),
        ("state_fips", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_name", pa.string()),
        ("is_ct_planning_region", pa.bool_()),
        ("is_statistical_county_rollup", pa.bool_()),
        ("eavs_reporting_grain", pa.string()),
    ]
)

DIM_CD_118_SCHEMA: pa.Schema = pa.schema(
    [
        ("cd_geoid_118", pa.string()),
        ("State_Abbr", pa.string()),
        ("state_fips", pa.string()),
        ("cd_code", pa.string()),
        ("cd_name", pa.string()),
        ("hud_cd_geoid", pa.string()),
    ]
)

DIM_CD_119_SCHEMA: pa.Schema = pa.schema(
    [
        ("cd_geoid_119", pa.string()),
        ("State_Abbr", pa.string()),
        ("state_fips", pa.string()),
        ("cd_code", pa.string()),
        ("cd_name", pa.string()),
        ("hud_cd_geoid", pa.string()),
    ]
)

DIM_CD_120_SCHEMA: pa.Schema = pa.schema(
    [
        ("cd_geoid_120", pa.string()),
        ("State_Abbr", pa.string()),
        ("state_fips", pa.string()),
        ("cd_code", pa.string()),
        ("cd_name", pa.string()),
        ("hud_cd_geoid", pa.string()),
    ]
)

BRIDGE_COUNTY_2020_2022_SCHEMA: pa.Schema = pa.schema(
    [
        ("county_fips_2020", pa.string()),
        ("county_fips_2022", pa.string()),
        ("State_Abbr", pa.string()),
        ("bitemporal_relation_type", pa.string()),
        ("ct_town_count", pa.int64()),
        ("town_share_of_2020_county", pa.float64()),
        ("voter_share_of_2020_county", pa.float64()),
    ]
)

DIM_VCU_JURISDICTION_SCHEMA: pa.Schema = pa.schema(
    [
        ("canonical_geo_id", pa.string()),
        ("State_Abbr", pa.string()),
        ("Jurisdiction_Name", pa.string()),
        ("normalized_muni_name", pa.string()),
        ("fips_10_digit", pa.string()),
        ("cousub_geoid_10", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_fips_2020", pa.string()),
        ("geo_resolution", pa.string()),
        ("vcu_admin_grain", pa.string()),
        ("is_multi_county_vcu", pa.bool_()),
        ("is_sub_county_vcu", pa.bool_()),
        ("vt_shift_quarantine_flag", pa.bool_()),
        ("first_eavs_year", pa.int64()),
        ("last_eavs_year", pa.int64()),
        ("reporting_years_csv", pa.string()),
    ]
)

_DIM_VCU_JURISDICTION_SPEC = DatasetSpec(
    dataset_id="eavs_dim_vcu_jurisdiction",
    table_name="dim_vcu_jurisdiction",
    tier=CONNECTOR_TIER,
    origin="rule",
    entity_grain=ENTITY_GRAIN,
    primary_key=("canonical_geo_id",),
    relationships=(
        RelationshipSpec(
            from_columns=("State_Abbr",),
            to_dataset="dim_state",
            to_columns=("State_Abbr",),
            relationship_type="foreignKey",
            cardinality="many_to_one",
            description="Foreign key to single-PK dim_state (56 EAVS states, DC, and territories).",
        ),
        RelationshipSpec(
            from_columns=("county_fips_2022",),
            to_dataset="dim_county_2022",
            to_columns=("county_fips_2022",),
            relationship_type="foreignKey",
            cardinality="many_to_one",
            nulls="skip",
            when_equals=("is_multi_county_vcu", False),
            description=(
                "Scoped nullable foreign key to single-PK dim_county_2022 (skips multi-county "
                "WI VCUs and statewide/territory units)."
            ),
        ),
    ),
    concept_tags={
        "canonical_geo_id": "canonical-geo-id",
        "State_Abbr": "state-abbr",
        "county_fips_2022": "county-fips-2022",
        "county_fips_2020": "county-fips-2020",
    },
    caveats=(
        "Separates NIST SP 1500-100r2 ReportingUnits / election-authority VCUs (towns, cities, "
        "townships, villages, wards, and municipal boards) from statistical county rollup "
        "containers. Multi-county WI municipalities and statewide units carry NULL "
        "county_fips_2022.",
        "vt_shift_quarantine_flag=True marks Vermont sub-county VCUs observed during cycles "
        "affected by EAC's upstream VT_S_TOWN_FIPS_SHIFT erratum (2014, 2016, 2020, 2024).",
    ),
    description=(
        "Single-PK Vote-Counting Unit (VCU) and reporting-jurisdiction dimension anchor built "
        "offline from Core eavs_geo_bridge and tracked CT town-to-Planning-Region assets "
        "(plus optional local CT crosswalk / MI COA local-unit tables when present)."
    ),
    physical_name="dim_vcu_jurisdiction.parquet",
    tags=("dimension", "anchor", "eavs", "vcu", "municipality", "bitemporal"),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    **{
        key: CORE_DATASET_SPECS[key]
        for key in (
            "dim_state",
            "dim_county_2020",
            "dim_county_2022",
            "dim_cd_118",
            "dim_cd_119",
            "dim_cd_120",
            "bridge_county_2020_2022",
        )
    },
    "dim_vcu_jurisdiction": _DIM_VCU_JURISDICTION_SPEC,
}


def default_dimensions_dir(data_dir: Path) -> Path:
    """Return canonical output directory for L2 dimension/bridge anchor Parquets."""
    return Path(data_dir).resolve() / "enriched" / "companions" / CONNECTOR_SUBDIR


def _state_ocd_id(abbr: str) -> str:
    low = abbr.lower()
    if low == "dc":
        return "ocd-division/country:us/district:dc"
    if abbr in TERRITORY_ABBRS:
        return f"ocd-division/country:us/territory:{low}"
    return f"ocd-division/country:us/state:{low}"


def _canonical_census_cd_geoid(raw: str) -> str | None:
    text = str(raw or "").strip().upper()
    if not text:
        return None
    if len(text) < 4 and text.isdigit():
        text = text.zfill(4)
    if len(text) != 4 or not text[:2].isdigit():
        return None
    st_fips, code = text[:2], text[2:]
    if st_fips in _NONVOTING_CD_STATES and code == "00":
        return f"{st_fips}98"
    if code == "ZZ" or code.isdigit():
        return f"{st_fips}{code}"
    return None


def _hud_cd_alias(census_geoid: str) -> str:
    st_fips, code = census_geoid[:2], census_geoid[2:]
    if st_fips in _NONVOTING_CD_STATES and code == "98":
        return f"{st_fips}00"
    return census_geoid


def _discover_first(roots: Sequence[Path], patterns: Sequence[str]) -> Path | None:
    for root in roots:
        if not root.is_dir():
            continue
        for pat in patterns:
            matches = sorted(p for p in root.rglob(pat) if p.is_file())
            if matches:
                return matches[0]
    return None


def state_eavs_reporting_grain(state_abbr: str) -> str:
    """Return canonical EAVS reporting grain for a state, DC, or territory."""
    abbr = str(state_abbr or "").strip().upper()
    if abbr in MUNICIPALITY_EAVS_STATES:
        return "municipality"
    if abbr in COUNTY_AND_BOARD_EAVS_STATES:
        return "county_and_board"
    if abbr in STATEWIDE_EAVS_STATES:
        return "statewide"
    if abbr in TERRITORY_ABBRS:
        return "territory_statewide"
    return "county"


def state_admin_authority_grain(state_abbr: str) -> str:
    """Return canonical election administration authority grain for a state, DC, or territory.

    Distinguishes Michigan (``"municipality_and_county"``: city & township clerks administer
    voter registration, absentee ballots, and Election Day polling places while county clerks
    handle ballot printing and canvassing, with EAVS reported at county grain) from New England
    and Wisconsin (``"municipality"``) and Illinois/Missouri (``"mixed"``).
    """
    abbr = str(state_abbr or "").strip().upper()
    if abbr in MUNICIPALITY_EAVS_STATES:
        return "municipality"
    if abbr in MUNICIPALITY_AND_COUNTY_ADMIN_STATES:
        return "municipality_and_county"
    if abbr in COUNTY_AND_BOARD_EAVS_STATES:
        return "mixed"
    if abbr in STATEWIDE_EAVS_STATES:
        return "statewide"
    if abbr in TERRITORY_ABBRS:
        return "territory_statewide"
    return "county"


def state_has_county_election_admin(state_abbr: str) -> bool:
    """Return ``True`` when counties administer elections (incl. mixed/MI county clerks)."""
    abbr = str(state_abbr or "").strip().upper()
    return abbr not in NO_COUNTY_ELECTION_ADMIN_STATES


def normalize_vcu_muni_name(name: str | None) -> str:
    """Normalize a VCU / municipal jurisdiction name into a clean uppercase matching stem.

    Strips Wisconsin county suffixes (``" - MONROE COUNTY"``, ``" - MULTIPLE COUNTIES"``),
    leading/trailing municipal type tokens (``TOWN OF``, ``CITY OF``, ``VILLAGE OF``,
    ``TOWN``, ``CITY``, ``TOWNSHIP``, ``TWP``), New Hampshire ward suffixes (``" 00"``,
    ``" 01"``, ``" WARD 1"``), and apostrophes, while canonicalizing ``SAINT`` -> ``ST`` and
    ``MOUNT`` -> ``MT``.
    """
    raw = clean_opt_str_scalar(name)
    if not raw:
        return ""
    up = raw.upper().strip()
    up = _WI_COUNTY_TRAILER_RE.sub("", up).strip()
    up = _NH_TRAILING_WARD_ZERO_RE.sub("", up).strip()
    up = _NH_TRAILING_WARD_POS_RE.sub("", up).strip()
    up = _MUNI_LEADING_TYPE_RE.sub("", up).strip()
    up = _MUNI_TRAILING_TYPE_RE.sub("", up).strip()
    up = _APOSTROPHE_RE.sub("", up)
    up = re.sub(r"\bSAINT\b", "ST", up)
    up = re.sub(r"\bMOUNT\b", "MT", up)
    up = _NON_ALNUM_RE.sub(" ", up).strip()
    return up


def _classify_vcu_admin_grain(
    state_abbr: str,
    geo_resolution: str,
    jurisdiction_name: str | None,
    *,
    explicit_type: str | None = None,
) -> str:
    """Classify a canonical VCU entity into :data:`VCU_ADMIN_GRAINS`."""
    res = (geo_resolution or "").strip().lower()
    if res == "county":
        return "county"
    if res == "statewide":
        return "statewide"
    if res == "territory_statewide":
        return "territory_statewide"
    if res == "municipal_board":
        return "municipal_board"

    if explicit_type:
        et = explicit_type.strip().lower()
        if "township" in et or et == "twp":
            return "township"
        if et == "city":
            return "city"
        if et == "village":
            return "village"
        if et == "town":
            return "town"
        if et == "ward":
            return "ward"

    up = (jurisdiction_name or "").upper().strip()
    up_core = _WI_COUNTY_TRAILER_RE.sub("", up).strip()

    if state_abbr == "NH":
        if _NH_TRAILING_WARD_POS_RE.search(up_core):
            return "ward"
        if up_core.endswith(" CITY") or up_core.startswith("CITY OF "):
            return "city"
        return "town"

    if up_core.startswith("CITY OF ") or up_core.endswith(" CITY"):
        return "city"
    if up_core.startswith("VILLAGE OF ") or up_core.endswith(" VILLAGE"):
        return "village"
    if (
        up_core.startswith("TOWNSHIP OF ")
        or up_core.startswith("CHARTER TOWNSHIP OF ")
        or up_core.endswith(" TOWNSHIP")
        or up_core.endswith(" TWP")
    ):
        return "township"
    if " WARD " in f" {up_core} " or _NH_TRAILING_WARD_POS_RE.search(up_core):
        return "ward"
    if up_core.startswith("TOWN OF ") or up_core.endswith(" TOWN"):
        return "town"
    if res in {"municipality_single_county", "multi_county"}:
        return "town"
    if state_abbr in TERRITORY_ABBRS:
        return "territory_statewide"
    if state_abbr in STATEWIDE_EAVS_STATES or "UOCAVA" in up_core or "STATEWIDE" in up_core:
        return "statewide"
    return "town"


def build_dim_state() -> pd.DataFrame:
    """Build single-PK ``dim_state`` covering all 56 EAVS states, DC, and territories."""
    rows = [
        {
            "State_Abbr": abbr,
            "state_fips": fips,
            "state_full": _STATE_FULL_NAMES[abbr],
            "ocd_id": _state_ocd_id(abbr),
            "is_territory": abbr in TERRITORY_ABBRS,
            "eavs_reporting_grain": state_eavs_reporting_grain(abbr),
            "admin_authority_grain": state_admin_authority_grain(abbr),
            "has_county_election_admin": state_has_county_election_admin(abbr),
        }
        for abbr, fips in sorted(STATE_ABBR_TO_FIPS.items())
    ]
    return apply_arrow_schema(pd.DataFrame(rows), DIM_STATE_SCHEMA)


def _load_ct_town_pairs() -> pd.DataFrame:
    if not _CT_TOWN_BRIDGE_ASSET.is_file():
        return pd.DataFrame(columns=["county_fips_2020", "county_fips_2022", "town_name"])
    df = pd.read_csv(_CT_TOWN_BRIDGE_ASSET, dtype=str)
    out = pd.DataFrame(
        {
            "county_fips_2020": df["legacy_cousub_fips"].astype(str).str.strip().str.slice(0, 5),
            "county_fips_2022": df["planning_region_fips"].astype(str).str.strip().str.zfill(5),
            "town_name": df["town_name"].astype(str).str.strip(),
        }
    )
    return out


def build_county_dimensions_and_bridge(
    data_dir: Path,
    *,
    extra_roots: Sequence[Path] = (),
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Build ``dim_county_2020``, ``dim_county_2022``, and ``bridge_county_2020_2022``."""
    base = Path(data_dir).resolve()
    search_roots = [base, *(Path(r).resolve() for r in extra_roots if Path(r).is_dir())]

    names_2020: dict[str, str] = dict(_CT_LEGACY_COUNTIES)
    names_2022: dict[str, str] = dict(_CT_PLANNING_REGIONS)
    codes_2020: set[str] = set(_CT_LEGACY_COUNTIES)
    codes_2022: set[str] = set(_CT_PLANNING_REGIONS)
    override_2020: set[str] = set()
    pair_types: dict[tuple[str, str], str] = {}

    # 1. Packaged historical overrides (Bedford City 51515->51019, Shannon SD 46113->46102, etc.)
    overrides = load_historical_overrides()
    for rec in overrides.to_dict(orient="records"):
        c20 = str(rec.get("county_fips_2020") or "").strip()
        c22 = str(rec.get("county_fips_2022") or "").strip()
        jname = str(rec.get("jurisdiction_name") or "").strip()
        if len(c20) == 5 and c20.isdigit():
            codes_2020.add(c20)
            if jname and c20 not in names_2020:
                names_2020[c20] = jname.title()
        if len(c22) == 5 and c22.isdigit():
            codes_2022.add(c22)
        if len(c20) == 5 and c20.isdigit() and len(c22) == 5 and c22.isdigit():
            if c20 != c22:
                override_2020.add(c20)
                if c20 == "51515" and c22 == "51019":
                    pair_types[(c20, c22)] = "merged_bedford"
                else:
                    pair_types[(c20, c22)] = "renamed_1to1"
            else:
                pair_types.setdefault((c20, c22), "unchanged")

    # 2. Core eavs_geo_bridge.parquet
    geo_bridge_path = base / "cleaned" / "eavs_geo_bridge.parquet"
    if geo_bridge_path.is_file():
        gb = pd.read_parquet(geo_bridge_path)
        c20_s = (
            normalize_county_fips(gb["county_fips_2020"])
            if "county_fips_2020" in gb.columns
            else pd.Series(pd.NA, index=gb.index, dtype="string")
        )
        c22_s = (
            normalize_county_fips(gb["county_fips_2022"])
            if "county_fips_2022" in gb.columns
            else pd.Series(pd.NA, index=gb.index, dtype="string")
        )
        for v20 in c20_s.dropna().unique().tolist():
            codes_2020.add(str(v20))
        for v22 in c22_s.dropna().unique().tolist():
            codes_2022.add(str(v22))
        for v20, v22 in zip(c20_s.tolist(), c22_s.tolist(), strict=True):
            if pd.isna(v20) or pd.isna(v22):
                continue
            k = (str(v20), str(v22))
            if k not in pair_types:
                if k[0] == k[1]:
                    pair_types[k] = "unchanged"
                elif k[0].startswith("09") and k[1].startswith("09"):
                    pair_types[k] = "split_m2m_ct_towns"
                else:
                    pair_types[k] = "renamed_1to1"

    # 3. Enrich county names & coverage from core external Parquets and optional crosswalks
    candidate_sources: tuple[tuple[Path | None, str, str | None], ...] = (
        (base / "external" / "county_cvap_5yr.parquet", "county_fips_2022", None),
        (base / "external" / "openfema_disasters.parquet", "county_fips_2020", None),
        (
            base / "external" / "usda_ers" / "processed" / "RUCC" / "2023.parquet",
            "county_fips",
            "jurisdiction_name",
        ),
        (
            base / "external" / "usda_ers" / "processed" / "UIC" / "2024.parquet",
            "county_fips",
            "jurisdiction_name",
        ),
        (
            _discover_first(search_roots, ("county_to_cd_vap_weights.parquet",)),
            "county_fips_2022",
            "county_name",
        ),
        (
            _discover_first(
                search_roots,
                ("rel2020_cd119_county_2020.parquet", "rel2020_cd118_county_2020.parquet"),
            ),
            "county_fips_2020",
            "county_name",
        ),
    )
    for src_path, fips_col, name_col in candidate_sources:
        if src_path is None or not src_path.is_file():
            continue
        cols_to_read = [fips_col] + ([name_col] if name_col else [])
        try:
            df = pd.read_parquet(src_path, columns=cols_to_read)
        except Exception:
            continue
        fips_norm = normalize_county_fips(df[fips_col])
        name_vals = (
            clean_opt_str(df[name_col]).tolist()
            if (name_col and name_col in df.columns)
            else [None] * len(df)
        )
        is_2020 = fips_col == "county_fips_2020"
        for code, cname in zip(fips_norm.tolist(), name_vals, strict=True):
            if pd.isna(code):
                continue
            code_s = str(code)
            if code_s[:2] not in STATE_FIPS_TO_ABBR:
                continue
            clean_cname = (
                str(cname).replace(" (part)", "").strip() if cname and not pd.isna(cname) else None
            )
            if is_2020:
                codes_2020.add(code_s)
                if clean_cname and code_s not in names_2020:
                    names_2020[code_s] = clean_cname
                if not code_s.startswith("09") and code_s not in override_2020:
                    codes_2022.add(code_s)
                    pair_types.setdefault((code_s, code_s), "unchanged")
                    if clean_cname and code_s not in names_2022:
                        names_2022[code_s] = clean_cname
            else:
                codes_2022.add(code_s)
                if clean_cname and code_s not in names_2022:
                    names_2022[code_s] = clean_cname
                if not code_s.startswith("09"):
                    codes_2020.add(code_s)
                    pair_types.setdefault((code_s, code_s), "unchanged")
                    if clean_cname and code_s not in names_2020:
                        names_2020[code_s] = clean_cname

    # 4. Exact 169-town Connecticut bitemporal bridge (legacy counties <-> Planning Regions)
    ct_towns = _load_ct_town_pairs()
    ct_pair_counts: dict[tuple[str, str], int] = {}
    ct_2020_totals: dict[str, int] = {}
    expected_ct_pairs_by_2020: dict[str, set[str]] = {}
    ct_voter_shares: dict[tuple[str, str], float] = {}
    if not ct_towns.empty:
        grouped = (
            ct_towns.groupby(["county_fips_2020", "county_fips_2022"], as_index=False)
            .size()
            .rename(columns={"size": "n"})
        )
        for rec in grouped.to_dict(orient="records"):
            k = (str(rec["county_fips_2020"]), str(rec["county_fips_2022"]))
            n = int(rec["n"])
            ct_pair_counts[k] = n
            ct_2020_totals[k[0]] = ct_2020_totals.get(k[0], 0) + n
            expected_ct_pairs_by_2020.setdefault(k[0], set()).add(k[1])
            codes_2020.add(k[0])
            codes_2022.add(k[1])
            pair_types[k] = "split_m2m_ct_towns"

    # Compute exact CT town registered-voter weights from latest Core EAVS cycle when available.
    # Require complete town & Planning-Region coverage for a given 2020 legacy county so partial
    # EAVS coverage never mixes voter shares with town shares and violates partition-of-unity.
    ts_path = base / "cleaned" / "timeseries.parquet"
    if ts_path.is_file() and geo_bridge_path.is_file():
        try:
            ts_ct = pd.read_parquet(
                ts_path, columns=["eavs_row_id", "Year", "State_Abbr", "regist_tot"]
            )
            gb_ct = pd.read_parquet(
                geo_bridge_path, columns=["eavs_row_id", "county_fips_2020", "county_fips_2022"]
            )
            ct_m = ts_ct.loc[ts_ct["State_Abbr"].astype("string").str.upper() == "CT"].merge(
                gb_ct, on="eavs_row_id", how="inner"
            )
            if not ct_m.empty:
                ct_m["Year"] = pd.to_numeric(ct_m["Year"], errors="coerce")
                ct_m["regist_tot"] = pd.to_numeric(ct_m["regist_tot"], errors="coerce")
                ct_m = ct_m.dropna(
                    subset=["Year", "county_fips_2020", "county_fips_2022", "regist_tot"]
                )
                ct_m = ct_m.loc[ct_m["regist_tot"] > 0.0]
                if not ct_m.empty:
                    latest_yr = int(ct_m["Year"].max())
                    ct_latest = ct_m.loc[ct_m["Year"] == latest_yr].copy()
                    ct_latest["county_fips_2020"] = normalize_county_fips(
                        ct_latest["county_fips_2020"]
                    )
                    ct_latest["county_fips_2022"] = normalize_county_fips(
                        ct_latest["county_fips_2022"]
                    )
                    ct_latest = ct_latest.dropna(subset=["county_fips_2020", "county_fips_2022"])
                    obs_towns_by_2020 = (
                        ct_latest.groupby("county_fips_2020")["eavs_row_id"].nunique().to_dict()
                    )
                    obs_pairs_by_2020: dict[str, set[str]] = {}
                    for c20_val, c22_val in zip(
                        ct_latest["county_fips_2020"], ct_latest["county_fips_2022"], strict=False
                    ):
                        obs_pairs_by_2020.setdefault(str(c20_val), set()).add(str(c22_val))
                    complete_ct_2020 = {
                        c20
                        for c20, exp_c22 in expected_ct_pairs_by_2020.items()
                        if obs_pairs_by_2020.get(c20) == exp_c22
                        and int(obs_towns_by_2020.get(c20, 0)) >= ct_2020_totals.get(c20, 0)
                    }
                    ct_complete = ct_latest.loc[
                        ct_latest["county_fips_2020"].isin(complete_ct_2020)
                    ]
                    if not ct_complete.empty:
                        vg = ct_complete.groupby(
                            ["county_fips_2020", "county_fips_2022"], as_index=False
                        )["regist_tot"].sum()
                        vtot = vg.groupby("county_fips_2020")["regist_tot"].transform("sum")
                        vg["vshare"] = vg["regist_tot"] / vtot
                        for rec in vg.to_dict(orient="records"):
                            ct_voter_shares[
                                (str(rec["county_fips_2020"]), str(rec["county_fips_2022"]))
                            ] = float(rec["vshare"])
        except Exception:
            pass

    # Build dim_county_2020
    rows_2020 = []
    for code in sorted(c for c in codes_2020 if len(c) == 5 and c[:2] in STATE_FIPS_TO_ABBR):
        st_fips = code[:2]
        rows_2020.append(
            {
                "county_fips_2020": code,
                "state_fips": st_fips,
                "State_Abbr": STATE_FIPS_TO_ABBR[st_fips],
                "county_name": names_2020.get(code),
                "is_ct_legacy_county": code in _CT_LEGACY_COUNTIES,
                "is_historical_override": code in override_2020,
            }
        )
    dim_2020 = apply_arrow_schema(pd.DataFrame(rows_2020), DIM_COUNTY_2020_SCHEMA)

    # Build dim_county_2022
    rows_2022 = []
    for code in sorted(c for c in codes_2022 if len(c) == 5 and c[:2] in STATE_FIPS_TO_ABBR):
        st_fips = code[:2]
        st_abbr = STATE_FIPS_TO_ABBR[st_fips]
        rows_2022.append(
            {
                "county_fips_2022": code,
                "state_fips": st_fips,
                "State_Abbr": st_abbr,
                "county_name": names_2022.get(code),
                "is_ct_planning_region": code in _CT_PLANNING_REGIONS,
                "is_statistical_county_rollup": st_abbr in MUNICIPALITY_EAVS_STATES,
                "eavs_reporting_grain": state_eavs_reporting_grain(st_abbr),
            }
        )
    dim_2022 = apply_arrow_schema(pd.DataFrame(rows_2022), DIM_COUNTY_2022_SCHEMA)

    # Build bridge_county_2020_2022
    valid_2020 = set(dim_2020["county_fips_2020"].tolist())
    valid_2022 = set(dim_2022["county_fips_2022"].tolist())
    bridge_rows = []
    for (c20, c22), rtype in sorted(pair_types.items()):
        if c20 not in valid_2020 or c22 not in valid_2022:
            continue
        town_cnt = ct_pair_counts.get((c20, c22))
        tot_2020 = ct_2020_totals.get(c20)
        town_share = (
            float(town_cnt) / float(tot_2020)
            if (town_cnt is not None and tot_2020 and tot_2020 > 0)
            else (1.0 if rtype in {"unchanged", "renamed_1to1", "merged_bedford"} else None)
        )
        voter_share = ct_voter_shares[(c20, c22)] if (c20, c22) in ct_voter_shares else town_share
        bridge_rows.append(
            {
                "county_fips_2020": c20,
                "county_fips_2022": c22,
                "State_Abbr": STATE_FIPS_TO_ABBR[c22[:2]],
                "bitemporal_relation_type": rtype,
                "ct_town_count": town_cnt,
                "town_share_of_2020_county": town_share,
                "voter_share_of_2020_county": voter_share,
            }
        )
    bridge_df = apply_arrow_schema(pd.DataFrame(bridge_rows), BRIDGE_COUNTY_2020_2022_SCHEMA)
    return dim_2020, dim_2022, bridge_df


def _extract_cousub_geoid_10(
    state_abbr: str,
    geo_resolution: str,
    canonical_geo_id: str,
    fips_10_digit: str | None,
) -> str | None:
    """Return valid 10-digit Census COUSUB/MCD GEOID when known, else ``None``."""
    if geo_resolution in {"county", "statewide", "territory_statewide", "multi_county"}:
        return None
    for cand in (fips_10_digit, canonical_geo_id):
        val = clean_opt_str_scalar(cand)
        if (
            val
            and len(val) == 10
            and val.isdigit()
            and val[:2] == STATE_ABBR_TO_FIPS.get(state_abbr)
            and val[:5] not in SYNTHETIC_COUNTY_PREFIXES
            and not val.endswith("00000")
            and geo_resolution == "municipality_single_county"
        ):
            return val
    return None


def _load_ct_town_asset_records() -> list[dict[str, str]]:
    if not _CT_TOWN_BRIDGE_ASSET.is_file():
        return []
    df = pd.read_csv(_CT_TOWN_BRIDGE_ASSET, dtype=str)
    out: list[dict[str, str]] = []
    for rec in df.to_dict(orient="records"):
        legacy = str(rec.get("legacy_cousub_fips") or "").strip().zfill(10)
        pr = str(rec.get("planning_region_fips") or "").strip().zfill(5)
        tname = str(rec.get("town_name") or "").strip()
        if len(legacy) == 10 and legacy.startswith("09") and len(pr) == 5 and pr.startswith("091"):
            out.append(
                {
                    "legacy_cousub_fips": legacy,
                    "county_fips_2020": legacy[:5],
                    "county_fips_2022": pr,
                    "town_name": tname,
                }
            )
    return out


def build_dim_vcu_jurisdiction(
    data_dir: Path,
    *,
    extra_roots: Sequence[Path] = (),
    valid_county_fips_2022: Collection[str] | None = None,
) -> pd.DataFrame:
    """Build single-PK ``dim_vcu_jurisdiction`` 100% offline from Core bridge + packaged assets.

    Uses only Core ``cleaned/eavs_geo_bridge.parquet`` and tracked
    ``eavs/assets/ct_town_planning_region_fips.csv`` in offline Tier-A runs. Optionally enriches
    CT COUSUB metadata from ``ct_town_planning_crosswalk.parquet`` and Michigan municipal units
    from ``mi_wa_va_election_coa_actuals.parquet`` when present under ``extra_roots`` (skipping
    gracefully when absent).
    """
    base = Path(data_dir).resolve()
    search_roots = [base, *(Path(r).resolve() for r in extra_roots if Path(r).is_dir())]
    valid_c22 = set(valid_county_fips_2022) if valid_county_fips_2022 is not None else None

    ct_asset_rows = _load_ct_town_asset_records()
    ct_by_legacy: dict[str, dict[str, str]] = {r["legacy_cousub_fips"]: r for r in ct_asset_rows}

    # Optional enrichment: ct_town_planning_crosswalk.parquet (gracefully skipped when absent).
    ct_cw_path = _discover_first(search_roots, ("ct_town_planning_crosswalk.parquet",))
    ct_cw_by_legacy: dict[str, dict[str, str]] = {}
    if ct_cw_path is not None:
        try:
            ct_cw = pd.read_parquet(ct_cw_path)
            for rec in ct_cw.to_dict(orient="records"):
                legacy = clean_opt_str_scalar(rec.get("town_fips_2020") or rec.get("ct_town_fips"))
                pr = clean_opt_str_scalar(rec.get("county_fips_2022"))
                c20 = clean_opt_str_scalar(rec.get("county_fips_2020"))
                tname = clean_opt_str_scalar(rec.get("town_name"))
                if legacy and len(legacy) == 10 and legacy.startswith("09"):
                    ct_cw_by_legacy[legacy] = {
                        "county_fips_2022": pr or "",
                        "county_fips_2020": c20 or legacy[:5],
                        "town_name": tname or "",
                    }
        except Exception:
            pass

    records: dict[str, dict[str, Any]] = {}

    geo_bridge_path = base / "cleaned" / "eavs_geo_bridge.parquet"
    if geo_bridge_path.is_file():
        gb = pd.read_parquet(geo_bridge_path)
        if not gb.empty:
            work = gb.copy()
            if "State_Abbr" not in work.columns:
                work["State_Abbr"] = pd.Series(pd.NA, index=work.index, dtype="string")
            work["State_Abbr"] = normalize_state_abbr(work["State_Abbr"])
            work["_yr"] = (
                pd.to_numeric(work["Year"], errors="coerce").astype("Int64")
                if "Year" in work.columns
                else pd.Series(pd.NA, index=work.index, dtype="Int64")
            )
            work["_c22"] = (
                normalize_county_fips(work["county_fips_2022"])
                if "county_fips_2022" in work.columns
                else pd.Series(pd.NA, index=work.index, dtype="string")
            )
            work["_c20"] = (
                normalize_county_fips(work["county_fips_2020"])
                if "county_fips_2020" in work.columns
                else pd.Series(pd.NA, index=work.index, dtype="string")
            )
            work["_fips"] = (
                clean_opt_str(work["FIPSCode"])
                if "FIPSCode" in work.columns
                else pd.Series(pd.NA, index=work.index, dtype="string")
            )
            work["_jname"] = (
                clean_opt_str(work["Jurisdiction_Name"])
                if "Jurisdiction_Name" in work.columns
                else pd.Series(pd.NA, index=work.index, dtype="string")
            )
            if "canonical_geo_id" in work.columns:
                work["_cid"] = clean_opt_str(work["canonical_geo_id"])
            else:
                # Minimal synthetic geo-bridge fallback when canonical_geo_id is absent.
                fallback_cid = work["_c22"].fillna(work["_fips"])
                if "eavs_row_id" in work.columns:
                    fallback_cid = fallback_cid.fillna(clean_opt_str(work["eavs_row_id"]))
                work["_cid"] = fallback_cid

            if "geo_resolution" in work.columns:
                work["_res"] = clean_opt_str(work["geo_resolution"]).str.lower()
            else:
                work["_res"] = pd.Series(
                    ["county" if pd.notna(c22) else "unmapped" for c22 in work["_c22"].tolist()],
                    index=work.index,
                    dtype="string",
                )

            work = work.loc[work["_cid"].notna() & work["State_Abbr"].notna()].copy()
            work = work.sort_values(["_cid", "_yr"], kind="mergesort", na_position="first")

            for cid_raw, grp in work.groupby("_cid", sort=True):
                cid = str(cid_raw).strip()
                last = grp.iloc[-1]
                st = str(last["State_Abbr"]).strip().upper()
                if st not in STATE_ABBR_TO_FIPS:
                    continue
                res = clean_opt_str_scalar(last["_res"]) or "unmapped"
                jname = clean_opt_str_scalar(last["_jname"])
                if not jname:
                    non_null_names = grp["_jname"].dropna()
                    jname = str(non_null_names.iloc[-1]) if not non_null_names.empty else None
                fips_raw = clean_opt_str_scalar(last["_fips"])
                if not fips_raw:
                    non_null_fips = grp["_fips"].dropna()
                    fips_raw = str(non_null_fips.iloc[-1]) if not non_null_fips.empty else None

                is_multi = res == "multi_county"
                is_sub = res in {"municipality_single_county", "multi_county", "municipal_board"}
                if is_multi or res in {"statewide", "territory_statewide"}:
                    c22 = None
                    c20 = None
                else:
                    c22 = clean_opt_str_scalar(last["_c22"])
                    if not c22:
                        nn_c22 = grp["_c22"].dropna()
                        c22 = str(nn_c22.iloc[-1]) if not nn_c22.empty else None
                    c20 = clean_opt_str_scalar(last["_c20"])
                    if not c20:
                        nn_c20 = grp["_c20"].dropna()
                        c20 = str(nn_c20.iloc[-1]) if not nn_c20.empty else None

                # Enrich CT rows from packaged asset & optional crosswalk when available.
                if st == "CT" and cid in ct_by_legacy:
                    asset_rec = ct_by_legacy[cid]
                    c22 = c22 or asset_rec["county_fips_2022"]
                    c20 = c20 or asset_rec["county_fips_2020"]
                    jname = jname or f"{asset_rec['town_name'].upper()} TOWN"
                    fips_raw = fips_raw or cid
                if st == "CT" and cid in ct_cw_by_legacy:
                    cw_rec = ct_cw_by_legacy[cid]
                    c22 = c22 or (cw_rec["county_fips_2022"] or None)
                    c20 = c20 or (cw_rec["county_fips_2020"] or None)

                if c22 is not None and valid_c22 is not None and c22 not in valid_c22:
                    c22 = None

                years_obs = sorted({int(v) for v in grp["_yr"].dropna().tolist()})
                first_yr = years_obs[0] if years_obs else None
                last_yr = years_obs[-1] if years_obs else None
                years_csv = ",".join(str(y) for y in years_obs)

                vt_quarantine = (
                    st == "VT"
                    and is_sub
                    and (bool(set(years_obs) & VT_SHIFT_ERRATUM_YEARS) if years_obs else True)
                )
                cousub10 = _extract_cousub_geoid_10(st, res, cid, fips_raw)
                norm_muni = normalize_vcu_muni_name(jname) or None
                admin_grain = _classify_vcu_admin_grain(st, res, jname)

                records[cid] = {
                    "canonical_geo_id": cid,
                    "State_Abbr": st,
                    "Jurisdiction_Name": jname,
                    "normalized_muni_name": norm_muni,
                    "fips_10_digit": fips_raw,
                    "cousub_geoid_10": cousub10,
                    "county_fips_2022": c22,
                    "county_fips_2020": c20,
                    "geo_resolution": res,
                    "vcu_admin_grain": admin_grain,
                    "is_multi_county_vcu": is_multi,
                    "is_sub_county_vcu": is_sub,
                    "vt_shift_quarantine_flag": vt_quarantine,
                    "first_eavs_year": first_yr,
                    "last_eavs_year": last_yr,
                    "reporting_years_csv": years_csv,
                }

    # Ensure all 169 CT towns from tracked asset are always represented offline (even on minimal
    # or empty data_dir builds where CT rows were absent from eavs_geo_bridge.parquet).
    has_ct_sub = any(r["State_Abbr"] == "CT" and r["is_sub_county_vcu"] for r in records.values())
    if not has_ct_sub:
        for ct_rec in ct_asset_rows:
            cid = ct_rec["legacy_cousub_fips"]
            if cid in records:
                continue
            c22 = ct_rec["county_fips_2022"]
            if valid_c22 is not None and c22 not in valid_c22:
                c22 = None
            jname = f"{ct_rec['town_name'].upper()} TOWN"
            records[cid] = {
                "canonical_geo_id": cid,
                "State_Abbr": "CT",
                "Jurisdiction_Name": jname,
                "normalized_muni_name": normalize_vcu_muni_name(jname) or None,
                "fips_10_digit": cid,
                "cousub_geoid_10": cid,
                "county_fips_2022": c22,
                "county_fips_2020": ct_rec["county_fips_2020"],
                "geo_resolution": "municipality_single_county",
                "vcu_admin_grain": "town",
                "is_multi_county_vcu": False,
                "is_sub_county_vcu": True,
                "vt_shift_quarantine_flag": False,
                "first_eavs_year": None,
                "last_eavs_year": None,
                "reporting_years_csv": "",
            }

    # Optional enrichment: MI local election authorities from mi_wa_va_election_coa_actuals.parquet
    # (gracefully skipped in offline Tier-A runs when absent).
    mi_coa_path = _discover_first(search_roots, ("mi_wa_va_election_coa_actuals.parquet",))
    if mi_coa_path is not None:
        try:
            mi_df = pd.read_parquet(
                mi_coa_path,
                columns=[
                    "State_Abbr",
                    "county_fips_2022",
                    "county_fips_2020",
                    "jurisdiction_id",
                    "jurisdiction_name",
                    "jurisdiction_type",
                ],
            )
            mi_df["State_Abbr"] = normalize_state_abbr(mi_df["State_Abbr"])
            mi_df = mi_df.loc[mi_df["State_Abbr"] == "MI"].copy()
            if not mi_df.empty:
                mi_df["jurisdiction_type_low"] = (
                    clean_opt_str(mi_df["jurisdiction_type"]).str.lower().fillna("")
                )
                mi_sub = mi_df.loc[
                    mi_df["jurisdiction_type_low"].isin(
                        {"city", "township", "charter_township", "village"}
                    )
                ].drop_duplicates(subset=["jurisdiction_id"], keep="last")
                for rec in mi_sub.to_dict(orient="records"):
                    jid = clean_opt_str_scalar(rec.get("jurisdiction_id"))
                    jname = clean_opt_str_scalar(rec.get("jurisdiction_name"))
                    c22 = clean_opt_str_scalar(rec.get("county_fips_2022"))
                    c20 = clean_opt_str_scalar(rec.get("county_fips_2020"))
                    jtype = clean_opt_str_scalar(rec.get("jurisdiction_type_low"))
                    if not jid or not jname:
                        continue
                    cid = f"MI_COA_{jid}"
                    if cid in records:
                        continue
                    if c22 and (len(c22) != 5 or not c22.isdigit()):
                        c22 = None
                    if c22 is not None and valid_c22 is not None and c22 not in valid_c22:
                        c22 = None
                    if c20 and (len(c20) != 5 or not c20.isdigit()):
                        c20 = None
                    records[cid] = {
                        "canonical_geo_id": cid,
                        "State_Abbr": "MI",
                        "Jurisdiction_Name": jname,
                        "normalized_muni_name": normalize_vcu_muni_name(jname) or None,
                        "fips_10_digit": None,
                        "cousub_geoid_10": None,
                        "county_fips_2022": c22,
                        "county_fips_2020": c20,
                        "geo_resolution": "municipality_single_county",
                        "vcu_admin_grain": _classify_vcu_admin_grain(
                            "MI", "municipality_single_county", jname, explicit_type=jtype
                        ),
                        "is_multi_county_vcu": False,
                        "is_sub_county_vcu": True,
                        "vt_shift_quarantine_flag": False,
                        "first_eavs_year": None,
                        "last_eavs_year": None,
                        "reporting_years_csv": "",
                    }
        except Exception:
            pass

    rows = [records[k] for k in sorted(records)]
    return apply_arrow_schema(pd.DataFrame(rows), DIM_VCU_JURISDICTION_SCHEMA)


def build_vcu_name_lookup(dim_vcu_df: pd.DataFrame) -> dict[tuple[str, str], str]:
    """Build strictly 1:1 unambiguous ``(State_Abbr, normalized_muni_name) -> county_fips_2022``.

    Designed for deterministic municipal matching in IRS 990 grants
    (``resolve_irs990_county_fips``) and Maine absentee summaries
    (``clean_me_absentee_summary_frame``). Excludes multi-county VCUs, statewide/territory
    units, county-level rows, and any municipal name that maps to more than one county within
    the same state.
    """
    if dim_vcu_df.empty:
        return {}

    lookup: dict[tuple[str, str], str] = {}
    ambiguous: set[tuple[str, str]] = set()
    has_norm = "normalized_muni_name" in dim_vcu_df.columns
    has_jname = "Jurisdiction_Name" in dim_vcu_df.columns
    has_sub = "is_sub_county_vcu" in dim_vcu_df.columns
    has_multi = "is_multi_county_vcu" in dim_vcu_df.columns
    has_res = "geo_resolution" in dim_vcu_df.columns

    for row in dim_vcu_df.itertuples(index=False):
        if has_multi and bool(getattr(row, "is_multi_county_vcu", False)):
            continue
        if has_sub and not bool(getattr(row, "is_sub_county_vcu", True)):
            continue
        if has_res:
            res = (clean_opt_str_scalar(getattr(row, "geo_resolution", None)) or "").lower()
            if res in {"county", "multi_county", "statewide", "territory_statewide"}:
                continue

        st = clean_opt_str_scalar(getattr(row, "State_Abbr", None))
        c22 = clean_opt_str_scalar(getattr(row, "county_fips_2022", None))
        if not st or not c22 or len(c22) != 5 or not c22.isdigit():
            continue
        st_up = st.upper()

        norm = (
            clean_opt_str_scalar(getattr(row, "normalized_muni_name", None)) if has_norm else None
        )
        if not norm and has_jname:
            norm = normalize_vcu_muni_name(getattr(row, "Jurisdiction_Name", None))
        if not norm:
            continue

        key = (st_up, norm.upper())
        if key in ambiguous:
            continue
        prev = lookup.get(key)
        if prev is not None and prev != c22:
            del lookup[key]
            ambiguous.add(key)
        else:
            lookup[key] = c22
    return lookup


def _seed_statutory_cd_records(col_key: str) -> dict[str, dict[str, Any]]:
    """Seed canonical 2020-apportionment congressional districts (435 voting + 6 non-voting)."""
    records: dict[str, dict[str, Any]] = {}
    for st_fips, seat_count in sorted(_APPORTIONMENT_2020_SEATS.items()):
        abbr = STATE_FIPS_TO_ABBR[st_fips]
        state_full = _STATE_FULL_NAMES[abbr]
        if seat_count == 1:
            canon = f"{st_fips}00"
            records[canon] = {
                col_key: canon,
                "State_Abbr": abbr,
                "state_fips": st_fips,
                "cd_code": "00",
                "cd_name": f"Congressional District (at Large), {state_full}",
                "hud_cd_geoid": _hud_cd_alias(canon),
            }
        else:
            for district_num in range(1, seat_count + 1):
                code = f"{district_num:02d}"
                canon = f"{st_fips}{code}"
                records[canon] = {
                    col_key: canon,
                    "State_Abbr": abbr,
                    "state_fips": st_fips,
                    "cd_code": code,
                    "cd_name": f"Congressional District {district_num}, {state_full}",
                    "hud_cd_geoid": _hud_cd_alias(canon),
                }
    for st_fips, title in sorted(_NONVOTING_DELEGATE_DISTRICTS.items()):
        abbr = STATE_FIPS_TO_ABBR[st_fips]
        state_full = _STATE_FULL_NAMES[abbr]
        canon = f"{st_fips}98"
        records[canon] = {
            col_key: canon,
            "State_Abbr": abbr,
            "state_fips": st_fips,
            "cd_code": "98",
            "cd_name": f"{title}, {state_full}",
            "hud_cd_geoid": _hud_cd_alias(canon),
        }
    return records


def build_cd_dimension(
    congress: int,
    data_dir: Path,
    *,
    extra_roots: Sequence[Path] = (),
) -> pd.DataFrame:
    """Build single-PK ``dim_cd_118``, ``dim_cd_119``, or ``dim_cd_120`` from statutory 441 CDs."""
    if congress not in (118, 119, 120):
        raise ValueError(f"Unsupported congress for CD dimension: {congress!r}")
    col_key = f"cd_geoid_{congress}"
    schema_map = {118: DIM_CD_118_SCHEMA, 119: DIM_CD_119_SCHEMA, 120: DIM_CD_120_SCHEMA}
    schema = schema_map[congress]
    base = Path(data_dir).resolve()
    search_roots = [base, *(Path(r).resolve() for r in extra_roots if Path(r).is_dir())]

    records: dict[str, dict[str, Any]] = _seed_statutory_cd_records(col_key)
    seeded_keys: frozenset[str] = frozenset(records.keys())
    enriched_names: set[str] = set()

    def _ingest_frame(df: pd.DataFrame, cd_col: str, name_col: str | None) -> None:
        if df.empty or cd_col not in df.columns:
            return
        names = (
            clean_opt_str(df[name_col]).tolist()
            if (name_col and name_col in df.columns)
            else [None] * len(df)
        )
        for raw_cd, cname in zip(df[cd_col].tolist(), names, strict=True):
            canon = _canonical_census_cd_geoid(str(raw_cd) if not pd.isna(raw_cd) else "")
            if canon is None or canon.endswith("ZZ") or canon not in seeded_keys:
                continue
            st_fips = canon[:2]
            if st_fips not in STATE_FIPS_TO_ABBR:
                continue
            rec = records[canon]
            clean_name = str(cname).strip() if cname and not pd.isna(cname) else None
            if clean_name and canon not in enriched_names:
                state_full = _STATE_FULL_NAMES[STATE_FIPS_TO_ABBR[st_fips]]
                if state_full.lower() not in clean_name.lower():
                    clean_name = f"{clean_name}, {state_full}"
                rec["cd_name"] = clean_name
                enriched_names.add(canon)

    # Prefer block-VAP crosswalk, then Census rel2020 county-CD crosswalks.
    vap_path = _discover_first(search_roots, ("county_to_cd_vap_weights.parquet",))
    if vap_path is not None:
        vdf = pd.read_parquet(vap_path)
        if "congress" in vdf.columns:
            vdf = vdf.loc[pd.to_numeric(vdf["congress"], errors="coerce") == congress]
        _ingest_frame(vdf, "cd_geoid", "cd_name")

    rel_patterns = (
        ("rel2020_cd118_county_2020.parquet",)
        if congress == 118
        else (
            ("rel2020_cd120_county_2022.parquet", "rel2020_cd120_county_2020.parquet")
            if congress == 120
            else ("rel2020_cd119_county_2022.parquet", "rel2020_cd119_county_2020.parquet")
        )
    )
    for pat in rel_patterns:
        rpath = _discover_first(search_roots, (pat,))
        if rpath is not None:
            rdf = pd.read_parquet(rpath)
            cd_col = col_key if col_key in rdf.columns else "cd_geoid"
            _ingest_frame(rdf, cd_col, "cd_name")

    # Normalize State_Abbr strictly to canonical 56 EAVS units
    rows = [records[k] for k in sorted(records)]
    df_out = apply_arrow_schema(pd.DataFrame(rows), schema)
    if not df_out.empty:
        df_out["State_Abbr"] = normalize_state_abbr(df_out["State_Abbr"])
    return df_out


def build_all_dimensions(
    data_dir: Path | None = None,
    *,
    extra_roots: Sequence[Path] = (),
    out_dir: Path | None = None,
    verify_odcs: bool = True,
) -> dict[str, dict[str, Any]]:
    """Build all 8 L2 dimension & bitemporal bridge anchor Parquets with receipts & ODCS checks."""
    base = (resolve_data_dir() if data_dir is None else Path(data_dir)).resolve()
    target_dir = default_dimensions_dir(base) if out_dir is None else Path(out_dir).resolve()
    target_dir.mkdir(parents=True, exist_ok=True)

    dim_state = build_dim_state()
    dim_2020, dim_2022, bridge_df = build_county_dimensions_and_bridge(
        base, extra_roots=extra_roots
    )
    dim_cd118 = build_cd_dimension(118, base, extra_roots=extra_roots)
    dim_cd119 = build_cd_dimension(119, base, extra_roots=extra_roots)
    dim_cd120 = build_cd_dimension(120, base, extra_roots=extra_roots)
    valid_c22 = set(dim_2022["county_fips_2022"].dropna().astype(str).tolist())
    dim_vcu = build_dim_vcu_jurisdiction(
        base, extra_roots=extra_roots, valid_county_fips_2022=valid_c22
    )

    frames: tuple[tuple[str, pd.DataFrame], ...] = (
        ("dim_state", dim_state),
        ("dim_county_2020", dim_2020),
        ("dim_county_2022", dim_2022),
        ("dim_cd_118", dim_cd118),
        ("dim_cd_119", dim_cd119),
        ("dim_cd_120", dim_cd120),
        ("bridge_county_2020_2022", bridge_df),
        ("dim_vcu_jurisdiction", dim_vcu),
    )

    results: dict[str, dict[str, Any]] = {}
    for key, df in frames:
        spec = DATASET_SPECS[key]
        pq_path, rec_path = write_parquet_with_receipt(
            df,
            target_dir / (spec.physical_name or f"{spec.table_name}.parquet"),
            source_urls=["local://eavs_geo_bridge+packaged_assets"],
            entity_grain=ENTITY_GRAIN,
            tier=CONNECTOR_TIER,
        )
        if verify_odcs:
            contract = build_odcs_contract_from_parquet(pq_path, spec)
            assert_odcs_arrow_parity(pq_path, contract)
        results[key] = {
            "parquet_path": pq_path,
            "receipt_path": rec_path,
            "row_count": len(df),
            "col_count": len(df.columns),
        }
        logger.info(f"Built {key}: {pq_path} ({len(df):,} rows, {len(df.columns)} cols)")

    logger.success(f"Built {len(frames)} L2 dimension/bridge anchor table(s) -> {target_dir}")
    return results


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Build L2 single-PK dimension anchors and bitemporal county bridge Parquets."
    )
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument("--extra-root", dest="extra_roots", action="append", type=Path, default=[])
    parser.add_argument("--out-dir", type=Path, default=None)
    return parser


def main(argv: Sequence[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    build_all_dimensions(
        data_dir=args.data_dir,
        extra_roots=tuple(args.extra_roots or ()),
        out_dir=args.out_dir,
    )


if __name__ == "__main__":
    main()
