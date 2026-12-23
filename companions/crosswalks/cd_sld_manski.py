"""Zero-key Census rel2020 CD118/CD119 crosswalks, CT town bridge, and Manski bounds engine.

Tier A (`voter_aggregate`) zero-key connector downloading official Census Bureau 2020
pipe-delimited relationship files from ``https://www2.census.gov/geo/docs/maps-data/data/rel2020/``:
- ``cd-sld/tab20_cd11920_county20_natl.txt`` (119th Congress <-> 2020 Counties)
- ``cd-sld/tab20_cd11820_county20_natl.txt`` (118th Congress <-> 2020 Counties)
- ``cd-sld/tab20_cd11920_aiannh20_natl.txt`` (119th Congress <-> Tribal AIANNH areas)
- ``cd-sld/tab20_cd11920_cousub20_natl.txt`` (119th Congress <-> County Subdivisions / CT towns)

Key methodological capabilities:
1. **Connecticut Bitemporal Town Bridge:** Census ``rel2020`` county files retain CT's 8
   legacy counties (``09001-09015``), whereas 2022+ ACS / ERS / HUD use CT's 9 Planning
   Regions (``09110-09190``). Joining CT's 169 towns in ``tab20_cd11920_cousub20_natl.txt``
   against ``eavs/assets/ct_town_planning_region_fips.csv`` maps every CT town and CD119
   segment cleanly onto BOTH ``county_fips_2020`` and ``county_fips_2022`` without ever
   asserting false ``owl:sameAs`` county identity.
2. **Sharp Manski / Duncan-Davis Ecological Bounds Engine (:func:`aggregate_county_to_cd_manski`):**
   Naive proportional allocation of county election statistics into split congressional
   districts introduces severe ecological fallacy. For every CD, this engine computes
   ``exact_share`` (fraction of district land/population/voters inside single-CD unsplit
   counties) and exact sharp **Manski ``[cd_metric_lower, cd_metric_upper]`` bounds**
   alongside ``cd_metric_weighted_est``, ``requires_manski_bounds`` (``exact_share < 0.50``),
   and ``cd_metric_point_safe`` (suppressed to ``NaN`` whenever any county is split).
"""

from __future__ import annotations

import argparse
from collections.abc import Collection, Mapping, Sequence
import csv
import json
from pathlib import Path
import re
from typing import Any, Literal

import httpx
from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa

from companions.common import (
    ConnectorTier,
    EntityGrain,
    fetch_with_content_guard,
    normalize_county_fips,
    normalize_state_abbr,
    paths_for,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from eavs.fips import STATE_FIPS_TO_ABBR, load_ct_planning_region_map
from eavs.io import apply_arrow_schema, clean_opt_str, clean_opt_str_scalar

CONNECTOR_NAME: str = "crosswalks_cd_sld_manski"
CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "crosswalks/cd_sld_manski"

CENSUS_REL2020_BASE_URL: str = "https://www2.census.gov/geo/docs/maps-data/data/rel2020/cd-sld"
CD119_COUNTY_URL: str = f"{CENSUS_REL2020_BASE_URL}/tab20_cd11920_county20_natl.txt"
CD118_COUNTY_URL: str = f"{CENSUS_REL2020_BASE_URL}/tab20_cd11820_county20_natl.txt"
CD119_AIANNH_URL: str = f"{CENSUS_REL2020_BASE_URL}/tab20_cd11920_aiannh20_natl.txt"
CD119_COUSUB_URL: str = f"{CENSUS_REL2020_BASE_URL}/tab20_cd11920_cousub20_natl.txt"
CD119_COUSUB_CT_URL: str = f"{CENSUS_REL2020_BASE_URL}/tab20_cd11920_cousub20_st09.txt"

REL2020_URLS: dict[str, str] = {
    "cd119_county": CD119_COUNTY_URL,
    "cd118_county": CD118_COUNTY_URL,
    "cd119_aiannh": CD119_AIANNH_URL,
    "cd119_cousub": CD119_COUSUB_URL,
}

DEFAULT_EXACT_SHARE_THRESHOLD: float = 0.50

WEIGHT_BASIS_VCU_BLOCK_VAP_2020: str = "vcu_block_vap_2020"
WEIGHT_BASIS_PRECINCT_BLOCK_NLCD_2020: str = "precinct_block_vap_nlcd_2020"
WEIGHT_BASIS_BLOCK_VAP_2020: str = "block_vap_2020"
WEIGHT_BASIS_POP_2020_GEOCORR: str = "pop_2020_geocorr"
WEIGHT_BASIS_AREALAND_2020_FALLBACK: str = "arealand_2020_fallback"
WEIGHT_BASIS_STATEWIDE_AT_LARGE: str = "statewide_at_large"

VCU_CD_STATES: frozenset[str] = frozenset({"CT", "MA", "ME", "NH", "RI", "VT", "WI"})
VALID_CD_AGGREGATION_GRAINS: frozenset[str] = frozenset(
    {"precinct", "vcu_town", "county", "statewide_at_large"}
)

VALID_MANSKI_AGGREGATION_MODES: frozenset[str] = frozenset(
    {"rate_from_counts", "bounded_rate", "count"}
)

_SHARE_COL_PRIORITY: tuple[tuple[str, str, str], ...] = (
    ("geo_to_cd_vap_share", "vap20", WEIGHT_BASIS_VCU_BLOCK_VAP_2020),
    ("precinct_block_vap_share_in_cd", "vap20", WEIGHT_BASIS_PRECINCT_BLOCK_NLCD_2020),
    ("county_vap_share_in_cd", "vap20", WEIGHT_BASIS_BLOCK_VAP_2020),
    ("afact_county_to_cd", "pop20", WEIGHT_BASIS_POP_2020_GEOCORR),
    ("county_land_share_in_cd", "arealand_part", WEIGHT_BASIS_AREALAND_2020_FALLBACK),
)
_SHARE_COL_TO_BASIS: dict[str, str] = {
    share_col: basis for share_col, _part_col, basis in _SHARE_COL_PRIORITY
}
_SHARE_COL_TO_PART_WEIGHT: dict[str, str] = {
    share_col: part_col for share_col, part_col, _basis in _SHARE_COL_PRIORITY
}

# Statutory 21-A M.R.S. section 1206 (P.L. 2021, ch. 488) split of Kennebec County (23011)
# across Maine's two Congressional Districts (unchanged across 118th, 119th, and 120th Congresses).
# Used strictly when Maine pbw files carry Maine SOS numeric codes rather than 10-digit Census
# COUSUBs AND pbw confirms 23011 splits cleanly across 2301/2302 with zero split precincts.
_ME_KENNEBEC_STATUTORY_CD: dict[str, str] = {
    "2301100590": "2301",  # ALBION
    "2301102100": "2302",  # AUGUSTA
    "2301104020": "2302",  # BELGRADE
    "2301104475": "2301",  # BENTON
    "2301112350": "2302",  # CHELSEA
    "2301112735": "2301",  # CHINA
    "2301113470": "2301",  # CLINTON
    "2301124670": "2302",  # FARMINGDALE
    "2301124950": "2302",  # FAYETTE
    "2301127085": "2302",  # GARDINER
    "2301130550": "2302",  # HALLOWELL
    "2301140175": "2301",  # LITCHFIELD
    "2301143080": "2302",  # MANCHESTER
    "2301146405": "2302",  # MONMOUTH
    "2301147770": "2302",  # MOUNT VERNON
    "2301154560": "2302",  # OAKLAND
    "2301159110": "2301",  # PITTSTON
    "2301161700": "2302",  # RANDOLPH
    "2301162190": "2302",  # READFIELD
    "2301163835": "2302",  # ROME
    "2301168385": "2302",  # SIDNEY
    "2301178745": "2301",  # VASSALBORO
    "2301179025": "2302",  # VIENNA
    "2301180740": "2301",  # WATERVILLE
    "2301180880": "2302",  # WAYNE
    "2301182945": "2301",  # WEST GARDINER
    "2301186165": "2301",  # WINDSOR
    "2301186515": "2301",  # WINSLOW
    "2301186970": "2302",  # WINTHROP
}

_DAS_SMALL_AREA_VAP_THRESHOLD: float = 500.0

CD_COUNTY_2020_SCHEMA: pa.Schema = pa.schema(
    [
        ("congress", pa.int64()),
        ("cd_geoid", pa.string()),
        ("cd_name", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_fips_2020", pa.string()),
        ("county_name", pa.string()),
        ("arealand_cd", pa.int64()),
        ("areawater_cd", pa.int64()),
        ("arealand_county", pa.int64()),
        ("areawater_county", pa.int64()),
        ("arealand_part", pa.int64()),
        ("areawater_part", pa.int64()),
        ("county_land_share_in_cd", pa.float64()),
        ("cd_land_share_from_county", pa.float64()),
        ("county_cd_count", pa.int64()),
        ("is_split_county", pa.bool_()),
        ("cd_exact_land_share", pa.float64()),
        ("requires_manski_bounds", pa.bool_()),
    ]
)

CD_COUNTY_2022_SCHEMA: pa.Schema = pa.schema(
    [
        ("congress", pa.int64()),
        ("cd_geoid_119", pa.string()),
        ("cd_name", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("via_ct_town_bridge", pa.bool_()),
        ("arealand_cd", pa.int64()),
        ("areawater_cd", pa.int64()),
        ("arealand_county", pa.int64()),
        ("areawater_county", pa.int64()),
        ("arealand_part", pa.int64()),
        ("areawater_part", pa.int64()),
        ("county_land_share_in_cd", pa.float64()),
        ("cd_land_share_from_county", pa.float64()),
        ("county_cd_count", pa.int64()),
        ("is_split_county", pa.bool_()),
        ("cd_exact_land_share", pa.float64()),
        ("requires_manski_bounds", pa.bool_()),
    ]
)

CT_CD119_TOWN_BRIDGE_SCHEMA: pa.Schema = pa.schema(
    [
        ("congress", pa.int64()),
        ("cd_geoid_119", pa.string()),
        ("cd_name", pa.string()),
        ("State_Abbr", pa.string()),
        ("ct_town_fips", pa.string()),
        ("town_name", pa.string()),
        ("county_fips_2020", pa.string()),
        ("county_fips_2022", pa.string()),
        ("arealand_cd", pa.int64()),
        ("arealand_cousub", pa.int64()),
        ("arealand_part", pa.int64()),
        ("areawater_part", pa.int64()),
        ("town_land_share_in_cd", pa.float64()),
        ("cd_land_share_from_town", pa.float64()),
    ]
)

CD119_AIANNH_SCHEMA: pa.Schema = pa.schema(
    [
        ("congress", pa.int64()),
        ("cd_geoid_119", pa.string()),
        ("cd_name", pa.string()),
        ("State_Abbr", pa.string()),
        ("aiannh_geoid", pa.string()),
        ("aiannh_name", pa.string()),
        ("arealand_cd", pa.int64()),
        ("arealand_aiannh", pa.int64()),
        ("arealand_part", pa.int64()),
        ("areawater_part", pa.int64()),
        ("aiannh_land_share_in_cd", pa.float64()),
        ("cd_land_share_from_aiannh", pa.float64()),
    ]
)

MANSKI_AGG_SCHEMA: pa.Schema = pa.schema(
    [
        ("cd_geoid", pa.string()),
        ("State_Abbr", pa.string()),
        ("metric_name", pa.string()),
        ("aggregation_mode", pa.string()),
        ("weight_basis", pa.string()),
        ("n_counties_total", pa.int64()),
        ("n_unsplit_counties", pa.int64()),
        ("n_split_counties", pa.int64()),
        ("exact_share", pa.float64()),
        ("has_split_counties", pa.bool_()),
        ("requires_manski_bounds", pa.bool_()),
        ("cd_metric_lower", pa.float64()),
        ("cd_metric_weighted_est", pa.float64()),
        ("cd_metric_upper", pa.float64()),
        ("manski_bound_width", pa.float64()),
        ("cd_denom_weighted_est", pa.float64()),
        ("cd_metric_point_safe", pa.float64()),
    ]
)

MANSKI_GEO_AGG_SCHEMA: pa.Schema = pa.schema(
    [
        *MANSKI_AGG_SCHEMA,
        ("cd_aggregation_grain", pa.string()),
        ("vcu_unit_count", pa.int64()),
        ("das_small_area_risk_flag", pa.bool_()),
    ]
)

VCU_CD_VAP_WEIGHTS_SCHEMA: pa.Schema = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("canonical_geo_id", pa.string()),
        ("cd_geoid", pa.string()),
        ("vap20", pa.float64()),
        ("total_vap", pa.float64()),
        ("geo_to_cd_vap_share", pa.float64()),
        ("cd_vap_share_from_geo", pa.float64()),
        ("geo_cd_count", pa.int64()),
        ("is_split_geo", pa.bool_()),
        ("das_small_area_risk_flag", pa.bool_()),
        ("weight_basis", pa.string()),
    ]
)

_DIM_STATE_REL = RelationshipSpec(
    from_columns=("State_Abbr",),
    to_dataset="dim_state",
    to_columns=("State_Abbr",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="Foreign key to single-PK dim_state.",
)
_DIM_COUNTY_2020_REL = RelationshipSpec(
    from_columns=("county_fips_2020",),
    to_dataset="dim_county_2020",
    to_columns=("county_fips_2020",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="Foreign key to single-PK dim_county_2020.",
)
_DIM_COUNTY_2022_REL = RelationshipSpec(
    from_columns=("county_fips_2022",),
    to_dataset="dim_county_2022",
    to_columns=("county_fips_2022",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="Foreign key to single-PK dim_county_2022.",
)
_DIM_CD118_REL = RelationshipSpec(
    from_columns=("cd_geoid",),
    to_dataset="dim_cd_118",
    to_columns=("cd_geoid_118",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="Foreign key to single-PK dim_cd_118.",
)
_DIM_CD119_GENERIC_REL = RelationshipSpec(
    from_columns=("cd_geoid",),
    to_dataset="dim_cd_119",
    to_columns=("cd_geoid_119",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="Foreign key to single-PK dim_cd_119.",
)
_DIM_CD119_REL = RelationshipSpec(
    from_columns=("cd_geoid_119",),
    to_dataset="dim_cd_119",
    to_columns=("cd_geoid_119",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="Foreign key to single-PK dim_cd_119.",
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "cd119_county_2020": DatasetSpec(
        dataset_id="crosswalks_rel2020_cd119_county_2020",
        table_name="rel2020_cd119_county_2020",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("congress", "cd_geoid", "county_fips_2020"),
        relationships=(_DIM_CD119_GENERIC_REL, _DIM_COUNTY_2020_REL, _DIM_STATE_REL),
        concept_tags={
            "congress": "congress-number",
            "cd_geoid": "cd-119",
            "State_Abbr": "state-abbr",
            "county_fips_2020": "county-fips-2020",
        },
        caveats=(
            "Census rel2020 retains Connecticut 2020 legacy counties (09001-09015); use "
            "rel2020_cd119_county_2022 or rel2020_cd119_ct_town_bridge for 2022+ CT Planning "
            "Region joins.",
            "Split counties (is_split_county=True) require Manski bounds rather than naive "
            "proportional point estimates when aggregating county election statistics to CDs.",
        ),
        description="Census rel2020 119th Congressional District to 2020 County crosswalk.",
        physical_name="rel2020_cd119_county_2020.parquet",
        tags=("census", "rel2020", "cd119", "county", "crosswalk"),
    ),
    "cd118_county_2020": DatasetSpec(
        dataset_id="crosswalks_rel2020_cd118_county_2020",
        table_name="rel2020_cd118_county_2020",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("congress", "cd_geoid", "county_fips_2020"),
        relationships=(_DIM_CD118_REL, _DIM_COUNTY_2020_REL, _DIM_STATE_REL),
        concept_tags={
            "congress": "congress-number",
            "cd_geoid": "cd-118",
            "State_Abbr": "state-abbr",
            "county_fips_2020": "county-fips-2020",
        },
        caveats=(
            "Census rel2020 118th Congressional District crosswalk (pre-2024 court-ordered "
            "redistricting changes in AL, GA, LA, NY, NC).",
        ),
        description="Census rel2020 118th Congressional District to 2020 County crosswalk.",
        physical_name="rel2020_cd118_county_2020.parquet",
        tags=("census", "rel2020", "cd118", "county", "crosswalk"),
    ),
    "cd119_county_2022": DatasetSpec(
        dataset_id="crosswalks_rel2020_cd119_county_2022",
        table_name="rel2020_cd119_county_2022",
        tier=CONNECTOR_TIER,
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        primary_key=("congress", "cd_geoid_119", "county_fips_2022"),
        relationships=(_DIM_CD119_REL, _DIM_COUNTY_2022_REL, _DIM_STATE_REL),
        concept_tags={
            "congress": "congress-number",
            "cd_geoid_119": "cd-119",
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
        },
        caveats=(
            "Connecticut Planning Region rows (09110-09190) are aggregated from official Census "
            "rel2020 cd11920_cousub20 town overlaps joined to ct_town_planning_region_fips.csv.",
        ),
        description=(
            "119th Congressional District to 2022+ County / CT Planning Region crosswalk with "
            "Manski split-county indicators."
        ),
        physical_name="rel2020_cd119_county_2022.parquet",
        tags=("census", "rel2020", "cd119", "county-2022", "ct-bridge", "crosswalk"),
    ),
    "cd119_ct_town_bridge": DatasetSpec(
        dataset_id="crosswalks_rel2020_cd119_ct_town_bridge",
        table_name="rel2020_cd119_ct_town_bridge",
        tier=CONNECTOR_TIER,
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        primary_key=("congress", "cd_geoid_119", "ct_town_fips"),
        relationships=(
            _DIM_CD119_REL,
            _DIM_COUNTY_2020_REL,
            _DIM_COUNTY_2022_REL,
            _DIM_STATE_REL,
        ),
        concept_tags={
            "congress": "congress-number",
            "cd_geoid_119": "cd-119",
            "State_Abbr": "state-abbr",
            "ct_town_fips": "ct-town-fips",
            "county_fips_2020": "county-fips-2020",
            "county_fips_2022": "county-fips-2022",
        },
        caveats=(
            "Covers Connecticut's 169 towns (COUSUB FIPS); never asserts owl:sameAs between "
            "legacy counties and 2022+ Planning Regions.",
        ),
        description=(
            "Connecticut bitemporal town bridge linking 119th Congressional Districts, 2020 "
            "legacy counties, and 2022+ Planning Regions via 10-digit COUSUB FIPS."
        ),
        physical_name="rel2020_cd119_ct_town_bridge.parquet",
        tags=("census", "rel2020", "cd119", "ct-bridge", "bitemporal"),
    ),
    "cd119_aiannh": DatasetSpec(
        dataset_id="crosswalks_rel2020_cd119_aiannh",
        table_name="rel2020_cd119_aiannh",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("congress", "cd_geoid_119", "aiannh_geoid"),
        relationships=(_DIM_CD119_REL, _DIM_STATE_REL),
        concept_tags={
            "congress": "congress-number",
            "cd_geoid_119": "cd-119",
            "State_Abbr": "state-abbr",
        },
        caveats=("Excludes non-tribal remainder rows (blank GEOID_AIANNH_20) in Census rel2020.",),
        description=(
            "Census rel2020 119th Congressional District to Tribal AIANNH area crosswalk."
        ),
        physical_name="rel2020_cd119_aiannh.parquet",
        tags=("census", "rel2020", "cd119", "aiannh", "tribal", "crosswalk"),
    ),
    "cd_manski_aggregate": DatasetSpec(
        dataset_id="crosswalks_cd_manski_aggregate",
        table_name="cd_manski_aggregate",
        tier=CONNECTOR_TIER,
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        primary_key=("cd_geoid", "metric_name"),
        relationships=(_DIM_STATE_REL,),
        concept_tags={
            "State_Abbr": "state-abbr",
            "weight_basis": "weight-basis",
        },
        caveats=(
            "Sharp Duncan-Davis / Manski [cd_metric_lower, cd_metric_upper] ecological bounds "
            "replace naive proportional point estimates whenever counties are split across CDs; "
            "requires_manski_bounds=True whenever exact_share < 0.50.",
        ),
        description=(
            "Congressional-district ecological aggregation output with sharp Manski [min, max] "
            "bounds and unsplit-county exact_share diagnostics."
        ),
        physical_name="cd_manski_aggregate.parquet",
        tags=("manski", "ecological-inference", "cd119", "bounds"),
    ),
}


def _read_pipe_rel_file(path: Path) -> pd.DataFrame:
    """Read a Census pipe-delimited rel2020 text file cleanly (stripping UTF-8 BOM)."""
    df = pd.read_csv(
        Path(path),
        sep="|",
        dtype=str,
        keep_default_na=False,
        encoding="utf-8-sig",
        low_memory=False,
    )
    df.columns = [str(c).lstrip("\ufeff").strip() for c in df.columns]
    return df


def _to_int64(series: pd.Series) -> pd.Series:
    return pd.to_numeric(series, errors="coerce").fillna(0).astype("int64")


def _compute_split_and_exact_metrics(
    df: pd.DataFrame,
    *,
    cd_col: str,
    county_col: str,
    exact_share_threshold: float = DEFAULT_EXACT_SHARE_THRESHOLD,
) -> pd.DataFrame:
    out = df.copy()
    if out.empty:
        return out

    # Land-area shares (falling back to total area if a water-only county/CD has 0 land area).
    land_part = out["arealand_part"].to_numpy(dtype="float64")
    water_part = out["areawater_part"].to_numpy(dtype="float64")
    land_co = out["arealand_county"].to_numpy(dtype="float64")
    water_co = out["areawater_county"].to_numpy(dtype="float64")
    land_cd = out["arealand_cd"].to_numpy(dtype="float64")
    water_cd = out["areawater_cd"].to_numpy(dtype="float64")

    co_share = np.zeros(len(out), dtype="float64")
    co_land_ok = land_co > 0.0
    co_share[co_land_ok] = land_part[co_land_ok] / land_co[co_land_ok]
    co_tot_ok = (~co_land_ok) & ((land_co + water_co) > 0.0)
    co_share[co_tot_ok] = (land_part[co_tot_ok] + water_part[co_tot_ok]) / (
        land_co[co_tot_ok] + water_co[co_tot_ok]
    )

    cd_share = np.zeros(len(out), dtype="float64")
    cd_land_ok = land_cd > 0.0
    cd_share[cd_land_ok] = land_part[cd_land_ok] / land_cd[cd_land_ok]
    cd_tot_ok = (~cd_land_ok) & ((land_cd + water_cd) > 0.0)
    cd_share[cd_tot_ok] = (land_part[cd_tot_ok] + water_part[cd_tot_ok]) / (
        land_cd[cd_tot_ok] + water_cd[cd_tot_ok]
    )

    out["county_land_share_in_cd"] = np.clip(co_share, 0.0, 1.0)
    out["cd_land_share_from_county"] = np.clip(cd_share, 0.0, 1.0)

    # Count distinct CDs overlapping each county with positive land area (or positive total area).
    positive_area = (out["arealand_part"] > 0) | (
        (out["arealand_county"] == 0) & (out["areawater_part"] > 0)
    )
    cd_counts = (
        out.loc[positive_area].groupby(county_col)[cd_col].nunique().to_dict()
        if positive_area.any()
        else {}
    )
    out["county_cd_count"] = [int(cd_counts.get(c, 1)) for c in out[county_col].tolist()]
    out["is_split_county"] = out["county_cd_count"] > 1

    # Per-CD exact_share: fraction of CD land area coming from unsplit single-CD counties.
    exact_land = np.where(~out["is_split_county"].to_numpy(dtype=bool), land_part, 0.0)
    cd_tot_land = pd.Series(land_part, index=out.index).groupby(out[cd_col]).transform("sum")
    cd_exact_land = pd.Series(exact_land, index=out.index).groupby(out[cd_col]).transform("sum")
    exact_share = np.zeros(len(out), dtype="float64")
    has_land = cd_tot_land.to_numpy(dtype="float64") > 0.0
    exact_share[has_land] = (
        cd_exact_land.to_numpy(dtype="float64")[has_land]
        / cd_tot_land.to_numpy(dtype="float64")[has_land]
    )
    out["cd_exact_land_share"] = np.clip(exact_share, 0.0, 1.0)
    out["requires_manski_bounds"] = out["cd_exact_land_share"] < float(exact_share_threshold)
    return out


def parse_cd_county_rel(
    rel_path: Path,
    *,
    congress: int = 119,
    exact_share_threshold: float = DEFAULT_EXACT_SHARE_THRESHOLD,
) -> pd.DataFrame:
    """Parse ``tab20_cd{118|119}20_county20_natl.txt`` into ``CD_COUNTY_2020_SCHEMA``."""
    raw = _read_pipe_rel_file(rel_path)
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), CD_COUNTY_2020_SCHEMA)

    tag = f"CD{int(congress)}_20"
    geoid_cd_col = f"GEOID_{tag}"
    name_cd_col = f"NAMELSAD_{tag}"
    land_cd_col = f"AREALAND_{tag}"
    water_cd_col = f"AREAWATER_{tag}"

    required = (
        geoid_cd_col,
        name_cd_col,
        land_cd_col,
        water_cd_col,
        "GEOID_COUNTY_20",
        "NAMELSAD_COUNTY_20",
        "AREALAND_COUNTY_20",
        "AREAWATER_COUNTY_20",
        "AREALAND_PART",
        "AREAWATER_PART",
    )
    missing = [c for c in required if c not in raw.columns]
    if missing:
        raise ValueError(f"Census rel2020 CD{congress} file missing column(s): {missing}")

    cd_geoid = raw[geoid_cd_col].astype("string").str.strip()
    co_geoid = raw["GEOID_COUNTY_20"].astype("string").str.strip()
    valid = (cd_geoid != "") & (co_geoid != "")
    work = raw.loc[valid].copy().reset_index(drop=True)
    if work.empty:
        return apply_arrow_schema(pd.DataFrame(), CD_COUNTY_2020_SCHEMA)

    cd_norm = work[geoid_cd_col].astype("string").str.strip().str.zfill(4)
    co_norm = normalize_county_fips(work["GEOID_COUNTY_20"])
    state_abbr = normalize_state_abbr(cd_norm.str.slice(0, 2).map(STATE_FIPS_TO_ABBR))

    out = pd.DataFrame(
        {
            "congress": np.full(len(work), int(congress), dtype="int64"),
            "cd_geoid": cd_norm,
            "cd_name": clean_opt_str(work[name_cd_col]),
            "State_Abbr": state_abbr,
            "county_fips_2020": co_norm,
            "county_name": clean_opt_str(work["NAMELSAD_COUNTY_20"]),
            "arealand_cd": _to_int64(work[land_cd_col]),
            "areawater_cd": _to_int64(work[water_cd_col]),
            "arealand_county": _to_int64(work["AREALAND_COUNTY_20"]),
            "areawater_county": _to_int64(work["AREAWATER_COUNTY_20"]),
            "arealand_part": _to_int64(work["AREALAND_PART"]),
            "areawater_part": _to_int64(work["AREAWATER_PART"]),
        }
    )
    out = out.loc[out["State_Abbr"].notna() & out["county_fips_2020"].notna()].copy()
    out = _compute_split_and_exact_metrics(
        out,
        cd_col="cd_geoid",
        county_col="county_fips_2020",
        exact_share_threshold=exact_share_threshold,
    )
    out = (
        out.drop_duplicates(subset=["congress", "cd_geoid", "county_fips_2020"], keep="last")
        .sort_values(["cd_geoid", "county_fips_2020"], kind="mergesort")
        .reset_index(drop=True)
    )
    return apply_arrow_schema(out, CD_COUNTY_2020_SCHEMA)


def parse_cd119_aiannh_rel(rel_path: Path) -> pd.DataFrame:
    """Parse ``tab20_cd11920_aiannh20_natl.txt`` into ``CD119_AIANNH_SCHEMA``."""
    raw = _read_pipe_rel_file(rel_path)
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), CD119_AIANNH_SCHEMA)

    required = (
        "GEOID_CD119_20",
        "NAMELSAD_CD119_20",
        "AREALAND_CD119_20",
        "GEOID_AIANNH_20",
        "NAMELSAD_AIANNH_20",
        "AREALAND_AIANNH_20",
        "AREALAND_PART",
        "AREAWATER_PART",
    )
    missing = [c for c in required if c not in raw.columns]
    if missing:
        raise ValueError(f"Census rel2020 CD119-AIANNH file missing column(s): {missing}")

    # Exclude non-tribal remainder rows where GEOID_AIANNH_20 is empty.
    cd_s = raw["GEOID_CD119_20"].astype("string").str.strip()
    ai_s = raw["GEOID_AIANNH_20"].astype("string").str.strip()
    work = raw.loc[(cd_s != "") & (ai_s != "")].copy().reset_index(drop=True)
    if work.empty:
        return apply_arrow_schema(pd.DataFrame(), CD119_AIANNH_SCHEMA)

    cd_norm = work["GEOID_CD119_20"].astype("string").str.strip().str.zfill(4)
    ai_norm = work["GEOID_AIANNH_20"].astype("string").str.strip().str.zfill(4)
    state_abbr = normalize_state_abbr(cd_norm.str.slice(0, 2).map(STATE_FIPS_TO_ABBR))

    land_cd = _to_int64(work["AREALAND_CD119_20"])
    land_ai = _to_int64(work["AREALAND_AIANNH_20"])
    land_part = _to_int64(work["AREALAND_PART"])
    water_part = _to_int64(work["AREAWATER_PART"])

    ai_share = np.where(
        land_ai.to_numpy("float64") > 0.0,
        land_part.to_numpy("float64") / np.maximum(land_ai.to_numpy("float64"), 1.0),
        0.0,
    )
    cd_share = np.where(
        land_cd.to_numpy("float64") > 0.0,
        land_part.to_numpy("float64") / np.maximum(land_cd.to_numpy("float64"), 1.0),
        0.0,
    )

    out = pd.DataFrame(
        {
            "congress": np.full(len(work), 119, dtype="int64"),
            "cd_geoid_119": cd_norm,
            "cd_name": clean_opt_str(work["NAMELSAD_CD119_20"]),
            "State_Abbr": state_abbr,
            "aiannh_geoid": ai_norm,
            "aiannh_name": clean_opt_str(work["NAMELSAD_AIANNH_20"]),
            "arealand_cd": land_cd,
            "arealand_aiannh": land_ai,
            "arealand_part": land_part,
            "areawater_part": water_part,
            "aiannh_land_share_in_cd": np.clip(ai_share, 0.0, 1.0),
            "cd_land_share_from_aiannh": np.clip(cd_share, 0.0, 1.0),
        }
    )
    out = (
        out.loc[out["State_Abbr"].notna()]
        .drop_duplicates(subset=["congress", "cd_geoid_119", "aiannh_geoid"], keep="last")
        .sort_values(["cd_geoid_119", "aiannh_geoid"], kind="mergesort")
        .reset_index(drop=True)
    )
    return apply_arrow_schema(out, CD119_AIANNH_SCHEMA)


def _load_ct_town_table(ct_crosswalk_path: Path | None = None) -> dict[str, tuple[str, str]]:
    """Return ``{legacy_cousub_fips: (planning_region_fips, town_name)}`` for CT's 169 towns."""
    if ct_crosswalk_path is None:
        pr_map = load_ct_planning_region_map()
        asset_path = (
            Path(__file__).resolve().parents[2]
            / "eavs"
            / "assets"
            / "ct_town_planning_region_fips.csv"
        )
        if asset_path.is_file():
            with asset_path.open("r", encoding="utf-8", newline="") as fh:
                return {
                    row["legacy_cousub_fips"].strip(): (
                        row["planning_region_fips"].strip(),
                        row["town_name"].strip(),
                    )
                    for row in csv.DictReader(fh)
                }
        return {k: (v, "") for k, v in pr_map.items()}
    with Path(ct_crosswalk_path).open("r", encoding="utf-8", newline="") as fh:
        return {
            row["legacy_cousub_fips"].strip(): (
                row["planning_region_fips"].strip(),
                row["town_name"].strip(),
            )
            for row in csv.DictReader(fh)
        }


def build_ct_cd119_town_bridge(
    cousub_rel_path: Path,
    *,
    ct_crosswalk_path: Path | None = None,
) -> pd.DataFrame:
    """Bridge CT towns in ``tab20_cd11920_cousub20`` to BOTH ``county_fips_2020`` and ``2022``."""
    raw = _read_pipe_rel_file(cousub_rel_path)
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), CT_CD119_TOWN_BRIDGE_SCHEMA)

    required = (
        "GEOID_CD119_20",
        "NAMELSAD_CD119_20",
        "AREALAND_CD119_20",
        "GEOID_COUSUB_20",
        "NAMELSAD_COUSUB_20",
        "AREALAND_COUSUB_20",
        "AREALAND_PART",
        "AREAWATER_PART",
    )
    missing = [c for c in required if c not in raw.columns]
    if missing:
        raise ValueError(f"Census rel2020 CD119-COUSUB file missing column(s): {missing}")

    ct_lookup = _load_ct_town_table(ct_crosswalk_path)
    cousub_s = raw["GEOID_COUSUB_20"].astype("string").str.strip()
    cd_s = raw["GEOID_CD119_20"].astype("string").str.strip()
    ct_mask = cousub_s.str.startswith("09") & (cousub_s.str.len() == 10) & (cd_s != "")
    work = raw.loc[ct_mask].copy().reset_index(drop=True)
    if work.empty:
        return apply_arrow_schema(pd.DataFrame(), CT_CD119_TOWN_BRIDGE_SCHEMA)

    rows: list[dict[str, Any]] = []
    for rec in work.to_dict("records"):
        town_fips = str(rec["GEOID_COUSUB_20"]).strip()
        if town_fips not in ct_lookup:
            # Skip offshore water-only unorganized subdivisions (e.g., 09...00000 with 0 land).
            land_part_val = int(pd.to_numeric(rec["AREALAND_PART"], errors="coerce") or 0)
            if land_part_val > 0:
                logger.warning(
                    f"Unmapped CT COUSUB with positive land area: {town_fips} "
                    f"({rec.get('NAMELSAD_COUSUB_20')})"
                )
            continue
        pr_fips, canonical_town = ct_lookup[town_fips]
        cd_geoid = str(rec["GEOID_CD119_20"]).strip().zfill(4)
        land_cd = int(pd.to_numeric(rec["AREALAND_CD119_20"], errors="coerce") or 0)
        land_town = int(pd.to_numeric(rec["AREALAND_COUSUB_20"], errors="coerce") or 0)
        land_part = int(pd.to_numeric(rec["AREALAND_PART"], errors="coerce") or 0)
        water_part = int(pd.to_numeric(rec["AREAWATER_PART"], errors="coerce") or 0)

        rows.append(
            {
                "congress": 119,
                "cd_geoid_119": cd_geoid,
                "cd_name": str(rec["NAMELSAD_CD119_20"]).strip() or None,
                "State_Abbr": "CT",
                "ct_town_fips": town_fips,
                "town_name": canonical_town or str(rec["NAMELSAD_COUSUB_20"]).strip(),
                "county_fips_2020": town_fips[:5],
                "county_fips_2022": pr_fips,
                "arealand_cd": land_cd,
                "arealand_cousub": land_town,
                "arealand_part": land_part,
                "areawater_part": water_part,
                "town_land_share_in_cd": (land_part / land_town) if land_town > 0 else 0.0,
                "cd_land_share_from_town": (land_part / land_cd) if land_cd > 0 else 0.0,
            }
        )

    out = pd.DataFrame(rows)
    if not out.empty:
        out = (
            out.drop_duplicates(subset=["congress", "cd_geoid_119", "ct_town_fips"], keep="last")
            .sort_values(["cd_geoid_119", "ct_town_fips"], kind="mergesort")
            .reset_index(drop=True)
        )
    return apply_arrow_schema(out, CT_CD119_TOWN_BRIDGE_SCHEMA)


CT_PLANNING_REGION_NAMES: dict[str, str] = {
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


def build_cd119_county_2022(
    cd119_county_2020_df: pd.DataFrame,
    ct_town_bridge_df: pd.DataFrame,
    *,
    exact_share_threshold: float = DEFAULT_EXACT_SHARE_THRESHOLD,
) -> pd.DataFrame:
    """Build unified CD119 <-> ``county_fips_2022`` crosswalk replacing CT via town bridge."""
    if cd119_county_2020_df.empty:
        return apply_arrow_schema(pd.DataFrame(), CD_COUNTY_2022_SCHEMA)

    non_ct = cd119_county_2020_df.loc[cd119_county_2020_df["State_Abbr"] != "CT"].copy()
    non_ct = non_ct.rename(
        columns={"cd_geoid": "cd_geoid_119", "county_fips_2020": "county_fips_2022"}
    )
    non_ct["via_ct_town_bridge"] = False

    if not ct_town_bridge_df.empty:
        # Aggregate CT town parts up to (cd_geoid_119, county_fips_2022) Planning Regions.
        ct_pr = (
            ct_town_bridge_df.groupby(
                ["congress", "cd_geoid_119", "cd_name", "State_Abbr", "county_fips_2022"],
                as_index=False,
                sort=True,
            )
            .agg(
                arealand_cd=("arealand_cd", "first"),
                arealand_part=("arealand_part", "sum"),
                areawater_part=("areawater_part", "sum"),
            )
            .reset_index(drop=True)
        )
        # Reconstruct total land/water per Planning Region and per CT CD across all bridged towns.
        pr_land_tot = ct_pr.groupby("county_fips_2022")["arealand_part"].transform("sum")
        pr_water_tot = ct_pr.groupby("county_fips_2022")["areawater_part"].transform("sum")
        cd_water_tot = ct_pr.groupby("cd_geoid_119")["areawater_part"].transform("sum")
        ct_pr["county_name"] = ct_pr["county_fips_2022"].map(CT_PLANNING_REGION_NAMES)
        ct_pr["via_ct_town_bridge"] = True
        ct_pr["areawater_cd"] = cd_water_tot.astype("int64")
        ct_pr["arealand_county"] = pr_land_tot.astype("int64")
        ct_pr["areawater_county"] = pr_water_tot.astype("int64")

        keep_cols = [
            "congress",
            "cd_geoid_119",
            "cd_name",
            "State_Abbr",
            "county_fips_2022",
            "county_name",
            "via_ct_town_bridge",
            "arealand_cd",
            "areawater_cd",
            "arealand_county",
            "areawater_county",
            "arealand_part",
            "areawater_part",
        ]
        combined = pd.concat([non_ct.loc[:, keep_cols], ct_pr.loc[:, keep_cols]], ignore_index=True)
    else:
        # Preserve original CT rows if no town bridge supplied.
        fallback = cd119_county_2020_df.copy().rename(
            columns={"cd_geoid": "cd_geoid_119", "county_fips_2020": "county_fips_2022"}
        )
        fallback["via_ct_town_bridge"] = False
        combined = fallback

    combined = _compute_split_and_exact_metrics(
        combined,
        cd_col="cd_geoid_119",
        county_col="county_fips_2022",
        exact_share_threshold=exact_share_threshold,
    )
    combined = (
        combined.drop_duplicates(
            subset=["congress", "cd_geoid_119", "county_fips_2022"], keep="last"
        )
        .sort_values(["cd_geoid_119", "county_fips_2022"], kind="mergesort")
        .reset_index(drop=True)
    )
    return apply_arrow_schema(combined, CD_COUNTY_2022_SCHEMA)


def build_county_cd_vap_from_precinct_weights(
    weights_df: pd.DataFrame,
    *,
    cd_col: str = "cd_geoid_119",
) -> pd.DataFrame:
    """Aggregate precinct-to-block 2020 VAP weights to county-to-CD VAP allocation shares.

    Pure-8-dep helper accepting either pre-allocated ``block_vap20_allocated`` or
    ``block_vap_2020 * block_to_precinct_weight``. Excludes ``ZZ`` water-only slivers and
    non-positive VAP rows, returning county-to-CD VAP shares stamped with
    :data:`WEIGHT_BASIS_PRECINCT_BLOCK_NLCD_2020`.
    """
    base_cols = [
        "State_Abbr",
        "county_fips_2022",
        cd_col,
        "vap20",
        "county_vap_share_in_cd",
        "cd_vap_share_from_county",
        "county_cd_count",
        "is_split_county",
        "weight_basis",
    ]
    if weights_df.empty:
        return pd.DataFrame(columns=base_cols)
    if cd_col not in weights_df.columns:
        raise ValueError(f"weights_df missing required CD column {cd_col!r}.")

    county_col = (
        "county_fips_2022"
        if "county_fips_2022" in weights_df.columns
        else ("county_fips_2020" if "county_fips_2020" in weights_df.columns else None)
    )
    if county_col is None:
        raise ValueError("weights_df missing county_fips_2022 / county_fips_2020 column.")

    if "block_vap20_allocated" in weights_df.columns:
        alloc_vap = pd.to_numeric(weights_df["block_vap20_allocated"], errors="coerce").astype(
            "float64"
        )
    elif {"block_vap_2020", "block_to_precinct_weight"}.issubset(weights_df.columns):
        alloc_vap = pd.to_numeric(weights_df["block_vap_2020"], errors="coerce").astype(
            "float64"
        ) * pd.to_numeric(weights_df["block_to_precinct_weight"], errors="coerce").astype("float64")
    else:
        raise ValueError(
            "weights_df must provide 'block_vap20_allocated' or both "
            "'block_vap_2020' and 'block_to_precinct_weight'."
        )

    co_norm = normalize_county_fips(weights_df[county_col])
    cd_raw = weights_df[cd_col].astype("string").str.strip()
    cd_norm = cd_raw.where(cd_raw != "", pd.NA).str.zfill(4)
    not_zz = ~cd_norm.str.upper().str.endswith("ZZ", na=False)
    valid = co_norm.notna() & cd_norm.notna() & not_zz & np.isfinite(alloc_vap) & (alloc_vap > 0.0)
    if not valid.any():
        return pd.DataFrame(columns=base_cols)

    has_year = "election_year" in weights_df.columns
    work_dict: dict[str, Any] = {
        county_col: co_norm.loc[valid],
        cd_col: cd_norm.loc[valid],
        "vap20": alloc_vap.loc[valid],
    }
    if "State_Abbr" in weights_df.columns:
        st_s = normalize_state_abbr(weights_df.loc[valid, "State_Abbr"])
        work_dict["State_Abbr"] = st_s.fillna(
            co_norm.loc[valid].astype("string").str.slice(0, 2).map(STATE_FIPS_TO_ABBR)
        )
    else:
        work_dict["State_Abbr"] = normalize_state_abbr(
            co_norm.loc[valid].astype("string").str.slice(0, 2).map(STATE_FIPS_TO_ABBR)
        )
    if has_year:
        work_dict["election_year"] = pd.to_numeric(
            weights_df.loc[valid, "election_year"], errors="coerce"
        ).astype("Int64")

    work = pd.DataFrame(work_dict)
    group_cols = (
        ["election_year", "State_Abbr", county_col, cd_col]
        if has_year and work["election_year"].notna().any()
        else ["State_Abbr", county_col, cd_col]
    )
    if has_year and "election_year" in group_cols:
        work = work.dropna(subset=["election_year"])
    if work.empty:
        return pd.DataFrame(columns=base_cols)

    agg = work.groupby(group_cols, as_index=False, sort=True).agg(vap20=("vap20", "sum"))
    co_grp_keys = ["election_year", county_col] if "election_year" in group_cols else [county_col]
    cd_grp_keys = ["election_year", cd_col] if "election_year" in group_cols else [cd_col]

    co_tot = agg.groupby(co_grp_keys)["vap20"].transform("sum")
    cd_tot = agg.groupby(cd_grp_keys)["vap20"].transform("sum")
    agg["county_vap_share_in_cd"] = np.clip(agg["vap20"] / co_tot, 0.0, 1.0)
    agg["cd_vap_share_from_county"] = np.clip(agg["vap20"] / cd_tot, 0.0, 1.0)
    agg["county_cd_count"] = agg.groupby(co_grp_keys)[cd_col].transform("nunique").astype("int64")
    agg["is_split_county"] = agg["county_cd_count"] > 1
    agg["weight_basis"] = WEIGHT_BASIS_PRECINCT_BLOCK_NLCD_2020
    return agg.reset_index(drop=True)


def _norm_vcu_token(raw: str | None, *, expand_dirs: bool = False) -> str:
    """Normalize a town/VCU name for deterministic block-to-VCU matching."""
    text = clean_opt_str_scalar(raw)
    if not text:
        return ""
    up = text.upper().strip()
    up = re.sub(r"\s+-\s+.*$", "", up).strip()
    if expand_dirs:
        up = re.sub(r"^N\.?\s+", "NORTH ", up)
        up = re.sub(r"^S\.?\s+", "SOUTH ", up)
        up = re.sub(r"^E\.?\s+", "EAST ", up)
        up = re.sub(r"^W\.?\s+", "WEST ", up)
        up = re.sub(r"^MT\.?\s+", "MOUNT ", up)
    up = re.sub(
        r"^(?:CHARTER\s+TOWNSHIP|TOWNSHIP|TOWN|CITY|VILLAGE|BOROUGH|PLANTATION|MUNICIPALITY)\s+OF\s+",
        "",
        up,
    ).strip()
    up = re.sub(r"\s+(?:TOWN|CITY|VILLAGE|BOROUGH|PLANTATION|PLT|TOWNSHIP|TWP)$", "", up).strip()
    up = re.sub(r"['’`]", "", up)
    up = re.sub(r"\bSAINT\b", "ST", up)
    up = re.sub(r"\bMOUNT\b", "MT", up)
    up = re.sub(r"[^A-Z0-9]+", " ", up).strip()
    return up


def _parse_wi_typed_vcu(raw: str | None) -> tuple[str, str]:
    """Extract ``(TOWN|CITY|VILLAGE|'', normalized_body)`` for Wisconsin MCDs/wards."""
    up = (clean_opt_str_scalar(raw) or "").upper().strip()
    up = re.sub(r"\s+-\s+.*$", "", up).strip()
    match = re.match(r"^(TOWN|CITY|VILLAGE)\s+OF\s+(.+)$", up)
    if match:
        kind = match.group(1)
        body = match.group(2)
    else:
        kind = ""
        body = up
    body = re.sub(r"\bWARD[S]?\b.*$", "", body).strip()
    body = re.sub(r"\bWD[S]?\b.*$", "", body).strip()
    body = re.sub(r"['’`]", "", body)
    body = re.sub(r"\bSAINT\b", "ST", body)
    body = re.sub(r"\bMOUNT\b", "MT", body)
    body = re.sub(r"[^A-Z0-9]+", " ", body).strip()
    return kind, body


def _extract_precinct_tail(series: pd.Series) -> pd.Series:
    """Extract trailing precinct label from ``YYYY:ST:COUNTY:TOKEN`` or raw precinct strings."""
    s = series.astype("string").fillna("")
    has_3_colons = s.str.count(":") >= 3
    split_tail = s.str.split(":", n=3).str[3].fillna("")
    return split_tail.where(has_3_colons, s).str.strip()


def _map_state_pbw_to_vcu(
    st: str,
    st_pbw: pd.DataFrame,
    vcu_st: pd.DataFrame,
    *,
    ct_town_bridge: pd.DataFrame | None = None,
) -> pd.Series:
    """Deterministically map rows of a single VCU state's ``pbw_df`` to ``canonical_geo_id``."""
    valid_cids = set(vcu_st["canonical_geo_id"].dropna().astype(str).tolist())
    if "canonical_geo_id" in st_pbw.columns and st_pbw["canonical_geo_id"].notna().any():
        direct = clean_opt_str(st_pbw["canonical_geo_id"])
        if direct.isin(valid_cids).any():
            direct_matched = direct.where(direct.isin(valid_cids), pd.NA)
            if direct_matched.notna().all():
                return direct_matched
    else:
        direct_matched = pd.Series(pd.NA, index=st_pbw.index, dtype="string")

    co_col = (
        "county_fips_2022"
        if "county_fips_2022" in st_pbw.columns
        else ("county_fips_2020" if "county_fips_2020" in st_pbw.columns else None)
    )
    co_vals = (
        normalize_county_fips(st_pbw[co_col]).fillna("").tolist()
        if co_col is not None
        else [""] * len(st_pbw)
    )
    tails = (
        _extract_precinct_tail(st_pbw["precinct_id_canonical"]).tolist()
        if "precinct_id_canonical" in st_pbw.columns
        else [""] * len(st_pbw)
    )
    raw_vals = (
        clean_opt_str(st_pbw["precinct_raw"]).fillna("").tolist()
        if "precinct_raw" in st_pbw.columns
        else [""] * len(st_pbw)
    )

    if st == "ME":
        cousub_to_cid: dict[str, str] = {}
        name_co_map: dict[tuple[str, str], str] = {}
        name_counts: dict[str, int] = {}
        name_uniq_map: dict[str, str] = {}
        for row in vcu_st.itertuples(index=False):
            cid = str(row.canonical_geo_id)
            if len(cid) == 10 and cid.isdigit():
                cousub_to_cid[cid] = cid
            cs10 = clean_opt_str_scalar(getattr(row, "cousub_geoid_10", None))
            if cs10 and len(cs10) == 10 and cs10.isdigit():
                cousub_to_cid[cs10] = cid
            nm = _norm_vcu_token(getattr(row, "Jurisdiction_Name", None))
            c22 = clean_opt_str_scalar(getattr(row, "county_fips_2022", None)) or ""
            if nm:
                name_counts[nm] = name_counts.get(nm, 0) + 1
                if c22:
                    name_co_map[(c22, nm)] = cid
        for row in vcu_st.itertuples(index=False):
            nm = _norm_vcu_token(getattr(row, "Jurisdiction_Name", None))
            if nm and name_counts.get(nm) == 1:
                name_uniq_map[nm] = str(row.canonical_geo_id)

        out_ids: list[str | None] = []
        for d_cid, c22, tail, praw in zip(
            direct_matched.tolist(), co_vals, tails, raw_vals, strict=True
        ):
            if pd.notna(d_cid):
                out_ids.append(str(d_cid))
                continue
            hit: str | None = None
            for cand in (praw, tail):
                c_s = str(cand).strip()
                if len(c_s) == 10 and c_s.isdigit() and c_s in cousub_to_cid:
                    hit = cousub_to_cid[c_s]
                    break
                if c22 and c_s.isdigit() and len(c_s) <= 5:
                    full10 = f"{c22}{c_s.zfill(5)}"
                    if full10 in cousub_to_cid:
                        hit = cousub_to_cid[full10]
                        break
            if hit is None:
                nm = _norm_vcu_token(praw or tail)
                hit = name_co_map.get((c22, nm)) or name_uniq_map.get(nm)
            out_ids.append(hit)
        return pd.Series(out_ids, index=st_pbw.index, dtype="string")

    if st == "CT":
        co_map: dict[tuple[str, str], str] = {}
        uniq_map: dict[str, str] = {}
        # Seed from packaged CT town table + optional ct_town_bridge + dim_vcu_jurisdiction.
        for legacy_fips, (pr_fips, tname) in _load_ct_town_table().items():
            nm = _norm_vcu_token(tname)
            if nm and legacy_fips in valid_cids:
                co_map[(pr_fips, nm)] = legacy_fips
                co_map[(legacy_fips[:5], nm)] = legacy_fips
                uniq_map[nm] = legacy_fips
        if ct_town_bridge is not None and not ct_town_bridge.empty:
            for rec in ct_town_bridge.to_dict(orient="records"):
                tfips = clean_opt_str_scalar(rec.get("ct_town_fips") or rec.get("town_fips_2020"))
                tname = clean_opt_str_scalar(rec.get("town_name"))
                pr = clean_opt_str_scalar(rec.get("county_fips_2022"))
                if tfips and tname and tfips in valid_cids:
                    nm = _norm_vcu_token(tname)
                    if pr:
                        co_map[(pr, nm)] = tfips
                    uniq_map[nm] = tfips
        for row in vcu_st.itertuples(index=False):
            cid = str(row.canonical_geo_id)
            nm = _norm_vcu_token(getattr(row, "Jurisdiction_Name", None))
            c22 = clean_opt_str_scalar(getattr(row, "county_fips_2022", None)) or ""
            if nm:
                if c22:
                    co_map[(c22, nm)] = cid
                uniq_map[nm] = cid

        out_ids = []
        for d_cid, c22, tail, praw in zip(
            direct_matched.tolist(), co_vals, tails, raw_vals, strict=True
        ):
            if pd.notna(d_cid):
                out_ids.append(str(d_cid))
                continue
            token = tail or praw
            token = re.sub(r"^\d+-", "", token.upper().strip())
            token = re.sub(r"\s+(?:DIST|DISTRICT|PCT|PRECINCT|WARD|WD)\b.*$", "", token)
            nm = _norm_vcu_token(token)
            out_ids.append(co_map.get((c22, nm)) or uniq_map.get(nm))
        return pd.Series(out_ids, index=st_pbw.index, dtype="string")

    if st == "RI":
        uniq_map = {}
        co_map = {}
        for row in vcu_st.itertuples(index=False):
            cid = str(row.canonical_geo_id)
            nm = _norm_vcu_token(getattr(row, "Jurisdiction_Name", None))
            c22 = clean_opt_str_scalar(getattr(row, "county_fips_2022", None)) or ""
            if nm:
                if c22:
                    co_map[(c22, nm)] = cid
                uniq_map[nm] = cid

        out_ids = []
        for d_cid, c22, tail, praw in zip(
            direct_matched.tolist(), co_vals, tails, raw_vals, strict=True
        ):
            if pd.notna(d_cid):
                out_ids.append(str(d_cid))
                continue
            token = re.sub(r"\s+\d+[A-Z0-9-]*$", "", (tail or praw).upper().strip())
            nm = _norm_vcu_token(token)
            out_ids.append(co_map.get((c22, nm)) or uniq_map.get(nm))
        return pd.Series(out_ids, index=st_pbw.index, dtype="string")

    if st == "MA":
        co_map = {}
        name_counts = {}
        uniq_map = {}
        for row in vcu_st.itertuples(index=False):
            cid = str(row.canonical_geo_id)
            nm = _norm_vcu_token(getattr(row, "Jurisdiction_Name", None), expand_dirs=True)
            c22 = clean_opt_str_scalar(getattr(row, "county_fips_2022", None)) or ""
            if nm:
                name_counts[nm] = name_counts.get(nm, 0) + 1
                if c22:
                    co_map[(c22, nm)] = cid
        for row in vcu_st.itertuples(index=False):
            nm = _norm_vcu_token(getattr(row, "Jurisdiction_Name", None), expand_dirs=True)
            if nm and name_counts.get(nm) == 1:
                uniq_map[nm] = str(row.canonical_geo_id)
        # EAVS legacy column width truncates "MANCHESTER-BY-THE-SEA TOWN" -> "... T".
        for alias_key in ("MANCHESTER BY THE SEA T", "MANCHESTER"):
            if ("25009", alias_key) in co_map:
                cid_m = co_map[("25009", alias_key)]
                co_map.setdefault(("25009", "MANCHESTER BY THE SEA"), cid_m)
                uniq_map.setdefault("MANCHESTER BY THE SEA", cid_m)
                break

        out_ids = []
        for d_cid, c22, tail, praw in zip(
            direct_matched.tolist(), co_vals, tails, raw_vals, strict=True
        ):
            if pd.notna(d_cid):
                out_ids.append(str(d_cid))
                continue
            token = (tail or praw).upper().strip()
            token = re.sub(r"\s+(?:PCT|PRECINCT|WARD|WD|DIST|DISTRICT)\b.*$", "", token)
            token = re.sub(r"\s+\d+[A-Z0-9-]*$", "", token)
            nm = _norm_vcu_token(token, expand_dirs=True)
            out_ids.append(co_map.get((c22, nm)) or uniq_map.get(nm))
        return pd.Series(out_ids, index=st_pbw.index, dtype="string")

    if st == "NH":
        ward_co_map: dict[tuple[str, str, int], str] = {}
        ward_uniq_counts: dict[tuple[str, int], int] = {}
        ward_uniq_map: dict[tuple[str, int], str] = {}
        town_co_map: dict[tuple[str, str], str] = {}
        town_uniq_counts: dict[str, int] = {}
        town_uniq_map: dict[str, str] = {}
        single_vcu_by_base: dict[tuple[str, str], list[str]] = {}
        for row in vcu_st.itertuples(index=False):
            cid = str(row.canonical_geo_id)
            jn = (clean_opt_str_scalar(getattr(row, "Jurisdiction_Name", None)) or "").upper()
            c22 = clean_opt_str_scalar(getattr(row, "county_fips_2022", None)) or ""
            m_num = re.match(r"^(.+?)\s+(\d{2})$", jn)
            if m_num:
                base = _norm_vcu_token(m_num.group(1), expand_dirs=True)
                wnum = int(m_num.group(2))
            else:
                base = _norm_vcu_token(jn, expand_dirs=True)
                wnum = 0
            if not base:
                continue
            single_vcu_by_base.setdefault((c22, base), []).append(cid)
            if wnum == 0:
                if c22:
                    town_co_map[(c22, base)] = cid
                town_uniq_counts[base] = town_uniq_counts.get(base, 0) + 1
                town_uniq_map[base] = cid
            else:
                if c22:
                    ward_co_map[(c22, base, wnum)] = cid
                ward_uniq_counts[(base, wnum)] = ward_uniq_counts.get((base, wnum), 0) + 1
                ward_uniq_map[(base, wnum)] = cid
        town_uniq_map = {k: v for k, v in town_uniq_map.items() if town_uniq_counts.get(k) == 1}
        ward_uniq_map = {k: v for k, v in ward_uniq_map.items() if ward_uniq_counts.get(k) == 1}

        out_ids = []
        for d_cid, c22, tail, praw in zip(
            direct_matched.tolist(), co_vals, tails, raw_vals, strict=True
        ):
            if pd.notna(d_cid):
                out_ids.append(str(d_cid))
                continue
            token = (tail or praw).upper().strip()
            mw = re.match(r"^(.+?)\s+WARD\s+0*(\d+)$", token)
            if mw:
                base = _norm_vcu_token(mw.group(1), expand_dirs=True)
                wnum = int(mw.group(2))
                out_ids.append(
                    ward_co_map.get((c22, base, wnum)) or ward_uniq_map.get((base, wnum))
                )
                continue
            base = _norm_vcu_token(token, expand_dirs=True)
            hit = town_co_map.get((c22, base)) or town_uniq_map.get(base)
            if hit is None:
                cands = single_vcu_by_base.get((c22, base), [])
                if len(cands) == 1:
                    hit = cands[0]
            out_ids.append(hit)
        return pd.Series(out_ids, index=st_pbw.index, dtype="string")

    if st == "VT":
        co_map = {}
        name_counts = {}
        uniq_map = {}

        def _vt_key(val: str | None) -> str:
            k = _norm_vcu_token(val, expand_dirs=True)
            return re.sub(r"BURGH$", "BURG", k)

        for row in vcu_st.itertuples(index=False):
            cid = str(row.canonical_geo_id)
            nm = _vt_key(getattr(row, "Jurisdiction_Name", None))
            c22 = clean_opt_str_scalar(getattr(row, "county_fips_2022", None)) or ""
            if nm:
                name_counts[nm] = name_counts.get(nm, 0) + 1
                if c22:
                    co_map[(c22, nm)] = cid
        for row in vcu_st.itertuples(index=False):
            nm = _vt_key(getattr(row, "Jurisdiction_Name", None))
            if nm and name_counts.get(nm) == 1:
                uniq_map[nm] = str(row.canonical_geo_id)

        out_ids = []
        for d_cid, c22, tail, praw in zip(
            direct_matched.tolist(), co_vals, tails, raw_vals, strict=True
        ):
            if pd.notna(d_cid):
                out_ids.append(str(d_cid))
                continue
            token = re.sub(r"\s+-\s+.*$", "", (tail or praw).upper().strip())
            nm = _vt_key(token)
            hit = co_map.get((c22, nm)) or uniq_map.get(nm)
            if hit is None:
                # Guard EAVS 15-character legacy truncation (e.g. "SOUTH BURLINGTO").
                expanded = re.sub(r"^S\.?\s+", "SOUTH ", token)
                expanded = re.sub(r"^N\.?\s+", "NORTH ", expanded)
                expanded = re.sub(r"^E\.?\s+", "EAST ", expanded)
                expanded = re.sub(r"^W\.?\s+", "WEST ", expanded)
                nm15 = _vt_key(expanded[:15])
                hit = co_map.get((c22, nm15)) or uniq_map.get(nm15)
            out_ids.append(hit)
        return pd.Series(out_ids, index=st_pbw.index, dtype="string")

    if st == "WI":
        target_yr: int | None = None
        for yr_col in ("election_year", "Year"):
            if yr_col in st_pbw.columns:
                yr_vals = pd.to_numeric(st_pbw[yr_col], errors="coerce").dropna()
                if not yr_vals.empty:
                    target_yr = int(yr_vals.max())
                    break

        def _wi_vcu_rank(row_obj: Any) -> tuple[int, int, str]:
            first_y = pd.to_numeric(getattr(row_obj, "first_eavs_year", None), errors="coerce")
            last_y = pd.to_numeric(getattr(row_obj, "last_eavs_year", None), errors="coerce")
            ry_csv = clean_opt_str_scalar(getattr(row_obj, "reporting_years_csv", None)) or ""
            covers_target = 0
            if target_yr is not None:
                if ry_csv:
                    yrs_set = {tok.strip() for tok in ry_csv.split(",") if tok.strip()}
                    if str(target_yr) in yrs_set:
                        covers_target = 1
                elif pd.notna(first_y) and pd.notna(last_y):
                    if int(first_y) <= target_yr <= int(last_y):
                        covers_target = 1
            last_int = int(last_y) if pd.notna(last_y) else -1
            return (covers_target, last_int, str(row_obj.canonical_geo_id))

        wi_cousub_map: dict[str, str] = {}
        wi_co_cands: dict[tuple[str, tuple[str, str]], list[tuple[tuple[int, int, str], str]]] = {}
        wi_tv_body_kinds: dict[
            tuple[str, str], dict[str, list[tuple[tuple[int, int, str], str]]]
        ] = {}
        wi_mc_map: dict[tuple[str, str], str] = {}
        wi_mc_ambig: set[tuple[str, str]] = set()
        wi_uniq_cands: dict[tuple[str, str], list[tuple[tuple[int, int, str], str]]] = {}
        for row in vcu_st.itertuples(index=False):
            cid = str(row.canonical_geo_id)
            rank_k = _wi_vcu_rank(row)
            c22 = clean_opt_str_scalar(getattr(row, "county_fips_2022", None))
            cs10 = clean_opt_str_scalar(getattr(row, "cousub_geoid_10", None))
            if cs10 and len(cs10) == 10 and cs10.isdigit():
                wi_cousub_map[cs10] = cid
            if c22 and cid.startswith("WI_") and len(cid) == 8 and cid[3:].isdigit():
                wi_cousub_map.setdefault(f"{c22}{cid[3:]}", cid)
            tk = _parse_wi_typed_vcu(getattr(row, "Jurisdiction_Name", None))
            if not tk[1]:
                continue
            is_mc = bool(getattr(row, "is_multi_county_vcu", False)) or not c22
            wi_uniq_cands.setdefault(tk, []).append((rank_k, cid))
            if not is_mc and c22:
                wi_co_cands.setdefault((c22, tk), []).append((rank_k, cid))
                if tk[0] in {"TOWN", "VILLAGE"}:
                    wi_tv_body_kinds.setdefault((c22, tk[1]), {}).setdefault(tk[0], []).append(
                        (rank_k, cid)
                    )
            else:
                if tk in wi_mc_map and wi_mc_map[tk] != cid:
                    del wi_mc_map[tk]
                    wi_mc_ambig.add(tk)
                elif tk not in wi_mc_ambig:
                    wi_mc_map[tk] = cid

        wi_co_map: dict[tuple[str, tuple[str, str]], str] = {
            k: max(cands, key=lambda item: item[0])[1] for k, cands in wi_co_cands.items()
        }
        wi_uniq_map: dict[tuple[str, str], str] = {}
        for tk, cands in wi_uniq_cands.items():
            # Unique across counties if strictly 1 distinct candidate or all share one county.
            distinct_cids = {cid for _, cid in cands}
            if len(distinct_cids) == 1:
                wi_uniq_map[tk] = next(iter(distinct_cids))
        # Unambiguous same-county Town<->Village fallback (handles municipal incorporations such
        # as Village of Greenville WI_31525 <-> Census 2020 Greenville town COUSUB 5508731525
        # without ever conflating counties that have BOTH an active Town and Village of the name).
        wi_tv_fallback: dict[tuple[str, str], str] = {}
        for (co_k, body_k), by_kind in wi_tv_body_kinds.items():
            if len(by_kind) == 1:
                only_cands = next(iter(by_kind.values()))
                wi_tv_fallback[(co_k, body_k)] = max(only_cands, key=lambda item: item[0])[1]

        out_ids = []
        for d_cid, c22, tail, praw in zip(
            direct_matched.tolist(), co_vals, tails, raw_vals, strict=True
        ):
            if pd.notna(d_cid):
                out_ids.append(str(d_cid))
                continue
            hit: str | None = None
            for cand in (praw, tail):
                c_s = str(cand).strip()
                if len(c_s) == 10 and c_s.isdigit() and c_s in wi_cousub_map:
                    hit = wi_cousub_map[c_s]
                    break
            if hit is None:
                tk = _parse_wi_typed_vcu(tail or praw)
                hit = wi_co_map.get((c22, tk))
                if hit is None:
                    hit = wi_mc_map.get(tk)
                if hit is None:
                    hit = wi_uniq_map.get(tk)
                if hit is None and c22 and tk[0] in {"TOWN", "VILLAGE"} and tk[1]:
                    hit = wi_tv_fallback.get((c22, tk[1]))
            out_ids.append(hit)
        return pd.Series(out_ids, index=st_pbw.index, dtype="string")

    return direct_matched


def build_vcu_cd_vap_weights(
    pbw_df: pd.DataFrame,
    dim_vcu_df: pd.DataFrame,
    *,
    bef_df: pd.DataFrame | None = None,
    ct_town_bridge: pd.DataFrame | None = None,
    cousub_cd_df: pd.DataFrame | None = None,
    cd_col: str | None = None,
    states: Collection[str] | None = None,
) -> pd.DataFrame:
    """Build direct sub-county VCU/town-to-CD 2020 block-VAP allocation weights (100% offline).

    Eliminates destructive two-hop ``VCU -> county -> CD`` contiguity loss in New England and
    Wisconsin (CT, MA, ME, NH, RI, VT, WI) by mapping local precinct block weights directly to
    ``dim_vcu_jurisdiction.canonical_geo_id`` and intersecting 2020 Census blocks directly with
    congressional districts (from ``bef_df`` for CD120 or ``pbw_df`` CD columns for CD118/CD119).
    Optional ``cousub_cd_df`` is used when provided and never required during offline runs.
    """
    if pbw_df.empty or dim_vcu_df.empty:
        return apply_arrow_schema(pd.DataFrame(), VCU_CD_VAP_WEIGHTS_SCHEMA)

    work = pbw_df.copy()
    if "State_Abbr" in work.columns:
        work["State_Abbr"] = normalize_state_abbr(work["State_Abbr"])
    elif "county_fips_2022" in work.columns:
        work["State_Abbr"] = normalize_state_abbr(
            normalize_county_fips(work["county_fips_2022"]).str.slice(0, 2).map(STATE_FIPS_TO_ABBR)
        )
    elif "county_fips_2020" in work.columns:
        work["State_Abbr"] = normalize_state_abbr(
            normalize_county_fips(work["county_fips_2020"]).str.slice(0, 2).map(STATE_FIPS_TO_ABBR)
        )
    else:
        raise ValueError("pbw_df missing State_Abbr and county_fips_* columns.")

    target_states = (
        frozenset(str(s).strip().upper() for s in states) if states is not None else VCU_CD_STATES
    )
    work = work.loc[work["State_Abbr"].isin(target_states)].copy()
    if work.empty:
        return apply_arrow_schema(pd.DataFrame(), VCU_CD_VAP_WEIGHTS_SCHEMA)

    # Attach CD assignment from optional BEF DataFrame (e.g. Census RDO 2027 CD120 BEF).
    resolved_cd_col = cd_col
    if bef_df is not None and not bef_df.empty and "block_geoid_2020" in work.columns:
        bef_cd_col = resolved_cd_col
        if bef_cd_col is None or bef_cd_col not in bef_df.columns:
            for cand in ("cd120_geoid", "cd_geoid_120", "cd_geoid_119", "cd_geoid_118", "cd_geoid"):
                if cand in bef_df.columns:
                    bef_cd_col = cand
                    break
        if bef_cd_col is not None and "block_geoid_2020" in bef_df.columns:
            bef_sub = bef_df.loc[:, ["block_geoid_2020", bef_cd_col]].copy()
            bef_sub["block_geoid_2020"] = clean_opt_str(bef_sub["block_geoid_2020"])
            bef_sub["_bef_cd"] = clean_opt_str(bef_sub[bef_cd_col]).str.pad(
                4, side="left", fillchar="0"
            )
            bef_sub = bef_sub.dropna(subset=["block_geoid_2020", "_bef_cd"]).drop_duplicates(
                subset=["block_geoid_2020"], keep="first"
            )
            work["block_geoid_2020"] = clean_opt_str(work["block_geoid_2020"])
            work = work.merge(
                bef_sub[["block_geoid_2020", "_bef_cd"]],
                on="block_geoid_2020",
                how="left",
            )
            resolved_cd_col = "_bef_cd"

    if resolved_cd_col is None:
        for cand in ("cd_geoid_120", "cd120_geoid", "cd_geoid_119", "cd_geoid_118", "cd_geoid"):
            if cand in work.columns:
                resolved_cd_col = cand
                break
    if resolved_cd_col is None or resolved_cd_col not in work.columns:
        raise ValueError(
            f"pbw_df missing CD column {cd_col!r} (and no matching bef_df column provided)."
        )

    if "block_vap20_allocated" in work.columns:
        alloc_vap = pd.to_numeric(work["block_vap20_allocated"], errors="coerce").astype("float64")
    elif {"block_vap_2020", "block_to_precinct_weight"}.issubset(work.columns):
        alloc_vap = pd.to_numeric(work["block_vap_2020"], errors="coerce").astype(
            "float64"
        ) * pd.to_numeric(work["block_to_precinct_weight"], errors="coerce").astype("float64")
    elif "vap20" in work.columns:
        alloc_vap = pd.to_numeric(work["vap20"], errors="coerce").astype("float64")
    else:
        raise ValueError(
            "pbw_df must provide 'block_vap20_allocated', 'vap20', or both "
            "'block_vap_2020' and 'block_to_precinct_weight'."
        )

    cd_raw = clean_opt_str(work[resolved_cd_col])
    cd_norm = cd_raw.str.pad(4, side="left", fillchar="0")
    not_zz = ~cd_norm.str.upper().str.endswith("ZZ", na=False)
    valid = cd_norm.notna() & not_zz & np.isfinite(alloc_vap) & (alloc_vap > 0.0)
    work = work.loc[valid].copy()
    if work.empty:
        return apply_arrow_schema(pd.DataFrame(), VCU_CD_VAP_WEIGHTS_SCHEMA)

    work["_cd_geoid"] = cd_norm.loc[valid]
    work["_vap20"] = alloc_vap.loc[valid]
    if "das_small_area_risk_flag" in work.columns:
        work["_das_flag"] = (
            work["das_small_area_risk_flag"].astype("boolean").fillna(False).astype(bool)
        )
    else:
        work["_das_flag"] = False

    vcu_clean = dim_vcu_df.copy()
    vcu_clean["State_Abbr"] = normalize_state_abbr(vcu_clean["State_Abbr"])
    if "is_sub_county_vcu" in vcu_clean.columns:
        vcu_sub = vcu_clean.loc[
            vcu_clean["is_sub_county_vcu"].astype("boolean").fillna(False).astype(bool)
        ].copy()
    elif "geo_resolution" in vcu_clean.columns:
        vcu_sub = vcu_clean.loc[
            vcu_clean["geo_resolution"]
            .astype("string")
            .str.lower()
            .isin({"municipality_single_county", "multi_county", "municipal_board"})
        ].copy()
    else:
        vcu_sub = vcu_clean.copy()

    # Optional COUSUB-to-CD lookup (e.g. Census rel2020 cousub or MEDSL town-CD table).
    cousub_cd_map: dict[str, list[tuple[str, float]]] = {}
    if cousub_cd_df is not None and not cousub_cd_df.empty:
        cs_col = next(
            (
                c
                for c in (
                    "cousub_geoid_10",
                    "ct_town_fips",
                    "GEOID_COUSUB_20",
                    "canonical_geo_id",
                )
                if c in cousub_cd_df.columns
            ),
            None,
        )
        cs_cd_col = next(
            (
                c
                for c in (
                    "cd_geoid",
                    "cd_geoid_120",
                    "cd_geoid_119",
                    "cd_geoid_118",
                    "GEOID_CD119_20",
                )
                if c in cousub_cd_df.columns
            ),
            None,
        )
        cs_sh_col = next(
            (
                c
                for c in ("geo_to_cd_vap_share", "town_land_share_in_cd", "vap20", "arealand_part")
                if c in cousub_cd_df.columns
            ),
            None,
        )
        if cs_col and cs_cd_col:
            for rec in cousub_cd_df.to_dict(orient="records"):
                cs_k = clean_opt_str_scalar(rec.get(cs_col))
                cd_k = clean_opt_str_scalar(rec.get(cs_cd_col))
                if not cs_k or not cd_k or cd_k.upper().endswith("ZZ"):
                    continue
                sh_v = (
                    float(pd.to_numeric(rec.get(cs_sh_col), errors="coerce") or 1.0)
                    if cs_sh_col
                    else 1.0
                )
                if sh_v > 0.0:
                    cousub_cd_map.setdefault(cs_k, []).append((cd_k.zfill(4), sh_v))

    parts: list[pd.DataFrame] = []
    for st in sorted(work["State_Abbr"].dropna().astype(str).unique().tolist()):
        st_pbw = work.loc[work["State_Abbr"] == st].copy()
        vcu_st = vcu_sub.loc[vcu_sub["State_Abbr"] == st].copy()
        if vcu_st.empty:
            continue

        mapped = _map_state_pbw_to_vcu(st, st_pbw, vcu_st, ct_town_bridge=ct_town_bridge)
        matched_mask = mapped.notna()

        # Maine fallback when pbw_df uses Maine SOS numeric precinct IDs (e.g. 2024:ME:23011:11010)
        # instead of Census 10-digit COUSUBs (guarding against <1% accidental numeric collisions):
        # 1. All 15 unsplit ME counties map every constituent town 100% unambiguously to the
        #    county's unique CD from pbw_df.
        # 2. Kennebec County (23011) maps via cousub_cd_df first, or Maine's statutory 21-A M.R.S.
        #    sec. 1206 29-town CD assignment strictly when pbw_df confirms 23011 splits cleanly
        #    across {"2301", "2302"} with zero split precincts.
        st_tot_vap = float(st_pbw["_vap20"].sum())
        matched_vap_share = (
            float(st_pbw.loc[matched_mask, "_vap20"].sum()) / st_tot_vap
            if st_tot_vap > 0.0
            else 0.0
        )
        use_me_sos_fallback = st == "ME" and matched_vap_share < 0.50

        if matched_mask.any() and not use_me_sos_fallback:
            m_sub = st_pbw.loc[matched_mask].copy()
            m_sub["canonical_geo_id"] = mapped.loc[matched_mask]
            agg = (
                m_sub.groupby(["State_Abbr", "canonical_geo_id", "_cd_geoid"], as_index=False)
                .agg(vap20=("_vap20", "sum"), _das_flag=("_das_flag", "any"))
                .rename(columns={"_cd_geoid": "cd_geoid"})
            )
            parts.append(agg)

        if use_me_sos_fallback:
            co_col = (
                "county_fips_2022"
                if "county_fips_2022" in st_pbw.columns
                else ("county_fips_2020" if "county_fips_2020" in st_pbw.columns else None)
            )
            if co_col is not None:
                st_pbw["_co"] = normalize_county_fips(st_pbw[co_col])
                co_cd_vap = (
                    st_pbw.dropna(subset=["_co"])
                    .groupby(["_co", "_cd_geoid"], as_index=False)
                    .agg(vap20=("_vap20", "sum"), _das_flag=("_das_flag", "any"))
                )
                co_cds: dict[str, set[str]] = {}
                co_vap_map: dict[tuple[str, str], float] = {}
                for r in co_cd_vap.to_dict(orient="records"):
                    co_k = str(r["_co"])
                    cd_k = str(r["_cd_geoid"])
                    co_cds.setdefault(co_k, set()).add(cd_k)
                    co_vap_map[(co_k, cd_k)] = float(r["vap20"])
                # Check if 23011 precincts in pbw_df are strictly unsplit across {"2301", "2302"}
                k_sub = st_pbw.loc[st_pbw["_co"] == "23011"]
                k_unsplit_ok = False
                if (
                    not k_sub.empty
                    and co_cds.get("23011") == {"2301", "2302"}
                    and "precinct_id_canonical" in k_sub.columns
                ):
                    k_pct_cds = k_sub.groupby("precinct_id_canonical")["_cd_geoid"].nunique()
                    k_unsplit_ok = bool((k_pct_cds == 1).all())

                me_rows: list[dict[str, Any]] = []
                # Group ME VCUs by county to allocate county-CD VAP evenly as fallback weight.
                vcu_me_valid = vcu_st.dropna(subset=["county_fips_2022"]).copy()
                vcu_me_valid["_co"] = normalize_county_fips(vcu_me_valid["county_fips_2022"])
                for co_val, grp_vcu in vcu_me_valid.groupby("_co", sort=True):
                    co_s = str(co_val)
                    cds_in_co = co_cds.get(co_s, set())
                    if not cds_in_co:
                        continue
                    if len(cds_in_co) == 1:
                        only_cd = next(iter(cds_in_co))
                        per_town_vap = co_vap_map.get((co_s, only_cd), 0.0) / max(len(grp_vcu), 1)
                        for cid in grp_vcu["canonical_geo_id"].astype(str).tolist():
                            me_rows.append(
                                {
                                    "State_Abbr": "ME",
                                    "canonical_geo_id": cid,
                                    "cd_geoid": only_cd,
                                    "vap20": per_town_vap,
                                    "_das_flag": per_town_vap < _DAS_SMALL_AREA_VAP_THRESHOLD,
                                }
                            )
                    else:
                        # Split county: prefer explicit cousub_cd_df, then verified statutory 23011.
                        assigned_by_cd: dict[str, list[tuple[str, float]]] = {}
                        for cid in grp_vcu["canonical_geo_id"].astype(str).tolist():
                            if cid in cousub_cd_map:
                                tot_s = sum(w for _, w in cousub_cd_map[cid])
                                for cd_v, w_v in cousub_cd_map[cid]:
                                    assigned_by_cd.setdefault(cd_v, []).append(
                                        (cid, w_v / max(tot_s, 1e-12))
                                    )
                            elif (
                                co_s == "23011"
                                and k_unsplit_ok
                                and cid in _ME_KENNEBEC_STATUTORY_CD
                            ):
                                assigned_by_cd.setdefault(
                                    _ME_KENNEBEC_STATUTORY_CD[cid], []
                                ).append((cid, 1.0))
                        for cd_v, town_list in assigned_by_cd.items():
                            w_sum = sum(w for _, w in town_list)
                            cd_co_vap = co_vap_map.get((co_s, cd_v), 0.0)
                            for cid, w_v in town_list:
                                tvap = cd_co_vap * (w_v / max(w_sum, 1e-12))
                                me_rows.append(
                                    {
                                        "State_Abbr": "ME",
                                        "canonical_geo_id": cid,
                                        "cd_geoid": cd_v,
                                        "vap20": tvap,
                                        "_das_flag": tvap < _DAS_SMALL_AREA_VAP_THRESHOLD,
                                    }
                                )
                if me_rows:
                    parts.append(pd.DataFrame(me_rows))

    if not parts:
        return apply_arrow_schema(pd.DataFrame(), VCU_CD_VAP_WEIGHTS_SCHEMA)

    out = pd.concat(parts, ignore_index=True)
    out = out.groupby(
        ["State_Abbr", "canonical_geo_id", "cd_geoid"], as_index=False, sort=True
    ).agg(vap20=("vap20", "sum"), _das_flag=("_das_flag", "any"))
    out = out.loc[out["vap20"] > 0.0].copy()
    if out.empty:
        return apply_arrow_schema(pd.DataFrame(), VCU_CD_VAP_WEIGHTS_SCHEMA)

    out["total_vap"] = out.groupby(["State_Abbr", "canonical_geo_id"])["vap20"].transform("sum")
    cd_tot = out.groupby("cd_geoid")["vap20"].transform("sum")
    out["geo_to_cd_vap_share"] = np.clip(out["vap20"] / out["total_vap"], 0.0, 1.0)
    out["cd_vap_share_from_geo"] = np.clip(out["vap20"] / cd_tot, 0.0, 1.0)
    out["geo_cd_count"] = (
        out.groupby(["State_Abbr", "canonical_geo_id"])["cd_geoid"]
        .transform("nunique")
        .astype("int64")
    )
    out["is_split_geo"] = out["geo_cd_count"] > 1
    out["das_small_area_risk_flag"] = out["_das_flag"].astype(bool) | (
        out["total_vap"] < _DAS_SMALL_AREA_VAP_THRESHOLD
    )
    out["weight_basis"] = WEIGHT_BASIS_VCU_BLOCK_VAP_2020
    out = (
        out.drop(columns=["_das_flag"])
        .sort_values(["State_Abbr", "canonical_geo_id", "cd_geoid"], kind="mergesort")
        .reset_index(drop=True)
    )
    return apply_arrow_schema(out, VCU_CD_VAP_WEIGHTS_SCHEMA)


def resolve_cd_crosswalk_weights(
    crosswalk_df: pd.DataFrame,
    *,
    county_col: str | None = None,
    cd_col: str | None = None,
    county_share_col: str | None = None,
    weight_basis: str | None = None,
    congress: int | None = None,
) -> tuple[pd.DataFrame, str, str, str, str]:
    """Resolve crosswalk columns, weight basis, and exclude 0-pop water-only ZZ slivers.

    Priority when ``county_share_col`` is omitted:
    1. ``county_vap_share_in_cd`` -> ``block_vap_2020`` (exact 2020 block-tabulated VAP)
    2. ``afact_county_to_cd`` -> ``pop_2020_geocorr`` (MCDC Geocorr 2022 population share)
    3. ``county_land_share_in_cd`` -> ``arealand_2020_fallback`` (Census rel2020 land area)

    Returns ``(filtered_df, resolved_county_col, resolved_cd_col, resolved_share_col,
    resolved_weight_basis)``.
    """
    if crosswalk_df.empty:
        r_co = county_col or "county_fips_2022"
        r_cd = cd_col or "cd_geoid"
        r_sh = county_share_col or "county_land_share_in_cd"
        r_wb = weight_basis or _SHARE_COL_TO_BASIS.get(r_sh, WEIGHT_BASIS_AREALAND_2020_FALLBACK)
        return crosswalk_df.copy(), r_co, r_cd, r_sh, r_wb

    cw = crosswalk_df.copy()
    if "congress" in cw.columns:
        cong_num = pd.to_numeric(cw["congress"], errors="coerce")
        if congress is not None:
            cw = cw.loc[cong_num == int(congress)].copy()
        else:
            uniq_cong = sorted(int(v) for v in cong_num.dropna().unique().tolist())
            if len(uniq_cong) > 1:
                raise ValueError(
                    f"crosswalk_df contains multiple congress values {uniq_cong}; "
                    "pass an explicit congress= filter before resolving weights."
                )

    resolved_cd_col = cd_col
    if resolved_cd_col is None:
        for cand in ("cd_geoid_119", "cd_geoid_118", "cd_geoid_120", "cd_geoid"):
            if cand in cw.columns:
                resolved_cd_col = cand
                break
    if resolved_cd_col is None or resolved_cd_col not in cw.columns:
        raise ValueError(
            f"crosswalk_df missing CD identifier column (tried {cd_col!r} / cd_geoid*)."
        )

    resolved_county_col = county_col
    if resolved_county_col is None:
        for cand in (
            "county_fips_2022",
            "county_fips_2020",
            "canonical_geo_id",
            "precinct_id_canonical",
        ):
            if cand in cw.columns:
                resolved_county_col = cand
                break
    if resolved_county_col is None or resolved_county_col not in cw.columns:
        raise ValueError(
            f"crosswalk_df missing county/geo identifier column (tried {county_col!r})."
        )

    resolved_share_col = county_share_col
    if resolved_share_col is None:
        for cand_share, _cand_part, _cand_basis in _SHARE_COL_PRIORITY:
            if cand_share in cw.columns:
                resolved_share_col = cand_share
                break
    if resolved_share_col is None or resolved_share_col not in cw.columns:
        raise ValueError(
            f"crosswalk_df missing required share column {county_share_col!r} "
            "(tried geo_to_cd_vap_share, precinct_block_vap_share_in_cd, "
            "county_vap_share_in_cd, afact_county_to_cd, county_land_share_in_cd)."
        )

    resolved_basis = weight_basis
    if resolved_basis is None and "weight_basis" in cw.columns:
        wb_vals = cw["weight_basis"].dropna().astype(str).str.strip().unique().tolist()
        if len(wb_vals) == 1 and wb_vals[0] in {
            WEIGHT_BASIS_VCU_BLOCK_VAP_2020,
            WEIGHT_BASIS_PRECINCT_BLOCK_NLCD_2020,
        }:
            resolved_basis = wb_vals[0]
    if resolved_basis is None:
        resolved_basis = _SHARE_COL_TO_BASIS.get(resolved_share_col, "custom")

    # Exclude 0-pop water-only ZZ rows cleanly so they never distort denominators or CD counts.
    cd_norm = cw[resolved_cd_col].astype("string").str.strip().str.upper()
    not_zz = ~cd_norm.str.endswith("ZZ", na=False)
    if "cd_code" in cw.columns:
        not_zz = not_zz & (cw["cd_code"].astype("string").str.strip().str.upper() != "ZZ")
    cw = cw.loc[not_zz].copy()

    # For demographic (VAP / pop20) weighting, also exclude flagged zero-population slivers.
    if (
        resolved_basis
        in {
            WEIGHT_BASIS_VCU_BLOCK_VAP_2020,
            WEIGHT_BASIS_PRECINCT_BLOCK_NLCD_2020,
            WEIGHT_BASIS_BLOCK_VAP_2020,
            WEIGHT_BASIS_POP_2020_GEOCORR,
        }
        and "is_zero_pop_sliver" in cw.columns
    ):
        sliver_mask = cw["is_zero_pop_sliver"].astype("boolean").fillna(False).astype(bool)
        cw = cw.loc[~sliver_mask].copy()

    # Re-normalize MCDC Geocorr afact_county_to_cd rounding drift (e.g. 0.9999 / 1.0001 across
    # ~30 counties) per county so full-county shares sum to exact 1.0 (never altering partial test
    # slices where county share sum differs from 1.0 by more than 0.001). Never read afact2.
    if resolved_basis == WEIGHT_BASIS_POP_2020_GEOCORR and not cw.empty:
        co_key = normalize_county_fips(cw[resolved_county_col])
        raw_w = pd.to_numeric(cw[resolved_share_col], errors="coerce").astype("float64")
        valid_w = co_key.notna() & raw_w.notna() & (raw_w > 0.0)
        if valid_w.any():
            sub_co = co_key.loc[valid_w]
            grp_sum = raw_w.loc[valid_w].groupby(sub_co).transform("sum")
            needs_renorm = ((grp_sum - 1.0).abs() <= 0.001) & ((grp_sum - 1.0).abs() > 0.0)
            if needs_renorm.any():
                renorm_w = raw_w.copy()
                if "pop20" in cw.columns:
                    pop_vals = pd.to_numeric(cw.loc[valid_w, "pop20"], errors="coerce").astype(
                        "float64"
                    )
                    pop_sum = pop_vals.groupby(sub_co).transform("sum")
                    use_pop = needs_renorm & pop_vals.notna() & (pop_vals > 0.0) & (pop_sum > 0.0)
                    use_afact = needs_renorm & (~use_pop)
                    if use_pop.any():
                        renorm_w.loc[use_pop.index[use_pop]] = (
                            pop_vals.loc[use_pop] / pop_sum.loc[use_pop]
                        )
                    if use_afact.any():
                        renorm_w.loc[use_afact.index[use_afact]] = (
                            raw_w.loc[use_afact.index[use_afact]] / grp_sum.loc[use_afact]
                        )
                else:
                    renorm_w.loc[needs_renorm.index[needs_renorm]] = (
                        raw_w.loc[needs_renorm.index[needs_renorm]] / grp_sum.loc[needs_renorm]
                    )
                cw[resolved_share_col] = renorm_w

    return cw, resolved_county_col, resolved_cd_col, resolved_share_col, resolved_basis


def _normalize_geo_key(series: pd.Series, col_name: str) -> pd.Series:
    """Normalize county FIPS columns to 5 digits and VCU/precinct keys to stripped strings."""
    if col_name in {"county_fips_2022", "county_fips_2020", "county_fips"}:
        return normalize_county_fips(series)
    return clean_opt_str(series)


def _infer_cd_aggregation_grain(
    requested: Literal["auto", "precinct", "vcu_town", "county", "statewide_at_large"],
    *,
    resolved_geo_col: str,
    resolved_share_col: str,
    resolved_basis: str,
) -> str:
    if requested != "auto":
        if requested not in VALID_CD_AGGREGATION_GRAINS:
            raise ValueError(f"Unsupported cd_aggregation_grain: {requested!r}")
        return requested
    if resolved_geo_col == "precinct_id_canonical":
        return "precinct"
    if (
        resolved_geo_col == "canonical_geo_id"
        or resolved_share_col == "geo_to_cd_vap_share"
        or resolved_basis == WEIGHT_BASIS_VCU_BLOCK_VAP_2020
    ):
        return "vcu_town"
    if resolved_basis == WEIGHT_BASIS_STATEWIDE_AT_LARGE:
        return "statewide_at_large"
    return "county"


def aggregate_geo_to_cd_manski(
    geo_metrics_df: pd.DataFrame,
    crosswalk_df: pd.DataFrame,
    *,
    metric_col: str,
    denom_col: str | None = None,
    geo_col: str | None = None,
    cd_col: str | None = None,
    geo_share_col: str | None = None,
    weight_col: str | None = None,
    weight_basis: str | None = None,
    cd_aggregation_grain: Literal[
        "auto", "precinct", "vcu_town", "county", "statewide_at_large"
    ] = "auto",
    mode: Literal["auto", "rate", "count"] = "auto",
    value_min: float = 0.0,
    value_max: float = 1.0,
    exact_share_threshold: float = DEFAULT_EXACT_SHARE_THRESHOLD,
    split_tol: float = 1e-9,
) -> pd.DataFrame:
    """Aggregate precinct, VCU/town, or county metrics to CDs with sharp Manski bounds.

    Generalizes :func:`aggregate_county_to_cd_manski` to operate natively on any geographic
    unit (``canonical_geo_id`` VCU/town, ``precinct_id_canonical``, or ``county_fips_2022`` /
    ``county_fips_2020``) without duplicating Duncan-Davis / Manski math. Emits
    ``cd_aggregation_grain`` (``"precinct" | "vcu_town" | "county" | "statewide_at_large"``),
    ``vcu_unit_count``, and ``das_small_area_risk_flag`` alongside all standard
    :data:`MANSKI_AGG_SCHEMA` columns.
    """
    if geo_metrics_df.empty or crosswalk_df.empty:
        return apply_arrow_schema(pd.DataFrame(), MANSKI_GEO_AGG_SCHEMA)

    cw, resolved_geo_col, resolved_cd_col, resolved_share_col, resolved_basis = (
        resolve_cd_crosswalk_weights(
            crosswalk_df,
            county_col=geo_col,
            cd_col=cd_col,
            county_share_col=geo_share_col,
            weight_basis=weight_basis,
        )
    )
    resolved_grain = _infer_cd_aggregation_grain(
        cd_aggregation_grain,
        resolved_geo_col=resolved_geo_col,
        resolved_share_col=resolved_share_col,
        resolved_basis=resolved_basis,
    )

    for col_name, df_label, frame in (
        (resolved_geo_col, "geo_metrics_df", geo_metrics_df),
        (metric_col, "geo_metrics_df", geo_metrics_df),
    ):
        if col_name not in frame.columns:
            raise ValueError(f"{df_label} missing required column {col_name!r}.")
    if denom_col is not None and denom_col not in geo_metrics_df.columns:
        raise ValueError(f"geo_metrics_df missing denom_col {denom_col!r}.")

    if cw.empty:
        return apply_arrow_schema(pd.DataFrame(), MANSKI_GEO_AGG_SCHEMA)

    cw["_geo_key"] = _normalize_geo_key(cw[resolved_geo_col], resolved_geo_col)
    cw["_cd_key"] = cw[resolved_cd_col].astype("string").str.strip().str.zfill(4)
    cw["_w"] = pd.to_numeric(cw[resolved_share_col], errors="coerce").astype("float64")
    cw = cw.loc[cw["_geo_key"].notna() & cw["_cd_key"].notna() & (cw["_w"] > 0.0)].copy()
    if cw.empty:
        return apply_arrow_schema(pd.DataFrame(), MANSKI_GEO_AGG_SCHEMA)

    # Determine split status per geographic unit from the filtered positive-weight crosswalk.
    if "is_split_geo" in cw.columns:
        cw["_is_split"] = cw["is_split_geo"].astype(bool) | (cw["_w"] < (1.0 - split_tol))
    elif "is_split_county" in cw.columns:
        cw["_is_split"] = cw["is_split_county"].astype(bool) | (cw["_w"] < (1.0 - split_tol))
    else:
        cd_per_geo = cw.groupby("_geo_key")["_cd_key"].transform("nunique")
        cw["_is_split"] = (cd_per_geo > 1) | (cw["_w"] < (1.0 - split_tol))

    if "das_small_area_risk_flag" in cw.columns:
        cw["_das_flag"] = (
            cw["das_small_area_risk_flag"].astype("boolean").fillna(False).astype(bool)
        )
    else:
        cw["_das_flag"] = False

    # Deduplicate crosswalk to 1 row per (cd, geo) and compute full-CD crosswalk coverage
    # baselines BEFORE joining geo_metrics_df so missing units always penalize exact_share,
    # force requires_manski_bounds=True, and suppress cd_metric_point_safe to NaN.
    cw = cw.drop_duplicates(subset=["_cd_key", "_geo_key"], keep="last").reset_index(drop=True)
    default_part_col = _SHARE_COL_TO_PART_WEIGHT.get(resolved_share_col)

    def _resolve_cw_structural_weight(frame: pd.DataFrame) -> np.ndarray:
        share_arr = np.clip(frame["_w"].to_numpy(dtype="float64"), 0.0, 1.0)
        if default_part_col is not None and default_part_col in frame.columns:
            vals = (
                pd.to_numeric(frame[default_part_col], errors="coerce")
                .fillna(0.0)
                .to_numpy("float64")
            )
            if np.any(vals > 0.0):
                return np.maximum(vals, 0.0)
        if "arealand_part" in frame.columns:
            vals = (
                pd.to_numeric(frame["arealand_part"], errors="coerce")
                .fillna(0.0)
                .to_numpy("float64")
            )
            if np.any(vals > 0.0):
                return np.maximum(vals, 0.0)
        return share_arr

    cw["_cw_base_w"] = _resolve_cw_structural_weight(cw)
    cw_cd_totals = (
        pd.DataFrame(
            {
                "cd_geoid": cw["_cd_key"].to_numpy(),
                "cw_n_units": np.ones(len(cw), dtype="int64"),
                "cw_n_unsplit": (~cw["_is_split"].to_numpy(dtype=bool)).astype("int64"),
                "cw_n_split": cw["_is_split"].to_numpy(dtype=bool).astype("int64"),
                "cw_total_w": cw["_cw_base_w"].to_numpy(dtype="float64"),
                "cw_das_any": cw["_das_flag"].to_numpy(dtype=bool),
            }
        )
        .groupby("cd_geoid", as_index=False, sort=True)
        .agg(
            cw_n_units=("cw_n_units", "sum"),
            cw_n_unsplit=("cw_n_unsplit", "sum"),
            cw_n_split=("cw_n_split", "sum"),
            cw_total_w=("cw_total_w", "sum"),
            cw_das_any=("cw_das_any", "any"),
        )
    )

    metrics_cols = [resolved_geo_col, metric_col]
    if denom_col is not None:
        metrics_cols.append(denom_col)
    if (
        weight_col is not None
        and weight_col in geo_metrics_df.columns
        and weight_col not in metrics_cols
    ):
        metrics_cols.append(weight_col)

    m = geo_metrics_df.loc[:, metrics_cols].copy()
    m["_geo_key"] = _normalize_geo_key(m[resolved_geo_col], resolved_geo_col)
    m["_y"] = pd.to_numeric(m[metric_col], errors="coerce").astype("float64")
    if denom_col is not None:
        m["_d"] = pd.to_numeric(m[denom_col], errors="coerce").astype("float64")
    if weight_col is not None and weight_col in m.columns:
        m["_ext_w"] = pd.to_numeric(m[weight_col], errors="coerce").astype("float64")
    m = m.dropna(subset=["_geo_key", "_y"]).drop_duplicates(subset=["_geo_key"], keep="last")

    # Left-join metrics onto the full crosswalk so unobserved units remain visible in coverage.
    left_joined = cw.merge(
        m.drop(columns=[resolved_geo_col]),
        on="_geo_key",
        how="left",
    )
    if denom_col is not None:
        eff_mode = "rate_from_counts"
        y_all = left_joined["_y"].to_numpy(dtype="float64")
        d_all = left_joined["_d"].to_numpy(dtype="float64")
        # Verified-zero units (d == 0, y == 0) are observed with zero numerator/denominator
        # contribution rather than missing crosswalk units (preventing spurious [0, 1] Manski
        # widening in low-volume sub-county metrics such as WI/CT/MA provisional ballots).
        obs_mask = np.isfinite(d_all) & (d_all >= 0.0) & np.isfinite(y_all) & (y_all >= 0.0)
    elif mode == "rate":
        eff_mode = "bounded_rate"
        obs_mask = left_joined["_y"].notna().to_numpy(dtype=bool)
    else:
        eff_mode = "count"
        obs_mask = left_joined["_y"].notna().to_numpy(dtype=bool)

    joined = left_joined.loc[obs_mask].copy().reset_index(drop=True)
    if joined.empty:
        return apply_arrow_schema(pd.DataFrame(), MANSKI_GEO_AGG_SCHEMA)

    w = np.clip(joined["_w"].to_numpy(dtype="float64"), 0.0, 1.0)
    y = joined["_y"].to_numpy(dtype="float64")
    is_split = joined["_is_split"].to_numpy(dtype=bool)

    def _resolve_part_weight(frame: pd.DataFrame, share_arr: np.ndarray) -> np.ndarray:
        if "_ext_w" in frame.columns:
            return share_arr * frame["_ext_w"].fillna(0.0).to_numpy(dtype="float64")
        if weight_col is not None and weight_col in frame.columns:
            return pd.to_numeric(frame[weight_col], errors="coerce").fillna(0.0).to_numpy("float64")
        if default_part_col is not None and default_part_col in frame.columns:
            return (
                pd.to_numeric(frame[default_part_col], errors="coerce")
                .fillna(0.0)
                .to_numpy("float64")
            )
        if "arealand_part" in frame.columns:
            return (
                pd.to_numeric(frame["arealand_part"], errors="coerce")
                .fillna(0.0)
                .to_numpy("float64")
            )
        return share_arr

    if eff_mode == "rate_from_counts":
        d = joined["_d"].to_numpy(dtype="float64")
        if np.any(y > d + 1e-9):
            raise ValueError(
                f"aggregate_geo_to_cd_manski rate_from_counts requires 0 <= {metric_col} <= "
                f"{denom_col}; found rows with numerator > denominator."
            )
        y_clipped = np.minimum(y, d)
        d_part = w * d
        y_weighted = w * y_clipped
        # Sharp Duncan-Davis / Manski bounds on count Y_{g,d} inside split unit g:
        y_lo = np.where(is_split, np.maximum(0.0, y_clipped - (d - d_part)), y_clipped)
        y_hi = np.where(is_split, np.minimum(y_clipped, d_part), y_clipped)
        part_weight = d_part
        rate_lo_bnd, rate_hi_bnd = 0.0, 1.0
    elif eff_mode == "bounded_rate":
        lo_bnd = float(value_min)
        hi_bnd = float(value_max)
        if hi_bnd <= lo_bnd:
            raise ValueError(f"value_max ({hi_bnd}) must exceed value_min ({lo_bnd}).")
        if np.any((~np.isfinite(y)) | (y < lo_bnd - 1e-9) | (y > hi_bnd + 1e-9)):
            raise ValueError(
                f"aggregate_geo_to_cd_manski bounded_rate requires {metric_col} within "
                f"[{lo_bnd}, {hi_bnd}]; found out-of-bounds value(s)."
            )
        y = np.clip(y, lo_bnd, hi_bnd)
        part_weight = _resolve_part_weight(joined, w)
        r_lo = np.where(
            is_split,
            np.maximum(lo_bnd, (y - (1.0 - w) * hi_bnd) / np.maximum(w, 1e-12)),
            y,
        )
        r_hi = np.where(
            is_split,
            np.minimum(hi_bnd, (y - (1.0 - w) * lo_bnd) / np.maximum(w, 1e-12)),
            y,
        )
        y_lo = part_weight * r_lo
        y_hi = part_weight * r_hi
        y_weighted = part_weight * y
        d_part = part_weight
        rate_lo_bnd, rate_hi_bnd = lo_bnd, hi_bnd
    else:
        # Extensive count mode (Y_g >= 0)
        if np.any(y < 0.0):
            raise ValueError(
                f"aggregate_geo_to_cd_manski count mode requires non-negative {metric_col}."
            )
        y_lo = np.where(is_split, 0.0, y)
        y_hi = y
        y_weighted = w * y
        part_weight = _resolve_part_weight(joined, w)
        d_part = np.full(len(joined), np.nan, dtype="float64")
        rate_lo_bnd, rate_hi_bnd = 0.0, 1.0

    work = pd.DataFrame(
        {
            "cd_geoid": joined["_cd_key"].to_numpy(),
            "obs_n_units": np.ones(len(joined), dtype="int64"),
            "obs_n_unsplit": (~is_split).astype("int64"),
            "obs_n_split": is_split.astype("int64"),
            "obs_cw_w": joined["_cw_base_w"].to_numpy(dtype="float64"),
            "exact_w": np.where(~is_split, part_weight, 0.0),
            "total_w": part_weight,
            "y_lo": y_lo,
            "y_hi": y_hi,
            "y_est": y_weighted,
            "d_part": np.where(np.isfinite(d_part), d_part, 0.0),
        }
    )
    grouped = work.groupby("cd_geoid", as_index=False, sort=True).sum(numeric_only=True)
    if eff_mode == "rate_from_counts":
        # Drop CDs whose total observed denominator is zero (undefined 0/0 rate).
        grouped = grouped.loc[grouped["d_part"] > 0.0].copy().reset_index(drop=True)
        if grouped.empty:
            return apply_arrow_schema(pd.DataFrame(), MANSKI_GEO_AGG_SCHEMA)
    grouped = grouped.merge(cw_cd_totals, on="cd_geoid", how="left")

    cw_n_u = grouped["cw_n_units"].to_numpy(dtype="int64")
    obs_n_u = grouped["obs_n_units"].to_numpy(dtype="int64")
    has_missing = obs_n_u < cw_n_u

    cw_tot_w = grouped["cw_total_w"].to_numpy(dtype="float64")
    obs_cw_w = grouped["obs_cw_w"].to_numpy(dtype="float64")
    raw_obs_cw_share = np.where(
        cw_tot_w > 0.0,
        np.clip(obs_cw_w / np.maximum(cw_tot_w, 1e-12), 0.0, 1.0),
        np.where(cw_n_u > 0, obs_n_u / np.maximum(cw_n_u, 1), 0.0),
    )
    obs_cw_share = np.where(has_missing, raw_obs_cw_share, 1.0)
    missing_cw_share = np.clip(1.0 - obs_cw_share, 0.0, 1.0)

    tot_w = grouped["total_w"].to_numpy(dtype="float64")
    ex_w = grouped["exact_w"].to_numpy(dtype="float64")
    obs_exact_share = np.where(tot_w > 0.0, ex_w / np.maximum(tot_w, 1e-12), 0.0)
    exact_share = np.clip(obs_exact_share * obs_cw_share, 0.0, 1.0)

    if eff_mode in {"rate_from_counts", "bounded_rate"}:
        denom_sum = grouped["d_part"].to_numpy(dtype="float64")
        lo_obs = np.where(
            denom_sum > 0.0,
            grouped["y_lo"].to_numpy("float64") / np.maximum(denom_sum, 1e-12),
            np.nan,
        )
        est_out = np.where(
            denom_sum > 0.0,
            grouped["y_est"].to_numpy("float64") / np.maximum(denom_sum, 1e-12),
            np.nan,
        )
        hi_obs = np.where(
            denom_sum > 0.0,
            grouped["y_hi"].to_numpy("float64") / np.maximum(denom_sum, 1e-12),
            np.nan,
        )
        # Missing crosswalk units contribute worst-case [rate_lo_bnd, rate_hi_bnd] bounds.
        lo_out = np.where(
            has_missing,
            obs_cw_share * lo_obs + missing_cw_share * rate_lo_bnd,
            lo_obs,
        )
        hi_out = np.where(
            has_missing,
            obs_cw_share * hi_obs + missing_cw_share * rate_hi_bnd,
            hi_obs,
        )
        denom_out = (
            denom_sum
            if eff_mode == "rate_from_counts"
            else np.full(len(grouped), np.nan, dtype="float64")
        )
    else:
        lo_out = grouped["y_lo"].to_numpy(dtype="float64")
        est_out = grouped["y_est"].to_numpy(dtype="float64")
        hi_out = grouped["y_hi"].to_numpy(dtype="float64")
        denom_out = np.full(len(grouped), np.nan, dtype="float64")

    # Enforce strict floating-point ordering lower <= weighted_est <= upper (guarding 1e-16 noise).
    lo_out = np.minimum(lo_out, est_out)
    hi_out = np.maximum(hi_out, est_out)

    has_split = grouped["cw_n_split"].to_numpy(dtype="int64") > 0
    requires_manski = (exact_share < float(exact_share_threshold)) | has_missing
    point_safe = np.where((~has_split) & (~has_missing), est_out, np.nan)
    vcu_counts = (
        cw_n_u
        if resolved_grain in {"vcu_town", "precinct"}
        else np.zeros(len(grouped), dtype="int64")
    )

    out = pd.DataFrame(
        {
            "cd_geoid": grouped["cd_geoid"],
            "State_Abbr": normalize_state_abbr(
                grouped["cd_geoid"].astype("string").str.slice(0, 2).map(STATE_FIPS_TO_ABBR)
            ),
            "metric_name": np.full(len(grouped), metric_col, dtype=object),
            "aggregation_mode": np.full(len(grouped), eff_mode, dtype=object),
            "weight_basis": np.full(len(grouped), resolved_basis, dtype=object),
            "n_counties_total": cw_n_u,
            "n_unsplit_counties": grouped["cw_n_unsplit"],
            "n_split_counties": grouped["cw_n_split"],
            "exact_share": exact_share,
            "has_split_counties": has_split,
            "requires_manski_bounds": requires_manski,
            "cd_metric_lower": lo_out,
            "cd_metric_weighted_est": est_out,
            "cd_metric_upper": hi_out,
            "manski_bound_width": np.maximum(0.0, hi_out - lo_out),
            "cd_denom_weighted_est": denom_out,
            "cd_metric_point_safe": point_safe,
            "cd_aggregation_grain": np.full(len(grouped), resolved_grain, dtype=object),
            "vcu_unit_count": vcu_counts,
            "das_small_area_risk_flag": grouped["cw_das_any"].to_numpy(dtype=bool),
        }
    )
    out = out.sort_values("cd_geoid", kind="mergesort").reset_index(drop=True)
    return apply_arrow_schema(out, MANSKI_GEO_AGG_SCHEMA)


def aggregate_county_to_cd_manski(
    county_metrics_df: pd.DataFrame,
    crosswalk_df: pd.DataFrame,
    *,
    metric_col: str,
    denom_col: str | None = None,
    county_col: str = "county_fips_2022",
    cd_col: str | None = None,
    county_share_col: str | None = None,
    weight_col: str | None = None,
    weight_basis: str | None = None,
    mode: Literal["auto", "rate", "count"] = "auto",
    value_min: float = 0.0,
    value_max: float = 1.0,
    exact_share_threshold: float = DEFAULT_EXACT_SHARE_THRESHOLD,
    split_tol: float = 1e-9,
) -> pd.DataFrame:
    """Aggregate county-level metrics to Congressional Districts with sharp Manski bounds.

    Thin backwards-compatible wrapper over :func:`aggregate_geo_to_cd_manski` projecting
    strictly to :data:`MANSKI_AGG_SCHEMA` (zero duplicated Manski math).
    """
    full = aggregate_geo_to_cd_manski(
        county_metrics_df,
        crosswalk_df,
        metric_col=metric_col,
        denom_col=denom_col,
        geo_col=county_col,
        cd_col=cd_col,
        geo_share_col=county_share_col,
        weight_col=weight_col,
        weight_basis=weight_basis,
        cd_aggregation_grain="county",
        mode=mode,
        value_min=value_min,
        value_max=value_max,
        exact_share_threshold=exact_share_threshold,
        split_tol=split_tol,
    )
    return apply_arrow_schema(full.loc[:, MANSKI_AGG_SCHEMA.names], MANSKI_AGG_SCHEMA)


def download_rel2020_files(
    data_dir: Path | None = None,
    *,
    urls: Mapping[str, str] | None = None,
    ct_only_cousub: bool = False,
    offline: bool = False,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = 120.0,
) -> tuple[dict[str, Path], dict[str, str], dict[str, str]]:
    """Download zero-key Census rel2020 relationship text files with Tier A content guard."""
    cpaths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    active_urls = dict(REL2020_URLS if urls is None else urls)
    if urls is None and ct_only_cousub:
        active_urls["cd119_cousub"] = CD119_COUSUB_CT_URL

    downloaded: dict[str, Path] = {}
    hashes: dict[str, str] = {}
    for key, url in sorted(active_urls.items()):
        fname = Path(url.split("?", 1)[0]).name or f"{key}.txt"
        dest = cpaths.raw_dir / fname
        path, sha = fetch_with_content_guard(
            url,
            dest,
            tier=CONNECTOR_TIER,
            expected_kind="text",
            client=client,
            transport=transport,
            timeout=timeout,
            offline=offline,
            label=f"Census rel2020 ({key})",
        )
        downloaded[key] = path
        hashes[key] = sha
    return downloaded, hashes, active_urls


def run_cd_sld_manski(
    data_dir: Path | None = None,
    *,
    urls: Mapping[str, str] | None = None,
    ct_only_cousub: bool = False,
    ct_crosswalk_path: Path | None = None,
    out_dir: Path | None = None,
    offline: bool = False,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = 120.0,
) -> dict[str, Path]:
    """Download, parse, bridge CT towns, and write all Census rel2020 CD crosswalk Parquets."""
    cpaths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    target_dir = Path(out_dir) if out_dir is not None else cpaths.external_dir

    raw_files, raw_hashes, active_urls = download_rel2020_files(
        cpaths.data_dir,
        urls=urls,
        ct_only_cousub=ct_only_cousub,
        offline=offline,
        client=client,
        transport=transport,
        timeout=timeout,
    )

    outputs: dict[str, Path] = {}
    cd119_2020_df: pd.DataFrame | None = None
    ct_bridge_df: pd.DataFrame | None = None

    if "cd119_county" in raw_files:
        cd119_2020_df = parse_cd_county_rel(raw_files["cd119_county"], congress=119)
        pq_path, rec_path = write_parquet_with_receipt(
            cd119_2020_df,
            target_dir / "rel2020_cd119_county_2020.parquet",
            source_urls=[active_urls["cd119_county"]],
            entity_grain=ENTITY_GRAIN,
            tier=CONNECTOR_TIER,
            raw_sha256=raw_hashes["cd119_county"],
            extra_meta={
                "connector": CONNECTOR_NAME,
                "congress": 119,
                "cd_count": int(cd119_2020_df["cd_geoid"].nunique()),
                "split_county_count": int(
                    cd119_2020_df.loc[
                        cd119_2020_df["is_split_county"], "county_fips_2020"
                    ].nunique()
                ),
            },
        )
        outputs["cd119_county_2020_parquet"] = pq_path
        outputs["cd119_county_2020_receipt"] = rec_path
        logger.success(f"CD119-County (2020) written: {pq_path} ({len(cd119_2020_df):,} rows)")

    if "cd118_county" in raw_files:
        cd118_2020_df = parse_cd_county_rel(raw_files["cd118_county"], congress=118)
        pq_path, rec_path = write_parquet_with_receipt(
            cd118_2020_df,
            target_dir / "rel2020_cd118_county_2020.parquet",
            source_urls=[active_urls["cd118_county"]],
            entity_grain=ENTITY_GRAIN,
            tier=CONNECTOR_TIER,
            raw_sha256=raw_hashes["cd118_county"],
            extra_meta={
                "connector": CONNECTOR_NAME,
                "congress": 118,
                "cd_count": int(cd118_2020_df["cd_geoid"].nunique()),
            },
        )
        outputs["cd118_county_2020_parquet"] = pq_path
        outputs["cd118_county_2020_receipt"] = rec_path
        logger.success(f"CD118-County (2020) written: {pq_path} ({len(cd118_2020_df):,} rows)")

    if "cd119_aiannh" in raw_files:
        aiannh_df = parse_cd119_aiannh_rel(raw_files["cd119_aiannh"])
        pq_path, rec_path = write_parquet_with_receipt(
            aiannh_df,
            target_dir / "rel2020_cd119_aiannh.parquet",
            source_urls=[active_urls["cd119_aiannh"]],
            entity_grain=ENTITY_GRAIN,
            tier=CONNECTOR_TIER,
            raw_sha256=raw_hashes["cd119_aiannh"],
            extra_meta={
                "connector": CONNECTOR_NAME,
                "congress": 119,
                "aiannh_count": int(aiannh_df["aiannh_geoid"].nunique()),
            },
        )
        outputs["cd119_aiannh_parquet"] = pq_path
        outputs["cd119_aiannh_receipt"] = rec_path
        logger.success(f"CD119-AIANNH written: {pq_path} ({len(aiannh_df):,} rows)")

    if "cd119_cousub" in raw_files:
        ct_bridge_df = build_ct_cd119_town_bridge(
            raw_files["cd119_cousub"],
            ct_crosswalk_path=ct_crosswalk_path,
        )
        pq_path, rec_path = write_parquet_with_receipt(
            ct_bridge_df,
            target_dir / "rel2020_cd119_ct_town_bridge.parquet",
            source_urls=[active_urls["cd119_cousub"]],
            entity_grain=ENTITY_GRAIN,
            tier=CONNECTOR_TIER,
            raw_sha256=raw_hashes["cd119_cousub"],
            extra_meta={
                "connector": CONNECTOR_NAME,
                "ct_town_count": int(ct_bridge_df["ct_town_fips"].nunique()),
                "planning_region_count": int(ct_bridge_df["county_fips_2022"].nunique()),
            },
        )
        outputs["cd119_ct_town_bridge_parquet"] = pq_path
        outputs["cd119_ct_town_bridge_receipt"] = rec_path
        logger.success(f"CT CD119 town bridge written: {pq_path} ({len(ct_bridge_df):,} rows)")

    if cd119_2020_df is not None and ct_bridge_df is not None:
        cd119_2022_df = build_cd119_county_2022(cd119_2020_df, ct_bridge_df)
        pq_path, rec_path = write_parquet_with_receipt(
            cd119_2022_df,
            target_dir / "rel2020_cd119_county_2022.parquet",
            source_urls=[active_urls["cd119_county"], active_urls["cd119_cousub"]],
            entity_grain=ENTITY_GRAIN,
            tier=CONNECTOR_TIER,
            raw_sha256={
                "cd119_county": raw_hashes["cd119_county"],
                "cd119_cousub": raw_hashes["cd119_cousub"],
            },
            extra_meta={
                "connector": CONNECTOR_NAME,
                "congress": 119,
                "ct_planning_regions_bridged": int(
                    cd119_2022_df.loc[
                        cd119_2022_df["via_ct_town_bridge"], "county_fips_2022"
                    ].nunique()
                ),
            },
        )
        outputs["cd119_county_2022_parquet"] = pq_path
        outputs["cd119_county_2022_receipt"] = rec_path
        logger.success(f"CD119-County (2022+) written: {pq_path} ({len(cd119_2022_df):,} rows)")

    return outputs


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Download & build Census rel2020 CD118/CD119 crosswalks + CT town bridge."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument(
        "--out-dir", type=Path, default=None, help="Optional direct output directory override."
    )
    parser.add_argument(
        "--ct-only-cousub",
        action="store_true",
        help="Fetch CT-only tab20_cd11920_cousub20_st09.txt instead of full national cousub file.",
    )
    parser.add_argument("--offline", action="store_true", help="Read only cached raw files.")
    args = parser.parse_args(argv)
    out = run_cd_sld_manski(
        args.data_dir,
        ct_only_cousub=args.ct_only_cousub,
        out_dir=args.out_dir,
        offline=args.offline,
    )
    print(json.dumps({k: str(v) for k, v in out.items()}, indent=2))


__all__ = [
    "CD118_COUNTY_URL",
    "CD119_AIANNH_SCHEMA",
    "CD119_AIANNH_URL",
    "CD119_COUNTY_URL",
    "CD119_COUSUB_CT_URL",
    "CD119_COUSUB_URL",
    "CD_COUNTY_2020_SCHEMA",
    "CD_COUNTY_2022_SCHEMA",
    "CENSUS_REL2020_BASE_URL",
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "CT_CD119_TOWN_BRIDGE_SCHEMA",
    "CT_PLANNING_REGION_NAMES",
    "DATASET_SPECS",
    "DEFAULT_EXACT_SHARE_THRESHOLD",
    "ENTITY_GRAIN",
    "MANSKI_AGG_SCHEMA",
    "MANSKI_GEO_AGG_SCHEMA",
    "REL2020_URLS",
    "VALID_CD_AGGREGATION_GRAINS",
    "VALID_MANSKI_AGGREGATION_MODES",
    "VCU_CD_STATES",
    "VCU_CD_VAP_WEIGHTS_SCHEMA",
    "WEIGHT_BASIS_AREALAND_2020_FALLBACK",
    "WEIGHT_BASIS_BLOCK_VAP_2020",
    "WEIGHT_BASIS_POP_2020_GEOCORR",
    "WEIGHT_BASIS_PRECINCT_BLOCK_NLCD_2020",
    "WEIGHT_BASIS_STATEWIDE_AT_LARGE",
    "WEIGHT_BASIS_VCU_BLOCK_VAP_2020",
    "aggregate_county_to_cd_manski",
    "aggregate_geo_to_cd_manski",
    "build_cd119_county_2022",
    "build_county_cd_vap_from_precinct_weights",
    "build_ct_cd119_town_bridge",
    "build_vcu_cd_vap_weights",
    "download_rel2020_files",
    "parse_cd119_aiannh_rel",
    "parse_cd_county_rel",
    "resolve_cd_crosswalk_weights",
    "run_cd_sld_manski",
]


if __name__ == "__main__":
    main()
