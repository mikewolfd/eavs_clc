"""Pure 8-dependency Tier C reader, writer, and ODCS contract module for Dream #3 precinct spines.

Consumes receipt-backed ZSTD Parquet outputs and ODCS v3.2.0 contracts produced by the isolated
offline GIS builder (`scripts/dreams/precinct_spine/`) without importing geospatial, raster,
DuckDB, or statistical packages into the root `eavs_clc` wheel.

Tables covered by :data:`DATASET_SPECS`:
- ``precinct_canonical_crosswalk``: bitemporal ``(election_year, State_Abbr, county_fips_2022,
  precinct_raw)`` canonical precinct crosswalk with explicit quarantine of non-geographic
  administrative buckets (``is_geographic_precinct = False``), separate
  ``votes_geographic_only`` vs. ``votes_mode_reallocated`` columns, Ashmead et al. (2025)
  TopDown DAS uncertainty curves, ``das_small_area_risk_flag`` (``VAP < 250``), and
  OMB race taxonomy vintage tagging (``omb_1997`` plus ``omb_2024_spd15`` forward hooks).
- ``precinct_block_weights_2020``: canonical precinct-to-2020-Census-block allocation weights
  with explicit straddling-block dasymetric metadata and OMB 1997 P.L. 94-171 block VAP counts.
- ``precinct_monotone_ei_diagnostics``: county- and state-level sharp Duncan-Davis / Manski
  Frechet-Hoeffding bounds, Monotone EI (Elzayn et al. 2026) tightened bounds, mode-reallocation
  sensitivity, and Census 2020 TopDown DAS uncertainty propagation (Ashmead et al. 2025).
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
import json
from pathlib import Path
import shutil
from typing import Any

from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from companions.common import (
    ConnectorTier,
    EntityGrain,
    assert_entity_grain_pii_clean,
    normalize_county_fips,
    normalize_state_abbr,
    paths_for,
    project_allowlist_columns,
    receipt_path_for,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import (
    DatasetSpec,
    RelationshipSpec,
    _sql_zero_rule,
    _with_not_null_rules,
    assert_odcs_arrow_parity,
    build_odcs_contract,
    write_odcs_contract,
)
from eavs.fips import STATE_ABBR_TO_FIPS
from eavs.io import apply_arrow_schema, clean_opt_str

CONNECTOR_NAME: str = "crosswalks_precinct_block_spine"
CONNECTOR_TIER: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "crosswalks/precinct_block_spine"

RACE_TAXONOMY_VINTAGE_OMB_1997: str = "omb_1997"
RACE_TAXONOMY_VINTAGE_OMB_2024_SPD15: str = "omb_2024_spd15"
VALID_RACE_TAXONOMY_VINTAGES: frozenset[str] = frozenset(
    {
        RACE_TAXONOMY_VINTAGE_OMB_1997,
        RACE_TAXONOMY_VINTAGE_OMB_2024_SPD15,
        "state_voter_file_legacy",
        "bisg_2020_5cat",
    }
)

DAS_SMALL_AREA_VAP_THRESHOLD: int = 250

WEIGHT_BASIS_BLOCK_VAP_NLCD: str = "block_vap_2020_nlcd_dasymetric"
WEIGHT_BASIS_BLOCK_VAP_EXACT: str = "block_vap_2020_exact_contain"
WEIGHT_BASIS_BLOCK_VAP_AREAL: str = "block_vap_2020_areal_subsplit"
WEIGHT_BASIS_BLOCK_VAP_CENTROID: str = "block_vap_2020_centroid_fallback"
WEIGHT_BASIS_SWDB_BLKREG: str = "ca_swdb_blkreg_2020"
WEIGHT_BASIS_NON_GEO_QUARANTINED: str = "non_geographic_quarantined"
WEIGHT_BASIS_UNMATCHED_NO_GEOMETRY: str = "unmatched_no_geometry"

VALID_ALLOCATION_METHODS: frozenset[str] = frozenset(
    {
        "exact_containment",
        "nlcd_dasymetric",
        "areal_subsplit",
        "centroid_fallback",
        "official_block_assignment",
    }
)

CT_PLANNING_REGION_FIPS: frozenset[str] = frozenset(
    {
        "09110",
        "09120",
        "09130",
        "09140",
        "09150",
        "09160",
        "09170",
        "09180",
        "09190",
    }
)

VALID_EI_GEO_LEVELS: frozenset[str] = frozenset({"county", "state"})
VALID_EI_RACE_GROUPS: frozenset[str] = frozenset({"white_nh", "black_nh", "hisp", "asian_nh"})
VALID_EI_CONTEST_BASES: frozenset[str] = frozenset(
    {
        "presidential_turnout_vap",
        "presidential_dem_share_vap",
        "presidential_dem_two_party",
    }
)
VALID_MONOTONE_DIRECTIONS: frozenset[str] = frozenset(
    {
        "monotone_union_both_directions",
        "non_decreasing",
        "non_increasing",
        "refuted_dd_fallback",
        "insufficient_strata",
    }
)
VALID_MANIFEST_STATE_STATUSES: frozenset[str] = frozenset(
    {
        "passed_verified",
        "gated_needs_2024_official_gis",
        "queued_resumable_runner",
    }
)

SPINE_WAVE_W6_CERTIFIED: str = "wave6_certified"
SPINE_WAVE_W7B_EXPANSION: str = "wave7b_expansion"
VALID_SPINE_WAVES: frozenset[str] = frozenset({SPINE_WAVE_W6_CERTIFIED, SPINE_WAVE_W7B_EXPANSION})
VALID_QA_STATUSES: frozenset[str] = frozenset({"PASS", "WARN_DRIFT", "GATED"})
GATED_CROSS_BOROUGH_STATES: frozenset[str] = frozenset({"AK"})
CERTIFIED_COUNTY_DRIFT_GATE_PCT: float = 0.50
STRICT_BLOCK_WEIGHT_TOL: float = 1e-12
NON_GEO_REASON_UNASSIGNED_GIS_POLYGON: str = "unassigned_gis_polygon"

VALID_UNIFIED_2024_GEOMETRY_VINTAGES: frozenset[str] = frozenset(
    {
        "2024_rdh_precinct",
        "2024_rdh_tx_vtd",
        "2024_official_state_gis",
        "2020_vtd_reaggregated",
        "ca_swdb_srprec_g24_v01",
        "nc_sbe_20240723",
        "nyt_2024_official_boundary",
    }
)

# 20 non-FL Wave-6 certified jurisdictions (2-county Wave-6 FL is replaced by 67-county Wave-7B FL)
UNIFIED_2024_W6_STATES: tuple[str, ...] = (
    "AZ",
    "CA",
    "CO",
    "CT",
    "DC",
    "DE",
    "HI",
    "LA",
    "ME",
    "MO",
    "MT",
    "NC",
    "NM",
    "NV",
    "TN",
    "VA",
    "WA",
    "WI",
    "WV",
    "WY",
)

# 31 Wave-7B expansion jurisdictions (including full 67-county PASS FL)
UNIFIED_2024_W7B_STATES: tuple[str, ...] = (
    "AK",
    "AL",
    "AR",
    "FL",
    "GA",
    "IA",
    "ID",
    "IL",
    "IN",
    "KS",
    "KY",
    "MA",
    "MD",
    "MI",
    "MN",
    "MS",
    "ND",
    "NE",
    "NH",
    "NJ",
    "NY",
    "OH",
    "OK",
    "OR",
    "PA",
    "RI",
    "SC",
    "SD",
    "TX",
    "UT",
    "VT",
)

UNIFIED_2024_ALL_STATES: tuple[str, ...] = tuple(
    sorted((*UNIFIED_2024_W6_STATES, *UNIFIED_2024_W7B_STATES))
)

# W3C DCAT 3 DatasetSeries alignment metadata for Wave 2A catalog wiring
PRECINCT_CROSSWALK_SERIES_ID: str = "precinct-crosswalk"
PRECINCT_CROSSWALK_SERIES_MEMBERS: tuple[tuple[str, str, str], ...] = (
    ("2024", "crosswalks_precinct_crosswalk_2024", "precinct_crosswalk_2024"),
    ("2026", "crosswalks_precinct_2026_rdh", "precinct_2026_rdh"),
)

PRECINCT_CANONICAL_CROSSWALK_SCHEMA: pa.Schema = pa.schema(
    [
        ("election_year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2020", pa.string()),
        ("county_fips_2022", pa.string()),
        ("precinct_raw", pa.string()),
        ("precinct_id_canonical", pa.string()),
        ("sub_precinct_token", pa.string()),
        ("is_geographic_precinct", pa.bool_()),
        ("non_geo_bucket_reason", pa.string()),
        ("canonicalizer_rule", pa.string()),
        ("gis_match_status", pa.string()),
        ("gis_source_vintage", pa.string()),
        ("gis_precinct_key", pa.string()),
        ("votes_geographic_only", pa.float64()),
        ("votes_non_geo_quarantined", pa.float64()),
        ("votes_mode_reallocated", pa.float64()),
        ("vap_2020_est", pa.float64()),
        ("hvap_share_2020", pa.float64()),
        ("bvap_share_2020", pa.float64()),
        ("wvap_share_2020", pa.float64()),
        ("avap_share_2020", pa.float64()),
        ("racial_entropy_2020", pa.float64()),
        ("das_vap_se", pa.float64()),
        ("das_hisp_share_se", pa.float64()),
        ("das_black_share_se", pa.float64()),
        ("das_white_share_se", pa.float64()),
        ("das_small_area_risk_flag", pa.bool_()),
        ("race_taxonomy_vintage", pa.string()),
        ("race_alone_or_in_comb_json", pa.string()),
        ("weight_basis", pa.string()),
    ]
)

PRECINCT_BLOCK_WEIGHTS_2024_SCHEMA: pa.Schema = pa.schema(
    [
        ("election_year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2020", pa.string()),
        ("county_fips_2022", pa.string()),
        ("precinct_id_canonical", pa.string()),
        ("block_geoid_2020", pa.string()),
        ("block_to_precinct_weight", pa.float64()),
        ("precinct_to_block_vap_weight", pa.float64()),
        ("is_straddling_block", pa.bool_()),
        ("allocation_method", pa.string()),
        ("weight_basis", pa.string()),
        ("block_vap_2020", pa.int64()),
        ("block_hvap_2020", pa.int64()),
        ("block_bvap_2020", pa.int64()),
        ("block_wvap_2020", pa.int64()),
        ("block_avap_2020", pa.int64()),
        ("block_hu_2020", pa.int64()),
        ("precinct_vap_2020_total", pa.float64()),
        ("das_small_area_risk_flag", pa.bool_()),
        ("race_taxonomy_vintage", pa.string()),
        ("race_alone_or_in_comb_json", pa.string()),
    ]
)

PRECINCT_BLOCK_WEIGHTS_2020_SCHEMA: pa.Schema = pa.schema(
    [*PRECINCT_BLOCK_WEIGHTS_2024_SCHEMA, ("has_canonical_precinct", pa.bool_())]
)

PRECINCT_MONOTONE_EI_DIAGNOSTICS_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("geo_level", pa.string()),
        ("geo_id", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_fips_2020", pa.string()),
        ("contest_basis", pa.string()),
        ("race_group", pa.string()),
        ("race_taxonomy_vintage", pa.string()),
        ("n_precincts_evaluated", pa.int64()),
        ("state_county_coverage_share", pa.float64()),
        ("is_partial_state_scope", pa.bool_()),
        ("total_vap_2020", pa.float64()),
        ("group_vap_2020", pa.float64()),
        ("group_vap_share", pa.float64()),
        ("votes_geographic_only_total", pa.float64()),
        ("votes_mode_reallocated_total", pa.float64()),
        ("votes_clipped_exceeding_vap_share", pa.float64()),
        ("n_precincts_votes_exceeding_vap", pa.int64()),
        ("dd_lower", pa.float64()),
        ("dd_upper", pa.float64()),
        ("dd_lower_reallocated", pa.float64()),
        ("dd_upper_reallocated", pa.float64()),
        ("mode_reallocation_dd_shift_pp", pa.float64()),
        ("mei_lower", pa.float64()),
        ("mei_upper", pa.float64()),
        ("mei_nondec_lower", pa.float64()),
        ("mei_nondec_upper", pa.float64()),
        ("mei_noninc_lower", pa.float64()),
        ("mei_noninc_upper", pa.float64()),
        ("mei_point_est", pa.float64()),
        ("width_reduction_pp", pa.float64()),
        ("monotone_direction", pa.string()),
        ("monotone_assumption_caveat", pa.string()),
        ("das_bound_se_pp", pa.float64()),
        ("das_small_area_vap_share", pa.float64()),
        ("unmatched_geo_vote_share", pa.float64()),
        ("non_geo_quarantined_vote_share", pa.float64()),
    ]
)

# Unified 2024 block weights preserve the 21-column schema; 2020 adds has_canonical_precinct.

PRECINCT_CROSSWALK_2024_SCHEMA: pa.Schema = pa.schema(
    [
        ("election_year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2020", pa.string()),
        ("county_fips_2022", pa.string()),
        ("precinct_raw", pa.string()),
        ("precinct_id_canonical", pa.string()),
        ("sub_precinct_token", pa.string()),
        ("is_geographic_precinct", pa.bool_()),
        ("non_geo_bucket_reason", pa.string()),
        ("canonicalizer_rule", pa.string()),
        ("gis_match_status", pa.string()),
        ("geometry_vintage", pa.string()),
        ("gis_precinct_key", pa.string()),
        ("spine_wave", pa.string()),
        ("qa_status", pa.string()),
        ("source_name", pa.string()),
        ("source_dataset_id", pa.string()),
        ("source_license", pa.string()),
        ("votes_pres_dem", pa.float64()),
        ("votes_pres_rep", pa.float64()),
        ("votes_pres_other", pa.float64()),
        ("votes_pres_total", pa.float64()),
        ("votes_geographic_only", pa.float64()),
        ("votes_non_geo_quarantined", pa.float64()),
        ("votes_mode_reallocated", pa.float64()),
        ("vap_2020_est", pa.float64()),
        ("hvap_share_2020", pa.float64()),
        ("bvap_share_2020", pa.float64()),
        ("wvap_share_2020", pa.float64()),
        ("avap_share_2020", pa.float64()),
        ("racial_entropy_2020", pa.float64()),
        ("das_vap_se", pa.float64()),
        ("das_hisp_share_se", pa.float64()),
        ("das_black_share_se", pa.float64()),
        ("das_white_share_se", pa.float64()),
        ("das_small_area_risk_flag", pa.bool_()),
        ("race_taxonomy_vintage", pa.string()),
        ("race_alone_or_in_comb_json", pa.string()),
        ("weight_basis", pa.string()),
        ("n_blocks_2020", pa.int64()),
        ("block_weight_sum_max_err", pa.float64()),
    ]
)

PRECINCT_CROSSWALK_2024_QA_SCHEMA: pa.Schema = pa.schema(
    [
        ("election_year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("state_fips", pa.string()),
        ("spine_wave", pa.string()),
        ("polygon_count", pa.int64()),
        ("precinct_row_count", pa.int64()),
        ("block_crosswalk_count", pa.int64()),
        ("unassigned_gis_polygon_count", pa.int64()),
        ("county_count_observed", pa.int64()),
        ("county_count_reference", pa.int64()),
        ("votes_pres_total_observed", pa.float64()),
        ("votes_pres_total_reference", pa.float64()),
        ("state_vote_drift_pct", pa.float64()),
        ("max_county_drift_pct", pa.float64()),
        ("median_county_drift_pct", pa.float64()),
        ("max_block_weight_sum_err", pa.float64()),
        ("max_precinct_weight_sum_err", pa.float64()),
        ("benchmark_source", pa.string()),
        ("geometry_vintage", pa.string()),
        ("source_name", pa.string()),
        ("source_dataset_id", pa.string()),
        ("source_license", pa.string()),
        ("qa_status", pa.string()),
        ("qa_notes", pa.string()),
    ]
)

PRECINCT_CANONICAL_CROSSWALK_COLUMNS: tuple[str, ...] = tuple(
    PRECINCT_CANONICAL_CROSSWALK_SCHEMA.names
)
PRECINCT_BLOCK_WEIGHTS_2020_COLUMNS: tuple[str, ...] = tuple(
    PRECINCT_BLOCK_WEIGHTS_2020_SCHEMA.names
)
PRECINCT_BLOCK_WEIGHTS_2024_COLUMNS: tuple[str, ...] = tuple(
    PRECINCT_BLOCK_WEIGHTS_2024_SCHEMA.names
)
_WEIGHTS_BASE_NOT_NULL_COLS: tuple[str, ...] = (
    "election_year",
    "State_Abbr",
    "county_fips_2022",
    "precinct_id_canonical",
    "block_geoid_2020",
    "block_to_precinct_weight",
    "precinct_to_block_vap_weight",
    "is_straddling_block",
    "allocation_method",
    "weight_basis",
    "das_small_area_risk_flag",
    "race_taxonomy_vintage",
)
_WEIGHTS_BASE_COLUMN_CONSTRAINTS: dict[str, dict[str, Any]] = {
    "State_Abbr": {"minLength": 2, "maxLength": 2, "pattern": r"^[A-Z]{2}$"},
    "county_fips_2022": {"minLength": 5, "maxLength": 5, "pattern": r"^[0-9]{5}$"},
    "allocation_method": {"enum": sorted(VALID_ALLOCATION_METHODS)},
    "race_taxonomy_vintage": {"enum": sorted(VALID_RACE_TAXONOMY_VINTAGES)},
}
PRECINCT_CROSSWALK_2024_COLUMNS: tuple[str, ...] = tuple(PRECINCT_CROSSWALK_2024_SCHEMA.names)
PRECINCT_CROSSWALK_2024_QA_COLUMNS: tuple[str, ...] = tuple(PRECINCT_CROSSWALK_2024_QA_SCHEMA.names)
PRECINCT_MONOTONE_EI_DIAGNOSTICS_COLUMNS: tuple[str, ...] = tuple(
    PRECINCT_MONOTONE_EI_DIAGNOSTICS_SCHEMA.names
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "precinct_canonical_crosswalk": DatasetSpec(
        dataset_id="crosswalks_precinct_canonical_crosswalk",
        table_name="precinct_canonical_crosswalk",
        tier=CONNECTOR_TIER,
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        primary_key=("election_year", "State_Abbr", "county_fips_2022", "precinct_raw"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                when_equals=("is_geographic_precinct", True),
                nulls="skip",
                description=(
                    "Foreign key to single-PK dim_county_2022 (Census 2022+ / CT Planning "
                    "Regions), scoped to geographic precincts so {state_fips}000 quarantine "
                    "buckets stay exempt."
                ),
            ),
        ),
        concept_tags={
            "election_year": "election-year",
            "State_Abbr": "state-abbr",
            "county_fips_2020": "county-fips-2020",
            "county_fips_2022": "county-fips-2022",
            "precinct_id_canonical": "precinct-id-canonical",
            "race_taxonomy_vintage": "race-taxonomy-vintage",
            "weight_basis": "weight-basis",
        },
        caveats=(
            "precinct_id_canonical is strictly bitemporal and must always be joined with "
            "election_year; never assert owl:sameAs across election cycles.",
            "Non-additive demographic grain: vap_2020_est and demographic shares attach at the "
            "canonical polygon grain (precinct_id_canonical) and repeat across M:1 sub-precinct "
            "rows (such as CA SVPREC VBM pairs and FL decimal sub-precincts); deduplicate by "
            "precinct_id_canonical before summing VAP.",
            "Non-geographic administrative buckets (absentee, early voting, one-stop, "
            "provisional, UOCAVA, curbside, central count, federal-only) are quarantined with "
            "is_geographic_precinct=False and votes_geographic_only=0.0.",
            "Countywide non-geographic reallocations appear strictly in votes_mode_reallocated, "
            "leaving votes_geographic_only unmodified.",
            "2020 P.L. 94-171 demographics carry race_taxonomy_vintage='omb_1997' and "
            "das_small_area_risk_flag=True for VAP < 250 or (VAP < 500 and entropy >= 1.0); "
            "race_alone_or_in_comb_json is intentionally null under omb_1997 and reserved as a "
            "forward schema hook until omb_2024_spd15 ingestion activates.",
        ),
        description=(
            "Bitemporal canonical precinct resolution crosswalk with quarantined non-geographic "
            "buckets, Census 2020 P.L. 94-171 demographic shares, and TopDown DAS uncertainty."
        ),
        physical_name="precinct_canonical_crosswalk.parquet",
        tags=("crosswalk", "precinct", "bitemporal", "das-uncertainty", "omb-1997"),
    ),
    "precinct_block_weights_2020": DatasetSpec(
        dataset_id="crosswalks_precinct_block_weights_2020",
        table_name="precinct_block_weights_2020",
        tier=CONNECTOR_TIER,
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        primary_key=(
            "election_year",
            "State_Abbr",
            "county_fips_2022",
            "precinct_id_canonical",
            "block_geoid_2020",
        ),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "Foreign key to single-PK dim_county_2022 (Census 2022+ / CT Planning Regions)."
                ),
            ),
            RelationshipSpec(
                # The ID holds the state and county. The county column is the block's own county,
                # which differs where a precinct crosses a county line (Alaska).
                from_columns=("election_year", "precinct_id_canonical"),
                to_dataset="precinct_canonical_crosswalk",
                to_columns=("election_year", "precinct_id_canonical"),
                cardinality="many_to_many",
                when_equals=("has_canonical_precinct", True),
                description=(
                    "Maps 2020 Census blocks onto the canonical precincts of the same election "
                    "(many_to_many because CA SVPREC pairs and FL decimal sub-precincts share "
                    "a canonical parent polygon; scoped via has_canonical_precinct; excludes "
                    "1,092 rows across 26 unmatched GIS/unlabeled :NONE polygons in CA/FL/NC)."
                ),
            ),
        ),
        column_constraints=_with_not_null_rules(
            _WEIGHTS_BASE_COLUMN_CONSTRAINTS,
            (*_WEIGHTS_BASE_NOT_NULL_COLS, "has_canonical_precinct"),
        ),
        quality=(
            _sql_zero_rule(
                "pbw2020-has-canonical-precinct-none-gate",
                '"has_canonical_precinct" IS NULL OR '
                '("has_canonical_precinct" AND "precinct_id_canonical" LIKE \'%:NONE\')',
                "has_canonical_precinct must be non-null and False for unmatched :NONE polygons.",
            ),
        ),
        concept_tags={
            "election_year": "election-year",
            "State_Abbr": "state-abbr",
            "county_fips_2020": "county-fips-2020",
            "county_fips_2022": "county-fips-2022",
            "precinct_id_canonical": "precinct-id-canonical",
            "race_taxonomy_vintage": "race-taxonomy-vintage",
            "weight_basis": "weight-basis",
        },
        caveats=(
            "Straddling 2020 Census blocks use NLCD residential land-cover dasymetric weights "
            "(Amos, McDonald & Watkins 2017) with documented AREALAND fallback when developed "
            "pixel mass is zero.",
            "block_to_precinct_weight sums to 1.0 per assigned 2020 Census block; "
            "precinct_to_block_vap_weight sums to 1.0 per positive-VAP geographic precinct.",
            "Block VAP counts follow 2020 P.L. 94-171 (race_taxonomy_vintage='omb_1997') and "
            "inherit identical precinct-level das_small_area_risk_flag semantics "
            "(VAP < 250 or VAP < 500 with racial entropy >= 1.0); race_alone_or_in_comb_json "
            "is intentionally null under omb_1997 until omb_2024_spd15 ingestion activates.",
            "Current snapshot retains 1,092 rows across 26 unmatched GIS/unlabeled :NONE "
            "polygons (CA/FL/NC) absent from precinct_canonical_crosswalk and 72 uninhabited "
            "CT ZZ/ZZZ water blocks (block_vap_2020 == 0, part of 109 total uninhabited water "
            "blocks omitted from census_rdo_2027_bef_cd120_sld26).",
        ),
        description=(
            "Canonical precinct-to-2020-Census-block allocation weights with NLCD dasymetric "
            "straddling-block splits and P.L. 94-171 block VAP denominators."
        ),
        physical_name="precinct_block_weights_2020.parquet",
        tags=("crosswalk", "precinct", "census-block-2020", "nlcd-dasymetric", "omb-1997"),
    ),
    "precinct_monotone_ei_diagnostics": DatasetSpec(
        dataset_id="crosswalks_precinct_monotone_ei_diagnostics",
        table_name="precinct_monotone_ei_diagnostics",
        tier=CONNECTOR_TIER,
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        visibility="public",
        primary_key=(
            "Year",
            "State_Abbr",
            "geo_level",
            "geo_id",
            "contest_basis",
            "race_group",
        ),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                nulls="skip",
                description=(
                    "Foreign key to single-PK dim_county_2022 (NULL on state-level rollup rows; "
                    "CT uses 2022 Planning Regions 09110-09190 with county_fips_2020=NULL)."
                ),
            ),
        ),
        concept_tags={
            "Year": "election-year",
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
            "county_fips_2020": "county-fips-2020",
            "race_taxonomy_vintage": "race-taxonomy-vintage",
        },
        caveats=(
            "dd_lower and dd_upper are exact sharp Duncan-Davis / Manski Frechet-Hoeffding bounds "
            "computed strictly over deduplicated canonical geographic precincts using "
            "votes_geographic_only; non-geographic countywide mode reallocation sensitivity is "
            "isolated in dd_lower_reallocated, dd_upper_reallocated, and "
            "mode_reallocation_dd_shift_pp.",
            "mei_lower and mei_upper report direction-agnostic single-group finite-sample "
            "Manski-Pepper (2000) / Elzayn et al. (2026) MIV bounds with simultaneous within-bin "
            "SE padding (zero complement-sign assumption and zero Spearman direction snooping). "
            "Both directional single-group MIV hypotheses are exposed separately in "
            "[mei_nondec_lower, mei_nondec_upper] and [mei_noninc_lower, mei_noninc_upper].",
            "mei_point_est is the unique interior midpoint (mei_lower + mei_upper) / 2.0 emitted "
            "strictly when interval width <= 20 pp, non_geo_quarantined_vote_share <= 20%, "
            "unmatched_geo_vote_share <= 5%, and votes_clipped_exceeding_vap_share <= 5%; "
            "otherwise null to prevent false precision.",
            "contest_basis='presidential_dem_share_vap' measures votes_dem / vap_2020_est "
            "(turnout * dem_vote_share, strictly bounded in [0, 1]), distinct from "
            "voter-denominated Democratic share (votes_dem / votes_total). Cross-contest ordering "
            "dem <= turnout holds across bounds and point estimates.",
            "geo_level='state' rows are withheld whenever covered counties represent < 80% of "
            "statewide CVAP/votes (e.g., FL 2-county Miami-Dade + Broward scope emits county rows "
            "only with is_partial_state_scope=True).",
            "das_bound_se_pp measures Census 2020 TopDown DAS approximate Monte Carlo standard "
            "error (Ashmead et al. 2025) specifically on [dd_lower, dd_upper], paired with "
            "das_small_area_vap_share (Kenny et al. 2021; 2024), "
            "votes_clipped_exceeding_vap_share, and race_taxonomy_vintage='omb_1997'.",
            "For Connecticut (CT), rows use 2022 Planning Regions (09110-09190) with "
            "county_fips_2020 set strictly to NULL rather than stamping 1-to-1 legacy counties.",
        ),
        description=(
            "County- and state-level ecological inference diagnostics reporting sharp "
            "Duncan-Davis / Manski bounds, Monotone EI (Elzayn et al. 2026) tightened bounds, "
            "non-geographic mode-reallocation sensitivity, and Census 2020 DAS uncertainty."
        ),
        physical_name="precinct_monotone_ei_diagnostics.parquet",
        tags=(
            "crosswalk",
            "precinct",
            "ecological-inference",
            "monotone-ei",
            "duncan-davis",
            "das-uncertainty",
            "omb-1997",
        ),
    ),
    "precinct_crosswalk_2024": DatasetSpec(
        dataset_id="crosswalks_precinct_crosswalk_2024",
        table_name="precinct_crosswalk_2024",
        tier=CONNECTOR_TIER,
        origin="rule",
        ddk_role="derived",
        visibility="public",
        entity_grain=ENTITY_GRAIN,
        primary_key=("election_year", "State_Abbr", "county_fips_2022", "precinct_raw"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                when_equals=("is_geographic_precinct", True),
                nulls="skip",
                description=(
                    "Foreign key to single-PK dim_county_2022 (Census 2022+ / CT Planning "
                    "Regions), scoped to geographic precincts so {state_fips}000 quarantine "
                    "buckets stay exempt."
                ),
            ),
        ),
        concept_tags={
            "election_year": "election-year",
            "State_Abbr": "state-abbr",
            "county_fips_2020": "county-fips-2020",
            "county_fips_2022": "county-fips-2022",
            "precinct_id_canonical": "precinct-id-canonical",
            "race_taxonomy_vintage": "race-taxonomy-vintage",
            "weight_basis": "weight-basis",
        },
        caveats=(
            "Unified 51-jurisdiction (50 states + DC) 2024 precinct spine combining the 20 "
            "non-FL Wave-6 certified jurisdictions (spine_wave='wave6_certified') with all 31 "
            "Wave-7B expansion jurisdictions (spine_wave='wave7b_expansion', including full "
            "67-county PASS FL which replaces the 2-county Wave-6 FL canary).",
            "Every row carries embedded qa_status ('PASS' for 45 states [20 Wave-6 + 25 Wave-7B "
            "incl. 67-county FL], 'WARN_DRIFT' for IN/MI/NY/SD/UT, 'GATED' for AK) and "
            "spine_wave so downstream joins and DuckDB consumers can filter qa_status == 'PASS' "
            "across all 51 jurisdictions without dropping Wave-6 states.",
            "votes_pres_dem, votes_pres_rep, votes_pres_other, and votes_pres_total are populated "
            "for the 31 wave7b_expansion states and intentionally NULL for the 20 wave6_certified "
            "states; use votes_geographic_only, votes_non_geo_quarantined, and "
            "votes_mode_reallocated for complete 51-state turnout totals.",
            "precinct_id_canonical is strictly bitemporal and must always be joined with "
            "election_year; never assert owl:sameAs across election cycles.",
            "Non-additive demographic grain on CA: CA preserves intentional M:1 "
            "ca_svprec_strip_vbm_suffix pairs sharing one canonical polygon (while Wave-6 FL "
            "M:1 collisions are eliminated by 67-county Wave-7B FL); deduplicate by "
            "precinct_id_canonical before summing vap_2020_est.",
            "GIS-only polygons present in precinct_block_weights_2024 without vote-return rows "
            "(18 CA SWDB :NONE polygons covering 993 block rows / 9,167 raw block VAP / "
            "1,278.53 weighted VAP and 1 NC Durham 2024:NC:37063:48 polygon covering 10 block "
            "rows / 1,591 raw block VAP / 795.50 weighted VAP) are explicitly quarantined as "
            "is_geographic_precinct=False with non_geo_bucket_reason='unassigned_gis_polygon' "
            "and votes_geographic_only=0.0 so zero orphan precinct_id_canonical FKs exist and "
            "100% of block VAP is conserved.",
            "Alaska (AK, qa_status='GATED') reports election returns by 40 House Districts that "
            "span multiple Census boroughs (29 precincts / 10,259 votes cross 2 boroughs); "
            "county_fips_2022 on AK precinct rows is a single point_on_surface label only, so "
            "borough rollups MUST disaggregate via precinct_block_weights_2024/state=AK.parquet.",
            "For Connecticut (CT), rows use 2022 Planning Regions 09110-09190 with "
            "county_fips_2020 strictly NULL.",
            "2020 P.L. 94-171 demographics carry race_taxonomy_vintage='omb_1997' and "
            "das_small_area_risk_flag=True for VAP < 250 or (VAP < 500 and entropy >= 1.0); "
            "race_alone_or_in_comb_json is intentionally null under omb_1997.",
        ),
        description=(
            "Unified 51-jurisdiction (50 states + DC) 2024 General Election bitemporal canonical "
            "precinct crosswalk with embedded qa_status/spine_wave honesty gates, quarantined "
            "non-geographic and unassigned-GIS polygons, Census 2020 P.L. 94-171 demographics, "
            "and Ashmead et al. (2025) TopDown DAS uncertainty."
        ),
        quality=(
            _sql_zero_rule(
                "precinct-sentinel-county-non-geo-only",
                "\"county_fips_2022\" LIKE '%000' AND ("
                'COALESCE("is_geographic_precinct", TRUE) OR "county_fips_2020" IS NOT NULL)',
                "{state_fips}000 quarantine sentinels must have is_geographic_precinct=False "
                "and county_fips_2020 IS NULL.",
            ),
        ),
        physical_name="precinct_crosswalk_2024.parquet",
        tags=(
            "crosswalk",
            "precinct",
            "bitemporal",
            "2024-general",
            "das-uncertainty",
            "omb-1997",
            "precinct-crosswalk-series",
        ),
    ),
    "precinct_block_weights_2024": DatasetSpec(
        dataset_id="crosswalks_precinct_block_weights_2024",
        table_name="precinct_block_weights_2024",
        tier=CONNECTOR_TIER,
        origin="rule",
        ddk_role="derived",
        visibility="public",
        entity_grain=ENTITY_GRAIN,
        primary_key=(
            "election_year",
            "State_Abbr",
            "county_fips_2022",
            "precinct_id_canonical",
            "block_geoid_2020",
        ),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "Foreign key to single-PK dim_county_2022 (Census 2022+ / CT Planning Regions)."
                ),
            ),
            RelationshipSpec(
                from_columns=("election_year", "precinct_id_canonical"),
                to_dataset="precinct_crosswalk_2024",
                to_columns=("election_year", "precinct_id_canonical"),
                cardinality="many_to_many",
                description=(
                    "Maps 2020 Census blocks onto the unified 51-state 2024 canonical precincts "
                    "(many_to_many because CA SVPREC pairs share one canonical parent polygon; "
                    "zero orphan precinct_id_canonical values across all 51 jurisdictions)."
                ),
            ),
        ),
        concept_tags={
            "election_year": "election-year",
            "State_Abbr": "state-abbr",
            "county_fips_2020": "county-fips-2020",
            "county_fips_2022": "county-fips-2022",
            "precinct_id_canonical": "precinct-id-canonical",
            "race_taxonomy_vintage": "race-taxonomy-vintage",
            "weight_basis": "weight-basis",
        },
        caveats=(
            "Unified 51-jurisdiction (50 states + DC) 2024 precinct-to-2020-Census-block "
            "allocation weights combining the 20 non-FL Wave-6 certified jurisdictions with all "
            "31 Wave-7B expansion jurisdictions (including full 67-county FL).",
            "Straddling 2020 Census blocks use NLCD residential land-cover dasymetric weights "
            "(Amos, McDonald & Watkins 2017) with documented AREALAND fallback when developed "
            "pixel mass is zero; block_to_precinct_weight sums to 1.0 per block and "
            "precinct_to_block_vap_weight sums to 1.0 per positive-VAP precinct within 1e-12.",
            "Every precinct_id_canonical resolves to precinct_crosswalk_2024 with zero orphans "
            "across all 51 jurisdictions while conserving 100% of block VAP (including CA's 993 "
            ":NONE rows and NC's 10 2024:NC:37063:48 rows matched to quarantined "
            "unassigned_gis_polygon rows in precinct_crosswalk_2024).",
            "Uninhabited coastal/water blocks omitted from Census BEF "
            "census_rdo_2027_bef_cd120_sld26 (block_vap_2020 == 0, block_hu_2020 == 0; "
            "historically 72 CT and 64 IL ZZ/ZZZ rows) are excluded during unification so "
            "every row joins unconditionally to census_rdo_2027_bef_cd120_sld26.",
            "Block VAP counts follow 2020 P.L. 94-171 (race_taxonomy_vintage='omb_1997') and "
            "inherit identical precinct-level das_small_area_risk_flag semantics; "
            "race_alone_or_in_comb_json is intentionally null under omb_1997.",
        ),
        description=(
            "Unified 51-jurisdiction 2024 canonical precinct-to-2020-Census-block allocation "
            "weights with NLCD dasymetric straddling-block splits and P.L. 94-171 block VAP."
        ),
        physical_name="precinct_block_weights_2024.parquet",
        tags=(
            "crosswalk",
            "precinct",
            "census-block-2020",
            "2024-general",
            "nlcd-dasymetric",
            "omb-1997",
        ),
    ),
    "precinct_crosswalk_2024_qa": DatasetSpec(
        dataset_id="crosswalks_precinct_crosswalk_2024_qa",
        table_name="precinct_crosswalk_2024_qa",
        tier=CONNECTOR_TIER,
        origin="rule",
        ddk_role="evidence",
        visibility="internal",
        entity_grain=ENTITY_GRAIN,
        primary_key=("election_year", "State_Abbr"),
        concept_tags={
            "election_year": "election-year",
            "State_Abbr": "state-abbr",
            "state_fips": "state-fips",
        },
        caveats=(
            "Internal 51-jurisdiction (50 states + DC) scientific certification scorecard "
            "spanning all 20 wave6_certified states (PASS) and all 31 wave7b_expansion states "
            "(25 PASS incl. 67-county FL, 5 WARN_DRIFT [IN/MI/NY/SD/UT], 1 GATED [AK]).",
            "Mirrors the row-level qa_status and spine_wave honesty gates embedded directly in "
            "precinct_crosswalk_2024 so Mart 8 and downstream pipelines never drop Wave-6 states "
            "when gating on qa_status == 'PASS'.",
        ),
        description=(
            "Internal 51-jurisdiction scientific certification QA ledger for unified 2024 "
            "precinct_crosswalk_2024 and precinct_block_weights_2024."
        ),
        physical_name="precinct_crosswalk_2024_qa.parquet",
        tags=("crosswalk", "precinct", "qa", "certification", "2024-general"),
    ),
}

_SCHEMA_BY_SPEC: dict[str, pa.Schema] = {
    "precinct_canonical_crosswalk": PRECINCT_CANONICAL_CROSSWALK_SCHEMA,
    "precinct_block_weights_2020": PRECINCT_BLOCK_WEIGHTS_2020_SCHEMA,
    "precinct_monotone_ei_diagnostics": PRECINCT_MONOTONE_EI_DIAGNOSTICS_SCHEMA,
    "precinct_crosswalk_2024": PRECINCT_CROSSWALK_2024_SCHEMA,
    "precinct_block_weights_2024": PRECINCT_BLOCK_WEIGHTS_2024_SCHEMA,
    "precinct_crosswalk_2024_qa": PRECINCT_CROSSWALK_2024_QA_SCHEMA,
}


def odcs_path_for(parquet_path: Path) -> Path:
    """Return canonical sibling `.odcs.json` contract path for a Parquet artifact."""
    p = Path(parquet_path)
    return p.with_name(f"{p.name}.odcs.json")


def build_spine_odcs_contracts() -> dict[str, dict[str, Any]]:
    """Build deterministic ODCS v3.2.0 DataContracts for all three precinct spine tables."""
    contracts: dict[str, dict[str, Any]] = {}
    for key, spec in DATASET_SPECS.items():
        schema = _SCHEMA_BY_SPEC[key]
        contract = build_odcs_contract(schema, spec, enforce_concept_types=True)
        assert_odcs_arrow_parity(schema, contract)
        contracts[key] = contract
    return contracts


def _validate_race_taxonomy_vintage(df: pd.DataFrame, *, context: str) -> None:
    if "race_taxonomy_vintage" not in df.columns:
        raise ValueError(f"{context}: missing required column 'race_taxonomy_vintage'.")
    if df.empty:
        return
    vals = df["race_taxonomy_vintage"].dropna().astype(str).unique().tolist()
    if df["race_taxonomy_vintage"].isna().any():
        raise ValueError(f"{context}: null values in 'race_taxonomy_vintage'.")
    bad = sorted(set(vals) - VALID_RACE_TAXONOMY_VINTAGES)
    if bad:
        raise ValueError(
            f"{context}: invalid race_taxonomy_vintage value(s) {bad}; "
            f"expected subset of {sorted(VALID_RACE_TAXONOMY_VINTAGES)}."
        )


def _validate_crosswalk_invariants(df: pd.DataFrame, *, context: str) -> None:
    _validate_race_taxonomy_vintage(df, context=context)
    if df.empty:
        return
    for req_col in (
        "election_year",
        "State_Abbr",
        "county_fips_2022",
        "precinct_raw",
        "precinct_id_canonical",
        "is_geographic_precinct",
        "das_small_area_risk_flag",
        "weight_basis",
    ):
        if df[req_col].isna().any():
            raise ValueError(f"{context}: null values in required column {req_col!r}.")

    non_geo = ~df["is_geographic_precinct"].astype(bool)
    if non_geo.any():
        bad_geo_votes = pd.to_numeric(
            df.loc[non_geo, "votes_geographic_only"], errors="coerce"
        ).fillna(0.0)
        if (bad_geo_votes.abs() > 1e-9).any():
            raise ValueError(
                f"{context}: quarantined non-geographic bucket(s) carry non-zero "
                "votes_geographic_only; keep quarantined totals strictly in "
                "votes_non_geo_quarantined."
            )
        if df.loc[non_geo, "non_geo_bucket_reason"].isna().any():
            raise ValueError(
                f"{context}: quarantined non-geographic row(s) missing non_geo_bucket_reason."
            )

    geo = df["is_geographic_precinct"].astype(bool)
    if geo.any():
        bad_q_votes = pd.to_numeric(
            df.loc[geo, "votes_non_geo_quarantined"], errors="coerce"
        ).fillna(0.0)
        if (bad_q_votes.abs() > 1e-9).any():
            raise ValueError(
                f"{context}: geographic precinct row(s) carry non-zero votes_non_geo_quarantined."
            )

    vap = pd.to_numeric(df["vap_2020_est"], errors="coerce")
    small_mask = vap.notna() & (vap < DAS_SMALL_AREA_VAP_THRESHOLD)
    if small_mask.any():
        unflagged = small_mask & (~df["das_small_area_risk_flag"].astype(bool))
        if unflagged.any():
            raise ValueError(
                f"{context}: {int(unflagged.sum())} precinct(s) with VAP < "
                f"{DAS_SMALL_AREA_VAP_THRESHOLD} missing das_small_area_risk_flag=True."
            )

    # Guard against falsely stamping unmatched/null-VAP geographic rows with exact_contain.
    unm_geo = df["gis_match_status"].isin({"unmatched_geographic", "central_admin_polygon_no_vap"})
    if unm_geo.any():
        bad_wb = unm_geo & (df["weight_basis"] != WEIGHT_BASIS_UNMATCHED_NO_GEOMETRY)
        if bad_wb.any():
            raise ValueError(
                f"{context}: {int(bad_wb.sum())} unmatched/no-VAP geographic row(s) must carry "
                f"weight_basis={WEIGHT_BASIS_UNMATCHED_NO_GEOMETRY!r}."
            )

    _validate_ct_planning_region_rule(df, context=context)


def _validate_ct_planning_region_rule(df: pd.DataFrame, *, context: str) -> None:
    """Enforce CT Planning Region rule: 09110-09190 with county_fips_2020 strictly NULL."""
    if df.empty or "State_Abbr" not in df.columns:
        return
    ct_mask = df["State_Abbr"].astype(str).str.upper() == "CT"
    if not ct_mask.any():
        return
    ct_df = df.loc[ct_mask]
    if "county_fips_2022" in ct_df.columns:
        ct_f22 = ct_df["county_fips_2022"].dropna().astype(str)
        bad_f22 = sorted(set(ct_f22.unique().tolist()) - CT_PLANNING_REGION_FIPS)
        if bad_f22:
            raise ValueError(
                f"{context}: CT row(s) carry non-Planning-Region county_fips_2022 {bad_f22}; "
                "expected 09110-09190."
            )
    if "county_fips_2020" in ct_df.columns and ct_df["county_fips_2020"].notna().any():
        raise ValueError(
            f"{context}: CT Planning Region row(s) must set county_fips_2020=NULL "
            "(never stamp bogus 1-to-1 legacy CT 09001-09015 onto 09110-09190)."
        )


def _validate_weights_invariants(
    df: pd.DataFrame,
    *,
    context: str,
    require_has_canonical: bool = False,
) -> None:
    _validate_race_taxonomy_vintage(df, context=context)
    if df.empty:
        return
    req_cols = list(_WEIGHTS_BASE_NOT_NULL_COLS)
    if require_has_canonical or "has_canonical_precinct" in df.columns:
        req_cols.append("has_canonical_precinct")
    for req_col in req_cols:
        if req_col not in df.columns:
            raise ValueError(f"{context}: missing required column {req_col!r}.")
        if df[req_col].isna().any():
            raise ValueError(f"{context}: null values in required column {req_col!r}.")

    b2p = pd.to_numeric(df["block_to_precinct_weight"], errors="coerce")
    p2b = pd.to_numeric(df["precinct_to_block_vap_weight"], errors="coerce")
    if ((b2p < -1e-9) | (b2p > 1.0 + 1e-6)).any():
        raise ValueError(f"{context}: block_to_precinct_weight out of [0, 1] bounds.")
    if ((p2b < -1e-9) | (p2b > 1.0 + 1e-6)).any():
        raise ValueError(f"{context}: precinct_to_block_vap_weight out of [0, 1] bounds.")

    bad_methods = sorted(
        set(df["allocation_method"].astype(str).unique().tolist()) - VALID_ALLOCATION_METHODS
    )
    if bad_methods:
        raise ValueError(
            f"{context}: unsupported allocation_method value(s) {bad_methods}; "
            f"expected subset of {sorted(VALID_ALLOCATION_METHODS)}."
        )

    pvap = pd.to_numeric(df["precinct_vap_2020_total"], errors="coerce")
    small_mask = pvap.notna() & (pvap < DAS_SMALL_AREA_VAP_THRESHOLD)
    if small_mask.any():
        unflagged = small_mask & (~df["das_small_area_risk_flag"].astype(bool))
        if unflagged.any():
            raise ValueError(
                f"{context}: {int(unflagged.sum())} block-weight row(s) with precinct VAP < "
                f"{DAS_SMALL_AREA_VAP_THRESHOLD} missing das_small_area_risk_flag=True."
            )

    _validate_ct_planning_region_rule(df, context=context)


def _validate_monotone_ei_invariants(df: pd.DataFrame, *, context: str) -> None:
    _validate_race_taxonomy_vintage(df, context=context)
    if df.empty:
        return
    for req_col in (
        "Year",
        "State_Abbr",
        "geo_level",
        "geo_id",
        "contest_basis",
        "race_group",
        "n_precincts_evaluated",
        "state_county_coverage_share",
        "is_partial_state_scope",
        "total_vap_2020",
        "group_vap_2020",
        "group_vap_share",
        "votes_clipped_exceeding_vap_share",
        "n_precincts_votes_exceeding_vap",
        "dd_lower",
        "dd_upper",
        "mei_lower",
        "mei_upper",
        "width_reduction_pp",
        "monotone_direction",
        "monotone_assumption_caveat",
    ):
        if df[req_col].isna().any():
            raise ValueError(f"{context}: null values in required column {req_col!r}.")

    bad_geo = sorted(set(df["geo_level"].astype(str).unique().tolist()) - VALID_EI_GEO_LEVELS)
    if bad_geo:
        raise ValueError(f"{context}: invalid geo_level value(s) {bad_geo}.")
    bad_race = sorted(set(df["race_group"].astype(str).unique().tolist()) - VALID_EI_RACE_GROUPS)
    if bad_race:
        raise ValueError(f"{context}: invalid race_group value(s) {bad_race}.")
    bad_cb = sorted(set(df["contest_basis"].astype(str).unique().tolist()) - VALID_EI_CONTEST_BASES)
    if bad_cb:
        raise ValueError(f"{context}: invalid contest_basis value(s) {bad_cb}.")
    bad_dir = sorted(
        set(df["monotone_direction"].astype(str).unique().tolist()) - VALID_MONOTONE_DIRECTIONS
    )
    if bad_dir:
        raise ValueError(f"{context}: invalid monotone_direction value(s) {bad_dir}.")

    county_rows = df["geo_level"] == "county"
    state_rows = df["geo_level"] == "state"
    if county_rows.any() and df.loc[county_rows, "county_fips_2022"].isna().any():
        raise ValueError(f"{context}: geo_level='county' row(s) missing county_fips_2022.")
    if state_rows.any() and df.loc[state_rows, "county_fips_2022"].notna().any():
        raise ValueError(f"{context}: geo_level='state' row(s) must set county_fips_2022=NULL.")

    cov_share = pd.to_numeric(df["state_county_coverage_share"], errors="coerce")
    if ((cov_share < -1e-6) | (cov_share > 1.0 + 1e-6)).any():
        raise ValueError(f"{context}: state_county_coverage_share out of [0, 1] bounds.")
    if state_rows.any() and (cov_share[state_rows] < 0.80 - 1e-6).any():
        raise ValueError(
            f"{context}: geo_level='state' row(s) with state_county_coverage_share < 0.80 "
            "must be withheld."
        )

    clip_share = pd.to_numeric(df["votes_clipped_exceeding_vap_share"], errors="coerce")
    if ((clip_share < -1e-6) | (clip_share > 1.0 + 1e-6)).any():
        raise ValueError(f"{context}: votes_clipped_exceeding_vap_share out of [0, 1] bounds.")
    n_clip = pd.to_numeric(df["n_precincts_votes_exceeding_vap"], errors="coerce")
    if (n_clip < 0).any():
        raise ValueError(f"{context}: negative n_precincts_votes_exceeding_vap detected.")

    dd_lo = pd.to_numeric(df["dd_lower"], errors="coerce")
    dd_hi = pd.to_numeric(df["dd_upper"], errors="coerce")
    mei_lo = pd.to_numeric(df["mei_lower"], errors="coerce")
    mei_hi = pd.to_numeric(df["mei_upper"], errors="coerce")
    wr = pd.to_numeric(df["width_reduction_pp"], errors="coerce")
    eps = 1e-6

    if ((dd_lo < -eps) | (dd_hi > 1.0 + eps) | (dd_lo > dd_hi + eps)).any():
        raise ValueError(f"{context}: invalid Duncan-Davis bounds [dd_lower, dd_upper].")
    if ((mei_lo < dd_lo - eps) | (mei_hi > dd_hi + eps) | (mei_lo > mei_hi + eps)).any():
        raise ValueError(
            f"{context}: Monotone EI bounds [mei_lower, mei_upper] must nest inside "
            "[dd_lower, dd_upper]."
        )
    for lo_col, hi_col in (
        ("mei_nondec_lower", "mei_nondec_upper"),
        ("mei_noninc_lower", "mei_noninc_upper"),
    ):
        d_lo = pd.to_numeric(df[lo_col], errors="coerce")
        d_hi = pd.to_numeric(df[hi_col], errors="coerce")
        if (d_lo.notna() != d_hi.notna()).any():
            raise ValueError(f"{context}: {lo_col} and {hi_col} must be paired non-null.")
        both = d_lo.notna() & d_hi.notna()
        if both.any():
            if (
                (d_lo[both] < dd_lo[both] - eps)
                | (d_hi[both] > dd_hi[both] + eps)
                | (d_lo[both] > d_hi[both] + eps)
            ).any():
                raise ValueError(
                    f"{context}: directional bounds [{lo_col}, {hi_col}] must nest inside "
                    "[dd_lower, dd_upper]."
                )
    if (wr < -1e-4).any():
        raise ValueError(f"{context}: negative width_reduction_pp detected.")

    pt = pd.to_numeric(df["mei_point_est"], errors="coerce")
    pt_mask = pt.notna()
    if pt_mask.any():
        bad_pt = pt_mask & ((pt < mei_lo - eps) | (pt > mei_hi + eps))
        if bad_pt.any():
            raise ValueError(f"{context}: mei_point_est falls outside [mei_lower, mei_upper].")

    # Cross-contest mathematical ordering: votes_dem <= votes_total implies dem/VAP <= turnout/VAP
    turn_df = df[df["contest_basis"] == "presidential_turnout_vap"]
    dem_df = df[df["contest_basis"] == "presidential_dem_share_vap"]
    if not turn_df.empty and not dem_df.empty:
        join_cols = ["Year", "State_Abbr", "geo_level", "geo_id", "race_group"]
        cmp = dem_df[
            [*join_cols, "dd_lower", "dd_upper", "mei_lower", "mei_upper", "mei_point_est"]
        ].merge(
            turn_df[
                [*join_cols, "dd_lower", "dd_upper", "mei_lower", "mei_upper", "mei_point_est"]
            ],
            on=join_cols,
            suffixes=("_dem", "_turn"),
            how="inner",
        )
        if not cmp.empty:
            for c_dem, c_turn in (
                ("dd_lower_dem", "dd_lower_turn"),
                ("dd_upper_dem", "dd_upper_turn"),
                ("mei_lower_dem", "mei_lower_turn"),
                ("mei_upper_dem", "mei_upper_turn"),
                ("mei_lower_dem", "mei_upper_turn"),
            ):
                bad_ord = (
                    pd.to_numeric(cmp[c_dem], errors="coerce")
                    > pd.to_numeric(cmp[c_turn], errors="coerce") + eps
                )
                if bad_ord.any():
                    raise ValueError(
                        f"{context}: cross-contest violation {c_dem} > {c_turn} in "
                        f"{int(bad_ord.sum())} row(s)."
                    )
            both_pt = cmp["mei_point_est_dem"].notna() & cmp["mei_point_est_turn"].notna()
            if both_pt.any():
                bad_pt_ord = (
                    pd.to_numeric(cmp.loc[both_pt, "mei_point_est_dem"], errors="coerce")
                    > pd.to_numeric(cmp.loc[both_pt, "mei_point_est_turn"], errors="coerce") + eps
                )
                if bad_pt_ord.any():
                    raise ValueError(
                        f"{context}: cross-contest violation mei_point_est_dem > "
                        f"mei_point_est_turn in {int(bad_pt_ord.sum())} row(s)."
                    )

    _validate_ct_planning_region_rule(df, context=context)


def _assert_primary_key_unique(
    df: pd.DataFrame,
    pk_cols: Sequence[str],
    *,
    context: str,
) -> None:
    """Fail closed on any null or duplicate primary-key values."""
    cols = list(pk_cols)
    for col in cols:
        if col not in df.columns:
            raise ValueError(f"{context}: missing primary-key column {col!r}.")
        if df[col].isna().any():
            raise ValueError(f"{context}: null values in primary-key column {col!r}.")
    dup_mask = df.duplicated(subset=cols, keep=False)
    if dup_mask.any():
        n_dup = int(dup_mask.sum())
        sample = df.loc[dup_mask, cols].head(3).to_dict(orient="records")
        raise ValueError(
            f"{context}: {n_dup} duplicate row(s) on primary key {tuple(cols)}; sample={sample}."
        )


def _validate_precinct_crosswalk_2024_invariants(df: pd.DataFrame, *, context: str) -> None:
    """Validate unified 51-state 2024 precinct crosswalk invariants fail-closed."""
    _validate_crosswalk_invariants(df, context=context)
    if df.empty:
        return
    for req_col in ("spine_wave", "qa_status", "source_name", "source_license"):
        if df[req_col].isna().any():
            raise ValueError(f"{context}: null values in required column {req_col!r}.")

    bad_wave = sorted(set(df["spine_wave"].astype(str).unique().tolist()) - VALID_SPINE_WAVES)
    if bad_wave:
        raise ValueError(
            f"{context}: invalid spine_wave value(s) {bad_wave}; "
            f"expected subset of {sorted(VALID_SPINE_WAVES)}."
        )
    bad_qa = sorted(set(df["qa_status"].astype(str).unique().tolist()) - VALID_QA_STATUSES)
    if bad_qa:
        raise ValueError(
            f"{context}: invalid qa_status value(s) {bad_qa}; "
            f"expected subset of {sorted(VALID_QA_STATUSES)}."
        )

    non_null_vint = df["geometry_vintage"].dropna().astype(str).unique().tolist()
    bad_vint = sorted(set(non_null_vint) - VALID_UNIFIED_2024_GEOMETRY_VINTAGES)
    if bad_vint:
        raise ValueError(
            f"{context}: invalid geometry_vintage value(s) {bad_vint}; "
            f"expected subset of {sorted(VALID_UNIFIED_2024_GEOMETRY_VINTAGES)}."
        )

    w_err = pd.to_numeric(df["block_weight_sum_max_err"], errors="coerce")
    if (w_err.dropna() > STRICT_BLOCK_WEIGHT_TOL).any():
        raise ValueError(
            f"{context}: block_weight_sum_max_err exceeds {STRICT_BLOCK_WEIGHT_TOL:.1e}."
        )

    _assert_primary_key_unique(
        df, DATASET_SPECS["precinct_crosswalk_2024"].primary_key, context=context
    )


def _validate_precinct_crosswalk_2024_qa_invariants(df: pd.DataFrame, *, context: str) -> None:
    """Validate unified 51-state internal QA certification ledger invariants fail-closed."""
    if df.empty:
        return
    for req_col in (
        "election_year",
        "State_Abbr",
        "state_fips",
        "spine_wave",
        "geometry_vintage",
        "source_name",
        "source_license",
        "qa_status",
    ):
        if df[req_col].isna().any():
            raise ValueError(f"{context}: null values in required column {req_col!r}.")

    _assert_primary_key_unique(
        df, DATASET_SPECS["precinct_crosswalk_2024_qa"].primary_key, context=context
    )

    bad_wave = sorted(set(df["spine_wave"].astype(str).unique().tolist()) - VALID_SPINE_WAVES)
    if bad_wave:
        raise ValueError(f"{context}: invalid spine_wave value(s) {bad_wave}.")
    bad_status = sorted(set(df["qa_status"].astype(str).unique().tolist()) - VALID_QA_STATUSES)
    if bad_status:
        raise ValueError(f"{context}: invalid qa_status value(s) {bad_status}.")

    passed = df["qa_status"].astype(str) == "PASS"
    if passed.any():
        w7b_passed = passed & (df["spine_wave"].astype(str) == SPINE_WAVE_W7B_EXPANSION)
        if w7b_passed.any():
            drift7 = pd.to_numeric(df.loc[w7b_passed, "max_county_drift_pct"], errors="coerce")
            if drift7.isna().any() or (drift7 > CERTIFIED_COUNTY_DRIFT_GATE_PCT + 1e-9).any():
                raise ValueError(
                    f"{context}: wave7b_expansion PASS row(s) exceed "
                    f"{CERTIFIED_COUNTY_DRIFT_GATE_PCT:.2f}% certified county drift gate."
                )
        w6_passed = passed & (df["spine_wave"].astype(str) == SPINE_WAVE_W6_CERTIFIED)
        if w6_passed.any():
            drift6 = pd.to_numeric(
                df.loc[w6_passed, "max_county_drift_pct"], errors="coerce"
            ).dropna()
            if (drift6 > CERTIFIED_COUNTY_DRIFT_GATE_PCT + 1e-9).any():
                raise ValueError(
                    f"{context}: wave6_certified PASS row(s) exceed "
                    f"{CERTIFIED_COUNTY_DRIFT_GATE_PCT:.2f}% certified county drift gate."
                )
        for err_col in ("max_block_weight_sum_err", "max_precinct_weight_sum_err"):
            w_err = pd.to_numeric(df.loc[passed, err_col], errors="coerce")
            if w_err.isna().any() or (w_err > STRICT_BLOCK_WEIGHT_TOL).any():
                raise ValueError(
                    f"{context}: qa_status='PASS' row(s) exceed {err_col} tolerance "
                    f"{STRICT_BLOCK_WEIGHT_TOL:.1e}."
                )


def _normalize_precinct_crosswalk_2024_frame(df: pd.DataFrame) -> pd.DataFrame:
    projected = project_allowlist_columns(df, PRECINCT_CROSSWALK_2024_COLUMNS, strict=True)
    out = projected.copy()
    if not out.empty:
        out["State_Abbr"] = normalize_state_abbr(out["State_Abbr"])
        out["county_fips_2022"] = normalize_county_fips(out["county_fips_2022"])
        if out["county_fips_2020"].notna().any():
            out["county_fips_2020"] = normalize_county_fips(out["county_fips_2020"])
        for str_col in (
            "precinct_raw",
            "precinct_id_canonical",
            "sub_precinct_token",
            "non_geo_bucket_reason",
            "canonicalizer_rule",
            "gis_match_status",
            "geometry_vintage",
            "gis_precinct_key",
            "spine_wave",
            "qa_status",
            "source_name",
            "source_dataset_id",
            "source_license",
            "race_taxonomy_vintage",
            "race_alone_or_in_comb_json",
            "weight_basis",
        ):
            out[str_col] = clean_opt_str(out[str_col])
    typed = apply_arrow_schema(out, PRECINCT_CROSSWALK_2024_SCHEMA)
    _validate_precinct_crosswalk_2024_invariants(typed, context="precinct_crosswalk_2024")
    return typed


def _normalize_precinct_crosswalk_2024_qa_frame(df: pd.DataFrame) -> pd.DataFrame:
    projected = project_allowlist_columns(df, PRECINCT_CROSSWALK_2024_QA_COLUMNS, strict=True)
    out = projected.copy()
    if not out.empty:
        out["State_Abbr"] = normalize_state_abbr(out["State_Abbr"])
        for str_col in (
            "state_fips",
            "spine_wave",
            "benchmark_source",
            "geometry_vintage",
            "source_name",
            "source_dataset_id",
            "source_license",
            "qa_status",
            "qa_notes",
        ):
            out[str_col] = clean_opt_str(out[str_col])
    typed = apply_arrow_schema(out, PRECINCT_CROSSWALK_2024_QA_SCHEMA)
    _validate_precinct_crosswalk_2024_qa_invariants(typed, context="precinct_crosswalk_2024_qa")
    return typed


def _normalize_crosswalk_frame(df: pd.DataFrame) -> pd.DataFrame:
    projected = project_allowlist_columns(df, PRECINCT_CANONICAL_CROSSWALK_COLUMNS, strict=True)
    out = projected.copy()
    if not out.empty:
        out["State_Abbr"] = normalize_state_abbr(out["State_Abbr"])
        out["county_fips_2022"] = normalize_county_fips(out["county_fips_2022"])
        if out["county_fips_2020"].notna().any():
            out["county_fips_2020"] = normalize_county_fips(out["county_fips_2020"])
        for str_col in (
            "precinct_raw",
            "precinct_id_canonical",
            "sub_precinct_token",
            "non_geo_bucket_reason",
            "canonicalizer_rule",
            "gis_match_status",
            "gis_source_vintage",
            "gis_precinct_key",
            "race_taxonomy_vintage",
            "race_alone_or_in_comb_json",
            "weight_basis",
        ):
            out[str_col] = clean_opt_str(out[str_col])
    typed = apply_arrow_schema(out, PRECINCT_CANONICAL_CROSSWALK_SCHEMA)
    _validate_crosswalk_invariants(typed, context="precinct_canonical_crosswalk")
    return typed


def _normalize_weights_frame(
    df: pd.DataFrame,
    *,
    schema: pa.Schema = PRECINCT_BLOCK_WEIGHTS_2020_SCHEMA,
    columns: tuple[str, ...] = PRECINCT_BLOCK_WEIGHTS_2020_COLUMNS,
    context: str = "precinct_block_weights_2020",
    crosswalk_df: pd.DataFrame | None = None,
) -> pd.DataFrame:
    working = df.copy()
    expects_flag = "has_canonical_precinct" in columns
    if expects_flag:
        if crosswalk_df is not None:
            if working.empty:
                working["has_canonical_precinct"] = pd.Series(dtype="bool")
            else:
                xw_keys = set(
                    zip(
                        pd.to_numeric(crosswalk_df["election_year"], errors="coerce")
                        .astype("Int64")
                        .tolist(),
                        crosswalk_df["precinct_id_canonical"].astype(str).tolist(),
                        strict=True,
                    )
                )
                yr_vals = (
                    pd.to_numeric(working["election_year"], errors="coerce")
                    .astype("Int64")
                    .tolist()
                )
                pid_vals = working["precinct_id_canonical"].astype(str).tolist()
                working["has_canonical_precinct"] = [
                    (y, p) in xw_keys for y, p in zip(yr_vals, pid_vals, strict=True)
                ]
        elif "has_canonical_precinct" not in working.columns:
            if working.empty:
                working["has_canonical_precinct"] = pd.Series(dtype="bool")
            else:
                working["has_canonical_precinct"] = ~working["precinct_id_canonical"].astype(
                    str
                ).str.endswith(":NONE")
    projected = project_allowlist_columns(working, columns, strict=True)
    out = projected.copy()
    if not out.empty:
        out["State_Abbr"] = normalize_state_abbr(out["State_Abbr"])
        out["county_fips_2022"] = normalize_county_fips(out["county_fips_2022"])
        if out["county_fips_2020"].notna().any():
            out["county_fips_2020"] = normalize_county_fips(out["county_fips_2020"])
        for str_col in (
            "precinct_id_canonical",
            "block_geoid_2020",
            "allocation_method",
            "weight_basis",
            "race_taxonomy_vintage",
            "race_alone_or_in_comb_json",
        ):
            out[str_col] = clean_opt_str(out[str_col])
    typed = apply_arrow_schema(out, schema)
    _validate_weights_invariants(typed, context=context, require_has_canonical=expects_flag)
    return typed


def _normalize_monotone_ei_frame(df: pd.DataFrame) -> pd.DataFrame:
    projected = project_allowlist_columns(df, PRECINCT_MONOTONE_EI_DIAGNOSTICS_COLUMNS, strict=True)
    out = projected.copy()
    if not out.empty:
        out["State_Abbr"] = normalize_state_abbr(out["State_Abbr"])
        if out["county_fips_2022"].notna().any():
            out["county_fips_2022"] = normalize_county_fips(out["county_fips_2022"])
        if out["county_fips_2020"].notna().any():
            out["county_fips_2020"] = normalize_county_fips(out["county_fips_2020"])
        for str_col in (
            "geo_level",
            "geo_id",
            "contest_basis",
            "race_group",
            "race_taxonomy_vintage",
            "monotone_direction",
            "monotone_assumption_caveat",
        ):
            out[str_col] = clean_opt_str(out[str_col])
    typed = apply_arrow_schema(out, PRECINCT_MONOTONE_EI_DIAGNOSTICS_SCHEMA)
    _validate_monotone_ei_invariants(typed, context="precinct_monotone_ei_diagnostics")
    return typed


def write_precinct_canonical_crosswalk(
    df: pd.DataFrame,
    out_path: Path,
    *,
    source_urls: Sequence[str],
    raw_sha256: str | Mapping[str, str] | None = None,
    extra_meta: Mapping[str, Any] | None = None,
    write_odcs: bool = True,
) -> tuple[Path, Path, Path | None]:
    """Normalize, PII-check, and write `precinct_canonical_crosswalk` Parquet + receipt + ODCS."""
    clean_df = _normalize_crosswalk_frame(df)
    spec = DATASET_SPECS["precinct_canonical_crosswalk"]
    pq_path, rec_path = write_parquet_with_receipt(
        clean_df,
        Path(out_path),
        source_urls=source_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_sha256,
        extra_meta=extra_meta,
    )
    contract = build_odcs_contract(PRECINCT_CANONICAL_CROSSWALK_SCHEMA, spec)
    assert_odcs_arrow_parity(pq_path, contract)
    odcs_out: Path | None = None
    if write_odcs:
        odcs_out = write_odcs_contract(contract, odcs_path_for(pq_path))
    return pq_path, rec_path, odcs_out


def write_precinct_block_weights_2020(
    df: pd.DataFrame,
    out_path: Path,
    *,
    source_urls: Sequence[str],
    raw_sha256: str | Mapping[str, str] | None = None,
    extra_meta: Mapping[str, Any] | None = None,
    write_odcs: bool = True,
    crosswalk_df: pd.DataFrame | None = None,
) -> tuple[Path, Path, Path | None]:
    """Normalize, PII-check, and write `precinct_block_weights_2020` Parquet + receipt + ODCS."""
    clean_df = _normalize_weights_frame(df, crosswalk_df=crosswalk_df)
    spec = DATASET_SPECS["precinct_block_weights_2020"]
    pq_path, rec_path = write_parquet_with_receipt(
        clean_df,
        Path(out_path),
        source_urls=source_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_sha256,
        extra_meta=extra_meta,
    )
    contract = build_odcs_contract(PRECINCT_BLOCK_WEIGHTS_2020_SCHEMA, spec)
    assert_odcs_arrow_parity(pq_path, contract)
    odcs_out: Path | None = None
    if write_odcs:
        odcs_out = write_odcs_contract(contract, odcs_path_for(pq_path))
    return pq_path, rec_path, odcs_out


def write_precinct_crosswalk_2024(
    df: pd.DataFrame,
    out_path: Path,
    *,
    source_urls: Sequence[str],
    raw_sha256: str | Mapping[str, str] | None = None,
    extra_meta: Mapping[str, Any] | None = None,
    write_odcs: bool = True,
) -> tuple[Path, Path, Path | None]:
    """Normalize, validate, and write `precinct_crosswalk_2024` Parquet + receipt + ODCS."""
    clean_df = _normalize_precinct_crosswalk_2024_frame(df)
    spec = DATASET_SPECS["precinct_crosswalk_2024"]
    pq_path, rec_path = write_parquet_with_receipt(
        clean_df,
        Path(out_path),
        source_urls=source_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_sha256,
        extra_meta=extra_meta,
    )
    contract = build_odcs_contract(PRECINCT_CROSSWALK_2024_SCHEMA, spec, enforce_concept_types=True)
    assert_odcs_arrow_parity(pq_path, contract)
    odcs_out: Path | None = None
    if write_odcs:
        odcs_out = write_odcs_contract(contract, odcs_path_for(pq_path))
    return pq_path, rec_path, odcs_out


def write_precinct_block_weights_2024(
    df: pd.DataFrame,
    out_path: Path,
    *,
    source_urls: Sequence[str],
    raw_sha256: str | Mapping[str, str] | None = None,
    extra_meta: Mapping[str, Any] | None = None,
    write_odcs: bool = True,
) -> tuple[Path, Path, Path | None]:
    """Normalize, validate, and write `precinct_block_weights_2024` Parquet + receipt + ODCS."""
    clean_df = _normalize_weights_frame(
        df,
        schema=PRECINCT_BLOCK_WEIGHTS_2024_SCHEMA,
        columns=PRECINCT_BLOCK_WEIGHTS_2024_COLUMNS,
        context="precinct_block_weights_2024",
    )
    spec = DATASET_SPECS["precinct_block_weights_2024"]
    pq_path, rec_path = write_parquet_with_receipt(
        clean_df,
        Path(out_path),
        source_urls=source_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_sha256,
        extra_meta=extra_meta,
    )
    contract = build_odcs_contract(
        PRECINCT_BLOCK_WEIGHTS_2024_SCHEMA, spec, enforce_concept_types=True
    )
    assert_odcs_arrow_parity(pq_path, contract)
    odcs_out: Path | None = None
    if write_odcs:
        odcs_out = write_odcs_contract(contract, odcs_path_for(pq_path))
    return pq_path, rec_path, odcs_out


def write_precinct_crosswalk_2024_qa(
    df: pd.DataFrame,
    out_path: Path,
    *,
    source_urls: Sequence[str],
    raw_sha256: str | Mapping[str, str] | None = None,
    extra_meta: Mapping[str, Any] | None = None,
    write_odcs: bool = True,
) -> tuple[Path, Path, Path | None]:
    """Normalize, validate, and write `precinct_crosswalk_2024_qa` Parquet + receipt + ODCS."""
    clean_df = _normalize_precinct_crosswalk_2024_qa_frame(df)
    spec = DATASET_SPECS["precinct_crosswalk_2024_qa"]
    pq_path, rec_path = write_parquet_with_receipt(
        clean_df,
        Path(out_path),
        source_urls=source_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_sha256,
        extra_meta=extra_meta,
    )
    contract = build_odcs_contract(
        PRECINCT_CROSSWALK_2024_QA_SCHEMA, spec, enforce_concept_types=True
    )
    assert_odcs_arrow_parity(pq_path, contract)
    odcs_out: Path | None = None
    if write_odcs:
        odcs_out = write_odcs_contract(contract, odcs_path_for(pq_path))
    return pq_path, rec_path, odcs_out


def write_precinct_monotone_ei_diagnostics(
    df: pd.DataFrame,
    out_path: Path,
    *,
    source_urls: Sequence[str],
    raw_sha256: str | Mapping[str, str] | None = None,
    extra_meta: Mapping[str, Any] | None = None,
    write_odcs: bool = True,
) -> tuple[Path, Path, Path | None]:
    """Normalize, PII-check, and write `precinct_monotone_ei_diagnostics` Parquet+receipt+ODCS."""
    clean_df = _normalize_monotone_ei_frame(df)
    spec = DATASET_SPECS["precinct_monotone_ei_diagnostics"]
    pq_path, rec_path = write_parquet_with_receipt(
        clean_df,
        Path(out_path),
        source_urls=source_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_sha256,
        extra_meta=extra_meta,
    )
    contract = build_odcs_contract(PRECINCT_MONOTONE_EI_DIAGNOSTICS_SCHEMA, spec)
    assert_odcs_arrow_parity(pq_path, contract)
    odcs_out: Path | None = None
    if write_odcs:
        odcs_out = write_odcs_contract(contract, odcs_path_for(pq_path))
    return pq_path, rec_path, odcs_out


def _resolve_parquet_files(path_or_dir: Path, *, state_abbr: str | None = None) -> list[Path]:
    target = Path(path_or_dir)
    if target.is_file():
        return [target]
    if not target.is_dir():
        raise FileNotFoundError(f"Precinct spine Parquet path does not exist: {target}")
    if state_abbr is not None:
        st = str(state_abbr).strip().upper()
        candidates = [
            target / f"state={st}.parquet",
            target / f"state={st}" / "part-0.parquet",
        ]
        for cand in candidates:
            if cand.is_file():
                return [cand]
        raise FileNotFoundError(f"No precinct spine Parquet found for state={st!r} under {target}.")
    files = sorted(p for p in target.rglob("*.parquet") if p.is_file())
    if not files:
        raise FileNotFoundError(f"No Parquet files found under {target}.")
    return files


def assert_weights_canonical_ids_in_crosswalk(
    xw: pd.DataFrame,
    wt_df: pd.DataFrame,
    *,
    state_abbr: str,
    weights_label: str = "precinct_block_weights_2020",
    crosswalk_label: str = "precinct_canonical_crosswalk",
) -> None:
    """Fail closed if block-weight rows emit canonical precinct IDs absent from the crosswalk."""
    if wt_df.empty:
        return
    xw_ids = set(xw["precinct_id_canonical"].dropna().astype(str))
    wt_ids = set(wt_df["precinct_id_canonical"].dropna().astype(str))
    orphans = sorted(wt_ids - xw_ids)
    if orphans:
        raise ValueError(
            f"{state_abbr}: {weights_label} contains {len(orphans)} canonical "
            f"precinct ID(s) absent from {crosswalk_label} (sample={orphans[:5]})."
        )


def _load_spine_table(
    path_or_dir: Path,
    *,
    spec_key: str,
    state_abbr: str | None = None,
    verify_receipt: bool = True,
    verify_odcs: bool = True,
) -> pd.DataFrame:
    files = _resolve_parquet_files(Path(path_or_dir), state_abbr=state_abbr)
    spec = DATASET_SPECS[spec_key]
    expected_schema = _SCHEMA_BY_SPEC[spec_key]
    canonical_contract = build_odcs_contract(expected_schema, spec)

    frames: list[pd.DataFrame] = []
    for pq_file in files:
        if verify_receipt:
            verify_parquet_receipt(pq_file)
        if verify_odcs:
            assert_odcs_arrow_parity(pq_file, canonical_contract)
            sibling_odcs = odcs_path_for(pq_file)
            if sibling_odcs.is_file():
                disk_contract = json.loads(sibling_odcs.read_text(encoding="utf-8"))
                assert_odcs_arrow_parity(pq_file, disk_contract)
        table = pq.read_table(pq_file)
        df_part = table.to_pandas(types_mapper=pd.ArrowDtype)
        assert_entity_grain_pii_clean(df_part, entity_grain=ENTITY_GRAIN, context=str(pq_file))
        if state_abbr is not None and not df_part.empty:
            st = str(state_abbr).strip().upper()
            df_part = df_part.loc[df_part["State_Abbr"] == st].copy()
        frames.append(df_part)

    combined = (
        apply_arrow_schema(pd.DataFrame(), expected_schema)
        if not frames
        else pd.concat(frames, ignore_index=True)
    )
    combined = apply_arrow_schema(combined, expected_schema)
    if spec_key == "precinct_canonical_crosswalk":
        _validate_crosswalk_invariants(combined, context=str(path_or_dir))
    elif spec_key == "precinct_crosswalk_2024":
        _validate_precinct_crosswalk_2024_invariants(combined, context=str(path_or_dir))
    elif spec_key == "precinct_block_weights_2020":
        _validate_weights_invariants(combined, context=str(path_or_dir), require_has_canonical=True)
    elif spec_key == "precinct_block_weights_2024":
        _validate_weights_invariants(
            combined, context=str(path_or_dir), require_has_canonical=False
        )
    elif spec_key == "precinct_crosswalk_2024_qa":
        _validate_precinct_crosswalk_2024_qa_invariants(combined, context=str(path_or_dir))
    else:
        _validate_monotone_ei_invariants(combined, context=str(path_or_dir))
    return combined


def load_precinct_crosswalk_2024(
    path_or_dir: Path,
    *,
    state_abbr: str | None = None,
    verify_receipt: bool = True,
    verify_odcs: bool = True,
    allow_gated: bool = True,
) -> pd.DataFrame:
    """Load and verify unified 51-state `precinct_crosswalk_2024` Parquet(s) fail-closed.

    When Alaska (``AK``, ``qa_status='GATED'``) is loaded, emits an explicit warning because
    29 House-District precincts (10,259 votes) span multiple Census boroughs; pass
    ``allow_gated=False`` to reject gated jurisdictions fail-closed.
    """
    df = _load_spine_table(
        Path(path_or_dir),
        spec_key="precinct_crosswalk_2024",
        state_abbr=state_abbr,
        verify_receipt=verify_receipt,
        verify_odcs=verify_odcs,
    )
    if not df.empty:
        present_gated = sorted(
            set(df["State_Abbr"].astype(str).str.upper().unique()) & GATED_CROSS_BOROUGH_STATES
        )
        if present_gated:
            msg = (
                f"Loaded GATED jurisdiction(s) {present_gated} from {path_or_dir}: "
                "AK reports returns by 40 House Districts spanning multiple Census boroughs "
                "(29 precincts / 10,259 votes cross 2 boroughs; county_fips_2022 is a single "
                "point_on_surface label). Disaggregate borough rollups through "
                "precinct_block_weights_2024/state=AK.parquet."
            )
            if not allow_gated:
                raise ValueError(msg)
            logger.warning(msg)
    return df


def load_precinct_block_weights_2024(
    path_or_dir: Path,
    *,
    state_abbr: str | None = None,
    verify_receipt: bool = True,
    verify_odcs: bool = True,
) -> pd.DataFrame:
    """Load and verify unified 51-state `precinct_block_weights_2024` Parquet(s) fail-closed."""
    return _load_spine_table(
        Path(path_or_dir),
        spec_key="precinct_block_weights_2024",
        state_abbr=state_abbr,
        verify_receipt=verify_receipt,
        verify_odcs=verify_odcs,
    )


def load_precinct_crosswalk_2024_qa(
    path: Path,
    *,
    state_abbr: str | None = None,
    verify_receipt: bool = True,
    verify_odcs: bool = True,
) -> pd.DataFrame:
    """Load and verify unified 51-state `precinct_crosswalk_2024_qa` Parquet fail-closed."""
    return _load_spine_table(
        Path(path),
        spec_key="precinct_crosswalk_2024_qa",
        state_abbr=state_abbr,
        verify_receipt=verify_receipt,
        verify_odcs=verify_odcs,
    )


def load_precinct_canonical_crosswalk(
    path_or_dir: Path,
    *,
    state_abbr: str | None = None,
    verify_receipt: bool = True,
    verify_odcs: bool = True,
) -> pd.DataFrame:
    """Load and verify `precinct_canonical_crosswalk` Parquet(s) fail-closed."""
    return _load_spine_table(
        Path(path_or_dir),
        spec_key="precinct_canonical_crosswalk",
        state_abbr=state_abbr,
        verify_receipt=verify_receipt,
        verify_odcs=verify_odcs,
    )


def load_precinct_block_weights_2020(
    path_or_dir: Path,
    *,
    state_abbr: str | None = None,
    verify_receipt: bool = True,
    verify_odcs: bool = True,
) -> pd.DataFrame:
    """Load and verify `precinct_block_weights_2020` Parquet(s) fail-closed."""
    return _load_spine_table(
        Path(path_or_dir),
        spec_key="precinct_block_weights_2020",
        state_abbr=state_abbr,
        verify_receipt=verify_receipt,
        verify_odcs=verify_odcs,
    )


def load_precinct_monotone_ei_diagnostics(
    path_or_dir: Path,
    *,
    state_abbr: str | None = None,
    verify_receipt: bool = True,
    verify_odcs: bool = True,
) -> pd.DataFrame:
    """Load and verify `precinct_monotone_ei_diagnostics` Parquet fail-closed."""
    return _load_spine_table(
        Path(path_or_dir),
        spec_key="precinct_monotone_ei_diagnostics",
        state_abbr=state_abbr,
        verify_receipt=verify_receipt,
        verify_odcs=verify_odcs,
    )


def load_national_spine_manifest(manifest_path: Path) -> dict[str, Any]:
    """Load and structurally validate a Wave 2 national 51-jurisdiction precinct spine manifest."""
    target = Path(manifest_path)
    if not target.is_file():
        raise FileNotFoundError(f"Missing national spine manifest: {target}")
    payload = json.loads(target.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise ValueError(f"Expected JSON object in {target}, got {type(payload).__name__}.")
    required_top = (
        "schema_version",
        "generated_at_utc",
        "election_year",
        "race_taxonomy_vintage",
        "gate_thresholds",
        "jurisdiction_count",
        "states",
    )
    missing = [k for k in required_top if k not in payload]
    if missing:
        raise ValueError(f"National spine manifest {target} missing required key(s): {missing}.")
    if payload["race_taxonomy_vintage"] not in VALID_RACE_TAXONOMY_VINTAGES:
        raise ValueError(
            f"Invalid race_taxonomy_vintage in {target}: {payload['race_taxonomy_vintage']!r}."
        )
    states = payload["states"]
    if not isinstance(states, Mapping) or len(states) != 51:
        raise ValueError(
            f"National spine manifest {target} must cover all 51 jurisdictions "
            f"(50 states + DC), found {len(states) if isinstance(states, Mapping) else 0}."
        )
    for st_key, st_obj in states.items():
        if not isinstance(st_obj, Mapping):
            raise ValueError(f"Invalid state entry for {st_key!r} in {target}.")
        status = st_obj.get("status")
        if status not in VALID_MANIFEST_STATE_STATUSES:
            raise ValueError(
                f"Invalid status for {st_key!r} in {target}: {status!r} "
                f"(expected one of {sorted(VALID_MANIFEST_STATE_STATUSES)})."
            )
    return payload


def validate_state_spine_invariants(
    crosswalk_df: pd.DataFrame,
    weights_df: pd.DataFrame,
    *,
    valid_county_fips_2022: set[str] | frozenset[str] | None = None,
    weight_tol: float = 1e-6,
) -> dict[str, Any]:
    """Verify quantitative W2-D3 weight-sum, DAS-parity, CT, and FK invariants (pure 8-dep)."""
    _validate_crosswalk_invariants(crosswalk_df, context="validate_state_spine_invariants:xw")
    _validate_weights_invariants(weights_df, context="validate_state_spine_invariants:wt")

    errors: list[str] = []

    if weights_df.empty:
        max_blk_err = 0.0
        max_prec_err = 0.0
    else:
        blk_sums = weights_df.groupby("block_geoid_2020")["block_to_precinct_weight"].sum()
        max_blk_err = float((blk_sums.astype(float) - 1.0).abs().max()) if len(blk_sums) else 0.0
        if max_blk_err > weight_tol:
            errors.append(
                f"block_to_precinct_weight sum deviation {max_blk_err:.2e} > {weight_tol:.1e}"
            )

        pos_wt = weights_df[weights_df["precinct_vap_2020_total"].astype(float) > 0.0]
        if pos_wt.empty:
            max_prec_err = 0.0
        else:
            prec_sums = pos_wt.groupby("precinct_id_canonical")[
                "precinct_to_block_vap_weight"
            ].sum()
            max_prec_err = (
                float((prec_sums.astype(float) - 1.0).abs().max()) if len(prec_sums) else 0.0
            )
        if max_prec_err > weight_tol:
            errors.append(
                f"precinct_to_block_vap_weight sum deviation {max_prec_err:.2e} > {weight_tol:.1e}"
            )

    # Cross-table das_small_area_risk_flag parity
    xw_flags = (
        crosswalk_df.loc[
            crosswalk_df["is_geographic_precinct"].astype(bool)
            & crosswalk_df["vap_2020_est"].notna()
        ]
        .drop_duplicates("precinct_id_canonical")
        .set_index("precinct_id_canonical")["das_small_area_risk_flag"]
    )
    wt_flags = (
        weights_df.drop_duplicates("precinct_id_canonical").set_index("precinct_id_canonical")[
            "das_small_area_risk_flag"
        ]
        if not weights_df.empty
        else pd.Series(dtype=bool)
    )
    common = xw_flags.index.intersection(wt_flags.index)
    das_disagreements = (
        int((xw_flags.loc[common].astype(bool) != wt_flags.loc[common].astype(bool)).sum())
        if len(common)
        else 0
    )
    if das_disagreements > 0:
        errors.append(
            f"das_small_area_risk_flag cross-table disagreements: {das_disagreements} precinct(s)"
        )

    # FK validity against dim_county_2022 when supplied (exempt {state_fips}000 sentinels
    # strictly on non-geographic crosswalk buckets with county_fips_2020 IS NULL).
    invalid_fips: list[str] = []
    if valid_county_fips_2022 is not None:
        valid_set = set(valid_county_fips_2022)
        sent_by_st = {
            f"{STATE_ABBR_TO_FIPS[str(st).strip().upper()]}000"
            for st in crosswalk_df["State_Abbr"].dropna().unique().tolist()
            if str(st).strip().upper() in STATE_ABBR_TO_FIPS
        }
        is_geo = crosswalk_df["is_geographic_precinct"].astype(bool)
        co_22 = crosswalk_df["county_fips_2022"].dropna().astype(str)
        geo_mask = is_geo.reindex(co_22.index, fill_value=True)
        bad_geo_fips = set(co_22.loc[geo_mask].unique()) - valid_set
        non_geo_fips = set(co_22.loc[~is_geo.reindex(co_22.index, fill_value=False)].unique())
        bad_non_geo = non_geo_fips - valid_set - sent_by_st
        # Also validate matching state prefix and null county_fips_2020 on sentinel rows.
        for _, row in crosswalk_df.loc[
            crosswalk_df["county_fips_2022"].astype(str).isin(sent_by_st)
        ].iterrows():
            st_u = str(row["State_Abbr"]).strip().upper()
            expected_sent = f"{STATE_ABBR_TO_FIPS.get(st_u, 'XX')}000"
            c22 = str(row["county_fips_2022"])
            c20 = row["county_fips_2020"] if "county_fips_2020" in row else None
            if bool(row["is_geographic_precinct"]) or c22 != expected_sent or pd.notna(c20):
                bad_non_geo.add(c22)
        obs_wt_fips = (
            set(weights_df["county_fips_2022"].dropna().astype(str).unique().tolist())
            if not weights_df.empty
            else set()
        )
        bad_wt = obs_wt_fips - valid_set
        invalid_fips = sorted(bad_geo_fips | bad_non_geo | bad_wt)
        if invalid_fips:
            errors.append(f"invalid county_fips_2022 not in dim_county_2022: {invalid_fips[:10]}")

    return {
        "ok": len(errors) == 0,
        "max_block_weight_sum_err": max_blk_err,
        "max_precinct_weight_sum_err": max_prec_err,
        "das_flag_disagreements": das_disagreements,
        "invalid_county_fips_count": len(invalid_fips),
        "invalid_county_fips": invalid_fips,
        "errors": errors,
    }


def load_canary_oracle_receipt(oracle_path: Path) -> dict[str, Any]:
    """Load and structurally validate a Wave 1 Dream #3 blind holdout canary oracle receipt."""
    target = Path(oracle_path)
    if not target.is_file():
        raise FileNotFoundError(f"Missing canary oracle receipt: {target}")
    payload = json.loads(target.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise ValueError(f"Expected JSON object in {target}, got {type(payload).__name__}.")
    required_top = (
        "schema_version",
        "generated_at_utc",
        "race_taxonomy_vintage",
        "kill_gate_thresholds",
        "overall_verdict",
        "canary_states",
    )
    missing = [k for k in required_top if k not in payload]
    if missing:
        raise ValueError(f"Canary oracle receipt {target} missing required key(s): {missing}.")
    if payload["overall_verdict"] not in {"PASS", "KILL"}:
        raise ValueError(
            f"Invalid overall_verdict in {target}: {payload['overall_verdict']!r} "
            "(expected 'PASS' or 'KILL')."
        )
    if payload["race_taxonomy_vintage"] not in VALID_RACE_TAXONOMY_VINTAGES:
        raise ValueError(
            f"Invalid race_taxonomy_vintage in {target}: {payload['race_taxonomy_vintage']!r}."
        )
    states = payload["canary_states"]
    if not isinstance(states, Mapping) or not states:
        raise ValueError(f"Canary oracle receipt {target} has empty or invalid canary_states.")
    for st_key, st_obj in states.items():
        if not isinstance(st_obj, Mapping):
            raise ValueError(f"Invalid state report for {st_key!r} in {target}.")
        if st_obj.get("verdict") not in {"PASS", "KILL"}:
            raise ValueError(f"Invalid verdict for {st_key!r} in {target}: {st_obj.get('verdict')}")
    return payload


def summarize_precinct_vote_conservation(
    crosswalk_df: pd.DataFrame,
    official_county_totals: Mapping[str, float],
) -> pd.DataFrame:
    """Compare geographic + quarantined precinct votes against official county totals."""
    if crosswalk_df.empty:
        return pd.DataFrame(
            columns=[
                "county_fips_2022",
                "votes_geographic_only",
                "votes_non_geo_quarantined",
                "votes_combined",
                "official_county_votes",
                "conservation_drift_pct",
                "exceeds_0_5pct_drift",
            ]
        )
    grouped = (
        crosswalk_df.groupby("county_fips_2022", dropna=False)[
            ["votes_geographic_only", "votes_non_geo_quarantined"]
        ]
        .sum()
        .reset_index()
    )
    grouped["votes_combined"] = grouped["votes_geographic_only"].astype(float) + grouped[
        "votes_non_geo_quarantined"
    ].astype(float)
    grouped["official_county_votes"] = (
        grouped["county_fips_2022"].map(dict(official_county_totals)).astype(float)
    )
    denom = grouped["official_county_votes"].replace(0.0, np.nan)
    grouped["conservation_drift_pct"] = (
        (grouped["votes_combined"] - grouped["official_county_votes"]).abs() / denom * 100.0
    )
    grouped["exceeds_0_5pct_drift"] = grouped["conservation_drift_pct"] > 0.5
    return grouped


def run_precinct_block_spine(
    data_dir: Path | None = None,
    *,
    source_dir: Path | None = None,
    skip_downloads: bool = True,
) -> dict[str, Any]:
    """Tier C local verification & staging entrypoint (pure 8-dep, zero network requests)."""
    _ = skip_downloads
    cpaths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    in_root = Path(source_dir) if source_dir is not None else cpaths.external_dir
    if not in_root.is_dir():
        raise FileNotFoundError(
            f"Missing Tier C precinct spine directory {in_root}. Build offline canary or state "
            "Parquets via scripts/dreams/precinct_spine/ first."
        )

    cpaths.external_dir.mkdir(parents=True, exist_ok=True)
    summary: dict[str, Any] = {
        "connector": CONNECTOR_NAME,
        "tier": CONNECTOR_TIER,
        "source_dir": str(in_root),
        "external_dir": str(cpaths.external_dir),
        "tables": {},
    }

    for table_key, loader in (
        ("precinct_canonical_crosswalk", load_precinct_canonical_crosswalk),
        ("precinct_block_weights_2020", load_precinct_block_weights_2020),
        ("precinct_crosswalk_2024", load_precinct_crosswalk_2024),
        ("precinct_block_weights_2024", load_precinct_block_weights_2024),
    ):
        src_table = in_root / table_key
        if not src_table.exists():
            src_table = in_root / f"{table_key}.parquet"
        if not src_table.exists():
            continue
        df = loader(src_table, verify_receipt=True, verify_odcs=True)
        if in_root.resolve() != cpaths.external_dir.resolve():
            src_files = _resolve_parquet_files(src_table)
            dst_dir = cpaths.external_dir / table_key
            dst_dir.mkdir(parents=True, exist_ok=True)
            for pq_file in src_files:
                shutil.copy2(pq_file, dst_dir / pq_file.name)
                rec = receipt_path_for(pq_file)
                if rec.is_file():
                    shutil.copy2(rec, dst_dir / rec.name)
                odcs_f = odcs_path_for(pq_file)
                if odcs_f.is_file():
                    shutil.copy2(odcs_f, dst_dir / odcs_f.name)
        summary["tables"][table_key] = {
            "rows": int(len(df)),
            "states": sorted(df["State_Abbr"].dropna().astype(str).unique().tolist()),
        }
        logger.info(
            f"Verified Tier C {table_key}: {len(df):,} rows across "
            f"{summary['tables'][table_key]['states']}"
        )

    qa_src = in_root / "precinct_crosswalk_2024_qa.parquet"
    if qa_src.is_file():
        qa_df = load_precinct_crosswalk_2024_qa(qa_src, verify_receipt=True, verify_odcs=True)
        if in_root.resolve() != cpaths.external_dir.resolve():
            shutil.copy2(qa_src, cpaths.external_dir / qa_src.name)
            for sib in (receipt_path_for(qa_src), odcs_path_for(qa_src)):
                if sib.is_file():
                    shutil.copy2(sib, cpaths.external_dir / sib.name)
        summary["tables"]["precinct_crosswalk_2024_qa"] = {
            "rows": int(len(qa_df)),
            "states": sorted(qa_df["State_Abbr"].dropna().astype(str).unique().tolist()),
        }
        logger.info(
            f"Verified Tier C precinct_crosswalk_2024_qa: {len(qa_df):,} rows across "
            f"{len(summary['tables']['precinct_crosswalk_2024_qa']['states'])} states"
        )

    ei_src = in_root / "precinct_monotone_ei_diagnostics.parquet"
    if ei_src.is_file():
        ei_df = load_precinct_monotone_ei_diagnostics(ei_src, verify_receipt=True, verify_odcs=True)
        if in_root.resolve() != cpaths.external_dir.resolve():
            shutil.copy2(ei_src, cpaths.external_dir / ei_src.name)
            rec = receipt_path_for(ei_src)
            if rec.is_file():
                shutil.copy2(rec, cpaths.external_dir / rec.name)
            odcs_f = odcs_path_for(ei_src)
            if odcs_f.is_file():
                shutil.copy2(odcs_f, cpaths.external_dir / odcs_f.name)
        summary["tables"]["precinct_monotone_ei_diagnostics"] = {
            "rows": int(len(ei_df)),
            "states": sorted(ei_df["State_Abbr"].dropna().astype(str).unique().tolist()),
        }
        logger.info(
            f"Verified Tier C precinct_monotone_ei_diagnostics: {len(ei_df):,} rows across "
            f"{summary['tables']['precinct_monotone_ei_diagnostics']['states']}"
        )

    oracle_src = in_root / "w1_d3_canary_oracle.json"
    if oracle_src.is_file():
        oracle = load_canary_oracle_receipt(oracle_src)
        summary["canary_oracle_verdict"] = oracle["overall_verdict"]
        if in_root.resolve() != cpaths.external_dir.resolve():
            shutil.copy2(oracle_src, cpaths.external_dir / oracle_src.name)

    manifest_src = in_root / "w2_d3_national_spine_manifest.json"
    if manifest_src.is_file():
        manifest = load_national_spine_manifest(manifest_src)
        summary["national_spine_manifest_jurisdictions"] = int(manifest["jurisdiction_count"])
        if in_root.resolve() != cpaths.external_dir.resolve():
            shutil.copy2(manifest_src, cpaths.external_dir / manifest_src.name)

    return summary


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Verify and stage Tier C Dream #3 precinct-to-block spine Parquets."
    )
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument("--source-dir", type=Path, default=None)
    parser.add_argument("--skip-downloads", action="store_true", default=True)
    args = parser.parse_args(list(argv) if argv is not None else None)
    result = run_precinct_block_spine(
        data_dir=args.data_dir,
        source_dir=args.source_dir,
        skip_downloads=args.skip_downloads,
    )
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
