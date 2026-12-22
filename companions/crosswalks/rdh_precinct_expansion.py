"""Pure 8-dep Tier C reader, writer, and ODCS contract module for Wave 7-B precinct expansion.

Consumes receipt-backed ZSTD Parquet outputs and ODCS v3.2.0 contracts produced by the isolated
offline GIS builder (``scripts/dreams/precinct_rdh/``) without importing geospatial, raster,
DuckDB, or statistical packages into the root ``eavs_clc`` wheel.

Tables covered by :data:`DATASET_SPECS`:
- ``precinct_2024_expansion``: partitioned 2024 RDH / official state GIS certified precinct
  crosswalk with presidential returns, 2020 P.L. 94-171 block-aggregated VAP demographics,
  Ashmead et al. (2025) TopDown DAS uncertainty curves, explicit geometry vintage tagging
  (including ``2020_vtd_reaggregated`` when DRA v08 fallback is used), and exact block-weight
  conservation errors (``<= 1e-12``).
- ``precinct_2024_expansion_qa``: 1-row-per-state scientific certification scorecard comparing
  observed precinct totals against certified 2024 county benchmarks (``<= 0.50%`` drift gate),
  block-weight conservation errors, polygon counts, and honest PASS/WARN_DRIFT/GATED tags.
- ``precinct_2026_rdh``: partitioned 2026 General Election early precinct expansion
  (``cycle=2026``) covering RDH 2026 live boundary states (FL all 67 counties, MD, VT, SC, MS,
  NE) and MEDSL 2026 tabular cross-checks (ID, OK, SC, VT).
- ``precinct_2026_rdh_qa``: 1-row-per-state 2026 expansion summary and MEDSL 2026 cross-check.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from dataclasses import replace
import json
from pathlib import Path
import re
import shutil
from typing import Any

from loguru import logger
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
from companions.crosswalks.precinct_block_spine import (
    CT_PLANNING_REGION_FIPS,
    DAS_SMALL_AREA_VAP_THRESHOLD,
    PRECINCT_BLOCK_WEIGHTS_2020_SCHEMA,
    PRECINCT_BLOCK_WEIGHTS_2024_COLUMNS,
    PRECINCT_BLOCK_WEIGHTS_2024_SCHEMA,
    PRECINCT_CROSSWALK_2024_QA_SCHEMA,
    PRECINCT_CROSSWALK_2024_SCHEMA,
    PRECINCT_CROSSWALK_SERIES_ID,
    PRECINCT_CROSSWALK_SERIES_MEMBERS,
    RACE_TAXONOMY_VINTAGE_OMB_1997,
    VALID_RACE_TAXONOMY_VINTAGES,
    _normalize_weights_frame,
    _validate_weights_invariants,
    load_precinct_block_weights_2020,
    load_precinct_block_weights_2024,
    load_precinct_crosswalk_2024,
    load_precinct_crosswalk_2024_qa,
    odcs_path_for,
    write_precinct_block_weights_2020,
    write_precinct_block_weights_2024,
    write_precinct_crosswalk_2024,
    write_precinct_crosswalk_2024_qa,
)
from companions.crosswalks.precinct_block_spine import (
    DATASET_SPECS as SPINE_DATASET_SPECS,
)
from companions.odcs import (
    DatasetSpec,
    RelationshipSpec,
    assert_odcs_arrow_parity,
    build_odcs_contract,
    write_odcs_contract,
)
from eavs.io import apply_arrow_schema, clean_opt_str

CONNECTOR_NAME: str = "crosswalks_rdh_precinct_expansion"
CONNECTOR_TIER: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "crosswalks/rdh_precinct_expansion"

CERTIFIED_COUNTY_DRIFT_GATE_PCT: float = 0.50
STRICT_BLOCK_WEIGHT_TOL: float = 1e-12

VALID_QA_STATUSES: frozenset[str] = frozenset({"PASS", "WARN_DRIFT", "GATED"})
VALID_GEOMETRY_VINTAGES: frozenset[str] = frozenset(
    {
        "2024_rdh_precinct",
        "2024_rdh_tx_vtd",
        "2024_official_state_gis",
        "2020_vtd_reaggregated",
        "2026_rdh_precinct",
        "2026_medsl_tabular",
    }
)

# 21 jurisdictions already certified PASS in Wave 6 (w6_dreams/d3_precinct_spine)
W6_PRIOR_CERTIFIED_STATES: tuple[str, ...] = (
    "AZ",
    "CA",
    "CO",
    "CT",
    "DC",
    "DE",
    "FL",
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

# 30 gated states + FL remaining 65 counties = 31 Wave 7-B expansion targets
W7B_2024_EXPANSION_STATES: tuple[str, ...] = (
    "PA",
    "MI",
    "GA",
    "FL",
    "NY",
    "OH",
    "TX",
    "IL",
    "MN",
    "MD",
    "NJ",
    "MA",
    "OR",
    "UT",
    "IN",
    "IA",
    "KS",
    "NH",
    "RI",
    "VT",
    "SC",
    "AL",
    "AK",
    "AR",
    "ID",
    "KY",
    "MS",
    "ND",
    "NE",
    "OK",
    "SD",
)

W7B_2026_RDH_STATES: tuple[str, ...] = ("FL", "MD", "VT", "SC", "MS", "NE")
W7B_2026_MEDSL_STATES: tuple[str, ...] = ("ID", "OK", "SC", "VT")
PRECINCT_2026_SERIES_VINTAGE: str = "2026"

PRECINCT_2024_EXPANSION_SCHEMA: pa.Schema = pa.schema(
    [
        ("election_year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2020", pa.string()),
        ("county_fips_2022", pa.string()),
        ("precinct_raw", pa.string()),
        ("precinct_id_canonical", pa.string()),
        ("is_geographic_precinct", pa.bool_()),
        ("non_geo_bucket_reason", pa.string()),
        ("gis_match_status", pa.string()),
        ("geometry_vintage", pa.string()),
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
        ("weight_basis", pa.string()),
        ("n_blocks_2020", pa.int64()),
        ("block_weight_sum_max_err", pa.float64()),
    ]
)

PRECINCT_2024_EXPANSION_QA_SCHEMA: pa.Schema = pa.schema(
    [
        ("election_year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("state_fips", pa.string()),
        ("polygon_count", pa.int64()),
        ("precinct_row_count", pa.int64()),
        ("block_crosswalk_count", pa.int64()),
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

PRECINCT_2026_RDH_SCHEMA: pa.Schema = pa.schema(
    [
        ("cycle", pa.int64()),
        ("election_year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2020", pa.string()),
        ("county_fips_2022", pa.string()),
        ("precinct_raw", pa.string()),
        ("precinct_id_canonical", pa.string()),
        ("is_geographic_precinct", pa.bool_()),
        ("geometry_vintage", pa.string()),
        ("source_name", pa.string()),
        ("source_dataset_id", pa.string()),
        ("source_license", pa.string()),
        ("top_contest_office", pa.string()),
        ("votes_top_dem", pa.float64()),
        ("votes_top_rep", pa.float64()),
        ("votes_top_other", pa.float64()),
        ("votes_top_total", pa.float64()),
        ("contest_count", pa.int64()),
        ("vap_2020_est", pa.float64()),
        ("hvap_share_2020", pa.float64()),
        ("bvap_share_2020", pa.float64()),
        ("wvap_share_2020", pa.float64()),
        ("avap_share_2020", pa.float64()),
        ("das_small_area_risk_flag", pa.bool_()),
        ("race_taxonomy_vintage", pa.string()),
        ("weight_basis", pa.string()),
        ("n_blocks_2020", pa.int64()),
    ]
)

PRECINCT_2026_RDH_QA_SCHEMA: pa.Schema = pa.schema(
    [
        ("cycle", pa.int64()),
        ("State_Abbr", pa.string()),
        ("state_fips", pa.string()),
        ("polygon_count", pa.int64()),
        ("precinct_row_count", pa.int64()),
        ("block_crosswalk_count", pa.int64()),
        ("county_count_observed", pa.int64()),
        ("top_contest_office", pa.string()),
        ("votes_top_total", pa.float64()),
        ("medsl_2026_reference_total", pa.float64()),
        ("medsl_2026_drift_pct", pa.float64()),
        ("max_block_weight_sum_err", pa.float64()),
        ("geometry_vintage", pa.string()),
        ("source_name", pa.string()),
        ("source_dataset_id", pa.string()),
        ("source_license", pa.string()),
        ("qa_status", pa.string()),
        ("qa_notes", pa.string()),
    ]
)

PRECINCT_2024_EXPANSION_COLUMNS: tuple[str, ...] = tuple(PRECINCT_2024_EXPANSION_SCHEMA.names)
PRECINCT_2024_EXPANSION_QA_COLUMNS: tuple[str, ...] = tuple(PRECINCT_2024_EXPANSION_QA_SCHEMA.names)
PRECINCT_2026_RDH_COLUMNS: tuple[str, ...] = tuple(PRECINCT_2026_RDH_SCHEMA.names)
PRECINCT_2026_RDH_QA_COLUMNS: tuple[str, ...] = tuple(PRECINCT_2026_RDH_QA_SCHEMA.names)

_COUNTY_FK_REL = (
    RelationshipSpec(
        from_columns=("county_fips_2022",),
        to_dataset="dim_county_2022",
        to_columns=("county_fips_2022",),
        relationship_type="foreignKey",
        cardinality="many_to_one",
        when_equals=("is_geographic_precinct", True),
        nulls="skip",
        description=(
            "Foreign key to single-PK dim_county_2022 (Census 2022+ / CT Planning Regions) "
            "scoped to geographic precincts so {state_fips}000 quarantine buckets stay exempt."
        ),
    ),
)

_BLOCK_WEIGHTS_SPEC = SPINE_DATASET_SPECS["precinct_block_weights_2020"]

DATASET_SPECS: dict[str, DatasetSpec] = {
    "precinct_2024_expansion": DatasetSpec(
        dataset_id="crosswalks_precinct_2024_expansion",
        table_name="precinct_2024_expansion",
        tier=CONNECTOR_TIER,
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        primary_key=("election_year", "State_Abbr", "county_fips_2022", "precinct_raw"),
        unique_keys=(("election_year", "precinct_id_canonical"),),
        relationships=_COUNTY_FK_REL,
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
            "Every row carries explicit geometry_vintage, source_dataset_id, and source_license "
            "metadata; DRA v08 fallback geometries are explicitly tagged 2020_vtd_reaggregated.",
            "Block allocation weights satisfy sum_b w_{p,b} = 1.0 with max error <= 1e-12.",
            "For Connecticut (CT), rows use 2022 Planning Regions 09110-09190 with "
            "county_fips_2020 strictly NULL.",
            "Alaska (AK, qa_status=GATED) reports election returns by 40 House Districts that "
            "span multiple Census boroughs (29 precincts / 10,259 votes cross 2 boroughs); "
            "county_fips_2022 on AK precinct rows is a single point_on_surface label only, so "
            "borough rollups MUST disaggregate via precinct_2024_block_weights/state=AK.parquet.",
            "precinct_id_canonical is 1:1 row-scoped in precinct_2024_expansion "
            "(strip_ca_vbm_suffix=False), unlike the M:1 polygon-grouped canonical IDs in "
            "precinct_canonical_crosswalk.",
        ),
        description=(
            "Wave 7-B 50-state 2024 General Election precinct-to-2020-block expansion from "
            "authenticated RDH precinct shapefiles and verified official state GIS."
        ),
        quality=(
            {
                "id": "precinct-sentinel-county-non-geo-only",
                "type": "sql",
                "severity": "error",
                "query": (
                    "SELECT COUNT(*) AS violations FROM ${object} WHERE "
                    "\"county_fips_2022\" LIKE '%000' AND ("
                    'COALESCE("is_geographic_precinct", TRUE) OR '
                    '"county_fips_2020" IS NOT NULL)'
                ),
                "mustBe": 0,
                "description": (
                    "{state_fips}000 quarantine sentinels must have "
                    "is_geographic_precinct=False and county_fips_2020 IS NULL."
                ),
            },
        ),
        physical_name="precinct_2024_expansion.parquet",
        tags=("crosswalk", "precinct", "rdh", "2024-general", "omb-1997"),
    ),
    # The 2020 table's core columns and key, for the 2024 precincts.
    "precinct_2024_block_weights": replace(
        _BLOCK_WEIGHTS_SPEC,
        dataset_id="crosswalks_precinct_2024_block_weights",
        table_name="precinct_2024_block_weights",
        physical_name="precinct_2024_block_weights.parquet",
        description=(
            "2024 precinct-to-2020-Census-block allocation weights for the precincts in "
            "precinct_2024_expansion, with P.L. 94-171 block VAP denominators."
        ),
        caveats=(
            *_BLOCK_WEIGHTS_SPEC.caveats,
            "64 uninhabited IL ZZ/ZZZ water blocks (block_vap_2020 == 0) are omitted from "
            "census_rdo_2027_bef_cd120_sld26.",
        ),
        column_constraints={},
        quality=(),
        relationships=tuple(
            replace(
                r,
                to_dataset="precinct_2024_expansion",
                cardinality="many_to_one",
                when_equals=None,
                description="Maps 2020 Census blocks onto the 2024 precincts of the same election.",
            )
            if r.to_dataset == "precinct_canonical_crosswalk"
            else r
            for r in _BLOCK_WEIGHTS_SPEC.relationships
        ),
    ),
    "precinct_2024_expansion_qa": DatasetSpec(
        dataset_id="crosswalks_precinct_2024_expansion_qa",
        table_name="precinct_2024_expansion_qa",
        tier=CONNECTOR_TIER,
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        primary_key=("election_year", "State_Abbr"),
        concept_tags={
            "election_year": "election-year",
            "State_Abbr": "state-abbr",
            "state_fips": "state-fips",
        },
        caveats=(
            "PASS requires certified county vote drift <= 0.50% and block weight conservation "
            "max error <= 1e-12; states exceeding 0.50% or missing counties are tagged "
            "WARN_DRIFT or GATED with exact diagnostics.",
        ),
        description=(
            "State-level scientific certification QA summary for Wave 7-B 2024 precinct expansion."
        ),
        physical_name="precinct_2024_expansion_qa.parquet",
        tags=("crosswalk", "precinct", "qa", "certification", "2024-general"),
    ),
    "precinct_2026_rdh": DatasetSpec(
        dataset_id="crosswalks_precinct_2026_rdh",
        table_name="precinct_2026_rdh",
        tier=CONNECTOR_TIER,
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        primary_key=("cycle", "State_Abbr", "county_fips_2022", "precinct_raw"),
        relationships=_COUNTY_FK_REL,
        concept_tags={
            "cycle": "election-year",
            "election_year": "election-year",
            "State_Abbr": "state-abbr",
            "county_fips_2020": "county-fips-2020",
            "county_fips_2022": "county-fips-2022",
            "precinct_id_canonical": "precinct-id-canonical",
            "race_taxonomy_vintage": "race-taxonomy-vintage",
            "weight_basis": "weight-basis",
        },
        caveats=(
            "Covers 2026 General Election live RDH precinct boundaries (FL all 67 counties, MD, "
            "VT, SC, MS, NE) and MEDSL 2026 tabular cross-checks (ID, OK, SC, VT).",
            "Midterm cycle=2026 top_contest_office selects highest-turnout statewide office "
            "(GOV, USS, CON, or ATG) consistently per state.",
        ),
        description=(
            "Wave 7-B 2026 General Election early precinct expansion normalized to canonical "
            "bitemporal schema with 2020 P.L. 94-171 block VAP overlays."
        ),
        physical_name="precinct_2026_rdh.parquet",
        tags=(
            "crosswalk",
            "precinct",
            "rdh",
            "2026-general",
            "midterm",
            "precinct-crosswalk-series",
        ),
    ),
    "precinct_2026_rdh_qa": DatasetSpec(
        dataset_id="crosswalks_precinct_2026_rdh_qa",
        table_name="precinct_2026_rdh_qa",
        tier=CONNECTOR_TIER,
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        primary_key=("cycle", "State_Abbr"),
        concept_tags={
            "cycle": "election-year",
            "State_Abbr": "state-abbr",
            "state_fips": "state-fips",
        },
        caveats=(
            "Where MEDSL 2026 (doi:10.7910/DVN/MZDYO0) publishes matching statewide contests "
            "(SC, VT, ID, OK), medsl_2026_drift_pct reports exact top-contest vote drift.",
        ),
        description="State-level QA summary for Wave 7-B 2026 General Election precinct expansion.",
        physical_name="precinct_2026_rdh_qa.parquet",
        tags=("crosswalk", "precinct", "qa", "2026-general"),
    ),
}

_SCHEMA_BY_SPEC: dict[str, pa.Schema] = {
    "precinct_2024_expansion": PRECINCT_2024_EXPANSION_SCHEMA,
    "precinct_2024_block_weights": PRECINCT_BLOCK_WEIGHTS_2024_SCHEMA,
    "precinct_2024_expansion_qa": PRECINCT_2024_EXPANSION_QA_SCHEMA,
    "precinct_2026_rdh": PRECINCT_2026_RDH_SCHEMA,
    "precinct_2026_rdh_qa": PRECINCT_2026_RDH_QA_SCHEMA,
}


def build_rdh_expansion_odcs_contracts() -> dict[str, dict[str, Any]]:
    """Build deterministic ODCS v3.2.0 DataContracts for all Wave 7-B precinct tables."""
    contracts: dict[str, dict[str, Any]] = {}
    for key, spec in DATASET_SPECS.items():
        schema = _SCHEMA_BY_SPEC[key]
        contract = build_odcs_contract(schema, spec, enforce_concept_types=True)
        assert_odcs_arrow_parity(schema, contract)
        contracts[key] = contract
    return contracts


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


def _validate_ct_rule(df: pd.DataFrame, *, context: str) -> None:
    if df.empty or "State_Abbr" not in df.columns:
        return
    ct_mask = df["State_Abbr"].astype(str).str.upper() == "CT"
    if not ct_mask.any():
        return
    ct_df = df.loc[ct_mask]
    if "county_fips_2022" in ct_df.columns:
        obs = set(ct_df["county_fips_2022"].dropna().astype(str).unique().tolist())
        bad = sorted(obs - CT_PLANNING_REGION_FIPS)
        if bad:
            raise ValueError(
                f"{context}: CT row(s) carry non-Planning-Region county_fips_2022 {bad}; "
                "expected 09110-09190."
            )
    if "county_fips_2020" in ct_df.columns and ct_df["county_fips_2020"].notna().any():
        raise ValueError(f"{context}: CT Planning Region row(s) must set county_fips_2020=NULL.")


def _validate_2024_expansion_invariants(df: pd.DataFrame, *, context: str) -> None:
    if df.empty:
        return
    for req_col in (
        "election_year",
        "State_Abbr",
        "county_fips_2022",
        "precinct_raw",
        "precinct_id_canonical",
        "is_geographic_precinct",
        "geometry_vintage",
        "source_name",
        "source_license",
        "das_small_area_risk_flag",
        "race_taxonomy_vintage",
        "weight_basis",
    ):
        if df[req_col].isna().any():
            raise ValueError(f"{context}: null values in required column {req_col!r}.")

    bad_vint = sorted(set(df["geometry_vintage"].astype(str).unique()) - VALID_GEOMETRY_VINTAGES)
    if bad_vint:
        raise ValueError(f"{context}: invalid geometry_vintage {bad_vint}.")

    bad_race = sorted(
        set(df["race_taxonomy_vintage"].astype(str).unique()) - VALID_RACE_TAXONOMY_VINTAGES
    )
    if bad_race:
        raise ValueError(f"{context}: invalid race_taxonomy_vintage {bad_race}.")

    non_geo = ~df["is_geographic_precinct"].astype(bool)
    if non_geo.any():
        bad_geo = pd.to_numeric(df.loc[non_geo, "votes_geographic_only"], errors="coerce").fillna(
            0.0
        )
        if (bad_geo.abs() > 1e-9).any():
            raise ValueError(
                f"{context}: quarantined non-geographic bucket(s) carry non-zero "
                "votes_geographic_only."
            )

    vap = pd.to_numeric(df["vap_2020_est"], errors="coerce")
    small = vap.notna() & (vap < DAS_SMALL_AREA_VAP_THRESHOLD)
    if small.any():
        unflagged = small & (~df["das_small_area_risk_flag"].astype(bool))
        if unflagged.any():
            raise ValueError(
                f"{context}: {int(unflagged.sum())} precinct(s) with VAP < "
                f"{DAS_SMALL_AREA_VAP_THRESHOLD} missing das_small_area_risk_flag=True."
            )

    w_err = pd.to_numeric(df["block_weight_sum_max_err"], errors="coerce")
    if (w_err.dropna() > STRICT_BLOCK_WEIGHT_TOL).any():
        raise ValueError(
            f"{context}: block_weight_sum_max_err exceeds {STRICT_BLOCK_WEIGHT_TOL:.1e}."
        )

    _assert_primary_key_unique(
        df, DATASET_SPECS["precinct_2024_expansion"].primary_key, context=context
    )
    for uk in DATASET_SPECS["precinct_2024_expansion"].unique_keys:
        _assert_primary_key_unique(df, uk, context=f"{context} unique_key={list(uk)}")
    _validate_ct_rule(df, context=context)


def _validate_2024_qa_invariants(df: pd.DataFrame, *, context: str) -> None:
    if df.empty:
        return
    for req_col in (
        "election_year",
        "State_Abbr",
        "state_fips",
        "geometry_vintage",
        "source_name",
        "source_license",
        "qa_status",
    ):
        if df[req_col].isna().any():
            raise ValueError(f"{context}: null values in required column {req_col!r}.")
    _assert_primary_key_unique(
        df, DATASET_SPECS["precinct_2024_expansion_qa"].primary_key, context=context
    )

    bad_status = sorted(set(df["qa_status"].astype(str).unique()) - VALID_QA_STATUSES)
    if bad_status:
        raise ValueError(f"{context}: invalid qa_status value(s) {bad_status}.")

    passed = df["qa_status"].astype(str) == "PASS"
    if passed.any():
        drift = pd.to_numeric(df.loc[passed, "max_county_drift_pct"], errors="coerce")
        if drift.isna().any() or (drift > CERTIFIED_COUNTY_DRIFT_GATE_PCT + 1e-9).any():
            raise ValueError(
                f"{context}: qa_status='PASS' row(s) exceed {CERTIFIED_COUNTY_DRIFT_GATE_PCT:.2f}% "
                "certified county drift gate."
            )
        w_err = pd.to_numeric(df.loc[passed, "max_block_weight_sum_err"], errors="coerce")
        if w_err.isna().any() or (w_err > STRICT_BLOCK_WEIGHT_TOL).any():
            raise ValueError(
                f"{context}: qa_status='PASS' row(s) exceed block weight tolerance "
                f"{STRICT_BLOCK_WEIGHT_TOL:.1e}."
            )


def _validate_2026_invariants(df: pd.DataFrame, *, context: str) -> None:
    if df.empty:
        return
    for req_col in (
        "cycle",
        "election_year",
        "State_Abbr",
        "county_fips_2022",
        "precinct_raw",
        "precinct_id_canonical",
        "is_geographic_precinct",
        "geometry_vintage",
        "source_name",
        "source_license",
        "top_contest_office",
        "das_small_area_risk_flag",
        "race_taxonomy_vintage",
    ):
        if df[req_col].isna().any():
            raise ValueError(f"{context}: null values in required column {req_col!r}.")
    if (df["cycle"].astype(int) != 2026).any() or (df["election_year"].astype(int) != 2026).any():
        raise ValueError(f"{context}: cycle and election_year must both equal 2026.")
    bad_vint = sorted(set(df["geometry_vintage"].astype(str).unique()) - VALID_GEOMETRY_VINTAGES)
    if bad_vint:
        raise ValueError(f"{context}: invalid geometry_vintage {bad_vint}.")
    bad_race = sorted(
        set(df["race_taxonomy_vintage"].astype(str).unique()) - VALID_RACE_TAXONOMY_VINTAGES
    )
    if bad_race:
        raise ValueError(f"{context}: invalid race_taxonomy_vintage {bad_race}.")
    vap = pd.to_numeric(df["vap_2020_est"], errors="coerce")
    small = vap.notna() & (vap < DAS_SMALL_AREA_VAP_THRESHOLD)
    if small.any():
        unflagged = small & (~df["das_small_area_risk_flag"].astype(bool))
        if unflagged.any():
            raise ValueError(
                f"{context}: {int(unflagged.sum())} precinct(s) with VAP < "
                f"{DAS_SMALL_AREA_VAP_THRESHOLD} missing das_small_area_risk_flag=True."
            )
    _assert_primary_key_unique(df, DATASET_SPECS["precinct_2026_rdh"].primary_key, context=context)
    _validate_ct_rule(df, context=context)


def _validate_2026_qa_invariants(df: pd.DataFrame, *, context: str) -> None:
    if df.empty:
        return
    for req_col in (
        "cycle",
        "State_Abbr",
        "state_fips",
        "geometry_vintage",
        "source_name",
        "source_license",
        "qa_status",
    ):
        if df[req_col].isna().any():
            raise ValueError(f"{context}: null values in required column {req_col!r}.")
    if (df["cycle"].astype(int) != 2026).any():
        raise ValueError(f"{context}: cycle must equal 2026.")
    bad_status = sorted(set(df["qa_status"].astype(str).unique()) - VALID_QA_STATUSES)
    if bad_status:
        raise ValueError(f"{context}: invalid qa_status value(s) {bad_status}.")
    _assert_primary_key_unique(
        df, DATASET_SPECS["precinct_2026_rdh_qa"].primary_key, context=context
    )


def _normalize_2024_expansion(df: pd.DataFrame) -> pd.DataFrame:
    out = project_allowlist_columns(df, PRECINCT_2024_EXPANSION_COLUMNS, strict=True).copy()
    if not out.empty:
        out["State_Abbr"] = normalize_state_abbr(out["State_Abbr"])
        out["county_fips_2022"] = normalize_county_fips(out["county_fips_2022"])
        if out["county_fips_2020"].notna().any():
            out["county_fips_2020"] = normalize_county_fips(out["county_fips_2020"])
        for col in (
            "precinct_raw",
            "precinct_id_canonical",
            "non_geo_bucket_reason",
            "gis_match_status",
            "geometry_vintage",
            "source_name",
            "source_dataset_id",
            "source_license",
            "race_taxonomy_vintage",
            "weight_basis",
        ):
            out[col] = clean_opt_str(out[col])
    typed = apply_arrow_schema(out, PRECINCT_2024_EXPANSION_SCHEMA)
    _validate_2024_expansion_invariants(typed, context="precinct_2024_expansion")
    return typed


def _normalize_2024_qa(df: pd.DataFrame) -> pd.DataFrame:
    out = project_allowlist_columns(df, PRECINCT_2024_EXPANSION_QA_COLUMNS, strict=True).copy()
    if not out.empty:
        out["State_Abbr"] = normalize_state_abbr(out["State_Abbr"])
        for col in (
            "state_fips",
            "benchmark_source",
            "geometry_vintage",
            "source_name",
            "source_dataset_id",
            "source_license",
            "qa_status",
            "qa_notes",
        ):
            out[col] = clean_opt_str(out[col])
    typed = apply_arrow_schema(out, PRECINCT_2024_EXPANSION_QA_SCHEMA)
    _validate_2024_qa_invariants(typed, context="precinct_2024_expansion_qa")
    return typed


def _normalize_2026_rdh(df: pd.DataFrame) -> pd.DataFrame:
    out = project_allowlist_columns(df, PRECINCT_2026_RDH_COLUMNS, strict=True).copy()
    if not out.empty:
        out["State_Abbr"] = normalize_state_abbr(out["State_Abbr"])
        out["county_fips_2022"] = normalize_county_fips(out["county_fips_2022"])
        if out["county_fips_2020"].notna().any():
            out["county_fips_2020"] = normalize_county_fips(out["county_fips_2020"])
        for col in (
            "precinct_raw",
            "precinct_id_canonical",
            "geometry_vintage",
            "source_name",
            "source_dataset_id",
            "source_license",
            "top_contest_office",
            "race_taxonomy_vintage",
            "weight_basis",
        ):
            out[col] = clean_opt_str(out[col])
    typed = apply_arrow_schema(out, PRECINCT_2026_RDH_SCHEMA)
    _validate_2026_invariants(typed, context="precinct_2026_rdh")
    return typed


def _normalize_2026_qa(df: pd.DataFrame) -> pd.DataFrame:
    out = project_allowlist_columns(df, PRECINCT_2026_RDH_QA_COLUMNS, strict=True).copy()
    if not out.empty:
        out["State_Abbr"] = normalize_state_abbr(out["State_Abbr"])
        for col in (
            "state_fips",
            "top_contest_office",
            "geometry_vintage",
            "source_name",
            "source_dataset_id",
            "source_license",
            "qa_status",
            "qa_notes",
        ):
            out[col] = clean_opt_str(out[col])
    typed = apply_arrow_schema(out, PRECINCT_2026_RDH_QA_SCHEMA)
    _validate_2026_qa_invariants(typed, context="precinct_2026_rdh_qa")
    return typed


def _write_table_with_odcs(
    clean_df: pd.DataFrame,
    spec_key: str,
    out_path: Path,
    *,
    source_urls: Sequence[str],
    raw_sha256: str | Mapping[str, str] | None = None,
    extra_meta: Mapping[str, Any] | None = None,
    write_odcs: bool = True,
) -> tuple[Path, Path, Path | None]:
    spec = DATASET_SPECS[spec_key]
    schema = _SCHEMA_BY_SPEC[spec_key]
    pq_path, rec_path = write_parquet_with_receipt(
        clean_df,
        Path(out_path),
        source_urls=source_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_sha256,
        extra_meta=extra_meta,
    )
    contract = build_odcs_contract(schema, spec, enforce_concept_types=True)
    assert_odcs_arrow_parity(pq_path, contract)
    odcs_out: Path | None = None
    if write_odcs:
        odcs_out = write_odcs_contract(contract, odcs_path_for(pq_path))
    return pq_path, rec_path, odcs_out


def write_precinct_2024_expansion(
    df: pd.DataFrame,
    out_path: Path,
    *,
    source_urls: Sequence[str],
    raw_sha256: str | Mapping[str, str] | None = None,
    extra_meta: Mapping[str, Any] | None = None,
    write_odcs: bool = True,
) -> tuple[Path, Path, Path | None]:
    """Normalize, validate, and write `precinct_2024_expansion` Parquet + receipt + ODCS."""
    return _write_table_with_odcs(
        _normalize_2024_expansion(df),
        "precinct_2024_expansion",
        out_path,
        source_urls=source_urls,
        raw_sha256=raw_sha256,
        extra_meta=extra_meta,
        write_odcs=write_odcs,
    )


def write_precinct_2024_block_weights(
    df: pd.DataFrame,
    out_path: Path,
    *,
    source_urls: Sequence[str],
    raw_sha256: str | Mapping[str, str] | None = None,
    extra_meta: Mapping[str, Any] | None = None,
    write_odcs: bool = True,
) -> tuple[Path, Path, Path | None]:
    """Normalize, validate, and write `precinct_2024_block_weights` Parquet + receipt + ODCS."""
    clean_df = _normalize_weights_frame(
        df,
        schema=PRECINCT_BLOCK_WEIGHTS_2024_SCHEMA,
        columns=PRECINCT_BLOCK_WEIGHTS_2024_COLUMNS,
        context="precinct_2024_block_weights",
    )
    return _write_table_with_odcs(
        clean_df,
        "precinct_2024_block_weights",
        out_path,
        source_urls=source_urls,
        raw_sha256=raw_sha256,
        extra_meta=extra_meta,
        write_odcs=write_odcs,
    )


def write_precinct_2024_expansion_qa(
    df: pd.DataFrame,
    out_path: Path,
    *,
    source_urls: Sequence[str],
    raw_sha256: str | Mapping[str, str] | None = None,
    extra_meta: Mapping[str, Any] | None = None,
    write_odcs: bool = True,
) -> tuple[Path, Path, Path | None]:
    """Normalize, validate, and write `precinct_2024_expansion_qa` Parquet + receipt + ODCS."""
    return _write_table_with_odcs(
        _normalize_2024_qa(df),
        "precinct_2024_expansion_qa",
        out_path,
        source_urls=source_urls,
        raw_sha256=raw_sha256,
        extra_meta=extra_meta,
        write_odcs=write_odcs,
    )


def write_precinct_2026_rdh(
    df: pd.DataFrame,
    out_path: Path,
    *,
    source_urls: Sequence[str],
    raw_sha256: str | Mapping[str, str] | None = None,
    extra_meta: Mapping[str, Any] | None = None,
    write_odcs: bool = True,
) -> tuple[Path, Path, Path | None]:
    """Normalize, validate, and write `precinct_2026_rdh` Parquet + receipt + ODCS."""
    return _write_table_with_odcs(
        _normalize_2026_rdh(df),
        "precinct_2026_rdh",
        out_path,
        source_urls=source_urls,
        raw_sha256=raw_sha256,
        extra_meta=extra_meta,
        write_odcs=write_odcs,
    )


def write_precinct_2026_rdh_qa(
    df: pd.DataFrame,
    out_path: Path,
    *,
    source_urls: Sequence[str],
    raw_sha256: str | Mapping[str, str] | None = None,
    extra_meta: Mapping[str, Any] | None = None,
    write_odcs: bool = True,
) -> tuple[Path, Path, Path | None]:
    """Normalize, validate, and write `precinct_2026_rdh_qa` Parquet + receipt + ODCS."""
    return _write_table_with_odcs(
        _normalize_2026_qa(df),
        "precinct_2026_rdh_qa",
        out_path,
        source_urls=source_urls,
        raw_sha256=raw_sha256,
        extra_meta=extra_meta,
        write_odcs=write_odcs,
    )


def _resolve_parquet_files(path_or_dir: Path, *, state_abbr: str | None = None) -> list[Path]:
    target = Path(path_or_dir)
    if target.is_file():
        return [target]
    if not target.is_dir():
        raise FileNotFoundError(f"Expansion Parquet path does not exist: {target}")
    if state_abbr is not None:
        st = str(state_abbr).strip().upper()
        cand = target / f"state={st}.parquet"
        if cand.is_file():
            return [cand]
        raise FileNotFoundError(f"No Parquet found for state={st!r} under {target}.")
    files = sorted(p for p in target.rglob("*.parquet") if p.is_file())
    if not files:
        raise FileNotFoundError(f"No Parquet files found under {target}.")
    return files


def _load_table(
    path_or_dir: Path,
    *,
    spec_key: str,
    state_abbr: str | None = None,
    verify_receipt: bool = True,
    verify_odcs: bool = True,
) -> pd.DataFrame:
    files = _resolve_parquet_files(Path(path_or_dir), state_abbr=state_abbr)
    spec = DATASET_SPECS[spec_key]
    schema = _SCHEMA_BY_SPEC[spec_key]
    canonical_contract = build_odcs_contract(schema, spec, enforce_concept_types=True)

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
        df_part = pq.read_table(pq_file).to_pandas(types_mapper=pd.ArrowDtype)
        assert_entity_grain_pii_clean(df_part, entity_grain=ENTITY_GRAIN, context=str(pq_file))
        if state_abbr is not None and not df_part.empty and "State_Abbr" in df_part.columns:
            st = str(state_abbr).strip().upper()
            df_part = df_part.loc[df_part["State_Abbr"] == st].copy()
        frames.append(df_part)

    combined = (
        apply_arrow_schema(pd.DataFrame(), schema)
        if not frames
        else apply_arrow_schema(pd.concat(frames, ignore_index=True), schema)
    )
    if spec_key == "precinct_2024_expansion":
        _validate_2024_expansion_invariants(combined, context=str(path_or_dir))
    elif spec_key == "precinct_2024_block_weights":
        _validate_weights_invariants(
            combined, context=str(path_or_dir), require_has_canonical=False
        )
    elif spec_key == "precinct_2024_expansion_qa":
        _validate_2024_qa_invariants(combined, context=str(path_or_dir))
    elif spec_key == "precinct_2026_rdh":
        _validate_2026_invariants(combined, context=str(path_or_dir))
    else:
        _validate_2026_qa_invariants(combined, context=str(path_or_dir))
    return combined


GATED_CROSS_BOROUGH_STATES: frozenset[str] = frozenset({"AK"})

G26_CONTEST_COL_RE: re.Pattern[str] = re.compile(
    r"^G26(PRES|GOV|USS|ATG|SOS|TRE|AUD|LTG|AGR|INS|SUP|CON\d{0,2}|SLD[LU]\d{0,3}|[A-Z]{3})"
    r"([DRLGIUOWFJP])([A-Z0-9_]*)$",
    re.IGNORECASE,
)


def parse_g26_contest_column(column_name: str) -> tuple[str, str, str] | None:
    """Parse an RDH/VEST 2026 General Election column name into ``(office, party, candidate)``."""
    m = G26_CONTEST_COL_RE.match(str(column_name))
    if not m:
        return None
    return (m.group(1).upper(), m.group(2).upper(), m.group(3).upper())


def load_precinct_2024_expansion(
    path_or_dir: Path,
    *,
    state_abbr: str | None = None,
    verify_receipt: bool = True,
    verify_odcs: bool = True,
    allow_gated: bool = True,
) -> pd.DataFrame:
    """Load and verify `precinct_2024_expansion` Parquet(s) fail-closed.

    When Alaska (``AK``, ``qa_status='GATED'``) is loaded, emits an explicit warning because
    29 House-District precincts (10,259 votes) span multiple Census boroughs; pass
    ``allow_gated=False`` to reject gated jurisdictions fail-closed.
    """
    df = _load_table(
        path_or_dir,
        spec_key="precinct_2024_expansion",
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
                "precinct_2024_block_weights/state=AK.parquet."
            )
            if not allow_gated:
                raise ValueError(msg)
            logger.warning(msg)
    return df


def load_precinct_2024_block_weights(
    path_or_dir: Path,
    *,
    state_abbr: str | None = None,
    verify_receipt: bool = True,
    verify_odcs: bool = True,
) -> pd.DataFrame:
    """Load and verify `precinct_2024_block_weights` Parquet(s) fail-closed."""
    return _load_table(
        path_or_dir,
        spec_key="precinct_2024_block_weights",
        state_abbr=state_abbr,
        verify_receipt=verify_receipt,
        verify_odcs=verify_odcs,
    )


def load_precinct_2024_expansion_qa(
    path: Path,
    *,
    verify_receipt: bool = True,
    verify_odcs: bool = True,
) -> pd.DataFrame:
    """Load and verify `precinct_2024_expansion_qa` Parquet fail-closed."""
    return _load_table(
        path,
        spec_key="precinct_2024_expansion_qa",
        verify_receipt=verify_receipt,
        verify_odcs=verify_odcs,
    )


def load_precinct_2026_rdh(
    path_or_dir: Path,
    *,
    state_abbr: str | None = None,
    verify_receipt: bool = True,
    verify_odcs: bool = True,
) -> pd.DataFrame:
    """Load and verify `precinct_2026_rdh` Parquet(s) fail-closed."""
    return _load_table(
        path_or_dir,
        spec_key="precinct_2026_rdh",
        state_abbr=state_abbr,
        verify_receipt=verify_receipt,
        verify_odcs=verify_odcs,
    )


def load_precinct_2026_rdh_qa(
    path: Path,
    *,
    verify_receipt: bool = True,
    verify_odcs: bool = True,
) -> pd.DataFrame:
    """Load and verify `precinct_2026_rdh_qa` Parquet fail-closed."""
    return _load_table(
        path,
        spec_key="precinct_2026_rdh_qa",
        verify_receipt=verify_receipt,
        verify_odcs=verify_odcs,
    )


def validate_strict_block_weights(
    weights_df: pd.DataFrame,
    *,
    tol: float = STRICT_BLOCK_WEIGHT_TOL,
) -> dict[str, float | bool]:
    """Verify finite ``0.0 <= w <= 1.0`` bounds and exact ``sum w == 1.0`` within ``tol``."""
    if weights_df.empty:
        return {
            "ok": True,
            "bounds_ok": True,
            "max_block_weight_sum_err": 0.0,
            "max_precinct_weight_sum_err": 0.0,
        }
    blk_w = pd.to_numeric(weights_df["block_to_precinct_weight"], errors="coerce")
    prec_w = pd.to_numeric(weights_df["precinct_to_block_vap_weight"], errors="coerce")
    blk_finite = blk_w.notna() & (~blk_w.isin([float("inf"), float("-inf")]))
    prec_finite = prec_w.notna() & (~prec_w.isin([float("inf"), float("-inf")]))
    bounds_ok = bool(
        blk_finite.all()
        and prec_finite.all()
        and (blk_w >= -tol).all()
        and (blk_w <= 1.0 + tol).all()
        and (prec_w >= -tol).all()
        and (prec_w <= 1.0 + tol).all()
    )
    blk_sums = weights_df.groupby("block_geoid_2020")["block_to_precinct_weight"].sum()
    max_blk_err = float((blk_sums.astype(float) - 1.0).abs().max()) if len(blk_sums) else 0.0
    pos = weights_df[weights_df["precinct_vap_2020_total"].astype(float) > 0.0]
    if pos.empty:
        max_prec_err = 0.0
    else:
        prec_sums = pos.groupby("precinct_id_canonical")["precinct_to_block_vap_weight"].sum()
        max_prec_err = float((prec_sums.astype(float) - 1.0).abs().max()) if len(prec_sums) else 0.0
    ok = bounds_ok and (max_blk_err <= tol) and (max_prec_err <= tol)
    return {
        "ok": ok,
        "bounds_ok": bounds_ok,
        "max_block_weight_sum_err": max_blk_err,
        "max_precinct_weight_sum_err": max_prec_err,
    }


def run_rdh_precinct_expansion(
    data_dir: Path | None = None,
    *,
    source_dir: Path | None = None,
    skip_downloads: bool = True,
) -> dict[str, Any]:
    """Tier C local verification and staging entrypoint (pure 8-dep, zero network calls)."""
    _ = skip_downloads
    cpaths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    in_root = Path(source_dir) if source_dir is not None else cpaths.external_dir
    if not in_root.is_dir():
        raise FileNotFoundError(
            f"Missing Tier C Wave 7-B precinct expansion directory {in_root}. "
            "Run scripts/dreams/precinct_rdh/ offline builder first."
        )

    cpaths.external_dir.mkdir(parents=True, exist_ok=True)
    summary: dict[str, Any] = {
        "connector": CONNECTOR_NAME,
        "tier": CONNECTOR_TIER,
        "tables": {},
    }

    for folder_name, loader in (
        ("precinct_2024_expansion", load_precinct_2024_expansion),
        ("precinct_2024_block_weights", load_precinct_2024_block_weights),
        ("precinct_2026_rdh", load_precinct_2026_rdh),
    ):
        src_dir = in_root / folder_name
        if not src_dir.is_dir():
            continue
        df = loader(src_dir, verify_receipt=True, verify_odcs=True)
        if in_root.resolve() != cpaths.external_dir.resolve():
            dst_dir = cpaths.external_dir / folder_name
            dst_dir.mkdir(parents=True, exist_ok=True)
            for pq_file in _resolve_parquet_files(src_dir):
                shutil.copy2(pq_file, dst_dir / pq_file.name)
                for sib in (receipt_path_for(pq_file), odcs_path_for(pq_file)):
                    if sib.is_file():
                        shutil.copy2(sib, dst_dir / sib.name)
        summary["tables"][folder_name] = {
            "rows": int(len(df)),
            "states": sorted(df["State_Abbr"].dropna().astype(str).unique().tolist()),
        }
        logger.info(f"Verified Tier C {folder_name}: {len(df):,} rows")

    for fname, loader in (
        ("precinct_2024_expansion_qa.parquet", load_precinct_2024_expansion_qa),
        ("precinct_2026_rdh_qa.parquet", load_precinct_2026_rdh_qa),
    ):
        src_file = in_root / fname
        if not src_file.is_file():
            continue
        df = loader(src_file, verify_receipt=True, verify_odcs=True)
        if in_root.resolve() != cpaths.external_dir.resolve():
            shutil.copy2(src_file, cpaths.external_dir / src_file.name)
            for sib in (receipt_path_for(src_file), odcs_path_for(src_file)):
                if sib.is_file():
                    shutil.copy2(sib, cpaths.external_dir / sib.name)
        summary["tables"][src_file.stem] = {
            "rows": int(len(df)),
            "states": sorted(df["State_Abbr"].dropna().astype(str).unique().tolist()),
        }

    return summary


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Verify and stage Tier C Wave 7-B RDH precinct expansion Parquets."
    )
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument("--source-dir", type=Path, default=None)
    parser.add_argument("--skip-downloads", action="store_true", default=True)
    args = parser.parse_args(list(argv) if argv is not None else None)
    res = run_rdh_precinct_expansion(
        data_dir=args.data_dir,
        source_dir=args.source_dir,
        skip_downloads=args.skip_downloads,
    )
    print(json.dumps(res, indent=2, sort_keys=True))
    return 0


__all__ = [
    "CERTIFIED_COUNTY_DRIFT_GATE_PCT",
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "G26_CONTEST_COL_RE",
    "GATED_CROSS_BOROUGH_STATES",
    "PRECINCT_2024_EXPANSION_COLUMNS",
    "PRECINCT_2024_EXPANSION_QA_COLUMNS",
    "PRECINCT_2024_EXPANSION_QA_SCHEMA",
    "PRECINCT_2024_EXPANSION_SCHEMA",
    "PRECINCT_2026_RDH_COLUMNS",
    "PRECINCT_2026_RDH_QA_COLUMNS",
    "PRECINCT_2026_RDH_QA_SCHEMA",
    "PRECINCT_2026_RDH_SCHEMA",
    "PRECINCT_2026_SERIES_VINTAGE",
    "PRECINCT_BLOCK_WEIGHTS_2020_SCHEMA",
    "PRECINCT_BLOCK_WEIGHTS_2024_SCHEMA",
    "PRECINCT_CROSSWALK_2024_QA_SCHEMA",
    "PRECINCT_CROSSWALK_2024_SCHEMA",
    "PRECINCT_CROSSWALK_SERIES_ID",
    "PRECINCT_CROSSWALK_SERIES_MEMBERS",
    "RACE_TAXONOMY_VINTAGE_OMB_1997",
    "STRICT_BLOCK_WEIGHT_TOL",
    "VALID_GEOMETRY_VINTAGES",
    "VALID_QA_STATUSES",
    "W6_PRIOR_CERTIFIED_STATES",
    "W7B_2024_EXPANSION_STATES",
    "W7B_2026_MEDSL_STATES",
    "W7B_2026_RDH_STATES",
    "build_rdh_expansion_odcs_contracts",
    "load_precinct_2024_block_weights",
    "load_precinct_2024_expansion",
    "load_precinct_2024_expansion_qa",
    "load_precinct_2026_rdh",
    "load_precinct_2026_rdh_qa",
    "load_precinct_block_weights_2020",
    "load_precinct_block_weights_2024",
    "load_precinct_crosswalk_2024",
    "load_precinct_crosswalk_2024_qa",
    "parse_g26_contest_column",
    "run_rdh_precinct_expansion",
    "validate_strict_block_weights",
    "write_precinct_2024_block_weights",
    "write_precinct_2024_expansion",
    "write_precinct_2024_expansion_qa",
    "write_precinct_2026_rdh",
    "write_precinct_2026_rdh_qa",
    "write_precinct_block_weights_2020",
    "write_precinct_block_weights_2024",
    "write_precinct_crosswalk_2024",
    "write_precinct_crosswalk_2024_qa",
]


if __name__ == "__main__":
    raise SystemExit(main())
