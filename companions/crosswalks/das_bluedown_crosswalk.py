"""Pure 8-dep Tier C reader, writer, and ODCS contracts for Census RDO 2027, BlueDown, and PPMF.

Tables covered by :data:`DATASET_SPECS`:
- ``census_rdo_2027_bef_cd120_sld26``: national 2020 Census Block Equivalency File (BEF)
  crosswalk mapping every 2020 Census block (``block_geoid_2020``) to 120th U.S. Congressional
  Districts (``cd120_geoid``), 2026 State Legislative Lower Districts (``sldl26_geoid``), and
  2026 State Legislative Upper Districts (``sldu26_geoid``) from Census RDO 2027 mapping files.
- ``bluedown_2020_county_tract_diagnostics``: Google Research BlueDown denoised 2020 Census
  P.L. 94-171 demographics (doi:10.7910/DVN/JCZBBV, Science Nov 2026, CC0-1.0) aggregated to
  standard Census state, county (5-digit), and tract (11-digit) geographies by summing AIAN
  (1XX) and non-AIAN (0XX) subtrees cleanly (including sparse-tree singleton leaves).
- ``bluedown_2020_blocks``: multi-child 2020 Census block-level BlueDown estimates (5,830,413
  blocks, 96.39% of US population; omits single-child sparse-tree leaves stored at coarser levels).
- ``das_ppmf_replicate_canary``: single-state live Approximate Monte Carlo (Ashmead et al. 2025)
  DAS replicate uncertainty canary streamed from Census AWS Open Data ``PPMF20_k_PER.csv.gz``
  with zero bulk local archive retention, reporting exact replicate standard errors and 90%
  confidence interval widths for county and precinct VAP and OMB 1997 racial composition.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
import json
from pathlib import Path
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
    RACE_TAXONOMY_VINTAGE_OMB_1997,
    VALID_RACE_TAXONOMY_VINTAGES,
    odcs_path_for,
)
from companions.odcs import (
    DatasetSpec,
    RelationshipSpec,
    assert_odcs_arrow_parity,
    build_odcs_contract,
    write_odcs_contract,
)
from eavs.io import apply_arrow_schema, clean_opt_str

CONNECTOR_NAME: str = "crosswalks_das_bluedown"
CONNECTOR_TIER: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "crosswalks/das_bluedown"

CENSUS_RDO_2027_CD120_URL: str = (
    "https://www2.census.gov/programs-surveys/decennial/rdo/mapping-files/2027/"
    "120-congressional-district-befs/cd120.zip"
)
CENSUS_RDO_2027_SLDL26_URL: str = (
    "https://www2.census.gov/programs-surveys/decennial/rdo/mapping-files/2027/"
    "2026-state-legislative-bef/sldl26.zip"
)
CENSUS_RDO_2027_SLDU26_URL: str = (
    "https://www2.census.gov/programs-surveys/decennial/rdo/mapping-files/2027/"
    "2026-state-legislative-bef/sldu26.zip"
)
BLUEDOWN_DATAVERSE_DOI: str = "doi:10.7910/DVN/JCZBBV"
BLUEDOWN_ARCHIVE_URL: str = "https://dataverse.harvard.edu/api/access/datafile/14430795"
CENSUS_AWS_PPMF_BASE_URL: str = (
    "https://uscb-2020-product-releases.s3.amazonaws.com/"
    "decennial/amc/2020/mdf/2020-dhc-mdf-replicates/ppmf_gzip"
)

VALID_BLUEDOWN_GEO_LEVELS: frozenset[str] = frozenset({"state", "county", "tract"})
VALID_PPMF_GEO_LEVELS: frozenset[str] = frozenset({"state", "county", "precinct"})

CENSUS_RDO_2027_BEF_SCHEMA: pa.Schema = pa.schema(
    [
        ("block_geoid_2020", pa.string()),
        ("state_fips", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_fips_2020", pa.string()),
        ("cd120_geoid", pa.string()),
        ("sldl26_geoid", pa.string()),
        ("sldu26_geoid", pa.string()),
        ("bef_release_year", pa.int64()),
    ]
)

BLUEDOWN_COUNTY_TRACT_DIAGNOSTICS_SCHEMA: pa.Schema = pa.schema(
    [
        ("geo_level", pa.string()),
        ("geo_id_2020", pa.string()),
        ("state_fips", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_fips_2020", pa.string()),
        ("has_aian_subtree", pa.bool_()),
        ("bluedown_pop_total", pa.int64()),
        ("bluedown_vap_total", pa.int64()),
        ("bluedown_hvap", pa.int64()),
        ("bluedown_wvap_nh", pa.int64()),
        ("bluedown_bvap_nh", pa.int64()),
        ("bluedown_aianvap_nh", pa.int64()),
        ("bluedown_avap_nh", pa.int64()),
        ("bluedown_nhpivap_nh", pa.int64()),
        ("bluedown_oth_multi_vap_nh", pa.int64()),
        ("bluedown_hvap_share", pa.float64()),
        ("bluedown_bvap_share", pa.float64()),
        ("bluedown_wvap_share", pa.float64()),
        ("bluedown_avap_share", pa.float64()),
        ("race_taxonomy_vintage", pa.string()),
        ("source_doi", pa.string()),
        ("source_license", pa.string()),
    ]
)

BLUEDOWN_BLOCKS_SCHEMA: pa.Schema = pa.schema(
    [
        ("block_geoid_2020", pa.string()),
        ("state_fips", pa.string()),
        ("bluedown_pop_total", pa.int32()),
        ("bluedown_vap_total", pa.int32()),
        ("bluedown_hvap", pa.int32()),
        ("bluedown_wvap_nh", pa.int32()),
        ("bluedown_bvap_nh", pa.int32()),
        ("bluedown_avap_nh", pa.int32()),
    ]
)

DAS_PPMF_REPLICATE_CANARY_SCHEMA: pa.Schema = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("state_fips", pa.string()),
        ("geo_level", pa.string()),
        ("geo_id", pa.string()),
        ("county_fips_2022", pa.string()),
        ("n_replicates", pa.int64()),
        ("pl94_vap_official", pa.float64()),
        ("ppmf_vap_mean", pa.float64()),
        ("ppmf_vap_bias", pa.float64()),
        ("ppmf_vap_se", pa.float64()),
        ("ppmf_vap_rmse", pa.float64()),
        ("ppmf_vap_ci90_low", pa.float64()),
        ("ppmf_vap_ci90_high", pa.float64()),
        ("ppmf_vap_ci90_width", pa.float64()),
        ("ppmf_vap_ci90_rel_width_pct", pa.float64()),
        ("ppmf_hvap_share_mean", pa.float64()),
        ("ppmf_hvap_share_se", pa.float64()),
        ("ppmf_hvap_share_ci90_width_pp", pa.float64()),
        ("ppmf_bvap_share_mean", pa.float64()),
        ("ppmf_bvap_share_se", pa.float64()),
        ("ppmf_bvap_share_ci90_width_pp", pa.float64()),
        ("ppmf_wvap_share_mean", pa.float64()),
        ("ppmf_wvap_share_se", pa.float64()),
        ("ppmf_wvap_share_ci90_width_pp", pa.float64()),
        ("ppmf_avap_share_mean", pa.float64()),
        ("ppmf_avap_share_se", pa.float64()),
        ("ppmf_avap_share_ci90_width_pp", pa.float64()),
        ("parametric_das_vap_se", pa.float64()),
        ("das_small_area_risk_flag", pa.bool_()),
        ("race_taxonomy_vintage", pa.string()),
    ]
)

CENSUS_RDO_2027_BEF_COLUMNS: tuple[str, ...] = tuple(CENSUS_RDO_2027_BEF_SCHEMA.names)
BLUEDOWN_COUNTY_TRACT_COLUMNS: tuple[str, ...] = tuple(
    BLUEDOWN_COUNTY_TRACT_DIAGNOSTICS_SCHEMA.names
)
BLUEDOWN_BLOCKS_COLUMNS: tuple[str, ...] = tuple(BLUEDOWN_BLOCKS_SCHEMA.names)
DAS_PPMF_REPLICATE_CANARY_COLUMNS: tuple[str, ...] = tuple(DAS_PPMF_REPLICATE_CANARY_SCHEMA.names)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "census_rdo_2027_bef_cd120_sld26": DatasetSpec(
        dataset_id="crosswalks_census_rdo_2027_bef_cd120_sld26",
        table_name="census_rdo_2027_bef_cd120_sld26",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("block_geoid_2020",),
        concept_tags={
            "state_fips": "state-fips",
            "State_Abbr": "state-abbr",
            "county_fips_2020": "county-fips-2020",
            "cd120_geoid": "cd-120",
            "sldl26_geoid": "sldl",
            "sldu26_geoid": "sldu",
            "bef_release_year": "calendar-year",
        },
        caveats=(
            "Built directly from U.S. Census Bureau Redistricting Data Office 2027 Block "
            "Equivalency Files (cd120.zip, sldl26.zip, sldu26.zip).",
            "Unicameral Nebraska (NE) and DC carry NULL sldl26_geoid where lower chambers do "
            "not exist; DC carries cd120_geoid=1198 (non-voting delegate).",
        ),
        description=(
            "National 2020 Census block equivalency crosswalk mapping blocks to 120th U.S. "
            "Congressional Districts and 2026 State Legislative Lower/Upper Districts."
        ),
        physical_name="census_rdo_2027_bef_cd120_sld26.parquet",
        tags=("crosswalk", "census-rdo", "cd120", "sldl26", "sldu26", "bef"),
    ),
    "bluedown_2020_county_tract_diagnostics": DatasetSpec(
        dataset_id="crosswalks_bluedown_2020_county_tract_diagnostics",
        table_name="bluedown_2020_county_tract_diagnostics",
        tier=CONNECTOR_TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=("geo_level", "geo_id_2020"),
        concept_tags={
            "state_fips": "state-fips",
            "State_Abbr": "state-abbr",
            "county_fips_2020": "county-fips-2020",
            "race_taxonomy_vintage": "race-taxonomy-vintage",
        },
        caveats=(
            "Derived from Google Research BlueDown (doi:10.7910/DVN/JCZBBV, Science Nov 2026, "
            "CC0-1.0) post-processing of the 2020 Census P.L. 94-171 Noisy Measurement File.",
            "AIAN (1XX) and non-AIAN (0XX) spine subtrees and all sparse-tree singleton leaves "
            "(Block_Group, Tract, and County) are folded onto standard 2020 Census state, county, "
            "and tract FIPS codes with has_aian_subtree flagged, yielding exact "
            "county_pop_sum == tract_pop_sum == 331,449,262.",
            "Indiana AIAN subtree State=118 (Pokagon Band trust land in St. Joseph County 18141, "
            "pop=19) is a single-child State-only spine leaf with no County/Tract subdirectory, "
            "accounting for the exact 19-person gap state_pop_sum (331,449,281) - county_pop_sum "
            "(331,449,262) == 19.",
            "Zero-VAP geographies carry NULL (not 0.0) for bluedown_*vap_share columns.",
            "county_fips_2020 uses Census 2020 vintage county codes (including CT 09001-09015) "
            "matching the NMF input hierarchy; join to 2022+ counties via eavs_geo_bridge.",
        ),
        description=(
            "Google Research BlueDown denoised 2020 Census P.L. 94-171 state, county, and tract "
            "VAP and OMB 1997 racial composition diagnostics."
        ),
        physical_name="bluedown_2020_county_tract_diagnostics.parquet",
        tags=("crosswalk", "bluedown", "das-denoising", "census-2020", "cc0"),
    ),
    "bluedown_2020_blocks": DatasetSpec(
        dataset_id="crosswalks_bluedown_2020_blocks",
        table_name="bluedown_2020_blocks",
        tier=CONNECTOR_TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=("block_geoid_2020",),
        concept_tags={
            "state_fips": "state-fips",
        },
        caveats=(
            "Holds 5,830,413 multi-child 2020 Census blocks (319,491,365 residents = 96.39% of US "
            "population) published directly in Google Research BlueDown Block/ tables "
            "(doi:10.7910/DVN/JCZBBV, CC0-1.0).",
            "Omits 2,344,386 sparse-tree singleton leaf blocks (11,957,916 residents) whose "
            "histograms are stored at coarser Block_Group, Tract, County, or State levels in the "
            "2020 TopDown spine optimization; consumers MUST use "
            "bluedown_2020_county_tract_diagnostics for full-population rollups.",
        ),
        description=(
            "Multi-child 2020 Census block-level Google Research BlueDown denoised population "
            "and OMB 1997 VAP estimates (partial block coverage; see caveats)."
        ),
        physical_name="bluedown_2020_blocks.parquet",
        tags=("crosswalk", "bluedown", "blocks", "census-2020", "cc0"),
    ),
    "das_ppmf_replicate_canary": DatasetSpec(
        dataset_id="crosswalks_das_ppmf_replicate_canary",
        table_name="das_ppmf_replicate_canary",
        tier=CONNECTOR_TIER,
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        primary_key=("State_Abbr", "geo_level", "geo_id"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                nulls="skip",
                description="Foreign key to single-PK dim_county_2022 (NULL on state rollups).",
            ),
        ),
        concept_tags={
            "State_Abbr": "state-abbr",
            "state_fips": "state-fips",
            "county_fips_2022": "county-fips-2022",
            "race_taxonomy_vintage": "race-taxonomy-vintage",
        },
        caveats=(
            "Streamed live on-demand from Census AWS Open Data 2020 DHC AMC PPMF replicates "
            "(https://uscb-2020-product-releases.s3.amazonaws.com/decennial/amc/2020/mdf/"
            "2020-dhc-mdf-replicates/) "
            "with zero persistent raw microdata disk footprint.",
            "Implements Ashmead et al. (2025) Approximate Monte Carlo replicate SE and 90% CI "
            "bounds around official 2020 P.L. 94-171 baseline (PPMF0) VAP and race shares.",
        ),
        description=(
            "Single-state live Census 2020 TopDown DAS Approximate Monte Carlo (PPMF replicate) "
            "uncertainty canary at state, county, and precinct levels."
        ),
        physical_name="das_ppmf_replicate_canary.parquet",
        tags=("crosswalk", "das-uncertainty", "ppmf", "amc", "census-2020"),
    ),
}

_SCHEMA_BY_SPEC: dict[str, pa.Schema] = {
    "census_rdo_2027_bef_cd120_sld26": CENSUS_RDO_2027_BEF_SCHEMA,
    "bluedown_2020_county_tract_diagnostics": BLUEDOWN_COUNTY_TRACT_DIAGNOSTICS_SCHEMA,
    "bluedown_2020_blocks": BLUEDOWN_BLOCKS_SCHEMA,
    "das_ppmf_replicate_canary": DAS_PPMF_REPLICATE_CANARY_SCHEMA,
}


def build_das_bluedown_odcs_contracts() -> dict[str, dict[str, Any]]:
    """Build deterministic ODCS v3.2.0 DataContracts for BEF, BlueDown, and PPMF tables."""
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


def _validate_bef_invariants(df: pd.DataFrame, *, context: str) -> None:
    if df.empty:
        return
    for req_col in ("block_geoid_2020", "state_fips", "State_Abbr", "bef_release_year"):
        if df[req_col].isna().any():
            raise ValueError(f"{context}: null values in required column {req_col!r}.")
    bad_len = df["block_geoid_2020"].astype(str).str.len() != 15
    if bad_len.any():
        raise ValueError(
            f"{context}: {int(bad_len.sum())} block_geoid_2020 row(s) do not have length 15."
        )
    _assert_primary_key_unique(
        df, DATASET_SPECS["census_rdo_2027_bef_cd120_sld26"].primary_key, context=context
    )


def _validate_bluedown_invariants(df: pd.DataFrame, *, context: str) -> None:
    if df.empty:
        return
    for req_col in (
        "geo_level",
        "geo_id_2020",
        "state_fips",
        "State_Abbr",
        "bluedown_pop_total",
        "bluedown_vap_total",
        "race_taxonomy_vintage",
        "source_doi",
        "source_license",
    ):
        if df[req_col].isna().any():
            raise ValueError(f"{context}: null values in required column {req_col!r}.")
    bad_lvl = sorted(set(df["geo_level"].astype(str).unique()) - VALID_BLUEDOWN_GEO_LEVELS)
    if bad_lvl:
        raise ValueError(f"{context}: invalid geo_level value(s) {bad_lvl}.")
    bad_race = sorted(
        set(df["race_taxonomy_vintage"].astype(str).unique()) - VALID_RACE_TAXONOMY_VINTAGES
    )
    if bad_race:
        raise ValueError(f"{context}: invalid race_taxonomy_vintage {bad_race}.")
    if (df["bluedown_vap_total"].astype(int) < 0).any() or (
        df["bluedown_pop_total"].astype(int) < 0
    ).any():
        raise ValueError(f"{context}: negative population or VAP detected in BlueDown output.")
    if (df["bluedown_vap_total"].astype(int) > df["bluedown_pop_total"].astype(int)).any():
        raise ValueError(f"{context}: bluedown_vap_total exceeds bluedown_pop_total.")
    zero_vap = df["bluedown_vap_total"].astype(int) == 0
    if zero_vap.any():
        for sh_col in (
            "bluedown_hvap_share",
            "bluedown_bvap_share",
            "bluedown_wvap_share",
            "bluedown_avap_share",
        ):
            if df.loc[zero_vap, sh_col].notna().any():
                raise ValueError(
                    f"{context}: zero-VAP row(s) must emit NULL (not 0.0) for {sh_col!r}."
                )
    _assert_primary_key_unique(
        df, DATASET_SPECS["bluedown_2020_county_tract_diagnostics"].primary_key, context=context
    )
    lvls = set(df["geo_level"].astype(str).unique())
    if "county" in lvls and "tract" in lvls:
        cnty_pop = int(df.loc[df["geo_level"] == "county", "bluedown_pop_total"].sum())
        tract_pop = int(df.loc[df["geo_level"] == "tract", "bluedown_pop_total"].sum())
        if cnty_pop != tract_pop:
            raise ValueError(
                f"{context}: hierarchy mismatch county_pop_sum={cnty_pop:,} != "
                f"tract_pop_sum={tract_pop:,} (diff={cnty_pop - tract_pop:+,})."
            )


def _validate_bluedown_blocks_invariants(df: pd.DataFrame, *, context: str) -> None:
    if df.empty:
        return
    for req_col in (
        "block_geoid_2020",
        "state_fips",
        "bluedown_pop_total",
        "bluedown_vap_total",
        "bluedown_hvap",
        "bluedown_wvap_nh",
        "bluedown_bvap_nh",
        "bluedown_avap_nh",
    ):
        if df[req_col].isna().any():
            raise ValueError(f"{context}: null values in required column {req_col!r}.")
    bad_len = df["block_geoid_2020"].astype(str).str.len() != 15
    if bad_len.any():
        raise ValueError(
            f"{context}: {int(bad_len.sum())} block_geoid_2020 row(s) do not have length 15."
        )
    if (df["bluedown_vap_total"].astype(int) < 0).any() or (
        df["bluedown_pop_total"].astype(int) < 0
    ).any():
        raise ValueError(f"{context}: negative population or VAP detected in BlueDown blocks.")
    if (df["bluedown_vap_total"].astype(int) > df["bluedown_pop_total"].astype(int)).any():
        raise ValueError(f"{context}: bluedown_vap_total exceeds bluedown_pop_total.")
    _assert_primary_key_unique(
        df, DATASET_SPECS["bluedown_2020_blocks"].primary_key, context=context
    )


def _validate_ppmf_canary_invariants(df: pd.DataFrame, *, context: str) -> None:
    if df.empty:
        return
    for req_col in (
        "State_Abbr",
        "state_fips",
        "geo_level",
        "geo_id",
        "n_replicates",
        "pl94_vap_official",
        "ppmf_vap_mean",
        "ppmf_vap_se",
        "ppmf_vap_ci90_low",
        "ppmf_vap_ci90_high",
        "ppmf_vap_ci90_width",
        "das_small_area_risk_flag",
        "race_taxonomy_vintage",
    ):
        if df[req_col].isna().any():
            raise ValueError(f"{context}: null values in required column {req_col!r}.")
    bad_lvl = sorted(set(df["geo_level"].astype(str).unique()) - VALID_PPMF_GEO_LEVELS)
    if bad_lvl:
        raise ValueError(f"{context}: invalid geo_level value(s) {bad_lvl}.")
    if (df["n_replicates"].astype(int) < 2).any():
        raise ValueError(f"{context}: n_replicates must be >= 2 for variance estimation.")
    lo = pd.to_numeric(df["ppmf_vap_ci90_low"], errors="coerce")
    hi = pd.to_numeric(df["ppmf_vap_ci90_high"], errors="coerce")
    if (lo > hi + 1e-9).any():
        raise ValueError(f"{context}: ppmf_vap_ci90_low exceeds ppmf_vap_ci90_high.")
    if (df["ppmf_vap_se"].astype(float) < -1e-9).any():
        raise ValueError(f"{context}: negative ppmf_vap_se detected.")
    _assert_primary_key_unique(
        df, DATASET_SPECS["das_ppmf_replicate_canary"].primary_key, context=context
    )
    # Enforce CT Planning Region rule if CT ever appears
    ct_mask = df["State_Abbr"].astype(str).str.upper() == "CT"
    if ct_mask.any():
        ct_f22 = df.loc[ct_mask, "county_fips_2022"].dropna().astype(str)
        bad_ct = sorted(set(ct_f22.unique()) - CT_PLANNING_REGION_FIPS)
        if bad_ct:
            raise ValueError(f"{context}: invalid CT county_fips_2022 {bad_ct}.")


def _normalize_bef(df: pd.DataFrame) -> pd.DataFrame:
    out = project_allowlist_columns(df, CENSUS_RDO_2027_BEF_COLUMNS, strict=True).copy()
    if not out.empty:
        out["State_Abbr"] = normalize_state_abbr(out["State_Abbr"])
        if out["county_fips_2020"].notna().any():
            out["county_fips_2020"] = normalize_county_fips(out["county_fips_2020"])
        for col in (
            "block_geoid_2020",
            "state_fips",
            "cd120_geoid",
            "sldl26_geoid",
            "sldu26_geoid",
        ):
            out[col] = clean_opt_str(out[col])
    typed = apply_arrow_schema(out, CENSUS_RDO_2027_BEF_SCHEMA)
    _validate_bef_invariants(typed, context="census_rdo_2027_bef_cd120_sld26")
    return typed


def _normalize_bluedown(df: pd.DataFrame) -> pd.DataFrame:
    out = project_allowlist_columns(df, BLUEDOWN_COUNTY_TRACT_COLUMNS, strict=True).copy()
    if not out.empty:
        out["State_Abbr"] = normalize_state_abbr(out["State_Abbr"])
        if out["county_fips_2020"].notna().any():
            out["county_fips_2020"] = normalize_county_fips(out["county_fips_2020"])
        for col in (
            "geo_level",
            "geo_id_2020",
            "state_fips",
            "race_taxonomy_vintage",
            "source_doi",
            "source_license",
        ):
            out[col] = clean_opt_str(out[col])
    typed = apply_arrow_schema(out, BLUEDOWN_COUNTY_TRACT_DIAGNOSTICS_SCHEMA)
    _validate_bluedown_invariants(typed, context="bluedown_2020_county_tract_diagnostics")
    return typed


def _normalize_bluedown_blocks(df: pd.DataFrame) -> pd.DataFrame:
    out = project_allowlist_columns(df, BLUEDOWN_BLOCKS_COLUMNS, strict=True).copy()
    if not out.empty:
        for col in ("block_geoid_2020", "state_fips"):
            out[col] = clean_opt_str(out[col])
    typed = apply_arrow_schema(out, BLUEDOWN_BLOCKS_SCHEMA)
    _validate_bluedown_blocks_invariants(typed, context="bluedown_2020_blocks")
    return typed


def _normalize_ppmf_canary(df: pd.DataFrame) -> pd.DataFrame:
    out = project_allowlist_columns(df, DAS_PPMF_REPLICATE_CANARY_COLUMNS, strict=True).copy()
    if not out.empty:
        out["State_Abbr"] = normalize_state_abbr(out["State_Abbr"])
        if out["county_fips_2022"].notna().any():
            out["county_fips_2022"] = normalize_county_fips(out["county_fips_2022"])
        for col in ("state_fips", "geo_level", "geo_id", "race_taxonomy_vintage"):
            out[col] = clean_opt_str(out[col])
    typed = apply_arrow_schema(out, DAS_PPMF_REPLICATE_CANARY_SCHEMA)
    _validate_ppmf_canary_invariants(typed, context="das_ppmf_replicate_canary")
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
    single_row_group: bool = True,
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
        single_row_group=single_row_group,
    )
    contract = build_odcs_contract(schema, spec, enforce_concept_types=True)
    assert_odcs_arrow_parity(pq_path, contract)
    odcs_out: Path | None = None
    if write_odcs:
        odcs_out = write_odcs_contract(contract, odcs_path_for(pq_path))
    return pq_path, rec_path, odcs_out


def write_census_rdo_2027_bef(
    df: pd.DataFrame,
    out_path: Path,
    *,
    source_urls: Sequence[str],
    raw_sha256: str | Mapping[str, str] | None = None,
    extra_meta: Mapping[str, Any] | None = None,
    write_odcs: bool = True,
) -> tuple[Path, Path, Path | None]:
    """Normalize, validate, and write `census_rdo_2027_bef_cd120_sld26` Parquet + receipt + ODCS."""
    return _write_table_with_odcs(
        _normalize_bef(df),
        "census_rdo_2027_bef_cd120_sld26",
        out_path,
        source_urls=source_urls,
        raw_sha256=raw_sha256,
        extra_meta=extra_meta,
        write_odcs=write_odcs,
        single_row_group=False,
    )


def write_bluedown_diagnostics(
    df: pd.DataFrame,
    out_path: Path,
    *,
    source_urls: Sequence[str],
    raw_sha256: str | Mapping[str, str] | None = None,
    extra_meta: Mapping[str, Any] | None = None,
    write_odcs: bool = True,
) -> tuple[Path, Path, Path | None]:
    """Normalize, validate, and write `bluedown_2020_county_tract_diagnostics` Parquet + receipt."""
    return _write_table_with_odcs(
        _normalize_bluedown(df),
        "bluedown_2020_county_tract_diagnostics",
        out_path,
        source_urls=source_urls,
        raw_sha256=raw_sha256,
        extra_meta=extra_meta,
        write_odcs=write_odcs,
    )


def write_bluedown_blocks(
    df: pd.DataFrame,
    out_path: Path,
    *,
    source_urls: Sequence[str],
    raw_sha256: str | Mapping[str, str] | None = None,
    extra_meta: Mapping[str, Any] | None = None,
    write_odcs: bool = True,
) -> tuple[Path, Path, Path | None]:
    """Normalize, validate, and write `bluedown_2020_blocks` Parquet + receipt + ODCS."""
    return _write_table_with_odcs(
        _normalize_bluedown_blocks(df),
        "bluedown_2020_blocks",
        out_path,
        source_urls=source_urls,
        raw_sha256=raw_sha256,
        extra_meta=extra_meta,
        write_odcs=write_odcs,
        single_row_group=False,
    )


def write_das_ppmf_replicate_canary(
    df: pd.DataFrame,
    out_path: Path,
    *,
    source_urls: Sequence[str],
    raw_sha256: str | Mapping[str, str] | None = None,
    extra_meta: Mapping[str, Any] | None = None,
    write_odcs: bool = True,
) -> tuple[Path, Path, Path | None]:
    """Normalize, validate, and write `das_ppmf_replicate_canary` Parquet + receipt + ODCS."""
    return _write_table_with_odcs(
        _normalize_ppmf_canary(df),
        "das_ppmf_replicate_canary",
        out_path,
        source_urls=source_urls,
        raw_sha256=raw_sha256,
        extra_meta=extra_meta,
        write_odcs=write_odcs,
    )


def _load_table(
    parquet_path: Path,
    *,
    spec_key: str,
    verify_receipt: bool = True,
    verify_odcs: bool = True,
) -> pd.DataFrame:
    target = Path(parquet_path)
    spec = DATASET_SPECS[spec_key]
    schema = _SCHEMA_BY_SPEC[spec_key]
    canonical_contract = build_odcs_contract(schema, spec, enforce_concept_types=True)
    if verify_receipt:
        verify_parquet_receipt(target)
    if verify_odcs:
        assert_odcs_arrow_parity(target, canonical_contract)
        sibling_odcs = odcs_path_for(target)
        if sibling_odcs.is_file():
            disk_contract = json.loads(sibling_odcs.read_text(encoding="utf-8"))
            assert_odcs_arrow_parity(target, disk_contract)
    df = pq.read_table(target).to_pandas(types_mapper=pd.ArrowDtype)
    assert_entity_grain_pii_clean(df, entity_grain=ENTITY_GRAIN, context=str(target))
    typed = apply_arrow_schema(df, schema)
    if spec_key == "census_rdo_2027_bef_cd120_sld26":
        _validate_bef_invariants(typed, context=str(target))
    elif spec_key == "bluedown_2020_county_tract_diagnostics":
        _validate_bluedown_invariants(typed, context=str(target))
    elif spec_key == "bluedown_2020_blocks":
        _validate_bluedown_blocks_invariants(typed, context=str(target))
    else:
        _validate_ppmf_canary_invariants(typed, context=str(target))
    return typed


def load_census_rdo_2027_bef(
    path: Path, *, verify_receipt: bool = True, verify_odcs: bool = True
) -> pd.DataFrame:
    """Load and verify `census_rdo_2027_bef_cd120_sld26` Parquet fail-closed."""
    return _load_table(
        path,
        spec_key="census_rdo_2027_bef_cd120_sld26",
        verify_receipt=verify_receipt,
        verify_odcs=verify_odcs,
    )


def load_bluedown_diagnostics(
    path: Path, *, verify_receipt: bool = True, verify_odcs: bool = True
) -> pd.DataFrame:
    """Load and verify `bluedown_2020_county_tract_diagnostics` Parquet fail-closed."""
    return _load_table(
        path,
        spec_key="bluedown_2020_county_tract_diagnostics",
        verify_receipt=verify_receipt,
        verify_odcs=verify_odcs,
    )


def load_bluedown_blocks(
    path: Path, *, verify_receipt: bool = True, verify_odcs: bool = True
) -> pd.DataFrame:
    """Load and verify `bluedown_2020_blocks` Parquet fail-closed."""
    return _load_table(
        path,
        spec_key="bluedown_2020_blocks",
        verify_receipt=verify_receipt,
        verify_odcs=verify_odcs,
    )


def load_das_ppmf_replicate_canary(
    path: Path, *, verify_receipt: bool = True, verify_odcs: bool = True
) -> pd.DataFrame:
    """Load and verify `das_ppmf_replicate_canary` Parquet fail-closed."""
    return _load_table(
        path,
        spec_key="das_ppmf_replicate_canary",
        verify_receipt=verify_receipt,
        verify_odcs=verify_odcs,
    )


def run_das_bluedown_crosswalk(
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
            f"Missing Tier C DAS/BlueDown crosswalk directory {in_root}. "
            "Run scripts/dreams/precinct_rdh/build_das_bluedown_bef.py first."
        )

    cpaths.external_dir.mkdir(parents=True, exist_ok=True)
    summary: dict[str, Any] = {
        "connector": CONNECTOR_NAME,
        "tier": CONNECTOR_TIER,
        "tables": {},
    }

    for fname, loader in (
        ("census_rdo_2027_bef_cd120_sld26.parquet", load_census_rdo_2027_bef),
        ("bluedown_2020_county_tract_diagnostics.parquet", load_bluedown_diagnostics),
        ("bluedown_2020_blocks.parquet", load_bluedown_blocks),
        ("das_ppmf_replicate_canary.parquet", load_das_ppmf_replicate_canary),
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
        st_col = "State_Abbr" if "State_Abbr" in df.columns else "state_fips"
        summary["tables"][src_file.stem] = {
            "rows": int(len(df)),
            "states": sorted(df[st_col].dropna().astype(str).unique().tolist()),
        }
        logger.info(f"Verified Tier C {src_file.stem}: {len(df):,} rows")

    return summary


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Verify and stage Tier C Census RDO 2027 BEF, BlueDown, and PPMF Parquets."
    )
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument("--source-dir", type=Path, default=None)
    parser.add_argument("--skip-downloads", action="store_true", default=True)
    args = parser.parse_args(list(argv) if argv is not None else None)
    res = run_das_bluedown_crosswalk(
        data_dir=args.data_dir,
        source_dir=args.source_dir,
        skip_downloads=args.skip_downloads,
    )
    print(json.dumps(res, indent=2, sort_keys=True))
    return 0


__all__ = [
    "BLUEDOWN_ARCHIVE_URL",
    "BLUEDOWN_BLOCKS_COLUMNS",
    "BLUEDOWN_BLOCKS_SCHEMA",
    "BLUEDOWN_COUNTY_TRACT_COLUMNS",
    "BLUEDOWN_COUNTY_TRACT_DIAGNOSTICS_SCHEMA",
    "BLUEDOWN_DATAVERSE_DOI",
    "CENSUS_AWS_PPMF_BASE_URL",
    "CENSUS_RDO_2027_BEF_COLUMNS",
    "CENSUS_RDO_2027_BEF_SCHEMA",
    "CENSUS_RDO_2027_CD120_URL",
    "CENSUS_RDO_2027_SLDL26_URL",
    "CENSUS_RDO_2027_SLDU26_URL",
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "DAS_PPMF_REPLICATE_CANARY_COLUMNS",
    "DAS_PPMF_REPLICATE_CANARY_SCHEMA",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "RACE_TAXONOMY_VINTAGE_OMB_1997",
    "VALID_BLUEDOWN_GEO_LEVELS",
    "VALID_PPMF_GEO_LEVELS",
    "build_das_bluedown_odcs_contracts",
    "load_bluedown_blocks",
    "load_bluedown_diagnostics",
    "load_census_rdo_2027_bef",
    "load_das_ppmf_replicate_canary",
    "run_das_bluedown_crosswalk",
    "write_bluedown_blocks",
    "write_bluedown_diagnostics",
    "write_census_rdo_2027_bef",
    "write_das_ppmf_replicate_canary",
]


if __name__ == "__main__":
    raise SystemExit(main())
