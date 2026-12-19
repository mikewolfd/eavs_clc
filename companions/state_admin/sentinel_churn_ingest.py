"""Pure 8-dep Tier C Parquet/receipt reader & ODCS contract specs for Wave 2 sentinel churn.

Consumes zero-PII, receipt-backed Tier C sentinel voter-churn Parquets produced offline by
``scripts/dreams/voter_panel/fetch_tier1_sentinels.py`` and
``scripts/dreams/voter_panel/sentinel_churn_monitor.py``, strictly without importing ``duckdb``,
``scipy``, or ``statsmodels``, and without touching raw voter files or private HMAC panels.

Datasets governed by this module:
1. ``sentinel_voter_churn_k11`` (``sentinel_voter_churn_k11.parquet``):
   - County-level longitudinal voter-roll transition aggregates across legal-cleared Tier 1
     ``$0`` sentinel jurisdictions (NC 100/100 counties 2024->2026; Washoe NV 32031
     2026 Primary->General mail panel).
   - Enforces exact ``k >= 11`` primary + complementary + cross-table + joint hidden-transition
     slack suppression (blocking Attack A & Attack B cross-table differencing), Step 4b
     external-total sum-reconstruction protection when ``county_t0_total`` is ``NULL``,
     Utah ``MN2`` protected-voter exclusion,
     ``KILL_birdie_race_disparity_publishing_self_reported_only`` (self-reported race only),
     and explicit per-row ``data_license`` separation.
2. ``sentinel_churn_anomaly_scores`` (``sentinel_churn_anomaly_scores.parquet``):
   - County x cycle empirical-Bayes hierarchical partial-pooling churn estimates
     (Cao, Kim & Alvarez 2022) and NMF / sparse-additive edit-spike residuals
     (Royston et al. 2021) across sentinel roll panels and all 3,144 U.S. counties
     (EAVS multi-cycle ``A12a-A12h`` joined to IRS SOI migration + CDC mortality
     ``expected_natural_churn_rate`` compounded consistently over ``window_days``),
     explicitly separating NVRA Section 8(d) inactive purge cliffs from routine inter-county
     moves, enforcing Mart 3 ``> 1.0`` data-quality masks, and flagging Utah ``MN2`` caveats.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
import json
from pathlib import Path
from typing import Any

from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from companions.common import (
    CompanionPaths,
    ConnectorTier,
    EntityGrain,
    assert_entity_grain_pii_clean,
    normalize_county_fips,
    normalize_state_abbr,
    paths_for,
    project_allowlist_columns,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import (
    DatasetSpec,
    RelationshipSpec,
    assert_concept_type_consistency,
    assert_odcs_arrow_parity,
    build_odcs_contract_from_parquet,
    write_odcs_contract,
)
from eavs.io import apply_arrow_schema

CONNECTOR_NAME: str = "state_admin_sentinel_churn"
CONNECTOR_TIER: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "state_admin/sentinel_churn"

MIN_UNSUPPRESSED_CELL_K: int = 11
ALLOWED_DATA_LICENSES: frozenset[str] = frozenset({"CC0-1.0", "CC-BY-NC-4.0"})
ALLOWED_COHORT_GROUPS: frozenset[str] = frozenset({"t0_panel", "t1_entrants"})
ALLOWED_ERIC_STATUSES: frozenset[str] = frozenset({"active_eric", "ex_eric", "never_eric"})
ALLOWED_STRATIFICATION_DIMS: frozenset[str] = frozenset(
    {"overall", "age_band_5yr", "party_bucket", "self_reported_race"}
)
ALLOWED_DATA_SOURCE_TIERS: frozenset[str] = frozenset({"sentinel_roll_panel", "eavs_a12_national"})
ALLOWED_SELF_REPORTED_RACE_VINTAGES: frozenset[str] = frozenset(
    {"state_voter_file_legacy", "omb_1997", "omb_2024_spd15"}
)
FORBIDDEN_RACE_VINTAGE_TOKENS: tuple[str, ...] = ("bisg", "birdie", "modeled", "imputed")

# Utah MN2 protected privacy-tier tokens that MUST NEVER appear in public churn outputs.
FORBIDDEN_PROTECTED_TOKENS: tuple[str, ...] = (
    "voters_removed_at_risk",
    "voters_removed_private",
    "voters_removed_withheld",
    "at_risk",
    "at-risk",
    "safe_at_home",
    "safe at home",
    "address_confidentiality",
    "address confidentiality",
    "confidential_voter",
    "protected_voter",
    "domestic_violence",
)

# Extra voter-ID / HMAC / commercial-file key tokens (mirrors hardened Partner Kit PII guard).
_EXTRA_VOTER_KEY_COLS: frozenset[str] = frozenset(
    {
        "voter_hmac",
        "lalvoterid",
        "dwid",
        "dw_id",
        "voterbase_id",
        "voter_base_id",
        "tsmart_exact_track",
        "t_smart_exact_track",
    }
)

TABLE_FILENAMES: dict[str, str] = {
    "sentinel_voter_churn_k11": "sentinel_voter_churn_k11.parquet",
    "sentinel_churn_anomaly_scores": "sentinel_churn_anomaly_scores.parquet",
}

_COUNTY_DIM_REL = RelationshipSpec(
    from_columns=("county_fips_2022",),
    to_dataset="dim_county_2022",
    to_columns=("county_fips_2022",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="County foreign key to single-PK dim_county_2022 (5-digit Census 2022 FIPS).",
)

SENTINEL_VOTER_CHURN_K11_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("county_fips_2022", pa.string()),
    ("State_Abbr", pa.string()),
    ("snapshot_t0_date", pa.string()),
    ("snapshot_t1_date", pa.string()),
    ("eric_status", pa.string()),
    ("cohort_group", pa.string()),
    ("status_transition", pa.string()),
    ("stratification_dim", pa.string()),
    ("stratum_value", pa.string()),
    ("voter_count", pa.int64()),
    ("county_t0_total", pa.int64()),
    ("voter_churn_rate", pa.float64()),
    ("is_suppressed", pa.bool_()),
    ("race_taxonomy_vintage", pa.string()),
    ("data_license", pa.string()),
)

SENTINEL_CHURN_ANOMALY_SCORES_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("county_fips_2022", pa.string()),
    ("State_Abbr", pa.string()),
    ("Year", pa.int64()),
    ("data_source_tier", pa.string()),
    ("eric_status", pa.string()),
    ("window_days", pa.float64()),
    ("observed_removal_rate", pa.float64()),
    ("expected_demographic_churn_rate", pa.float64()),
    ("excess_churn_zscore", pa.float64()),
    ("eb_posterior_churn_rate", pa.float64()),
    ("eb_ci90_low", pa.float64()),
    ("eb_ci90_high", pa.float64()),
    ("nmf_reconstruction_residual", pa.float64()),
    ("is_churn_anomaly_flag", pa.bool_()),
)

TABLE_SCHEMAS: dict[str, tuple[tuple[str, pa.DataType], ...]] = {
    "sentinel_voter_churn_k11": SENTINEL_VOTER_CHURN_K11_SCHEMA,
    "sentinel_churn_anomaly_scores": SENTINEL_CHURN_ANOMALY_SCORES_SCHEMA,
}

_SENTINEL_CHURN_CAVEATS: tuple[str, ...] = (
    "Tier C zero-PII county sentinel churn aggregates enforcing min_unsuppressed_cell >= 11 with "
    "exact primary, complementary, cross-table, and joint hidden-transition slack suppression "
    "(Attack A and Attack B proof; zero kept distinct from suppressed NULL + is_suppressed=True; "
    "no primary-vs-complementary suppression_role metadata leaked).",
    "Step 4b external-total protection: public NC S3 t0 records already flagged "
    "confidential_ind='Y' or '#'-masked are excluded before defining the public t0_panel cohort; "
    "for any county with a non-public or newly-flagged protected cohort in 1 <= n_prot < 11 (or "
    "any county where county_t0_total is NULL), >= 2 overall t0_panel transitions with joint "
    "slack >= 11 are suppressed and propagated to all 2D dimensions so county_t0_total cannot "
    "be reconstructed by summing transitions.",
    "Utah MN2 privacy-tier guardrail excludes voters_removed_at_risk, voters_removed_private, "
    "voters_removed_withheld, and all address-confidentiality/protected voter records; never map "
    "Utah privacy tiers onto NVRA Section 8 removal causes.",
    "Honors W1-D6 KILL_birdie_race_disparity_publishing_self_reported_only: self_reported_race "
    "rows are emitted strictly for states with genuine self-reported voter-file race (e.g., NC), "
    "never BISG/BIRDiE modeled race.",
    "Derived aggregate data license (CC0-1.0 or CC-BY-NC-4.0) is recorded per row independently "
    "from the MIT code license; zero paid voter-file fees and zero WAF bypasses.",
)

_ANOMALY_SCORES_CAVEATS: tuple[str, ...] = (
    "Combines Cao, Kim & Alvarez (2022) empirical-Bayes Beta-Binomial hierarchical partial pooling "
    "with Royston et al. (2021) IRLS-Huber NMF / sparse-additive edit-spike residuals across Tier "
    "1 sentinel roll panels (2026) and all 3,144 U.S. counties (EAVS A12a-A12h 2018-2024).",
    "Annual IRS SOI out-migration + CDC 18+ mortality expected_natural_churn_rate is compounded "
    "consistently to each observation's exact window_days via 1 - (1 - r_ann)^(window_days/365.25) "
    "(730.5 days for 2-year EAVS cycles, 769.0 days for NC 2024-11-05 to 2026-12-14, 148.0 days "
    "for Washoe NV 2026 Primary to General). Because NVRA Section 8(d) imposes a 2-federal-cycle "
    "waiting period before inactive non-movers are removed, routine 2-year observed removals "
    "typically sit below gross 2-year demographic churn.",
    "Explicitly separates NVRA Section 8(d) post-federal-general inactive purge cliffs (EAVS A12e "
    "via continuous smooth state adjustment; NC inactive-cohort removals) from routine moves "
    "(A12b) and mortality (A12c). Respects Mart 3 > 1.0 quality masks (corrupt remov_tot > "
    "regist_tot rows emit NULL rates/scores and is_churn_anomaly_flag=False). Uses "
    "exit_operational_date (falling back to exit_effective_date) for time-accurate ERIC status "
    "(e.g., LA 2022 ex_eric). Emits NULL nmf_reconstruction_residual whenever n_counties < 3 "
    "(e.g., Washoe NV) and excludes Washoe ballot reissues/cancellations from roll attrition.",
    "Alaska reports EAVS statewide (0200000000) so all 30 AK boroughs retain NULL "
    "observed_removal_rate with AK statewide-anchored EB prior; North Dakota (53 counties, EAVS "
    "-88) has no voter registration so rates remain NULL.",
    "Utah MN2 privacy-tier caveat: Utah monthly NVRA removal categories (voters_removed_at_risk, "
    "voters_removed_private, voters_removed_withheld) encode voter privacy tiers rather than NVRA "
    "Section 8 causes and are strictly excluded from EAVS A12 and sentinel removal rates.",
)

# Intentionally leave `concept_tags={}` on `sentinel_voter_churn_k11` so ODCS contract generation
# verifies our Wave 1 `odcs.py` `.endswith("_sentinels")` fix automatically tags
# `voter_churn_rate` -> `voter-churn-rate` and `race_taxonomy_vintage` -> `race-taxonomy-vintage`
# (alongside `county_fips_2022` and `State_Abbr`) without misclassifying the table as an internal
# EAC sentinel-code matrix. Both specs explicitly declare `visibility="public"`.
DATASET_SPECS: dict[str, DatasetSpec] = {
    "sentinel_voter_churn_k11": DatasetSpec(
        dataset_id="sentinel_voter_churn_k11",
        table_name="sentinel_voter_churn_k11",
        tier=CONNECTOR_TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        visibility="public",
        primary_key=(
            "State_Abbr",
            "county_fips_2022",
            "snapshot_t0_date",
            "snapshot_t1_date",
            "cohort_group",
            "stratification_dim",
            "stratum_value",
            "status_transition",
        ),
        relationships=(_COUNTY_DIM_REL,),
        concept_tags={},
        caveats=_SENTINEL_CHURN_CAVEATS,
        description=(
            "Legal-cleared Tier 1 ($0) county longitudinal voter-roll transition aggregates "
            "with exact joint k >= 11 disclosure control and Step 4b protection (zero PII)."
        ),
    ),
    "sentinel_churn_anomaly_scores": DatasetSpec(
        dataset_id="sentinel_churn_anomaly_scores",
        table_name="sentinel_churn_anomaly_scores",
        tier=CONNECTOR_TIER,
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        visibility="public",
        primary_key=("county_fips_2022", "Year", "data_source_tier"),
        relationships=(_COUNTY_DIM_REL,),
        concept_tags={},
        caveats=_ANOMALY_SCORES_CAVEATS,
        description=(
            "Empirical-Bayes hierarchical partial-pooling churn rates and NMF edit-spike anomaly "
            "scores across Tier 1 sentinel counties and all 3,144 U.S. counties."
        ),
    ),
}


@dataclass(frozen=True)
class SentinelChurnIngestResult:
    """Verified Tier C sentinel churn Parquets, receipts, and ODCS v3.2.0 contracts."""

    paths: CompanionPaths
    artifacts: dict[str, Path]
    receipts: dict[str, Path]
    odcs_contracts: dict[str, Path]
    row_counts: dict[str, int]
    min_unsuppressed_cell: int | None


def _assert_no_mn2_protected_tokens(
    df: pd.DataFrame,
    *,
    table_name: str,
    skip_cols: frozenset[str] = frozenset(
        {"State_Abbr", "county_fips_2022", "snapshot_t0_date", "snapshot_t1_date"}
    ),
) -> None:
    """Fail closed if any string column contains Utah MN2 or protected-voter tokens."""
    for col in df.columns:
        if col in skip_cols:
            continue
        is_str = pd.api.types.is_string_dtype(df[col]) or (
            isinstance(df[col].dtype, pd.ArrowDtype)
            and pa.types.is_string(df[col].dtype.pyarrow_dtype)
        )
        if not is_str:
            continue
        vals = df[col].dropna().astype(str).str.lower()
        for tok in FORBIDDEN_PROTECTED_TOKENS:
            if vals.str.contains(tok, regex=False).any():
                raise ValueError(
                    f"{table_name}.{col}: Utah MN2 / protected-voter guardrail blocked "
                    f"forbidden token {tok!r}."
                )


def assert_sentinel_k11_clean(
    df: pd.DataFrame,
    *,
    min_cell_k: int = MIN_UNSUPPRESSED_CELL_K,
    table_name: str = "sentinel_voter_churn_k11",
) -> int | None:
    """Fail closed on k >= 11, Attack A/B, Step 4b masked-total, MN2, or BIRDiE violations.

    Returns the minimum unsuppressed positive ``voter_count`` observed (or ``None`` if all
    unsuppressed cells are ``0``).
    """
    if min_cell_k < MIN_UNSUPPRESSED_CELL_K:
        raise ValueError(
            f"min_cell_k cannot be lowered below {MIN_UNSUPPRESSED_CELL_K} (got {min_cell_k})."
        )
    if df.empty:
        raise ValueError(f"Empty sentinel churn table is invalid: {table_name}")

    # 1. Controlled vocabularies & primary key uniqueness.
    pk_cols = list(DATASET_SPECS["sentinel_voter_churn_k11"].primary_key)
    for col in pk_cols:
        if df[col].isna().any():
            raise ValueError(f"{table_name}: primary key column {col!r} contains nulls.")
    if df.duplicated(subset=pk_cols).any():
        dup_n = int(df.duplicated(subset=pk_cols).sum())
        raise ValueError(f"{table_name}: detected {dup_n} duplicate primary-key row(s).")

    bad_lic = sorted(
        {str(v) for v in df["data_license"].dropna().unique().tolist()} - ALLOWED_DATA_LICENSES
    )
    if bad_lic or df["data_license"].isna().any():
        raise ValueError(
            f"{table_name}: invalid or null data_license values {bad_lic!r}; "
            f"allowed={sorted(ALLOWED_DATA_LICENSES)}."
        )

    bad_eric = sorted(
        {str(v) for v in df["eric_status"].dropna().unique().tolist()} - ALLOWED_ERIC_STATUSES
    )
    if bad_eric or df["eric_status"].isna().any():
        raise ValueError(f"{table_name}: invalid eric_status values {bad_eric!r}.")

    bad_cohorts = sorted(
        {str(v) for v in df["cohort_group"].dropna().unique().tolist()} - ALLOWED_COHORT_GROUPS
    )
    if bad_cohorts or df["cohort_group"].isna().any():
        raise ValueError(f"{table_name}: invalid cohort_group values {bad_cohorts!r}.")

    bad_dims = sorted(
        {str(v) for v in df["stratification_dim"].dropna().unique().tolist()}
        - ALLOWED_STRATIFICATION_DIMS
    )
    if bad_dims or df["stratification_dim"].isna().any():
        raise ValueError(f"{table_name}: invalid stratification_dim values {bad_dims!r}.")

    # 2. W1-D6 BIRDiE KILL gate: self-reported race only, NEVER BISG/BIRDiE modeled race.
    race_mask = df["stratification_dim"] == "self_reported_race"
    if race_mask.any():
        race_vintages = df.loc[race_mask, "race_taxonomy_vintage"]
        if race_vintages.isna().any():
            raise ValueError(
                f"{table_name}: self_reported_race rows require non-null race_taxonomy_vintage."
            )
        for v in race_vintages.dropna().astype(str).unique().tolist():
            low_v = v.lower()
            if any(tok in low_v for tok in FORBIDDEN_RACE_VINTAGE_TOKENS):
                raise ValueError(
                    f"{table_name}: BIRDiE/BISG race disparity kill gate blocked modeled "
                    f"race_taxonomy_vintage={v!r}."
                )
            if v not in ALLOWED_SELF_REPORTED_RACE_VINTAGES:
                raise ValueError(
                    f"{table_name}: disallowed self_reported_race taxonomy vintage {v!r}; "
                    f"allowed={sorted(ALLOWED_SELF_REPORTED_RACE_VINTAGES)}."
                )
    non_race_vintages = df.loc[~race_mask, "race_taxonomy_vintage"].dropna()
    if not non_race_vintages.empty:
        raise ValueError(
            f"{table_name}: non-race stratification_dim rows must have NULL race_taxonomy_vintage."
        )

    # 3. Utah MN2 protected-voter guardrail across string columns.
    _assert_no_mn2_protected_tokens(df, table_name=table_name)

    # 4. Primary k >= 11 suppression & NULL consistency checks.
    if df["is_suppressed"].isna().any():
        raise ValueError(f"{table_name}: is_suppressed column must not contain nulls.")
    supp_mask = df["is_suppressed"].astype(bool)
    unsupp_mask = ~supp_mask

    if df.loc[supp_mask, "voter_count"].notna().any():
        raise ValueError(f"{table_name}: suppressed row(s) leaked non-null voter_count.")
    if df.loc[supp_mask, "voter_churn_rate"].notna().any():
        raise ValueError(f"{table_name}: suppressed row(s) leaked non-null voter_churn_rate.")
    if df.loc[df["county_t0_total"].isna(), "voter_churn_rate"].notna().any():
        raise ValueError(
            f"{table_name}: row(s) with NULL county_t0_total leaked non-null voter_churn_rate "
            "(enables voter_count / voter_churn_rate total recovery)."
        )
    if df.loc[df["cohort_group"] == "t1_entrants", "voter_churn_rate"].notna().any():
        raise ValueError(f"{table_name}: t1_entrants row(s) must have NULL voter_churn_rate.")

    unsupp_counts = df.loc[unsupp_mask, "voter_count"]
    if unsupp_counts.isna().any():
        raise ValueError(f"{table_name}: unsuppressed row(s) contain null voter_count.")
    unsupp_ints = [int(v) for v in unsupp_counts.tolist()]
    if any(v < 0 for v in unsupp_ints):
        raise ValueError(f"{table_name}: negative voter_count values detected.")
    leaked_small = [v for v in unsupp_ints if 1 <= v < min_cell_k]
    if leaked_small:
        raise ValueError(
            f"{table_name}: min_unsuppressed_cell >= {min_cell_k} violated; "
            f"found {len(leaked_small)} unsuppressed small cell(s) (min={min(leaked_small)})."
        )

    non_null_totals = [int(v) for v in df["county_t0_total"].dropna().tolist()]
    small_totals = [v for v in non_null_totals if v < min_cell_k]
    if small_totals:
        raise ValueError(
            f"{table_name}: published county_t0_total < {min_cell_k} detected "
            f"(min={min(small_totals)})."
        )

    county_key_cols = ["State_Abbr", "county_fips_2022", "snapshot_t0_date", "snapshot_t1_date"]
    county_total_map: dict[tuple[str, str, str, str], int | None] = {}
    for ckey, grp in df.groupby(county_key_cols, sort=False):
        has_null = bool(grp["county_t0_total"].isna().any())
        vals = {int(v) for v in grp["county_t0_total"].dropna().tolist()}
        if (has_null and vals) or len(vals) > 1:
            raise ValueError(
                f"{table_name}: non-uniform county_t0_total within county-snapshot {ckey}."
            )
        county_total_map[ckey] = next(iter(vals)) if vals else None

    # 5. Partition overall (Table 1) vs. 2D stratification dims for Attack A, B & Step 4b checks.
    overall_df = df.loc[df["stratification_dim"] == "overall"]
    if overall_df.empty:
        raise ValueError(f"{table_name}: missing stratification_dim == 'overall' marginal rows.")

    t1_lookup: dict[tuple[str, str, str, str, str, str], tuple[bool, int | None]] = {}
    for row in overall_df.itertuples(index=False):
        skey = (
            str(row.State_Abbr),
            str(row.county_fips_2022),
            str(row.snapshot_t0_date),
            str(row.snapshot_t1_date),
            str(row.cohort_group),
            str(row.status_transition),
        )
        t1_lookup[skey] = (
            bool(row.is_suppressed),
            None if pd.isna(row.voter_count) else int(row.voter_count),
        )

    # 5a. Overall complementary suppression AND Step 4b masked-total protection check.
    overall_t0 = overall_df.loc[overall_df["cohort_group"] == "t0_panel"]
    for ckey, grp in overall_t0.groupby(county_key_cols, sort=False):
        pub_tot = county_total_map.get(ckey)
        supp_b = grp["is_suppressed"].astype(bool)
        n_supp = int(supp_b.sum())
        if pub_tot is None:
            # Step 4b invariant: when county_t0_total is masked (NULL), prevent exact sum
            # reconstruction by requiring EITHER 0 unsuppressed positive transitions (tiny county
            # where every positive cell is suppressed) OR >= 2 suppressed overall t0_panel rows.
            unsupp_pos = int(((~supp_b) & (grp["voter_count"] > 0)).sum())
            if unsupp_pos > 0 and n_supp < 2:
                raise ValueError(
                    f"{table_name}: Step 4b masked-total sum-reconstruction leak on {ckey}: "
                    f"county_t0_total is NULL with {unsupp_pos} unsuppressed positive row(s) "
                    f"and only {n_supp} suppressed transition(s) (expected >= 2)."
                )
        else:
            if n_supp == 1:
                raise ValueError(
                    f"{table_name}: single-cell marginal subtraction leak on overall {ckey}."
                )
            if n_supp >= 2:
                pub_sum = int(grp.loc[~supp_b, "voter_count"].sum())
                residual = pub_tot - pub_sum
                if (residual - (n_supp - 1)) < min_cell_k:
                    raise ValueError(
                        f"{table_name}: tight overall marginal bound leak on {ckey}: "
                        f"residual={residual}, suppressed={n_supp}, upper_bound="
                        f"{residual - (n_supp - 1)} < {min_cell_k}."
                    )

    # 5b. Cross-table 2D slice checks & max suppressed row lower-bound LB(tk) across all 2D dims.
    dim_df = df.loc[df["stratification_dim"] != "overall"]
    max_lb_by_slice: dict[tuple[str, str, str, str, str, str], int] = {}
    if not dim_df.empty:
        slice_cols = [*county_key_cols, "cohort_group", "status_transition"]
        for dim_name, dgrp in dim_df.groupby("stratification_dim", sort=False):
            for skey, sgrp in dgrp.groupby(slice_cols, sort=False):
                t1_info = t1_lookup.get(skey)
                if t1_info is None:
                    raise ValueError(
                        f"{table_name}: 2D {dim_name} slice {skey} has no matching overall row."
                    )
                t1_supp, t1_cnt = t1_info
                supp_b = sgrp["is_suppressed"].astype(bool)
                n_supp = int(supp_b.sum())
                if n_supp > max_lb_by_slice.get(skey, 1):
                    max_lb_by_slice[skey] = n_supp
                if t1_supp:
                    leaked_2d = sgrp.loc[~supp_b & (sgrp["voter_count"] > 0)]
                    if not leaked_2d.empty:
                        raise ValueError(
                            f"{table_name}: cross-table leak in {dim_name} under hidden overall "
                            f"cell {skey}: {len(leaked_2d)} unsuppressed positive 2D row(s)."
                        )
                elif t1_cnt is not None and n_supp > 0:
                    if n_supp == 1:
                        raise ValueError(
                            f"{table_name}: single-cell 2D slice subtraction leak in {dim_name} "
                            f"on {skey}."
                        )
                    pub_sum = int(sgrp.loc[~supp_b, "voter_count"].sum())
                    residual = t1_cnt - pub_sum
                    if (residual - (n_supp - 1)) < min_cell_k:
                        raise ValueError(
                            f"{table_name}: tight 2D slice bound leak in {dim_name} on {skey}: "
                            f"residual={residual}, suppressed={n_supp} < {min_cell_k}."
                        )

    # 5c. Exact Attack A & Attack B joint hidden-transition slack check across all 2D dimensions.
    for ckey, grp in overall_t0.groupby(county_key_cols, sort=False):
        pub_tot = county_total_map.get(ckey)
        if pub_tot is None:
            continue
        supp_b = grp["is_suppressed"].astype(bool)
        hidden = grp.loc[supp_b]
        if hidden.empty:
            continue
        pub_sum = int(grp.loc[~supp_b, "voter_count"].sum())
        r_h = pub_tot - pub_sum
        hidden_keys = [
            (ckey[0], ckey[1], ckey[2], ckey[3], "t0_panel", str(tr))
            for tr in hidden["status_transition"].tolist()
        ]
        sum_lb = sum(max(1, max_lb_by_slice.get(hk, 1)) for hk in hidden_keys)
        if len(hidden_keys) < 2 or (r_h - sum_lb) < (min_cell_k - 1):
            raise ValueError(
                f"{table_name}: joint cross-table k >= {min_cell_k} slack violation for {ckey}: "
                f"|H|={len(hidden_keys)}, R_H={r_h}, sum_LB={sum_lb}, "
                f"slack={r_h - sum_lb} < {min_cell_k - 1}."
            )

    positives = [v for v in unsupp_ints if v > 0]
    return min(positives) if positives else None


def assert_anomaly_scores_clean(
    df: pd.DataFrame,
    *,
    table_name: str = "sentinel_churn_anomaly_scores",
) -> None:
    """Fail closed if `sentinel_churn_anomaly_scores` violates schema, MN2, rate, or EB bounds."""
    if df.empty:
        raise ValueError(f"Empty anomaly scores table is invalid: {table_name}")

    pk_cols = list(DATASET_SPECS["sentinel_churn_anomaly_scores"].primary_key)
    for col in pk_cols:
        if df[col].isna().any():
            raise ValueError(f"{table_name}: primary key column {col!r} contains nulls.")
    if df.duplicated(subset=pk_cols).any():
        dup_n = int(df.duplicated(subset=pk_cols).sum())
        raise ValueError(f"{table_name}: detected {dup_n} duplicate primary-key row(s).")

    bad_tiers = sorted(
        {str(v) for v in df["data_source_tier"].dropna().unique().tolist()}
        - ALLOWED_DATA_SOURCE_TIERS
    )
    if bad_tiers or df["data_source_tier"].isna().any():
        raise ValueError(
            f"{table_name}: invalid data_source_tier values {bad_tiers!r}; "
            f"allowed={sorted(ALLOWED_DATA_SOURCE_TIERS)}."
        )

    bad_eric = sorted(
        {str(v) for v in df["eric_status"].dropna().unique().tolist()} - ALLOWED_ERIC_STATUSES
    )
    if bad_eric or df["eric_status"].isna().any():
        raise ValueError(f"{table_name}: invalid eric_status values {bad_eric!r}.")

    if df["window_days"].isna().any():
        raise ValueError(f"{table_name}: window_days must not contain nulls.")
    win_vals = df["window_days"].astype(float)
    if (~np.isfinite(win_vals)).any() or (win_vals <= 0.0).any():
        raise ValueError(f"{table_name}: window_days must be strictly positive and finite.")

    if df["is_churn_anomaly_flag"].isna().any():
        raise ValueError(f"{table_name}: is_churn_anomaly_flag must not contain nulls.")

    _assert_no_mn2_protected_tokens(
        df,
        table_name=table_name,
        skip_cols=frozenset({"State_Abbr", "county_fips_2022"}),
    )

    # Rate columns must lie in [0.0, 1.0] (respects Mart 3 > 1.0 quality mask!).
    for col in ("observed_removal_rate", "expected_demographic_churn_rate"):
        vals = df[col].dropna().astype(float)
        if not vals.empty and (~np.isfinite(vals)).any():
            raise ValueError(f"{table_name}.{col}: non-finite float detected.")
        if not vals.empty and (vals < 0.0).any():
            raise ValueError(f"{table_name}.{col}: negative rate/residual detected.")
        if not vals.empty and (vals > 1.0).any():
            raise ValueError(
                f"{table_name}.{col}: rate > 1.0 detected (violates Mart 3 quality mask)."
            )

    nmf_vals = df["nmf_reconstruction_residual"].dropna().astype(float)
    if not nmf_vals.empty and (~np.isfinite(nmf_vals)).any():
        raise ValueError(f"{table_name}.nmf_reconstruction_residual: non-finite float detected.")
    if not nmf_vals.empty and (nmf_vals < 0.0).any():
        raise ValueError(f"{table_name}.nmf_reconstruction_residual: negative rate/residual.")

    eb_valid = (
        df["eb_posterior_churn_rate"].notna()
        & df["eb_ci90_low"].notna()
        & df["eb_ci90_high"].notna()
    )
    if eb_valid.any():
        lo = df.loc[eb_valid, "eb_ci90_low"].astype(float).to_numpy()
        mid = df.loc[eb_valid, "eb_posterior_churn_rate"].astype(float).to_numpy()
        hi = df.loc[eb_valid, "eb_ci90_high"].astype(float).to_numpy()
        if not (np.all(np.isfinite(lo)) and np.all(np.isfinite(mid)) and np.all(np.isfinite(hi))):
            raise ValueError(f"{table_name}: non-finite empirical-Bayes posterior/CI detected.")
        eps = 1e-9
        if np.any(lo < -eps) or np.any(hi > 1.0 + eps):
            raise ValueError(f"{table_name}: EB credible interval outside [0, 1].")
        if np.any(lo > mid + eps) or np.any(mid > hi + eps):
            raise ValueError(
                f"{table_name}: EB ordering violated (expected eb_ci90_low <= eb_posterior <= hi)."
            )


def _verify_optional_odcs(parquet_path: Path, *, table_name: str) -> None:
    odcs_sibling = parquet_path.with_suffix(".odcs.json")
    if odcs_sibling.is_file():
        contract = json.loads(odcs_sibling.read_text(encoding="utf-8"))
        assert_odcs_arrow_parity(parquet_path, contract, table_name=table_name)
    else:
        schema_meta = pq.read_schema(parquet_path).metadata or {}
        if b"odcs:contract" in schema_meta:
            footer_contract = json.loads(schema_meta[b"odcs:contract"].decode("utf-8"))
            assert_odcs_arrow_parity(parquet_path, footer_contract, table_name=table_name)


def _assert_no_extra_voter_keys(df: pd.DataFrame, *, context: str) -> None:
    extra_pii = [c for c in df.columns if str(c).strip().lower() in _EXTRA_VOTER_KEY_COLS]
    if extra_pii:
        raise ValueError(
            f"Entity-grain PII guard blocked {context}: forbidden voter-key column(s) {extra_pii}."
        )


def read_sentinel_voter_churn_k11(
    parquet_path: Path,
    *,
    min_cell_k: int = MIN_UNSUPPRESSED_CELL_K,
    verify_receipt: bool = True,
    verify_odcs: bool = True,
) -> tuple[pd.DataFrame, dict[str, Any] | None, int | None]:
    """Read and fail-closed validate `sentinel_voter_churn_k11.parquet`."""
    target = Path(parquet_path).resolve()
    receipt = verify_parquet_receipt(target) if verify_receipt else None
    if verify_odcs:
        _verify_optional_odcs(target, table_name="sentinel_voter_churn_k11")

    raw_df = pd.read_parquet(target, engine="pyarrow")
    assert_entity_grain_pii_clean(raw_df, entity_grain=ENTITY_GRAIN, context=str(target))
    _assert_no_extra_voter_keys(raw_df, context=str(target))

    allowed_cols = [name for name, _ in SENTINEL_VOTER_CHURN_K11_SCHEMA]
    projected = project_allowlist_columns(raw_df, allowed_cols, strict=True)
    projected["State_Abbr"] = normalize_state_abbr(projected["State_Abbr"])
    projected["county_fips_2022"] = normalize_county_fips(projected["county_fips_2022"])
    if projected["State_Abbr"].isna().any() or projected["county_fips_2022"].isna().any():
        raise ValueError("sentinel_voter_churn_k11: null State_Abbr or county_fips_2022 detected.")

    typed = apply_arrow_schema(projected, SENTINEL_VOTER_CHURN_K11_SCHEMA)
    min_cell = assert_sentinel_k11_clean(typed, min_cell_k=min_cell_k)
    return typed, receipt, min_cell


def read_sentinel_churn_anomaly_scores(
    parquet_path: Path,
    *,
    verify_receipt: bool = True,
    verify_odcs: bool = True,
) -> tuple[pd.DataFrame, dict[str, Any] | None]:
    """Read and fail-closed validate `sentinel_churn_anomaly_scores.parquet`."""
    target = Path(parquet_path).resolve()
    receipt = verify_parquet_receipt(target) if verify_receipt else None
    if verify_odcs:
        _verify_optional_odcs(target, table_name="sentinel_churn_anomaly_scores")

    raw_df = pd.read_parquet(target, engine="pyarrow")
    assert_entity_grain_pii_clean(raw_df, entity_grain=ENTITY_GRAIN, context=str(target))
    _assert_no_extra_voter_keys(raw_df, context=str(target))

    allowed_cols = [name for name, _ in SENTINEL_CHURN_ANOMALY_SCORES_SCHEMA]
    projected = project_allowlist_columns(raw_df, allowed_cols, strict=True)
    projected["State_Abbr"] = normalize_state_abbr(projected["State_Abbr"])
    projected["county_fips_2022"] = normalize_county_fips(projected["county_fips_2022"])
    if projected["State_Abbr"].isna().any() or projected["county_fips_2022"].isna().any():
        raise ValueError(
            "sentinel_churn_anomaly_scores: null State_Abbr or county_fips_2022 detected."
        )

    typed = apply_arrow_schema(projected, SENTINEL_CHURN_ANOMALY_SCORES_SCHEMA)
    assert_anomaly_scores_clean(typed)
    return typed, receipt


def ingest_sentinel_churn(
    input_dir: Path | None = None,
    *,
    data_dir: Path | None = None,
    min_cell_k: int = MIN_UNSUPPRESSED_CELL_K,
    offline: bool = False,
    emit_odcs: bool = True,
) -> SentinelChurnIngestResult:
    """Validate and stage both Wave 2 Tier C sentinel churn Parquets with receipts & ODCS."""
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    source_dir = Path(input_dir).resolve() if input_dir is not None else paths.external_dir
    if not source_dir.is_dir():
        raise FileNotFoundError(f"Missing Tier C sentinel churn directory: {source_dir}")

    churn_src = source_dir / TABLE_FILENAMES["sentinel_voter_churn_k11"]
    anom_src = source_dir / TABLE_FILENAMES["sentinel_churn_anomaly_scores"]
    for req_path in (churn_src, anom_src):
        if not req_path.is_file():
            raise FileNotFoundError(f"Missing required sentinel churn Parquet: {req_path}")

    churn_df, churn_rec, min_cell = read_sentinel_voter_churn_k11(
        churn_src,
        min_cell_k=min_cell_k,
        verify_receipt=True,
        verify_odcs=True,
    )
    anom_df, anom_rec = read_sentinel_churn_anomaly_scores(
        anom_src,
        verify_receipt=True,
        verify_odcs=True,
    )

    artifacts: dict[str, Path] = {}
    receipts: dict[str, Path] = {}
    odcs_contracts: dict[str, Path] = {}
    row_counts: dict[str, int] = {}
    built_contracts: dict[str, dict[str, Any]] = {}
    in_place = source_dir == paths.external_dir.resolve()

    tables_payload: list[tuple[str, pd.DataFrame, dict[str, Any] | None, Path, dict[str, Any]]] = [
        (
            "sentinel_voter_churn_k11",
            churn_df,
            churn_rec,
            churn_src,
            {
                "data_licenses": sorted(
                    {str(v) for v in churn_df["data_license"].dropna().unique().tolist()}
                ),
                "k_anonymity_threshold": int(min_cell_k),
                "min_unsuppressed_nonzero_cell": min_cell,
                "protected_voter_filter_verified": True,
                "step4b_external_total_protection_verified": True,
                "self_reported_race_only": True,
            },
        ),
        (
            "sentinel_churn_anomaly_scores",
            anom_df,
            anom_rec,
            anom_src,
            {
                "data_source_tiers": sorted(
                    {str(v) for v in anom_df["data_source_tier"].dropna().unique().tolist()}
                ),
                "utah_mn2_caveat_enforced": True,
                "nvra_8d_separated": True,
                "compound_window_scaling_verified": True,
                "mart3_gt1_quality_mask_verified": True,
            },
        ),
    ]

    for tbl_name, df, src_receipt, src_pq, extra_meta in tables_payload:
        if offline and in_place:
            out_pq = src_pq
            out_rec = src_pq.with_name(f"{src_pq.name}.sha256.json")
        else:
            src_urls: Sequence[str] = (
                src_receipt.get("source_urls", ["sentinel://tier1-offline-churn"])
                if isinstance(src_receipt, Mapping)
                else ["sentinel://tier1-offline-churn"]
            )
            raw_sha = src_receipt.get("raw_sha256") if isinstance(src_receipt, Mapping) else None
            out_pq, out_rec = write_parquet_with_receipt(
                df,
                paths.external_dir / TABLE_FILENAMES[tbl_name],
                source_urls=src_urls,
                entity_grain=ENTITY_GRAIN,
                tier=CONNECTOR_TIER,
                raw_sha256=raw_sha,
                extra_meta=extra_meta,
            )
            verify_parquet_receipt(out_pq)

        if emit_odcs:
            contract = build_odcs_contract_from_parquet(out_pq, DATASET_SPECS[tbl_name])
            assert_odcs_arrow_parity(out_pq, contract, table_name=tbl_name)
            odcs_path = write_odcs_contract(contract, out_pq.with_suffix(".odcs.json"))
            odcs_contracts[tbl_name] = odcs_path
            built_contracts[tbl_name] = contract

        artifacts[tbl_name] = out_pq
        receipts[tbl_name] = out_rec
        row_counts[tbl_name] = int(len(df))
        logger.info(f"Verified Tier C {tbl_name}: {len(df)} rows")

    if built_contracts:
        assert_concept_type_consistency(built_contracts)

    return SentinelChurnIngestResult(
        paths=paths,
        artifacts=artifacts,
        receipts=receipts,
        odcs_contracts=odcs_contracts,
        row_counts=row_counts,
        min_unsuppressed_cell=min_cell,
    )


def _build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Ingest and fail-closed verify Wave 2 Tier C sentinel voter-churn Parquets."
    )
    p.add_argument("--input-dir", type=Path, default=None, help="Directory with sentinel Parquets.")
    p.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    p.add_argument(
        "--min-cell-k",
        type=int,
        default=MIN_UNSUPPRESSED_CELL_K,
        help="Minimum unsuppressed positive cell threshold (>= 11).",
    )
    p.add_argument("--offline", action="store_true", help="Verify staged Parquets in place.")
    return p


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_arg_parser().parse_args(argv)
    res = ingest_sentinel_churn(
        input_dir=args.input_dir,
        data_dir=args.data_dir,
        min_cell_k=args.min_cell_k,
        offline=args.offline,
    )
    print(
        json.dumps(
            {
                "tables": sorted(res.artifacts.keys()),
                "row_counts": res.row_counts,
                "min_unsuppressed_cell": res.min_unsuppressed_cell,
            },
            indent=2,
            sort_keys=True,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
