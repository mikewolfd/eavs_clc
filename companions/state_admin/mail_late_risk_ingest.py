"""Pure 8-dep Tier C reader, validator, and ODCS v3.2.0 specs for Dream #4A mail late-arrival risk.

Reads and validates the two offline-generated Dream #4A Tier C analytical Parquets:
1. ``mail_lifecycle_late_risk.parquet``: National 3,144-county (50 states + DC, 9/9 CT Planning
   Regions ``09110-09190``, 0 ``^00`` codes) panel combining HUD-weighted USPS SPM ZCTA3/District
   scores, time-aligned USPS S&DC/MPFR/suspended-PO modernization risk tiers, 2026 USPS ZIP
   delivery consolidation, NOAA GHCN election-window storm exposure, observed 7-state
   administrative mail funnels, and honest Leave-One-State-Out (LOSO) late-arrival risk gating
   (NULLing all predicted rates and intervals whenever LOSO MAE > 1.5 pp or R^2 <= 0).
2. ``mail_lifecycle_birdie_disparities_k11.parquet``: Strict ``k >= 11`` primary (including
   binary-complement ``0 < denom - num < 11`` and 100% attribute ``num == denom`` disclosure
   guards) and 3D iterative complementary suppressed county-by-race and state-by-race mail
   rejection and cure disparities computed exclusively from self-reported race ground truth
   (NC, FL, SC), with opaque ``suppression_reason="k11_suppressed"``, explicit ``election_type``
   and ``return_channel_scope``, ``race_taxonomy_vintage="state_voter_file_legacy"``,
   ``lost_votes_understatement_flag=True`` (Meredith et al. 2024 >= 47% caveat), and
   ``birdie_race_free_states_status="gated_on_tract_bg_priors"`` honoring W1-D6's blind oracle
   (-1.52 pp Black-White bias from coarse county Census priors).
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
import os
from pathlib import Path
import re
from typing import Any

from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa

from companions.common import (
    ConnectorTier,
    EntityGrain,
    assert_entity_grain_pii_clean,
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
from companions.state_admin._helpers import (
    FORBIDDEN_PROTECTED_TOKENS as FORBIDDEN_PROTECTED_TOKENS,
)
from companions.state_admin._helpers import (
    assert_no_forbidden_protected_tokens,
    build_state_admin_spec,
    validate_k11_suppression,
)
from eavs.io import apply_arrow_schema, file_sha256

CONNECTOR_NAME: str = "state_admin_mail_late_risk_ingest"
CONNECTOR_TIER: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "state_admin/mail_lifecycle"

LATE_RISK_PARQUET_NAME: str = "mail_lifecycle_late_risk.parquet"
BIRDIE_DISPARITIES_PARQUET_NAME: str = "mail_lifecycle_birdie_disparities_k11.parquet"

K_SUPPRESSION_THRESHOLD: int = 11
NATIONAL_COUNTY_COUNT_2022: int = 3144
BIRDIE_RACE_FREE_STATES_STATUS: str = "gated_on_tract_bg_priors"
RACE_TAXONOMY_VINTAGE_LEGACY: str = "state_voter_file_legacy"

MEREDITH_UNDERSTATEMENT_CAVEAT: str = (
    "Documented mail ballot rejections strictly understate lost mail votes (Meredith et al. 2024 "
    "documented >=47% more lost votes than rejected envelopes in PA 2022 due to unreturned "
    "requested ballots, undeliverable mail, and uncounted late arrivals); "
    "median_send_to_return_days includes voter home holding time and is not pure USPS transit."
)

US_50_STATES_AND_DC: frozenset[str] = frozenset(
    {
        "AL",
        "AK",
        "AZ",
        "AR",
        "CA",
        "CO",
        "CT",
        "DE",
        "DC",
        "FL",
        "GA",
        "HI",
        "ID",
        "IL",
        "IN",
        "IA",
        "KS",
        "KY",
        "LA",
        "ME",
        "MD",
        "MA",
        "MI",
        "MN",
        "MS",
        "MO",
        "MT",
        "NE",
        "NV",
        "NH",
        "NJ",
        "NM",
        "NY",
        "NC",
        "ND",
        "OH",
        "OK",
        "OR",
        "PA",
        "RI",
        "SC",
        "SD",
        "TN",
        "TX",
        "UT",
        "VT",
        "VA",
        "WA",
        "WV",
        "WI",
        "WY",
    }
)

CT_PLANNING_REGION_FIPS: frozenset[str] = frozenset(
    {"09110", "09120", "09130", "09140", "09150", "09160", "09170", "09180", "09190"}
)

VALID_RETURN_CHANNEL_SCOPES: frozenset[str] = frozenset(
    {"mail_only_excl_dropbox_uocava", "all_absentee_county_agg", "dropbox_only", "eavs_usps_only"}
)
VALID_DISPARITY_CHANNEL_SCOPES: frozenset[str] = frozenset(
    {"mail_only_excl_dropbox_uocava", "all_mail_absentee_county_agg"}
)
VALID_ELECTION_TYPES: frozenset[str] = frozenset({"general", "primary"})
VALID_RISK_TIERS: frozenset[str] = frozenset({"low", "elevated", "high", "critical"})
VALID_STORM_TIERS: frozenset[str] = frozenset(
    {"none", "moderate", "severe", "unobserved_no_station"}
)
VALID_OUTCOME_METRICS: frozenset[str] = frozenset(
    {
        "rej_postal_late_rate",
        "rej_signature_mismatch_rate",
        "rej_objective_envelope_rate",
        "cure_completion_rate",
        "late_arrival_t3_t0_share",
        "rej_total_mail_rate",
    }
)
SHARED_REJECTION_BREAKDOWN_METRICS: frozenset[str] = frozenset(
    {
        "rej_postal_late_rate",
        "rej_signature_mismatch_rate",
        "rej_objective_envelope_rate",
    }
)
VALID_RACE_GROUPS: frozenset[str] = frozenset(
    {"white_nh", "black_nh", "hispanic", "asian_nh", "aian_other_nh"}
)
VALID_ESTIMATOR_METHODS: frozenset[str] = frozenset(
    {"self_reported_exact", "birdie_mr_dual_bootstrap", "ebisg_birdie_dual_bootstrap"}
)
# Opaque public suppression tokens: NEVER expose primary vs complementary on disk!
VALID_SUPPRESSION_REASONS: frozenset[str] = frozenset(
    {"none", "k11_suppressed", "birdie_kill_gate_tripped"}
)

_FIPS5_RE = re.compile(r"^\d{5}$")

MAIL_LIFECYCLE_LATE_RISK_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_fips_2020", pa.string()),
        ("county_name", pa.string()),
        ("return_channel_scope", pa.string()),
        ("source_funnel_states", pa.string()),
        ("stage_1_requested_count", pa.int64()),
        ("stage_2_issued_count", pa.int64()),
        ("stage_3_mailed_count", pa.int64()),
        ("stage_4_returned_count", pa.int64()),
        ("stage_5_flagged_defect_count", pa.int64()),
        ("stage_6_cured_or_substituted_count", pa.int64()),
        ("stage_7_counted_count", pa.int64()),
        ("stage_8_unreturned_or_lost_lower_bound", pa.int64()),
        ("rej_postal_late_count", pa.int64()),
        ("rej_signature_mismatch_count", pa.int64()),
        ("rej_objective_envelope_defect_count", pa.int64()),
        ("rej_postal_late_rate", pa.float64()),
        ("rej_signature_mismatch_rate", pa.float64()),
        ("rej_objective_envelope_rate", pa.float64()),
        ("cure_completion_rate", pa.float64()),
        ("first_time_vbm_share", pa.float64()),
        ("arrival_share_t7_to_t0", pa.float64()),
        ("arrival_share_t3_to_t0", pa.float64()),
        ("arrival_share_t1_to_t0", pa.float64()),
        ("arrival_share_post_ed", pa.float64()),
        ("median_send_to_return_days", pa.float64()),
        ("median_postmark_to_receipt_days", pa.float64()),
        ("usps_spm_fcm_on_time_pct", pa.float64()),
        ("usps_spm_em_on_time_pct", pa.float64()),
        ("usps_spm_em_low_volume_share", pa.float64()),
        ("usps_spm_avg_days_to_deliver", pa.float64()),
        ("usps_spm_fcm_native_zcta3_share", pa.float64()),
        ("usps_sdc_active_flag", pa.bool_()),
        ("usps_mpfr_lpc_affected_flag", pa.bool_()),
        ("usps_suspended_po_count", pa.int64()),
        ("usps_zip_consolidated_res_share", pa.float64()),
        ("usps_sdc_zip_res_share", pa.float64()),
        ("postal_delay_risk_tier", pa.string()),
        ("noaa_ev_rainy_day_share", pa.float64()),
        ("noaa_ev_snow_day_share", pa.float64()),
        ("noaa_ev_heavy_precip_days", pa.int64()),
        ("noaa_ev_max_daily_prcp_mm", pa.float64()),
        ("noaa_ev_storm_exposure_tier", pa.string()),
        ("postmark_grace_days", pa.int64()),
        ("predicted_late_rej_share", pa.float64()),
        ("predicted_late_rejection_rate", pa.float64()),
        ("predicted_late_rej_ci90_lo", pa.float64()),
        ("predicted_late_rej_ci90_hi", pa.float64()),
        ("late_risk_model_kill_gate_passed", pa.bool_()),
        ("national_late_imputation_killed", pa.bool_()),
        ("meredith_lost_votes_understate_flag", pa.bool_()),
    ]
)

MAIL_LIFECYCLE_BIRDIE_DISPARITIES_K11_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("election_type", pa.string()),
        ("State_Abbr", pa.string()),
        ("geo_level", pa.string()),
        ("geo_id", pa.string()),
        ("county_fips_2022", pa.string()),
        ("return_channel_scope", pa.string()),
        ("outcome_metric", pa.string()),
        ("race_group", pa.string()),
        ("race_taxonomy_vintage", pa.string()),
        ("estimator_method", pa.string()),
        ("control_for_first_time_vbm", pa.bool_()),
        ("denominator_n", pa.int64()),
        ("numerator_n", pa.float64()),
        ("rate_est", pa.float64()),
        ("rate_se_dual_bootstrap", pa.float64()),
        ("rate_ci95_lo", pa.float64()),
        ("rate_ci95_hi", pa.float64()),
        ("disparity_vs_white_pp", pa.float64()),
        ("disparity_ci95_lo_pp", pa.float64()),
        ("disparity_ci95_hi_pp", pa.float64()),
        ("is_k11_suppressed", pa.bool_()),
        ("suppression_reason", pa.string()),
        ("birdie_validation_mae_pp", pa.float64()),
        ("birdie_race_free_states_status", pa.string()),
        ("lost_votes_understatement_flag", pa.bool_()),
        ("source_dataset_id", pa.string()),
    ]
)

LATE_RISK_ALLOWLIST: tuple[str, ...] = tuple(MAIL_LIFECYCLE_LATE_RISK_SCHEMA.names)
BIRDIE_DISPARITIES_ALLOWLIST: tuple[str, ...] = tuple(
    MAIL_LIFECYCLE_BIRDIE_DISPARITIES_K11_SCHEMA.names
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "mail_lifecycle_late_risk": build_state_admin_spec(
        dataset_id="state_admin_mail_lifecycle_late_risk",
        table_name="mail_lifecycle_late_risk",
        tier="C",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("Year", "State_Abbr", "county_fips_2022", "return_channel_scope"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "Foreign key to single-PK dim_county_2022 across all 3,144 US counties "
                    "(50 states + DC, including CT Planning Regions 09110-09190)."
                ),
            ),
        ),
        concept_tags={
            "Year": "election-year",
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
            "county_fips_2020": "county-fips-2020",
        },
        caveats=(
            "Strictly separates rej_postal_late_count, rej_signature_mismatch_count, and "
            "rej_objective_envelope_defect_count (Shino et al. 2021; Herndon et al. 2025).",
            "median_send_to_return_days includes voter home holding time and MUST NEVER be "
            "interpreted as pure USPS transit time; median_postmark_to_receipt_days is populated "
            "ONLY when true postmark dates exist. arrival_share_t7_to_t0, arrival_share_t3_to_t0, "
            "and arrival_share_t1_to_t0 measure inclusive [ED-7, ED], [ED-3, ED], and [ED-1, ED] "
            "windows computed consistently from daily ballot return dates (NULL if only cumulative "
            "thresholds exist).",
            "Drop Box and UOCAVA returns are excluded from "
            "return_channel_scope='mail_only_excl_dropbox_uocava'; counties where upstream admin "
            "sources bundle Drop Box returns are tagged 'all_absentee_county_agg'.",
            "USPS SPM structural break: Year=2024 historical scores are 100% District-widened "
            "(usps_spm_fcm_native_zcta3_share == 0.0), whereas Year=2026 scores are 99.9% native "
            "ZCTA3. To eliminate temporal look-ahead, USPS modernization facilities are filtered "
            "strictly to effective_date <= election_date (2024-11-05 vs 2026-11-03), and "
            "2026-10 snapshot-only fields (usps_sdc_active_flag, usps_zip_consolidated_res_share, "
            "usps_sdc_zip_res_share) are left strictly NULL on Year=2024 rows.",
            "usps_mpfr_lpc_affected_flag includes strictly Implemented, Decision to Proceed, and "
            "Active LPC actions (excluding Notice of Intent, Not Implemented, and Decision Not to "
            "Proceed), and omits 4 regional multi-county MPFR Decision to Proceed records with "
            "NULL upstream county_fips_2022 (Eastern Maine ME, NW Arkansas AR, Quad Cities IL, "
            "South Jersey NJ).",
            "first_time_vbm_share (NC 2026) is a 1-cycle (2024->2026) voter_hmac repeat-mail "
            "indicator rather than lifetime voting history; postmark_grace_days reflects static "
            "2024/2026 general-election domestic-mail statutory rules.",
            "predicted_late_rej_share, predicted_late_rejection_rate, and 90% prediction "
            "intervals are strictly NULL across all rows whenever the Leave-One-State-Out CV "
            "KILL gate trips (LOSO MAE > 1.5 pp OR LOSO R^2 <= 0); synthetic national lost-ballot "
            "counts are never fabricated.",
            MEREDITH_UNDERSTATEMENT_CAVEAT,
        ),
        description=(
            "National 3,144-county (2024 and 2026) mail late-arrival risk panel combining "
            "HUD-weighted USPS SPM ZCTA3/District on-time scores, time-aligned USPS "
            "S&DC/MPFR/suspended-PO modernization risk tiers, 2026 ZIP delivery consolidation, "
            "NOAA GHCN election-window storm exposure, observed 7-state administrative funnels, "
            "and LOSO-gated predictions."
        ),
    ),
    "mail_lifecycle_birdie_disparities_k11": build_state_admin_spec(
        dataset_id="state_admin_mail_lifecycle_birdie_disparities_k11",
        table_name="mail_lifecycle_birdie_disparities_k11",
        tier="C",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=(
            "Year",
            "election_type",
            "State_Abbr",
            "geo_level",
            "geo_id",
            "outcome_metric",
            "race_group",
            "estimator_method",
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
                    "Nullable foreign key to dim_county_2022 for county-level rows "
                    "(NULL for geo_level='state' rows)."
                ),
            ),
        ),
        concept_tags={
            "Year": "election-year",
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
            "race_taxonomy_vintage": "race-taxonomy-vintage",
        },
        caveats=(
            "Computed strictly from self-reported race ground truth: NC 2024/2026 general "
            "domestic mail (return_channel_scope='mail_only_excl_dropbox_uocava'), FL 2016/2020 "
            "presidential primary mail ('all_mail_absentee_county_agg'), and SC 2026 general "
            "preliminary Nov 4 Election Day absentee counts ('all_mail_absentee_county_agg'). "
            "Race-free states are held at birdie_race_free_states_status="
            "'gated_on_tract_bg_priors' honoring W1-D6's blind oracle (-1.52 pp Black-White bias "
            "from coarse county Census priors).",
            "NC cure_completion_rate restricts its denominator strictly to statutorily curable "
            "mail defects (accepted_cured + witness/notary/ID/affidavit/signature defects), "
            "excluding statutorily uncurable RETURNED AFTER DEADLINE ballots under N.C.G.S. "
            "163-231 / SB 747.",
            "rate_se_dual_bootstrap holds analytical binomial SE sqrt(p*(1-p)/n) with Wilson 95% "
            "proportion CIs and Newcombe-Wilson 95% disparity CIs for self_reported_exact rows "
            "(reserving Lu et al. 2024 dual-bootstrap SEs for future tract/BG-prior BIRDiE rows).",
            "Raw BISG weighted means and thresholded race labels are strictly banned "
            "(Argyle & Barber 2023; McCartan et al. 2024; Lu et al. 2024).",
            "Enforces k >= 11 primary suppression on denominator (1 <= denom < 11), numerator "
            "(1 <= num < 11), binary complement (1 <= denom - num < 11), and 100% attribute "
            "disclosure (num == denom for denom > 0), plus 3D iterative complementary suppression "
            "across race groups within each geography, across counties within each state "
            "(whether state total is published or suppressed), and across shared-denominator "
            "rejection reasons. Public suppression_reason emits strictly opaque 'k11_suppressed' "
            "so primary vs complementary cells cannot be distinguished.",
            "GA healthy_elections_2020_ga_county_stats.parquet publishes pre-computed county "
            "rejection ratios without integer race-by-mail denominators and is excluded rather "
            "than releasing unverifiable k < 11 cells.",
            MEREDITH_UNDERSTATEMENT_CAVEAT,
        ),
        description=(
            "k >= 11 primary and 3D complementary suppressed state and county mail-ballot "
            "rejection, late-arrival, and curable-defect cure disparities by self-reported "
            "race/ethnicity."
        ),
    ),
}


def validate_late_risk_frame(
    df: pd.DataFrame,
    *,
    require_full_national_spine: bool = False,
) -> pd.DataFrame:
    """Validate and enforce Arrow schema, PII, spine, and KILL-gate invariants on late risk."""
    projected = project_allowlist_columns(df, LATE_RISK_ALLOWLIST, strict=True)
    typed = apply_arrow_schema(projected, MAIL_LIFECYCLE_LATE_RISK_SCHEMA)
    assert_entity_grain_pii_clean(typed, entity_grain=ENTITY_GRAIN)

    if typed.empty:
        return typed

    pk_cols = ["Year", "State_Abbr", "county_fips_2022", "return_channel_scope"]
    for col in pk_cols:
        if typed[col].isna().any():
            raise ValueError(f"Primary key column {col!r} contains null values.")
    dups = typed.duplicated(subset=pk_cols, keep=False)
    if dups.any():
        raise ValueError(
            f"Duplicate primary keys detected in mail_lifecycle_late_risk: {int(dups.sum())}"
        )

    fips = typed["county_fips_2022"].astype(str)
    bad_fips = ~fips.str.match(_FIPS5_RE)
    if bad_fips.any():
        raise ValueError(
            f"Invalid 5-digit county_fips_2022 values: {fips[bad_fips].unique()[:5].tolist()}"
        )
    zero_prefix = fips.str.startswith("00")
    if zero_prefix.any():
        raise ValueError(
            f"Unfiltered Pacific ^00 HUD codes detected in county_fips_2022: "
            f"{fips[zero_prefix].unique().tolist()}"
        )

    bad_scopes = (
        set(typed["return_channel_scope"].dropna().astype(str)) - VALID_RETURN_CHANNEL_SCOPES
    )
    if bad_scopes:
        raise ValueError(f"Unexpected return_channel_scope values: {sorted(bad_scopes)}")
    bad_tiers = set(typed["postal_delay_risk_tier"].dropna().astype(str)) - VALID_RISK_TIERS
    if bad_tiers:
        raise ValueError(f"Unexpected postal_delay_risk_tier values: {sorted(bad_tiers)}")
    bad_storms = set(typed["noaa_ev_storm_exposure_tier"].dropna().astype(str)) - VALID_STORM_TIERS
    if bad_storms:
        raise ValueError(f"Unexpected noaa_ev_storm_exposure_tier values: {sorted(bad_storms)}")
    assert_no_forbidden_protected_tokens(
        typed,
        table_name="mail_lifecycle_late_risk",
        skip_cols=frozenset({"State_Abbr", "county_fips_2022", "county_fips_2020"}),
    )

    # Enforce CT bitemporal guardrail: never claim 1:1 county_fips_2020 on CT Planning Regions.
    ct_rows = typed["State_Abbr"].astype(str) == "CT"
    if ct_rows.any():
        ct_f20_nonnull = typed.loc[ct_rows, "county_fips_2020"].notna()
        if ct_f20_nonnull.any():
            raise ValueError(
                "CT Planning Region rows (09110-09190) must leave county_fips_2020 NULL "
                "to avoid asserting owl:sameAs with legacy 09001-09015 counties."
            )

    # Enforce hard KILL-gate masking invariant: when killed, predictions & CIs MUST be NULL!
    passed = typed["late_risk_model_kill_gate_passed"].astype("boolean")
    killed = typed["national_late_imputation_killed"].astype("boolean")
    if passed.isna().any() or killed.isna().any():
        raise ValueError("KILL-gate boolean flags must not be null.")
    if (passed == killed).any():
        raise ValueError(
            "late_risk_model_kill_gate_passed and national_late_imputation_killed must be exact "
            "boolean complements on every row."
        )
    killed_mask = killed.fillna(False).to_numpy(dtype=bool)
    if killed_mask.any():
        for pred_col in (
            "predicted_late_rej_share",
            "predicted_late_rejection_rate",
            "predicted_late_rej_ci90_lo",
            "predicted_late_rej_ci90_hi",
        ):
            if typed.loc[killed_mask, pred_col].notna().any():
                raise ValueError(
                    f"KILL-gate violation: {pred_col!r} must be NULL on all rows where "
                    "national_late_imputation_killed=True."
                )

    if require_full_national_spine:
        for yr, grp in typed.groupby("Year", sort=True):
            n_counties = int(grp["county_fips_2022"].nunique())
            if n_counties != NATIONAL_COUNTY_COUNT_2022:
                raise ValueError(
                    f"Year {yr} has {n_counties} unique counties; "
                    f"expected {NATIONAL_COUNTY_COUNT_2022}."
                )
            ct_found = set(grp.loc[grp["State_Abbr"] == "CT", "county_fips_2022"].astype(str))
            if ct_found != CT_PLANNING_REGION_FIPS:
                raise ValueError(
                    f"Year {yr} CT Planning Regions mismatch: found {sorted(ct_found)}."
                )

    return typed


def audit_k11_disparities_suppression(
    df: pd.DataFrame,
    *,
    k_min: int = K_SUPPRESSION_THRESHOLD,
) -> dict[str, int]:
    """Audit k>=11 primary, complement, 100% attribute, 3D differencing, and BIRDiE guards."""
    if df.empty:
        return {
            "total_rows": 0,
            "suppressed_rows": 0,
            "published_rows": 0,
            "unsuppressed_small_denom_cells": 0,
            "unsuppressed_small_num_cells": 0,
            "unsuppressed_small_complement_cells": 0,
            "unsuppressed_100pct_attribute_cells": 0,
            "suppressed_non_null_value_leaks": 0,
            "single_cell_within_stratum_leaks": 0,
            "single_cell_cross_county_leaks": 0,
            "single_cell_cross_metric_leaks": 0,
            "suppressed_white_disparity_leaks": 0,
            "non_opaque_suppression_reason_leaks": 0,
            "unvalidated_birdie_race_free_rows": 0,
        }

    sup = validate_k11_suppression(
        df,
        flag_col="is_k11_suppressed",
        k_min=k_min,
        table_name="mail_lifecycle_birdie_disparities_k11",
    )
    work = df.assign(_k11_sup=sup)
    denom = pd.to_numeric(df["denominator_n"], errors="coerce").to_numpy(
        dtype=float, na_value=np.nan
    )
    num = pd.to_numeric(df["numerator_n"], errors="coerce").to_numpy(dtype=float, na_value=np.nan)
    comp = denom - num

    small_denom = int(np.sum((~sup) & np.isfinite(denom) & (denom > 0.0) & (denom < k_min)))
    small_num = int(np.sum((~sup) & np.isfinite(num) & (num > 0.0) & (num < k_min)))
    small_comp = int(np.sum((~sup) & np.isfinite(comp) & (comp > 0.0) & (comp < k_min)))
    attr_100pct = int(
        np.sum((~sup) & np.isfinite(denom) & np.isfinite(num) & (denom > 0.0) & (num >= denom))
    )

    # Check opaque suppression_reason alignment
    rsn = df["suppression_reason"].fillna("").astype(str).to_numpy()
    non_opaque = int(
        np.sum((~sup) & (rsn != "none"))
        + np.sum(sup & (~np.isin(rsn, ["k11_suppressed", "birdie_kill_gate_tripped"])))
    )

    masked_cols = (
        "denominator_n",
        "numerator_n",
        "rate_est",
        "rate_se_dual_bootstrap",
        "rate_ci95_lo",
        "rate_ci95_hi",
        "disparity_vs_white_pp",
        "disparity_ci95_lo_pp",
        "disparity_ci95_hi_pp",
    )
    non_null_leaks = 0
    for col in masked_cols:
        if col in df.columns:
            col_notna = df[col].notna().to_numpy(dtype=bool)
            non_null_leaks += int(np.sum(sup & col_notna))

    has_etype = "election_type" in df.columns
    etype_cols = ["election_type"] if has_etype else []

    # 1. Within-stratum (geo x outcome x estimator) single-cell suppression + white-ref guard
    stratum_cols = [
        "Year",
        *etype_cols,
        "State_Abbr",
        "geo_level",
        "geo_id",
        "outcome_metric",
        "estimator_method",
    ]
    within_leaks = 0
    white_disp_leaks = 0
    for _, grp in work.groupby(stratum_cols, sort=False, dropna=False):
        g_sup = grp["_k11_sup"]
        n_sup = int(g_sup.sum())
        if len(grp) >= 2 and n_sup == 1:
            within_leaks += 1
        white_rows = grp[grp["race_group"].astype(str) == "white_nh"]
        if not white_rows.empty:
            white_sup = bool(white_rows["_k11_sup"].iloc[0])
            if white_sup:
                for disp_col in (
                    "disparity_vs_white_pp",
                    "disparity_ci95_lo_pp",
                    "disparity_ci95_hi_pp",
                ):
                    white_disp_leaks += int(grp[disp_col].notna().sum())

    # 2. Cross-county check across ALL state x metric x race county slices (pub OR sup!)
    cross_county_leaks = 0
    county_df = work[work["geo_level"].astype(str) == "county"]
    if not county_df.empty:
        c_cols = [
            "Year",
            *etype_cols,
            "State_Abbr",
            "outcome_metric",
            "race_group",
            "estimator_method",
        ]
        for _, grp in county_df.groupby(c_cols, sort=False, dropna=False):
            n_sup = int(grp["_k11_sup"].sum())
            if len(grp) >= 2 and n_sup == 1:
                cross_county_leaks += 1

    # 3. Cross-metric shared-denominator rejection breakdown check
    cross_metric_leaks = 0
    rej_df = work[work["outcome_metric"].astype(str).isin(SHARED_REJECTION_BREAKDOWN_METRICS)]
    if not rej_df.empty:
        m_cols = [
            "Year",
            *etype_cols,
            "State_Abbr",
            "geo_level",
            "geo_id",
            "race_group",
            "estimator_method",
        ]
        for _, grp in rej_df.groupby(m_cols, sort=False, dropna=False):
            n_sup = int(grp["_k11_sup"].sum())
            if len(grp) >= 2 and n_sup == 1:
                cross_metric_leaks += 1

    # 4. Unvalidated BIRDiE guard: non-self-reported rows must NEVER be published unless MAE <= 1.5
    est = df["estimator_method"].astype(str).to_numpy()
    mae = pd.to_numeric(df["birdie_validation_mae_pp"], errors="coerce").to_numpy(
        dtype=float, na_value=np.nan
    )
    unval_birdie = int(
        np.sum((est != "self_reported_exact") & (~sup) & ((~np.isfinite(mae)) | (mae > 1.5)))
    )

    return {
        "total_rows": int(len(df)),
        "suppressed_rows": int(sup.sum()),
        "published_rows": int((~sup).sum()),
        "unsuppressed_small_denom_cells": small_denom,
        "unsuppressed_small_num_cells": small_num,
        "unsuppressed_small_complement_cells": small_comp,
        "unsuppressed_100pct_attribute_cells": attr_100pct,
        "suppressed_non_null_value_leaks": non_null_leaks,
        "single_cell_within_stratum_leaks": within_leaks,
        "single_cell_cross_county_leaks": cross_county_leaks,
        "single_cell_cross_metric_leaks": cross_metric_leaks,
        "suppressed_white_disparity_leaks": white_disp_leaks,
        "non_opaque_suppression_reason_leaks": non_opaque,
        "unvalidated_birdie_race_free_rows": unval_birdie,
    }


def validate_birdie_disparities_frame(
    df: pd.DataFrame,
    *,
    k_min: int = K_SUPPRESSION_THRESHOLD,
) -> pd.DataFrame:
    """Validate Arrow schema, PII, enums, metadata caveats, and 3D k>=11 suppression invariants."""
    projected = project_allowlist_columns(df, BIRDIE_DISPARITIES_ALLOWLIST, strict=True)
    typed = apply_arrow_schema(projected, MAIL_LIFECYCLE_BIRDIE_DISPARITIES_K11_SCHEMA)
    assert_entity_grain_pii_clean(typed, entity_grain=ENTITY_GRAIN)

    if typed.empty:
        return typed

    pk_cols = [
        "Year",
        "election_type",
        "State_Abbr",
        "geo_level",
        "geo_id",
        "outcome_metric",
        "race_group",
        "estimator_method",
    ]
    for col in pk_cols:
        if typed[col].isna().any():
            raise ValueError(f"Primary key column {col!r} contains null values.")
    dups = typed.duplicated(subset=pk_cols, keep=False)
    if dups.any():
        raise ValueError(
            f"Duplicate primary keys detected in mail_lifecycle_birdie_disparities_k11: "
            f"{int(dups.sum())}"
        )

    bad_etype = set(typed["election_type"].dropna().astype(str)) - VALID_ELECTION_TYPES
    if bad_etype:
        raise ValueError(f"Invalid election_type values: {sorted(bad_etype)}")
    if typed["return_channel_scope"].isna().any():
        raise ValueError("return_channel_scope must be non-null on all disparity rows.")
    bad_chan = (
        set(typed["return_channel_scope"].dropna().astype(str)) - VALID_DISPARITY_CHANNEL_SCOPES
    )
    if bad_chan:
        raise ValueError(f"Invalid return_channel_scope values: {sorted(bad_chan)}")
    bad_geo = set(typed["geo_level"].dropna().astype(str)) - {"state", "county"}
    if bad_geo:
        raise ValueError(f"Invalid geo_level values: {sorted(bad_geo)}")
    bad_metrics = set(typed["outcome_metric"].dropna().astype(str)) - VALID_OUTCOME_METRICS
    if bad_metrics:
        raise ValueError(f"Invalid outcome_metric values: {sorted(bad_metrics)}")
    bad_races = set(typed["race_group"].dropna().astype(str)) - VALID_RACE_GROUPS
    if bad_races:
        raise ValueError(f"Invalid race_group values: {sorted(bad_races)}")
    bad_est = set(typed["estimator_method"].dropna().astype(str)) - VALID_ESTIMATOR_METHODS
    if bad_est:
        raise ValueError(f"Invalid estimator_method values: {sorted(bad_est)}")
    bad_rsn = set(typed["suppression_reason"].dropna().astype(str)) - VALID_SUPPRESSION_REASONS
    if bad_rsn:
        raise ValueError(f"Invalid suppression_reason values: {sorted(bad_rsn)}")

    # Geo integrity: state rows must have NULL county_fips_2022 and geo_id == State_Abbr;
    # county rows must have 5-digit county_fips_2022 == geo_id and never fake "00000".
    is_state = typed["geo_level"].astype(str) == "state"
    if is_state.any():
        if typed.loc[is_state, "county_fips_2022"].notna().any():
            raise ValueError("State-level rows must have NULL county_fips_2022.")
        state_gid_mismatch = typed.loc[is_state, "geo_id"].astype(str) != typed.loc[
            is_state, "State_Abbr"
        ].astype(str)
        if state_gid_mismatch.any():
            raise ValueError("State-level rows must have geo_id == State_Abbr.")
    is_county = typed["geo_level"].astype(str) == "county"
    if is_county.any():
        cfips = typed.loc[is_county, "county_fips_2022"]
        if cfips.isna().any():
            raise ValueError("County-level rows must have non-null county_fips_2022.")
        cfips_s = cfips.astype(str)
        if (~cfips_s.str.match(_FIPS5_RE)).any() or cfips_s.str.startswith("00").any():
            raise ValueError("Invalid county_fips_2022 in county-level disparity rows.")
        if (cfips_s != typed.loc[is_county, "geo_id"].astype(str)).any():
            raise ValueError("County-level rows must have geo_id == county_fips_2022.")

    # Mandatory provenance & caveat metadata checks
    if typed["race_taxonomy_vintage"].isna().any():
        raise ValueError("race_taxonomy_vintage must be populated on all rows.")
    if not typed["lost_votes_understatement_flag"].astype("boolean").fillna(False).all():
        raise ValueError("lost_votes_understatement_flag must be True on all disparity rows.")
    if typed["birdie_race_free_states_status"].isna().any():
        raise ValueError("birdie_race_free_states_status must be populated on all rows.")
    assert_no_forbidden_protected_tokens(
        typed,
        table_name="mail_lifecycle_birdie_disparities_k11",
        skip_cols=frozenset({"State_Abbr", "county_fips_2022"}),
    )

    audit = audit_k11_disparities_suppression(typed, k_min=k_min)
    violation_keys = (
        "unsuppressed_small_denom_cells",
        "unsuppressed_small_num_cells",
        "unsuppressed_small_complement_cells",
        "unsuppressed_100pct_attribute_cells",
        "suppressed_non_null_value_leaks",
        "single_cell_within_stratum_leaks",
        "single_cell_cross_county_leaks",
        "single_cell_cross_metric_leaks",
        "suppressed_white_disparity_leaks",
        "non_opaque_suppression_reason_leaks",
        "unvalidated_birdie_race_free_rows",
    )
    violations = {k: audit[k] for k in violation_keys if audit[k] > 0}
    if violations:
        raise ValueError(f"k>={k_min} suppression / BIRDiE audit failed: {violations}")

    return typed


def read_mail_late_risk(
    path: Path,
    *,
    verify_receipt: bool = True,
    require_full_national_spine: bool = False,
) -> pd.DataFrame:
    """Read, receipt-verify, and validate ``mail_lifecycle_late_risk.parquet``."""
    target = Path(path)
    if not target.is_file():
        raise FileNotFoundError(f"Missing mail late-risk Parquet: {target}")
    if verify_receipt:
        verify_parquet_receipt(target)
    df = pd.read_parquet(target)
    return validate_late_risk_frame(df, require_full_national_spine=require_full_national_spine)


def read_mail_birdie_disparities(
    path: Path,
    *,
    verify_receipt: bool = True,
    k_min: int = K_SUPPRESSION_THRESHOLD,
) -> pd.DataFrame:
    """Read, receipt-verify, and validate ``mail_lifecycle_birdie_disparities_k11.parquet``."""
    target = Path(path)
    if not target.is_file():
        raise FileNotFoundError(f"Missing mail BIRDiE disparities Parquet: {target}")
    if verify_receipt:
        verify_parquet_receipt(target)
    df = pd.read_parquet(target)
    return validate_birdie_disparities_frame(df, k_min=k_min)


def ingest(
    data_dir: Path,
    *,
    source_dir: Path | None = None,
    verify_receipts: bool = True,
    require_full_national_spine: bool = False,
) -> dict[str, Path]:
    """Ingest and validate staged Dream #4A Tier C Parquets into ``companions_local``."""
    cpaths = paths_for(Path(data_dir), tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    src_root = Path(source_dir) if source_dir is not None else cpaths.external_dir
    out_dir = cpaths.external_dir
    out_dir.mkdir(parents=True, exist_ok=True)

    outputs: dict[str, Path] = {}
    contracts: list[dict[str, Any]] = []

    late_src = src_root / LATE_RISK_PARQUET_NAME
    if late_src.is_file():
        late_df = read_mail_late_risk(
            late_src,
            verify_receipt=verify_receipts,
            require_full_national_spine=require_full_national_spine,
        )
        late_dest = out_dir / LATE_RISK_PARQUET_NAME
        if late_src.resolve() != late_dest.resolve():
            write_parquet_with_receipt(
                late_df,
                late_dest,
                source_urls=[
                    "https://iv.usps.com/",
                    "https://www.huduser.gov/portal/datasets/usps_crosswalk.html",
                    "https://www.ncei.noaa.gov/products/land-based-station/global-historical-climatology-network-daily",
                ],
                entity_grain=ENTITY_GRAIN,
                tier=CONNECTOR_TIER,
                raw_sha256={LATE_RISK_PARQUET_NAME: file_sha256(late_src)},
            )
            verify_parquet_receipt(late_dest)
        contract = build_odcs_contract_from_parquet(
            late_dest, DATASET_SPECS["mail_lifecycle_late_risk"]
        )
        assert_odcs_arrow_parity(late_dest, contract)
        write_odcs_contract(contract, out_dir / "mail_lifecycle_late_risk.odcs.json")
        contracts.append(contract)
        outputs["mail_lifecycle_late_risk"] = late_dest

    disp_src = src_root / BIRDIE_DISPARITIES_PARQUET_NAME
    if disp_src.is_file():
        disp_df = read_mail_birdie_disparities(disp_src, verify_receipt=verify_receipts)
        disp_dest = out_dir / BIRDIE_DISPARITIES_PARQUET_NAME
        if disp_src.resolve() != disp_dest.resolve():
            write_parquet_with_receipt(
                disp_df,
                disp_dest,
                source_urls=[
                    "https://s3.amazonaws.com/dl.ncsbe.gov/ENRS/",
                    "https://github.com/MEDSL/healthy_elections",
                    "https://scvotes.gov/",
                ],
                entity_grain=ENTITY_GRAIN,
                tier=CONNECTOR_TIER,
                raw_sha256={BIRDIE_DISPARITIES_PARQUET_NAME: file_sha256(disp_src)},
            )
            verify_parquet_receipt(disp_dest)
        contract = build_odcs_contract_from_parquet(
            disp_dest, DATASET_SPECS["mail_lifecycle_birdie_disparities_k11"]
        )
        assert_odcs_arrow_parity(disp_dest, contract)
        write_odcs_contract(contract, out_dir / "mail_lifecycle_birdie_disparities_k11.odcs.json")
        contracts.append(contract)
        outputs["mail_lifecycle_birdie_disparities_k11"] = disp_dest

    if not outputs:
        raise FileNotFoundError(
            f"No Dream #4A staged Parquets found under {src_root} "
            f"(expected {LATE_RISK_PARQUET_NAME} and/or {BIRDIE_DISPARITIES_PARQUET_NAME})."
        )

    assert_concept_type_consistency(contracts)
    logger.success(
        f"Verified and ingested {len(outputs)} Dream #4A Tier C dataset(s): "
        f"{sorted(outputs.keys())}"
    )
    return outputs


def main(argv: Sequence[str] | None = None) -> None:
    """CLI entrypoint for Tier C Dream #4A mail late-risk & disparity ingestion."""
    parser = argparse.ArgumentParser(
        description="Verify and ingest Dream #4A Tier C mail late-risk and k>=11 disparities."
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=Path(os.environ.get("EAVS_DATA_DIR", "data")),
    )
    parser.add_argument("--source-dir", type=Path, default=None)
    parser.add_argument("--no-verify-receipts", action="store_true")
    parser.add_argument("--require-full-spine", action="store_true")
    args = parser.parse_args(argv)
    ingest(
        data_dir=args.data_dir,
        source_dir=args.source_dir,
        verify_receipts=not args.no_verify_receipts,
        require_full_national_spine=args.require_full_spine,
    )


if __name__ == "__main__":
    main()
