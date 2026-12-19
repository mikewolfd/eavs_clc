"""Offline unit tests for Dream #4A: LOSO mail late-arrival risk oracle, risk tiers, & k>=11."""

from __future__ import annotations

import importlib.util
from pathlib import Path
import sys
from typing import Any

import numpy as np
import pandas as pd
import pytest

from companions.common import (
    assert_entity_grain_pii_clean,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import (
    assert_concept_type_consistency,
    assert_odcs_arrow_parity,
    build_odcs_contract,
    build_odcs_contract_from_parquet,
)
from companions.state_admin.mail_late_risk_ingest import (
    BIRDIE_DISPARITIES_PARQUET_NAME,
    BIRDIE_RACE_FREE_STATES_STATUS,
    DATASET_SPECS,
    LATE_RISK_PARQUET_NAME,
    MAIL_LIFECYCLE_BIRDIE_DISPARITIES_K11_SCHEMA,
    MAIL_LIFECYCLE_LATE_RISK_SCHEMA,
    RACE_TAXONOMY_VINTAGE_LEGACY,
    ingest,
    read_mail_birdie_disparities,
    read_mail_late_risk,
    validate_birdie_disparities_frame,
    validate_late_risk_frame,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
SCRIPTS_DIR = REPO_ROOT / "scripts" / "dreams" / "mail_lifecycle"


def _load_script_module(filename: str) -> Any:
    mod_path = SCRIPTS_DIR / filename
    mod_name = f"test_d4_w2_{mod_path.stem}"
    spec = importlib.util.spec_from_file_location(mod_name, mod_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[mod_name] = mod
    spec.loader.exec_module(mod)
    return mod


# ---------------------------------------------------------------------------
# 1. ODCS v3.2.0 Contracts, dim_county_2022 foreignKey, & Concept Consistency
# ---------------------------------------------------------------------------


def test_odcs_specs_relationships_and_cross_table_concept_consistency() -> None:
    """Both Wave 2 D4 schemas pass ODCS Arrow parity, dim_county_2022 FK, and concept checks."""
    assert set(DATASET_SPECS.keys()) == {
        "mail_lifecycle_late_risk",
        "mail_lifecycle_birdie_disparities_k11",
    }
    assert "election_type" in DATASET_SPECS["mail_lifecycle_birdie_disparities_k11"].primary_key
    contracts = []
    for key, schema in (
        ("mail_lifecycle_late_risk", MAIL_LIFECYCLE_LATE_RISK_SCHEMA),
        ("mail_lifecycle_birdie_disparities_k11", MAIL_LIFECYCLE_BIRDIE_DISPARITIES_K11_SCHEMA),
    ):
        spec = DATASET_SPECS[key]
        assert len(spec.relationships) >= 1
        rel = spec.relationships[0]
        assert rel.to_dataset == "dim_county_2022"
        assert rel.relationship_type == "foreignKey"
        assert rel.cardinality == "many_to_one"
        contract = build_odcs_contract(schema, spec)
        assert_odcs_arrow_parity(schema, contract)
        contracts.append(contract)

    assert_concept_type_consistency(contracts)


# ---------------------------------------------------------------------------
# 2. LOSO CV Oracle: Pass Path, R^2<=0 KILL Path, & MAE>1.5pp KILL Path
# ---------------------------------------------------------------------------


def test_loso_oracle_pass_and_kill_gates_and_null_masking() -> None:
    """LOSO CV passes on strong cross-state signal and strictly KILLs on R^2<=0 or MAE>1.5pp."""
    cal = _load_script_module("calibrate_late_risk.py")
    rng = np.random.default_rng(20260401)

    rows_pass = []
    for st, fips_base in (("NC", 37000), ("GA", 13000), ("PA", 42000), ("FL", 12000)):
        for i in range(25):
            fcm = float(rng.uniform(70.0, 92.0))
            days = float(2.0 + (95.0 - fcm) * 0.05)
            rain = float(rng.uniform(0.0, 0.5))
            rate = float(np.clip(0.002 + 0.0012 * (92.0 - fcm) + rng.normal(0.0, 0.0005), 0.0, 0.1))
            rows_pass.append(
                {
                    "Year": 2026,
                    "State_Abbr": st,
                    "county_fips_2022": f"{fips_base + 2 * i + 1:05d}",
                    "stage_4_returned_count": 1000,
                    "rej_postal_late_rate": rate,
                    "usps_spm_fcm_on_time_pct": fcm,
                    "usps_spm_em_on_time_pct": min(99.0, fcm + 8.0),
                    "usps_spm_avg_days_to_deliver": days,
                    "usps_mpfr_lpc_affected_flag": 0.0,
                    "usps_suspended_po_count": float(i % 5 == 0),
                    "noaa_ev_rainy_day_share": rain,
                    "noaa_ev_snow_day_share": 0.0,
                    "noaa_ev_heavy_precip_days": float(rain > 0.35),
                }
            )
    pass_df = pd.DataFrame(rows_pass)
    gate_pass, oof_pass = cal.evaluate_mail_late_risk_loso(pass_df)
    assert gate_pass.kill_gate_passed is True
    assert gate_pass.loso_mae_pp <= 1.5
    assert gate_pass.loso_r2 > 0.80
    assert set(gate_pass.loso_states_evaluated) == {"FL", "GA", "NC", "PA"}
    pred_pass = cal.fit_and_predict_national_if_passed(pass_df, pass_df, gate_pass, oof_pass)
    assert pred_pass["late_risk_model_kill_gate_passed"].all()
    assert (~pred_pass["national_late_imputation_killed"]).all()
    assert pred_pass["predicted_late_rej_share"].notna().all()
    assert np.allclose(
        pred_pass["predicted_late_rej_share"], pred_pass["predicted_late_rejection_rate"]
    )
    assert (pred_pass["predicted_late_rej_ci90_lo"] <= pred_pass["predicted_late_rej_share"]).all()
    assert (pred_pass["predicted_late_rej_share"] <= pred_pass["predicted_late_rej_ci90_hi"]).all()

    # Low-rate state-shift noise (MAE < 1.5 pp BUT R^2 <= 0) -> HARD KILL!
    rows_kill_r2 = []
    for st, base_rate, fips_base in (
        ("NC", 0.011, 37000),
        ("GA", 0.009, 13000),
        ("PA", 0.002, 42000),
        ("FL", 0.002, 12000),
    ):
        for i in range(20):
            rows_kill_r2.append(
                {
                    "Year": 2026,
                    "State_Abbr": st,
                    "county_fips_2022": f"{fips_base + 2 * i + 1:05d}",
                    "stage_4_returned_count": 500,
                    "rej_postal_late_rate": float(
                        np.clip(base_rate + rng.normal(0.0, 0.002), 0.0, 0.05)
                    ),
                    "usps_spm_fcm_on_time_pct": float(rng.uniform(75.0, 90.0)),
                    "usps_spm_em_on_time_pct": float(rng.uniform(85.0, 98.0)),
                    "usps_spm_avg_days_to_deliver": float(rng.uniform(2.3, 3.1)),
                    "usps_mpfr_lpc_affected_flag": 0.0,
                    "usps_suspended_po_count": float(i % 4 == 0),
                    "noaa_ev_rainy_day_share": float(rng.uniform(0.0, 0.4)),
                    "noaa_ev_snow_day_share": 0.0,
                    "noaa_ev_heavy_precip_days": 0.0,
                }
            )
    kill_r2_df = pd.DataFrame(rows_kill_r2)
    gate_kill_r2, oof_kill_r2 = cal.evaluate_mail_late_risk_loso(kill_r2_df)
    assert gate_kill_r2.loso_mae_pp <= 1.5
    assert gate_kill_r2.loso_r2 <= 0.0
    assert gate_kill_r2.kill_gate_passed is False
    pred_killed = cal.fit_and_predict_national_if_passed(
        kill_r2_df, kill_r2_df, gate_kill_r2, oof_kill_r2
    )
    assert (~pred_killed["late_risk_model_kill_gate_passed"]).all()
    assert pred_killed["national_late_imputation_killed"].all()
    for col in (
        "predicted_late_rej_share",
        "predicted_late_rejection_rate",
        "predicted_late_rej_ci90_lo",
        "predicted_late_rej_ci90_hi",
    ):
        assert pred_killed[col].isna().all()

    # Large cross-state MAE > 1.5 pp -> HARD KILL!
    rows_kill_mae = []
    for st, base_rate, fips_base in (("NC", 0.050, 37000), ("PA", 0.005, 42000)):
        for i in range(15):
            rows_kill_mae.append(
                {
                    "Year": 2026,
                    "State_Abbr": st,
                    "county_fips_2022": f"{fips_base + 2 * i + 1:05d}",
                    "stage_4_returned_count": 500,
                    "rej_postal_late_rate": base_rate,
                    "usps_spm_fcm_on_time_pct": 85.0,
                    "usps_spm_em_on_time_pct": 92.0,
                    "usps_spm_avg_days_to_deliver": 2.6,
                    "usps_mpfr_lpc_affected_flag": 0.0,
                    "usps_suspended_po_count": 0.0,
                    "noaa_ev_rainy_day_share": 0.1,
                    "noaa_ev_snow_day_share": 0.0,
                    "noaa_ev_heavy_precip_days": 0.0,
                }
            )
    gate_kill_mae, _ = cal.evaluate_mail_late_risk_loso(pd.DataFrame(rows_kill_mae))
    assert gate_kill_mae.loso_mae_pp > 1.5
    assert gate_kill_mae.kill_gate_passed is False


# ---------------------------------------------------------------------------
# 3. MAJOR-1, MAJOR-2, MAJOR-3, MINOR-1: NOAA NaN, Arrival Bounds, No Look-Ahead
# ---------------------------------------------------------------------------


def test_major_1_2_3_noaa_nan_arrival_bounds_and_zero_2026_lookahead() -> None:
    """Verifies NOAA all-NaN preservation, inclusive arrival windows, and zero 2024 look-ahead."""
    cal = _load_script_module("calibrate_late_risk.py")

    # MAJOR-1: Temperature-only station (all-NaN prcp_mm) MUST remain NaN + unobserved_no_station
    noaa_df = pd.DataFrame(
        [
            {
                "Year": 2024,
                "obs_date": "2024-11-01",
                "days_from_election_day": -4,
                "county_fips_2022": "37183",
                "prcp_mm": np.nan,
                "snow_mm": np.nan,
            },
            {
                "Year": 2024,
                "obs_date": "2024-11-02",
                "days_from_election_day": -3,
                "county_fips_2022": "37183",
                "prcp_mm": np.nan,
                "snow_mm": np.nan,
            },
            {
                "Year": 2024,
                "obs_date": "2024-11-01",
                "days_from_election_day": -4,
                "county_fips_2022": "37063",
                "prcp_mm": 0.0,
                "snow_mm": 0.0,
            },
        ]
    )
    noaa_agg = cal.aggregate_noaa_election_window_county(noaa_df, years=(2024,)).set_index(
        "county_fips_2022"
    )
    assert pd.isna(noaa_agg.loc["37183", "noaa_ev_rainy_day_share"])
    assert pd.isna(noaa_agg.loc["37183", "noaa_ev_heavy_precip_days"])
    assert pd.isna(noaa_agg.loc["37183", "noaa_ev_max_daily_prcp_mm"])
    assert float(noaa_agg.loc["37063", "noaa_ev_rainy_day_share"]) == 0.0
    tiers = cal.classify_noaa_storm_exposure_tier(noaa_agg.reset_index()).tolist()
    assert dict(zip(noaa_agg.index.tolist(), tiers, strict=True)) == {
        "37183": "unobserved_no_station",
        "37063": "none",
    }

    # MAJOR-3 & MINOR-1: Time-aligned modernization filters effective_date <= election_date,
    # excludes Notice of Intent, and leaves 2026-10 S&DC & ZIP consolidation NULL on Year==2024!
    mod_df = pd.DataFrame(
        [
            {
                "county_fips_2022": "37183",
                "facility_type": "S&DC",
                "status": "Active S&DC",
                "effective_date": "2026-10-01",
            },
            {
                "county_fips_2022": "27007",
                "facility_type": "MPFR_LPC",
                "status": "Notice of Intent",
                "effective_date": "1/10/24",
            },
            {
                "county_fips_2022": "13121",
                "facility_type": "MPFR_LPC",
                "status": "Decision to Proceed",
                "effective_date": "11/8/23",
            },
            {
                "county_fips_2022": "13121",
                "facility_type": "Post Office",
                "status": "Suspended",
                "effective_date": "2022-06-01",
            },
            {
                "county_fips_2022": "13121",
                "facility_type": "Post Office",
                "status": "Suspended",
                "effective_date": "2025-07-01",  # Post-2024 look-ahead!
            },
        ]
    )
    zdc_df = pd.DataFrame(
        [
            {
                "delivery_zip": "27601",
                "any_locale_consolidated": True,
                "any_sdc": True,
                "any_lpc": False,
            },
            {
                "delivery_zip": "30303",
                "any_locale_consolidated": True,
                "any_sdc": False,
                "any_lpc": False,
            },
        ]
    )
    hud_df = pd.DataFrame(
        [
            {"geoid": "37183", "zip5": "27601", "res_ratio": 1.0, "tot_ratio": 1.0},
            {"geoid": "13121", "zip5": "30303", "res_ratio": 1.0, "tot_ratio": 1.0},
            {"geoid": "27007", "zip5": "56601", "res_ratio": 1.0, "tot_ratio": 1.0},
            {"geoid": "00064", "zip5": "96950", "res_ratio": 1.0, "tot_ratio": 1.0},
        ]
    )
    mod_2024 = cal.aggregate_usps_modernization_county(
        mod_df, zdc_df, hud_df, election_year=2024
    ).set_index("county_fips_2022")
    mod_2026 = cal.aggregate_usps_modernization_county(
        mod_df, zdc_df, hud_df, election_year=2026
    ).set_index("county_fips_2022")

    assert "00064" not in mod_2024.index
    # Notice of Intent (27007) excluded in BOTH years
    assert bool(mod_2024.loc["27007", "usps_mpfr_lpc_affected_flag"]) is False
    assert bool(mod_2026.loc["27007", "usps_mpfr_lpc_affected_flag"]) is False
    # Post-2024 suspended PO excluded from 2024 (1), included in 2026 (2)
    assert int(mod_2024.loc["13121", "usps_suspended_po_count"]) == 1
    assert int(mod_2026.loc["13121", "usps_suspended_po_count"]) == 2
    # 2026-10 S&DC and ZIP consolidation strictly NULL on 2024, populated on 2026
    assert pd.isna(mod_2024.loc["37183", "usps_sdc_active_flag"])
    assert pd.isna(mod_2024.loc["37183", "usps_zip_consolidated_res_share"])
    assert bool(mod_2026.loc["37183", "usps_sdc_active_flag"]) is True
    assert float(mod_2026.loc["37183", "usps_zip_consolidated_res_share"]) == pytest.approx(1.0)

    # MAJOR-2: Without daily inclusive arrival map, cumulative <=T-K rows emit NULL
    funnel_only = pd.DataFrame(
        [
            {
                "Year": 2026,
                "election_id": "2026_general",
                "State_Abbr": "NV",
                "county_fips_2022": "32031",
                "geo_scope": "county",
                "mail_channel": "domestic_mail",
                "stage_3_mailed": 100,
                "stage_4_returned": 80,
                "stage_7_counted": 78,
                "rej_postal_late": 2,
                "arrival_share_by_t7": 0.50,
                "arrival_share_by_t3": 0.70,
                "arrival_share_by_t1": 0.85,
                "arrival_share_by_t0": 0.95,
                "arrival_share_post_t0": 0.05,
            }
        ]
    )
    no_daily = cal._prepare_7state_general_funnel(funnel_only, inclusive_arrival_map=None)
    assert pd.isna(no_daily.loc[0, "arrival_share_t7_to_t0"])
    assert pd.isna(no_daily.loc[0, "arrival_share_t3_to_t0"])
    assert pd.isna(no_daily.loc[0, "arrival_share_t1_to_t0"])
    assert float(no_daily.loc[0, "arrival_share_post_ed"]) == pytest.approx(0.05)

    with_daily = cal._prepare_7state_general_funnel(
        funnel_only, inclusive_arrival_map={(2026, "32031"): (0.48, 0.28, 0.14, 0.05)}
    )
    assert float(with_daily.loc[0, "arrival_share_t7_to_t0"]) == pytest.approx(0.48)
    assert float(with_daily.loc[0, "arrival_share_t3_to_t0"]) == pytest.approx(0.28)
    assert float(with_daily.loc[0, "arrival_share_t1_to_t0"]) == pytest.approx(0.14)


def test_late_risk_validator_fails_closed_on_kill_leak_zero_prefix_and_ct_f20() -> None:
    """Validator rejects KILL-gate leaks, ^00 HUD codes, and CT county_fips_2020 assertions."""
    base_row = {col: None for col in MAIL_LIFECYCLE_LATE_RISK_SCHEMA.names}
    base_row.update(
        {
            "Year": 2026,
            "State_Abbr": "NC",
            "county_fips_2022": "37183",
            "county_fips_2020": "37183",
            "county_name": "WAKE COUNTY",
            "return_channel_scope": "eavs_usps_only",
            "source_funnel_states": "eavs_usps_only",
            "usps_sdc_active_flag": False,
            "usps_mpfr_lpc_affected_flag": False,
            "usps_suspended_po_count": 0,
            "postal_delay_risk_tier": "low",
            "noaa_ev_storm_exposure_tier": "none",
            "late_risk_model_kill_gate_passed": False,
            "national_late_imputation_killed": True,
            "meredith_lost_votes_understate_flag": True,
        }
    )
    ok = validate_late_risk_frame(pd.DataFrame([base_row]))
    assert len(ok) == 1

    bad_leak = dict(base_row, predicted_late_rej_share=0.012)
    with pytest.raises(ValueError, match="KILL-gate violation"):
        validate_late_risk_frame(pd.DataFrame([bad_leak]))

    bad_zero = dict(base_row, county_fips_2022="00060", county_fips_2020=None)
    with pytest.raises(ValueError, match="Pacific"):
        validate_late_risk_frame(pd.DataFrame([bad_zero]))

    bad_ct = dict(base_row, State_Abbr="CT", county_fips_2022="09110", county_fips_2020="09003")
    with pytest.raises(ValueError, match="owl:sameAs"):
        validate_late_risk_frame(pd.DataFrame([bad_ct]))


# ---------------------------------------------------------------------------
# 4. BLOCKER-1..4 Regression Tests: Complement/100%, Opaque Token, SC 45087, Curable-Only
# ---------------------------------------------------------------------------


def test_blocker_1_2_3_4_complement_100pct_opaque_union_sc_and_nc_curable_only() -> None:
    """Adversarial regression suite for BLOCKER-1, BLOCKER-2, BLOCKER-3, and BLOCKER-4."""
    disp = _load_script_module("birdie_mail_disparities.py")

    # BLOCKER-1: 18/19 (complement=1), 12/14 (complement=2), and 13/13 (100% attribute)
    # MUST ALL be suppressed by apply_2d_k11_disparity_suppression AND rejected if unsuppressed!
    comp_rows = [
        {
            "Year": 2024,
            "election_type": "general",
            "State_Abbr": "NC",
            "geo_level": "county",
            "geo_id": "37183",
            "county_fips_2022": "37183",
            "return_channel_scope": "mail_only_excl_dropbox_uocava",
            "outcome_metric": "cure_completion_rate",
            "race_group": rg,
            "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_LEGACY,
            "estimator_method": "self_reported_exact",
            "control_for_first_time_vbm": False,
            "denominator_n": den,
            "numerator_n": float(num),
            "birdie_validation_mae_pp": np.nan,
            "birdie_race_free_states_status": BIRDIE_RACE_FREE_STATES_STATUS,
            "lost_votes_understatement_flag": True,
            "source_dataset_id": "test_b1",
        }
        for rg, den, num in (
            ("white_nh", 200, 80),
            ("black_nh", 19, 18),  # denom - num == 1 -> BLOCKER-1 primary!
            ("hispanic", 14, 12),  # denom - num == 2 -> BLOCKER-1 primary!
            ("asian_nh", 13, 13),  # num == denom (100% attr) -> BLOCKER-1 primary!
            ("aian_other_nh", 50, 20),
        )
    ]
    comp_sup = disp.apply_2d_k11_disparity_suppression(pd.DataFrame(comp_rows))
    comp_by_rg = comp_sup.set_index("race_group")
    for bad_rg in ("black_nh", "hispanic", "asian_nh"):
        assert bool(comp_by_rg.loc[bad_rg, "is_k11_suppressed"]) is True
        assert str(comp_by_rg.loc[bad_rg, "suppression_reason"]) == "k11_suppressed"
        assert pd.isna(comp_by_rg.loc[bad_rg, "denominator_n"])
        assert pd.isna(comp_by_rg.loc[bad_rg, "numerator_n"])
    assert set(comp_sup["suppression_reason"].unique()) <= {"none", "k11_suppressed"}
    validated_comp = validate_birdie_disparities_frame(comp_sup)
    assert len(validated_comp) == 5

    # Validator MUST fail closed if someone tries to pass unsuppressed 18/19 or 13/13 or non-opaque!
    for bad_den, bad_num, err_match in (
        (19, 18.0, "unsuppressed_small_complement_cells"),
        (14, 12.0, "unsuppressed_small_complement_cells"),
        (13, 13.0, "unsuppressed_100pct_attribute_cells"),
    ):
        bad_row = {
            "Year": 2024,
            "election_type": "general",
            "State_Abbr": "NC",
            "geo_level": "state",
            "geo_id": "NC",
            "county_fips_2022": None,
            "return_channel_scope": "mail_only_excl_dropbox_uocava",
            "outcome_metric": "cure_completion_rate",
            "race_group": "white_nh",
            "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_LEGACY,
            "estimator_method": "self_reported_exact",
            "control_for_first_time_vbm": False,
            "denominator_n": bad_den,
            "numerator_n": bad_num,
            "rate_est": bad_num / bad_den,
            "rate_se_dual_bootstrap": 0.01,
            "rate_ci95_lo": 0.5,
            "rate_ci95_hi": 1.0,
            "disparity_vs_white_pp": None,
            "disparity_ci95_lo_pp": None,
            "disparity_ci95_hi_pp": None,
            "is_k11_suppressed": False,
            "suppression_reason": "none",
            "birdie_validation_mae_pp": None,
            "birdie_race_free_states_status": BIRDIE_RACE_FREE_STATES_STATUS,
            "lost_votes_understatement_flag": True,
            "source_dataset_id": "bad",
        }
        with pytest.raises(ValueError, match=err_match):
            validate_birdie_disparities_frame(pd.DataFrame([bad_row]))

    # Non-opaque legacy suppression_reason token MUST fail closed!
    bad_opaque = comp_sup.iloc[[1]].copy()
    bad_opaque["suppression_reason"] = "primary_k_lt_11"
    with pytest.raises(ValueError, match="Invalid suppression_reason"):
        validate_birdie_disparities_frame(bad_opaque)

    # BLOCKER-2 adversarial SC Union County (45087) test:
    # Only 45087 has 1/32 black_nh rejected; 45001 and 45003 have 0/50 and 0/60.
    # Even though SC state black_nh (1/142) is suppressed, Dim 2 MUST suppress >= 2 counties
    # with identical opaque "k11_suppressed" so Union County (45087) CANNOT be isolated!
    sc_df = pd.DataFrame(
        [
            {
                "Year": 2026,
                "county_fips_2022": "45087",
                "race_group": "black",
                "ballots_returned": 32,
                "ballots_rejected": 1,
            },
            {
                "Year": 2026,
                "county_fips_2022": "45087",
                "race_group": "white",
                "ballots_returned": 62,
                "ballots_rejected": 0,
            },
            {
                "Year": 2026,
                "county_fips_2022": "45001",
                "race_group": "black",
                "ballots_returned": 50,
                "ballots_rejected": 0,
            },
            {
                "Year": 2026,
                "county_fips_2022": "45001",
                "race_group": "white",
                "ballots_returned": 100,
                "ballots_rejected": 0,
            },
            {
                "Year": 2026,
                "county_fips_2022": "45003",
                "race_group": "black",
                "ballots_returned": 60,
                "ballots_rejected": 0,
            },
            {
                "Year": 2026,
                "county_fips_2022": "45003",
                "race_group": "white",
                "ballots_returned": 120,
                "ballots_rejected": 0,
            },
        ]
    )
    sc_out, sc_audit = disp.build_mail_disparities_table(sc_race_df=sc_df)
    sc_black_counties = sc_out[
        (sc_out["geo_level"] == "county") & (sc_out["race_group"] == "black_nh")
    ]
    assert int(sc_black_counties["is_k11_suppressed"].sum()) >= 2
    assert set(
        sc_black_counties.loc[sc_black_counties["is_k11_suppressed"], "suppression_reason"]
    ) == {"k11_suppressed"}
    assert sc_audit["single_cell_cross_county_leaks"] == 0
    assert sc_audit["non_opaque_suppression_reason_leaks"] == 0

    # BLOCKER-4 & BLOCKER-3 & BLOCKER-2 (cross-metric):
    # NC panel with 20 ACCEPTED - CURED, 30 WITNESS INFO INCOMPLETE, and 50 RETURNED AFTER DEADLINE
    # -> curable-only cure_completion_rate denominator MUST be 50 (rate=0.40), NOT 100 (0.20)!
    nc_curable_rows = []
    for status, cnt in (
        ("ACCEPTED", 150),
        ("ACCEPTED - CURED", 20),
        ("WITNESS INFO INCOMPLETE", 30),
        ("RETURNED AFTER DEADLINE", 50),  # Statutorily uncurable -> MUST NOT enter cure denom!
    ):
        for _ in range(cnt):
            nc_curable_rows.append(
                {
                    "election_year": 2024,
                    "county_fips_2022": "37183",
                    "race": "WHITE",
                    "ethnicity": "NOT HISPANIC OR NOT LATINO",
                    "voting_method": "MAIL",
                    "ballot_status": status,
                    "ballot_send_dt": "2024-10-01",
                    "ballot_rtn_dt": "2024-11-04"
                    if status != "RETURNED AFTER DEADLINE"
                    else "2024-11-07",
                    "uocava_flag": False,
                }
            )
    # Add BLACK with 12 late + 15 witness + 15 cured + 100 accepted (+ 2 sig mismatch)
    for status, cnt in (
        ("ACCEPTED", 100),
        ("ACCEPTED - CURED", 15),
        ("WITNESS INFO INCOMPLETE", 15),
        ("RETURNED AFTER DEADLINE", 12),
        ("SIGNATURE DIFFERENT", 2),  # Triggers cross-metric Dim 3 suppression!
    ):
        for _ in range(cnt):
            nc_curable_rows.append(
                {
                    "election_year": 2024,
                    "county_fips_2022": "37183",
                    "race": "BLACK OR AFRICAN AMERICAN",
                    "ethnicity": "NOT HISPANIC OR NOT LATINO",
                    "voting_method": "MAIL",
                    "ballot_status": status,
                    "ballot_send_dt": "2024-10-01",
                    "ballot_rtn_dt": "2024-11-04"
                    if status != "RETURNED AFTER DEADLINE"
                    else "2024-11-07",
                    "uocava_flag": False,
                }
            )
    fl_df = pd.DataFrame(
        [
            {
                "election_date": "03/17/2020",
                "vote_mode": "A",
                "county": "DAD",
                "race": 5,
                "vote_count": 500,
            },
            {
                "election_date": "03/17/2020",
                "vote_mode": "B",
                "county": "DAD",
                "race": 5,
                "vote_count": 15,
            },
            {
                "election_date": "03/17/2020",
                "vote_mode": "A",
                "county": "DAD",
                "race": 3,
                "vote_count": 300,
            },
            {
                "election_date": "03/17/2020",
                "vote_mode": "B",
                "county": "DAD",
                "race": 3,
                "vote_count": 15,
            },
        ]
    )
    nc_fl_out, nc_fl_audit = disp.build_mail_disparities_table(
        nc_panel_df=pd.DataFrame(nc_curable_rows),
        fl_agg_df=fl_df,
    )
    assert nc_fl_audit["single_cell_cross_metric_leaks"] == 0
    assert nc_fl_audit["unsuppressed_small_complement_cells"] == 0
    assert nc_fl_audit["unsuppressed_100pct_attribute_cells"] == 0
    assert nc_fl_audit["non_opaque_suppression_reason_leaks"] == 0

    # Verify BLOCKER-4 curable-only denominator on NC WHITE cure_completion_rate
    nc_w_cure = nc_fl_out[
        (nc_fl_out["State_Abbr"] == "NC")
        & (nc_fl_out["geo_level"] == "state")
        & (nc_fl_out["outcome_metric"] == "cure_completion_rate")
        & (nc_fl_out["race_group"] == "white_nh")
    ].iloc[0]
    assert int(nc_w_cure["denominator_n"]) == 50  # 20 cured + 30 witness ONLY (excl 50 late!)
    assert float(nc_w_cure["numerator_n"]) == 20.0
    assert float(nc_w_cure["rate_est"]) == pytest.approx(0.40)

    # Verify BLOCKER-3 election_type & return_channel_scope tagging
    assert set(nc_fl_out.loc[nc_fl_out["State_Abbr"] == "NC", "election_type"]) == {"general"}
    assert set(nc_fl_out.loc[nc_fl_out["State_Abbr"] == "NC", "return_channel_scope"]) == {
        "mail_only_excl_dropbox_uocava"
    }
    assert set(nc_fl_out.loc[nc_fl_out["State_Abbr"] == "FL", "election_type"]) == {"primary"}
    assert set(nc_fl_out.loc[nc_fl_out["State_Abbr"] == "FL", "return_channel_scope"]) == {
        "all_mail_absentee_county_agg"
    }

    # Unvalidated coarse-county BIRDiE on a race-free state MUST fail closed!
    bad_birdie = nc_fl_out.iloc[[0]].copy()
    bad_birdie["State_Abbr"] = "ME"
    bad_birdie["geo_level"] = "county"
    bad_birdie["geo_id"] = "23005"
    bad_birdie["county_fips_2022"] = "23005"
    bad_birdie["estimator_method"] = "birdie_mr_dual_bootstrap"
    bad_birdie["birdie_validation_mae_pp"] = 1.52
    bad_birdie["is_k11_suppressed"] = False
    bad_birdie["suppression_reason"] = "none"
    with pytest.raises(ValueError, match="unvalidated_birdie_race_free_rows"):
        validate_birdie_disparities_frame(bad_birdie)


# ---------------------------------------------------------------------------
# 5. Tier C ingest() End-to-End Receipt + ODCS Parity + Hygiene Guard
# ---------------------------------------------------------------------------


def test_tier_c_ingest_roundtrip_and_repo_hygiene(tmp_path: Path) -> None:
    """Tier C ingest verifies receipts, writes ODCS contracts, and enforces zero host paths."""
    src_dir = tmp_path / "staged"
    src_dir.mkdir(parents=True)

    late_row = {col: None for col in MAIL_LIFECYCLE_LATE_RISK_SCHEMA.names}
    late_row.update(
        {
            "Year": 2026,
            "State_Abbr": "CT",
            "county_fips_2022": "09110",
            "county_fips_2020": None,
            "county_name": "CAPITOL PLANNING REGION",
            "return_channel_scope": "eavs_usps_only",
            "source_funnel_states": "eavs_usps_only",
            "usps_spm_fcm_on_time_pct": 85.0,
            "usps_spm_em_on_time_pct": 93.0,
            "usps_spm_avg_days_to_deliver": 2.5,
            "usps_spm_fcm_native_zcta3_share": 1.0,
            "usps_sdc_active_flag": True,
            "usps_mpfr_lpc_affected_flag": False,
            "usps_suspended_po_count": 0,
            "usps_zip_consolidated_res_share": 0.25,
            "usps_sdc_zip_res_share": 0.50,
            "postal_delay_risk_tier": "elevated",
            "noaa_ev_rainy_day_share": 0.13,
            "noaa_ev_snow_day_share": 0.0,
            "noaa_ev_heavy_precip_days": 0,
            "noaa_ev_max_daily_prcp_mm": 12.0,
            "noaa_ev_storm_exposure_tier": "none",
            "postmark_grace_days": 0,
            "late_risk_model_kill_gate_passed": False,
            "national_late_imputation_killed": True,
            "meredith_lost_votes_understate_flag": True,
        }
    )
    late_df = validate_late_risk_frame(pd.DataFrame([late_row]))
    write_parquet_with_receipt(
        late_df,
        src_dir / LATE_RISK_PARQUET_NAME,
        source_urls=["https://example.org/usps"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    disp_rows = [
        {
            "Year": 2024,
            "election_type": "general",
            "State_Abbr": "NC",
            "geo_level": "state",
            "geo_id": "NC",
            "county_fips_2022": None,
            "return_channel_scope": "mail_only_excl_dropbox_uocava",
            "outcome_metric": "rej_postal_late_rate",
            "race_group": "white_nh",
            "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_LEGACY,
            "estimator_method": "self_reported_exact",
            "control_for_first_time_vbm": False,
            "denominator_n": 1000,
            "numerator_n": 15.0,
            "rate_est": 0.015,
            "rate_se_dual_bootstrap": 0.003844,
            "rate_ci95_lo": 0.0091,
            "rate_ci95_hi": 0.0246,
            "disparity_vs_white_pp": None,
            "disparity_ci95_lo_pp": None,
            "disparity_ci95_hi_pp": None,
            "is_k11_suppressed": False,
            "suppression_reason": "none",
            "birdie_validation_mae_pp": None,
            "birdie_race_free_states_status": BIRDIE_RACE_FREE_STATES_STATUS,
            "lost_votes_understatement_flag": True,
            "source_dataset_id": "nc_test",
        },
        {
            "Year": 2024,
            "election_type": "general",
            "State_Abbr": "NC",
            "geo_level": "state",
            "geo_id": "NC",
            "county_fips_2022": None,
            "return_channel_scope": "mail_only_excl_dropbox_uocava",
            "outcome_metric": "rej_postal_late_rate",
            "race_group": "black_nh",
            "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_LEGACY,
            "estimator_method": "self_reported_exact",
            "control_for_first_time_vbm": False,
            "denominator_n": 500,
            "numerator_n": 15.0,
            "rate_est": 0.030,
            "rate_se_dual_bootstrap": 0.007629,
            "rate_ci95_lo": 0.0182,
            "rate_ci95_hi": 0.0489,
            "disparity_vs_white_pp": 1.50,
            "disparity_ci95_lo_pp": -0.05,
            "disparity_ci95_hi_pp": 3.45,
            "is_k11_suppressed": False,
            "suppression_reason": "none",
            "birdie_validation_mae_pp": None,
            "birdie_race_free_states_status": BIRDIE_RACE_FREE_STATES_STATUS,
            "lost_votes_understatement_flag": True,
            "source_dataset_id": "nc_test",
        },
    ]
    disp_df = validate_birdie_disparities_frame(pd.DataFrame(disp_rows))
    write_parquet_with_receipt(
        disp_df,
        src_dir / BIRDIE_DISPARITIES_PARQUET_NAME,
        source_urls=["https://example.org/nc"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    data_dir = tmp_path / "data"
    out = ingest(data_dir=data_dir, source_dir=src_dir, verify_receipts=True)
    assert set(out.keys()) == {"mail_lifecycle_late_risk", "mail_lifecycle_birdie_disparities_k11"}

    for key, pq_path in out.items():
        verify_parquet_receipt(pq_path)
        contract = build_odcs_contract_from_parquet(pq_path, DATASET_SPECS[key])
        assert_odcs_arrow_parity(pq_path, contract)

    df_late = read_mail_late_risk(out["mail_lifecycle_late_risk"])
    df_disp = read_mail_birdie_disparities(out["mail_lifecycle_birdie_disparities_k11"])
    assert_entity_grain_pii_clean(df_late, entity_grain="voter_aggregate")
    assert_entity_grain_pii_clean(df_disp, entity_grain="voter_aggregate")
    assert len(df_late) == 1
    assert len(df_disp) == 2

    # Hygiene check across all 4 owned Wave 2 D4 files: zero em/en dashes and zero host paths
    owned_files = [
        REPO_ROOT / "companions/state_admin/mail_late_risk_ingest.py",
        REPO_ROOT / "scripts/dreams/mail_lifecycle/calibrate_late_risk.py",
        REPO_ROOT / "scripts/dreams/mail_lifecycle/birdie_mail_disparities.py",
        REPO_ROOT / "tests/test_mail_late_risk.py",
    ]
    forbidden_prefixes = (
        f"{chr(47)}Users{chr(47)}",
        f"{chr(47)}home{chr(47)}",
    )
    for path in owned_files:
        text = path.read_text(encoding="utf-8")
        assert "\u2014" not in text, f"Em dash found in {path.name}"
        assert "\u2013" not in text, f"En dash found in {path.name}"
        for bad in forbidden_prefixes:
            assert bad not in text, f"Host path prefix {bad!r} found in {path.name}"
