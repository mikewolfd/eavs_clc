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
    audit_k11_disparities_suppression,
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

    # Strong cross-state linear signal across 4 states -> PASS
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
                    "usps_sdc_active_flag": float(i % 4 == 0),
                    "usps_mpfr_lpc_affected_flag": 0.0,
                    "usps_suspended_po_count": float(i % 5 == 0),
                    "usps_zip_consolidated_res_share": float(rng.uniform(0.0, 0.4)),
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
                    "usps_sdc_active_flag": float(i % 3 == 0),
                    "usps_mpfr_lpc_affected_flag": 0.0,
                    "usps_suspended_po_count": float(i % 4 == 0),
                    "usps_zip_consolidated_res_share": float(rng.uniform(0.0, 0.3)),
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
                    "usps_sdc_active_flag": 0.0,
                    "usps_mpfr_lpc_affected_flag": 0.0,
                    "usps_suspended_po_count": 0.0,
                    "usps_zip_consolidated_res_share": 0.1,
                    "noaa_ev_rainy_day_share": 0.1,
                    "noaa_ev_snow_day_share": 0.0,
                    "noaa_ev_heavy_precip_days": 0.0,
                }
            )
    gate_kill_mae, _ = cal.evaluate_mail_late_risk_loso(pd.DataFrame(rows_kill_mae))
    assert gate_kill_mae.loso_mae_pp > 1.5
    assert gate_kill_mae.kill_gate_passed is False


# ---------------------------------------------------------------------------
# 3. USPS ^00 Filter, Modernization Aggregation, Risk Tiers, & Validators
# ---------------------------------------------------------------------------


def test_usps_spm_zero_prefix_filter_modernization_and_risk_tiers() -> None:
    """Pacific ^00 HUD codes are stripped, inactive MPFRs excluded, and tiers deterministic."""
    cal = _load_script_module("calibrate_late_risk.py")

    spm_df = pd.DataFrame(
        [
            {
                "Year": 2026,
                "county_fips_2022": "00060",
                "mail_class": "single_piece_first_class",
                "weighted_on_time_pct": 70.0,
                "weighted_avg_days_to_deliver": 3.5,
                "native_zcta3_weight_share": 0.0,
                "low_volume_weight_share": 0.0,
            },
            {
                "Year": 2026,
                "county_fips_2022": "09110",
                "mail_class": "single_piece_first_class",
                "weighted_on_time_pct": 88.0,
                "weighted_avg_days_to_deliver": 2.4,
                "native_zcta3_weight_share": 1.0,
                "low_volume_weight_share": 0.0,
            },
            {
                "Year": 2026,
                "county_fips_2022": "09110",
                "mail_class": "election_mail",
                "weighted_on_time_pct": 95.0,
                "weighted_avg_days_to_deliver": 1.9,
                "native_zcta3_weight_share": 1.0,
                "low_volume_weight_share": 0.0,
            },
        ]
    )
    spm_agg = cal.aggregate_usps_spm_county(spm_df)
    assert "00060" not in set(spm_agg["county_fips_2022"])
    assert list(spm_agg["county_fips_2022"]) == ["09110"]
    assert float(spm_agg.loc[0, "usps_spm_fcm_on_time_pct"]) == pytest.approx(88.0)

    mod_df = pd.DataFrame(
        [
            {"county_fips_2022": "37183", "facility_type": "S&DC", "status": "Active S&DC"},
            {
                "county_fips_2022": "37183",
                "facility_type": "MPFR_LPC",
                "status": "Decision Not to Proceed",
            },
            {
                "county_fips_2022": "13121",
                "facility_type": "MPFR_LPC",
                "status": "Decision to Proceed",
            },
            {"county_fips_2022": "13121", "facility_type": "Post Office", "status": "Suspended"},
            {"county_fips_2022": "13121", "facility_type": "Post Office", "status": "Suspended"},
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
            {"geoid": "00064", "zip5": "96950", "res_ratio": 1.0, "tot_ratio": 1.0},
        ]
    )
    mod_c = cal.aggregate_usps_modernization_county(mod_df, zdc_df, hud_df).set_index(
        "county_fips_2022"
    )
    assert "00064" not in mod_c.index
    assert bool(mod_c.loc["37183", "usps_sdc_active_flag"]) is True
    assert bool(mod_c.loc["37183", "usps_mpfr_lpc_affected_flag"]) is False
    assert bool(mod_c.loc["13121", "usps_mpfr_lpc_affected_flag"]) is True
    assert int(mod_c.loc["13121", "usps_suspended_po_count"]) == 2

    tier_df = pd.DataFrame(
        [
            {
                "usps_spm_fcm_on_time_pct": 90.0,
                "usps_spm_avg_days_to_deliver": 2.4,
                "usps_sdc_active_flag": False,
                "usps_mpfr_lpc_affected_flag": False,
                "usps_suspended_po_count": 0,
                "usps_zip_consolidated_res_share": 0.1,
            },
            {
                "usps_spm_fcm_on_time_pct": 68.0,
                "usps_spm_avg_days_to_deliver": 3.5,
                "usps_sdc_active_flag": True,
                "usps_mpfr_lpc_affected_flag": False,
                "usps_suspended_po_count": 2,
                "usps_zip_consolidated_res_share": 0.6,
            },
        ]
    )
    tiers = cal.classify_postal_delay_risk_tier(tier_df).tolist()
    assert tiers == ["low", "critical"]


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

    # Leak prediction when killed -> fail closed
    bad_leak = dict(base_row, predicted_late_rej_share=0.012)
    with pytest.raises(ValueError, match="KILL-gate violation"):
        validate_late_risk_frame(pd.DataFrame([bad_leak]))

    # ^00 Pacific HUD code -> fail closed
    bad_zero = dict(base_row, county_fips_2022="00060", county_fips_2020=None)
    with pytest.raises(ValueError, match="Pacific"):
        validate_late_risk_frame(pd.DataFrame([bad_zero]))

    # CT Planning Region asserting 1:1 county_fips_2020 -> fail closed
    bad_ct = dict(base_row, State_Abbr="CT", county_fips_2022="09110", county_fips_2020="09003")
    with pytest.raises(ValueError, match="owl:sameAs"):
        validate_late_risk_frame(pd.DataFrame([bad_ct]))


# ---------------------------------------------------------------------------
# 4. Self-Reported Race Disparities: 2D k>=11 Suppression & White Guard
# ---------------------------------------------------------------------------


def test_birdie_disparities_2d_k11_suppression_nc_fl_sc_and_zero_leaks() -> None:
    """Enforces domestic_mail date filter, 2D k>=11 complementary guard, and white-ref guard."""
    disp = _load_script_module("birdie_mail_disparities.py")

    # Build synthetic NC panel across 2 counties (37183 Wake, 37063 Durham):
    # Wake: WHITE=200 (15 late), BLACK=100 (12 late), HISPANIC=50 (3 late -> primary k<11)
    # Durham: WHITE=150 (12 late), BLACK=80 (0 late), HISPANIC=40 (0 late)
    # Plus IN PERSON & UOCAVA & date-typo rows that MUST be excluded!
    nc_rows = []
    # Wake WHITE: 185 accepted (150 early, 35 at T-1), 15 late
    for i in range(185):
        nc_rows.append(
            {
                "election_year": 2024,
                "county_fips_2022": "37183",
                "race": "WHITE",
                "ethnicity": "NOT HISPANIC OR NOT LATINO",
                "voting_method": "MAIL",
                "ballot_status": "ACCEPTED",
                "ballot_send_dt": "2024-10-01",
                "ballot_rtn_dt": "2024-11-04" if i < 35 else "2024-10-20",
                "uocava_flag": False,
            }
        )
    for _ in range(15):
        nc_rows.append(
            {
                "election_year": 2024,
                "county_fips_2022": "37183",
                "race": "WHITE",
                "ethnicity": "NOT HISPANIC OR NOT LATINO",
                "voting_method": "MAIL",
                "ballot_status": "RETURNED AFTER DEADLINE",
                "ballot_send_dt": "2024-10-01",
                "ballot_rtn_dt": "2024-11-07",
                "uocava_flag": False,
            }
        )
    # Wake BLACK: 88 accepted (20 at T-2), 12 late
    for i in range(88):
        nc_rows.append(
            {
                "election_year": 2024,
                "county_fips_2022": "37183",
                "race": "BLACK OR AFRICAN AMERICAN",
                "ethnicity": "NOT HISPANIC OR NOT LATINO",
                "voting_method": "MAIL",
                "ballot_status": "ACCEPTED",
                "ballot_send_dt": "2024-10-01",
                "ballot_rtn_dt": "2024-11-03" if i < 20 else "2024-10-22",
                "uocava_flag": False,
            }
        )
    for _ in range(12):
        nc_rows.append(
            {
                "election_year": 2024,
                "county_fips_2022": "37183",
                "race": "BLACK OR AFRICAN AMERICAN",
                "ethnicity": "NOT HISPANIC OR NOT LATINO",
                "voting_method": "MAIL",
                "ballot_status": "RETURNED AFTER DEADLINE",
                "ballot_send_dt": "2024-10-01",
                "ballot_rtn_dt": "2024-11-06",
                "uocava_flag": False,
            }
        )
    # Wake HISPANIC: 47 accepted, 3 late (1 <= 3 < 11 -> PRIMARY SUPPRESSED!)
    for _ in range(47):
        nc_rows.append(
            {
                "election_year": 2024,
                "county_fips_2022": "37183",
                "race": "OTHER",
                "ethnicity": "HISPANIC OR LATINO",
                "voting_method": "MAIL",
                "ballot_status": "ACCEPTED",
                "ballot_send_dt": "2024-10-01",
                "ballot_rtn_dt": "2024-10-24",
                "uocava_flag": False,
            }
        )
    for _ in range(3):
        nc_rows.append(
            {
                "election_year": 2024,
                "county_fips_2022": "37183",
                "race": "OTHER",
                "ethnicity": "HISPANIC OR LATINO",
                "voting_method": "MAIL",
                "ballot_status": "RETURNED AFTER DEADLINE",
                "ballot_send_dt": "2024-10-01",
                "ballot_rtn_dt": "2024-11-08",
                "uocava_flag": False,
            }
        )
    # Durham: WHITE=138 acc + 12 late, BLACK=80 acc, HISPANIC=40 acc
    for _ in range(138):
        nc_rows.append(
            {
                "election_year": 2024,
                "county_fips_2022": "37063",
                "race": "WHITE",
                "ethnicity": "NOT HISPANIC OR NOT LATINO",
                "voting_method": "MAIL",
                "ballot_status": "ACCEPTED",
                "ballot_send_dt": "2024-10-01",
                "ballot_rtn_dt": "2024-10-21",
                "uocava_flag": False,
            }
        )
    for _ in range(12):
        nc_rows.append(
            {
                "election_year": 2024,
                "county_fips_2022": "37063",
                "race": "WHITE",
                "ethnicity": "NOT HISPANIC OR NOT LATINO",
                "voting_method": "MAIL",
                "ballot_status": "RETURNED AFTER DEADLINE",
                "ballot_send_dt": "2024-10-01",
                "ballot_rtn_dt": "2024-11-07",
                "uocava_flag": False,
            }
        )
    for race_txt, eth_txt, cnt in (
        ("BLACK OR AFRICAN AMERICAN", "NOT HISPANIC OR NOT LATINO", 80),
        ("OTHER", "HISPANIC OR LATINO", 40),
    ):
        for _ in range(cnt):
            nc_rows.append(
                {
                    "election_year": 2024,
                    "county_fips_2022": "37063",
                    "race": race_txt,
                    "ethnicity": eth_txt,
                    "voting_method": "MAIL",
                    "ballot_status": "ACCEPTED",
                    "ballot_send_dt": "2024-10-01",
                    "ballot_rtn_dt": "2024-10-21",
                    "uocava_flag": False,
                }
            )
    # Excluded contaminants: IN PERSON, UOCAVA, and date-typo (2224)
    nc_rows.append(
        {
            "election_year": 2024,
            "county_fips_2022": "37183",
            "race": "WHITE",
            "ethnicity": "NOT HISPANIC OR NOT LATINO",
            "voting_method": "IN PERSON",
            "ballot_status": "ACCEPTED",
            "ballot_send_dt": "2024-10-20",
            "ballot_rtn_dt": "2024-10-20",
            "uocava_flag": False,
        }
    )
    nc_rows.append(
        {
            "election_year": 2024,
            "county_fips_2022": "37183",
            "race": "WHITE",
            "ethnicity": "NOT HISPANIC OR NOT LATINO",
            "voting_method": "MAIL",
            "ballot_status": "RETURNED AFTER DEADLINE",
            "ballot_send_dt": "2024-10-01",
            "ballot_rtn_dt": "2024-11-09",
            "uocava_flag": True,
        }
    )
    nc_rows.append(
        {
            "election_year": 2024,
            "county_fips_2022": "37183",
            "race": "WHITE",
            "ethnicity": "NOT HISPANIC OR NOT LATINO",
            "voting_method": "MAIL",
            "ballot_status": "ACCEPTED",
            "ballot_send_dt": "2024-10-01",
            "ballot_rtn_dt": "2224-01-10",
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
                "vote_count": 12,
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
            {
                "election_date": "03/17/2020",
                "vote_mode": "A",
                "county": "BRO",
                "race": 5,
                "vote_count": 400,
            },
            {
                "election_date": "03/17/2020",
                "vote_mode": "B",
                "county": "BRO",
                "race": 5,
                "vote_count": 14,
            },
            {
                "election_date": "03/17/2020",
                "vote_mode": "A",
                "county": "BRO",
                "race": 3,
                "vote_count": 200,
            },
            {
                "election_date": "03/17/2020",
                "vote_mode": "B",
                "county": "BRO",
                "race": 3,
                "vote_count": 4,
            },
        ]
    )

    out_df, audit = disp.build_mail_disparities_table(
        nc_panel_df=pd.DataFrame(nc_rows),
        fl_agg_df=fl_df,
    )
    assert audit["unsuppressed_small_denom_cells"] == 0
    assert audit["unsuppressed_small_num_cells"] == 0
    assert audit["single_cell_within_stratum_leaks"] == 0
    assert audit["single_cell_cross_county_leaks"] == 0
    assert audit["suppressed_white_disparity_leaks"] == 0
    assert audit["unvalidated_birdie_race_free_rows"] == 0

    assert (out_df["race_taxonomy_vintage"] == RACE_TAXONOMY_VINTAGE_LEGACY).all()
    assert out_df["lost_votes_understatement_flag"].all()
    assert (out_df["birdie_race_free_states_status"] == BIRDIE_RACE_FREE_STATES_STATUS).all()

    # Check Wake rej_postal_late_rate: Hispanic (3/50) primary-suppressed AND Black (12/100)
    # complementarily suppressed so Wake has >= 2 suppressed cells (zero single-cell leak!).
    wake_late = out_df[
        (out_df["geo_id"] == "37183") & (out_df["outcome_metric"] == "rej_postal_late_rate")
    ]
    assert int(wake_late["is_k11_suppressed"].sum()) >= 2
    assert (
        wake_late.loc[wake_late["race_group"] == "hispanic", "suppression_reason"].iloc[0]
        == "primary_k_lt_11"
    )
    # Check FL Broward black_nh (4/204) primary-suppressed -> triggers complementary on DAD too
    # (because FL state total is published!) so zero cross-county differencing leak!
    fl_c = out_df[(out_df["State_Abbr"] == "FL") & (out_df["geo_level"] == "county")]
    fl_black = fl_c[fl_c["race_group"] == "black_nh"]
    assert int(fl_black["is_k11_suppressed"].sum()) == 2

    # White-reference guard: if white_nh is suppressed, disparity_vs_white_pp MUST be NULL
    white_small = pd.DataFrame(
        [
            {
                "Year": 2024,
                "State_Abbr": "NC",
                "geo_level": "county",
                "geo_id": "37001",
                "county_fips_2022": "37001",
                "outcome_metric": "rej_postal_late_rate",
                "race_group": "white_nh",
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_LEGACY,
                "estimator_method": "self_reported_exact",
                "control_for_first_time_vbm": False,
                "denominator_n": 100,
                "numerator_n": 3.0,  # primary suppressed!
                "birdie_validation_mae_pp": np.nan,
                "birdie_race_free_states_status": BIRDIE_RACE_FREE_STATES_STATUS,
                "lost_votes_understatement_flag": True,
                "source_dataset_id": "test",
            },
            {
                "Year": 2024,
                "State_Abbr": "NC",
                "geo_level": "county",
                "geo_id": "37001",
                "county_fips_2022": "37001",
                "outcome_metric": "rej_postal_late_rate",
                "race_group": "black_nh",
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_LEGACY,
                "estimator_method": "self_reported_exact",
                "control_for_first_time_vbm": False,
                "denominator_n": 200,
                "numerator_n": 20.0,
                "birdie_validation_mae_pp": np.nan,
                "birdie_race_free_states_status": BIRDIE_RACE_FREE_STATES_STATUS,
                "lost_votes_understatement_flag": True,
                "source_dataset_id": "test",
            },
            {
                "Year": 2024,
                "State_Abbr": "NC",
                "geo_level": "county",
                "geo_id": "37001",
                "county_fips_2022": "37001",
                "outcome_metric": "rej_postal_late_rate",
                "race_group": "hispanic",
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_LEGACY,
                "estimator_method": "self_reported_exact",
                "control_for_first_time_vbm": False,
                "denominator_n": 300,
                "numerator_n": 40.0,
                "birdie_validation_mae_pp": np.nan,
                "birdie_race_free_states_status": BIRDIE_RACE_FREE_STATES_STATUS,
                "lost_votes_understatement_flag": True,
                "source_dataset_id": "test",
            },
        ]
    )
    w_sup = disp.apply_2d_k11_disparity_suppression(white_small)
    assert w_sup["disparity_vs_white_pp"].isna().all()
    assert audit_k11_disparities_suppression(w_sup)["suppressed_white_disparity_leaks"] == 0

    # Unvalidated coarse-county BIRDiE on a race-free state MUST fail closed in validator!
    bad_birdie = w_sup.iloc[[2]].copy()
    bad_birdie["State_Abbr"] = "ME"
    bad_birdie["geo_id"] = "23005"
    bad_birdie["county_fips_2022"] = "23005"
    bad_birdie["estimator_method"] = "birdie_mr_dual_bootstrap"
    bad_birdie["birdie_validation_mae_pp"] = 1.52  # > 1.5 pp KILL!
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
            "State_Abbr": "NC",
            "geo_level": "state",
            "geo_id": "NC",
            "county_fips_2022": None,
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
            "State_Abbr": "NC",
            "geo_level": "state",
            "geo_id": "NC",
            "county_fips_2022": None,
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
