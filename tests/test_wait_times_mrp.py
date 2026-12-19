"""Pure 8-dependency unit and ODCS contract tests for Dream #5 MRP and AGOL discovery."""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from companions.common import (
    assert_entity_grain_pii_clean,
    receipt_path_for,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import (
    CONCEPT_REGISTRY,
    assert_concept_type_consistency,
    assert_odcs_arrow_parity,
    build_odcs_contract,
    build_odcs_contract_from_parquet,
)
from companions.shocks_polls import wait_times_mrp_ingest as wtmi
from scripts.dreams.wait_times_mrp import discover_agol_wait_feeds as dawf
from scripts.dreams.wait_times_mrp import fit_spae_mrp as fsm

REPO_ROOT = Path(__file__).resolve().parents[1]


def _sample_mrp_killed_df() -> pd.DataFrame:
    base = {col: None for col in wtmi.POLLING_WAIT_TIMES_MRP_COUNTY_ALLOWLIST}

    row_ct = dict(base)
    row_ct.update(
        {
            "Year": 2024,
            "State_Abbr": "ct",
            "county_fips_2022": "9110",
            "county_fips_2020": None,
            "voting_model": "precinct_traditional",
            "polling_wait_minutes": None,
            "polling_wait_source": "suppressed_kill_gate",
            "mrp_scale_basis": "suppressed_kill_gate",
            "state_mrp_wait_mean_minutes": 10.4,
            "state_mrp_wait_over_30m_prob": 0.085,
            "state_mrp_wait_over_60m_prob": 0.015,
            "spae_direct_wait_valid_n": 18,
            "spae_direct_effective_n": 14.2,
            "spae_direct_wait_mean_minutes": 11.1,
            "spae_direct_wait_over_30m_share": 0.11,
            "density_calibrated_site_load": 1450.0,
            "prior_cycle_site_count": 195,
            "current_cycle_site_count": 193,
            "site_load_change_pct": 4.2,
            "consolidation_load_spike_gt100pct": False,
            "consolidation_shock_source": "no_spike",
            "median_site_shift_miles": 0.04,
            "distance_jump_gt025mi_flag": False,
            "mrp_point_estimates_killed": True,
            "mrp_kill_gate_passed": False,
            "mrp_cv_spearman_weighted": 0.505,
            "mrp_cv_ppi90_coverage": 0.869,
        }
    )

    row_fl_live = dict(base)
    row_fl_live.update(
        {
            "Year": 2024,
            "State_Abbr": "FL",
            "county_fips_2022": "12011",
            "county_fips_2020": "12011",
            "voting_model": "hybrid",
            "polling_wait_minutes": 27.5,
            "polling_wait_source": "live_telemetry_observed",
            "mrp_scale_basis": "live_telemetry_continuous",
            "state_mrp_wait_mean_minutes": 14.2,
            "state_mrp_wait_over_30m_prob": 0.145,
            "state_mrp_wait_over_60m_prob": 0.032,
            "spae_direct_wait_valid_n": 15,
            "spae_direct_effective_n": 12.1,
            "spae_direct_wait_mean_minutes": 18.0,
            "spae_direct_wait_over_30m_share": 0.20,
            "telemetry_election_year": 2024,
            "telemetry_sites_observed": 200,
            "telemetry_sites_reporting": 120,
            "telemetry_wait_measurement_type": "continuous",
            "telemetry_wait_median_minutes": 27.5,
            "telemetry_wait_p90_minutes": 33.5,
            "density_calibrated_site_load": 1580.0,
            "prior_cycle_site_count": 577,
            "current_cycle_site_count": 279,
            "site_load_change_pct": 112.5,
            "consolidation_load_spike_gt100pct": True,
            "consolidation_shock_source": "eavs_2020_2024",
            "median_site_shift_miles": 0.36,
            "distance_jump_gt025mi_flag": True,
            "mrp_point_estimates_killed": True,
            "mrp_kill_gate_passed": False,
            "mrp_cv_spearman_weighted": 0.505,
            "mrp_cv_ppi90_coverage": 0.869,
        }
    )

    row_la_coded = dict(base)
    row_la_coded.update(
        {
            "Year": 2024,
            "State_Abbr": "CA",
            "county_fips_2022": "06037",
            "county_fips_2020": "06037",
            "voting_model": "all_mail_vote_center",
            "polling_wait_minutes": None,
            "polling_wait_source": "live_telemetry_coded_interval",
            "mrp_scale_basis": "live_telemetry_coded_right_censored",
            "state_mrp_wait_mean_minutes": 13.8,
            "state_mrp_wait_over_30m_prob": 0.138,
            "state_mrp_wait_over_60m_prob": 0.028,
            "telemetry_election_year": 2024,
            "telemetry_sites_observed": 646,
            "telemetry_sites_reporting": 645,
            "telemetry_wait_measurement_type": "coded_interval_right_censored",
            "telemetry_wait_median_minutes": None,
            "telemetry_wait_p90_minutes": None,
            "consolidation_load_spike_gt100pct": False,
            "consolidation_shock_source": "no_spike",
            "distance_jump_gt025mi_flag": False,
            "mrp_point_estimates_killed": True,
            "mrp_kill_gate_passed": False,
            "mrp_cv_spearman_weighted": 0.505,
            "mrp_cv_ppi90_coverage": 0.869,
        }
    )

    df = pd.DataFrame([row_ct, row_fl_live, row_la_coded])
    df["pocemail"] = "drop_me@county.gov"
    return df


def _sample_mrp_passing_df() -> pd.DataFrame:
    base = {col: None for col in wtmi.POLLING_WAIT_TIMES_MRP_COUNTY_ALLOWLIST}
    row = dict(base)
    row.update(
        {
            "Year": 2024,
            "State_Abbr": "CO",
            "county_fips_2022": "08001",
            "county_fips_2020": "08001",
            "voting_model": "all_mail_vote_center",
            "polling_wait_minutes": 14.5,
            "polling_wait_source": "mrp_spae_2024_calibrated",
            "mrp_scale_basis": "spae_5bin_ordinal_probability",
            "mrp_wait_mean_minutes": 14.5,
            "mrp_wait_ppi90_lo": 6.0,
            "mrp_wait_ppi90_hi": 25.0,
            "mrp_wait_over_30m_prob": 0.15,
            "mrp_wait_over_30m_ppi90_lo": 0.05,
            "mrp_wait_over_30m_ppi90_hi": 0.28,
            "mrp_wait_over_60m_prob": 0.03,
            "mrp_wait_over_60m_ppi90_lo": 0.0,
            "mrp_wait_over_60m_ppi90_hi": 0.09,
            "state_mrp_wait_mean_minutes": 13.0,
            "state_mrp_wait_over_30m_prob": 0.12,
            "state_mrp_wait_over_60m_prob": 0.025,
            "consolidation_load_spike_gt100pct": False,
            "consolidation_shock_source": "no_spike",
            "distance_jump_gt025mi_flag": False,
            "mrp_point_estimates_killed": False,
            "mrp_kill_gate_passed": True,
            "mrp_cv_spearman_weighted": 0.64,
            "mrp_cv_ppi90_coverage": 0.89,
        }
    )
    return pd.DataFrame([row])


def _sample_discovery_df() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "discovery_run_date": "2026-12-19",
                "agol_item_id": "a1b2c3d4e5f60718293a4b5c6d7e8f90",
                "layer_id": 0,
                "feed_slug": "la_county_ca",
                "owner_org": "RmCCgQtiZLDCtblq",
                "State_Abbr": "ca",
                "county_fips_2022": "6037",
                "jurisdiction_name": "Los Angeles County",
                "schema_template": "esri_custom_wait_layer",
                "service_url": (
                    "https://services.arcgis.com/RmCCgQtiZLDCtblq/arcgis/rest/services/"
                    "Join_Features_to_Election_Vote_Centers_(Current)_with_wait_time_view/"
                    "FeatureServer/0"
                ),
                "http_status": 200,
                "probe_latency_ms": 412.5,
                "site_record_count": 646,
                "wait_field_detected": "WaitTime",
                "wait_measurement_type": "coded_interval_right_censored",
                "wait_category_field": "WaitTime",
                "people_in_line_field": "People",
                "site_status_field": "GIS_Publication_Status",
                "source_edit_field": "EditDate",
                "projected_out_fields": (
                    "ObjectId,VCID,PC_BuildingName,WaitTime,People,GIS_Publication_Status,EditDate"
                ),
                "pii_columns_detected_and_to_strip": json.dumps(["Creator", "Editor"]),
                "max_record_count": 2000,
                "last_modified_utc": "2026-12-18T12:00:00Z",
                "is_active_wait_schema": True,
                "ready_for_worker_registry": True,
                "readiness_exclusion_reason": None,
                "discovered_at_utc": "2026-12-19T09:45:00Z",
                "owner": "personal_gis_staff_username",
                "Editor": "gis_editor_drop_me",
                "pocemail": "staff@county.gov",
            },
            {
                "discovery_run_date": "2026-12-19",
                "agol_item_id": "11223344556677889900aabbccddeeff",
                "layer_id": 0,
                "feed_slug": "fl_broward_11223344",
                "owner_org": "JMAJrTsHNLrSsWf5",
                "State_Abbr": "FL",
                "county_fips_2022": "12011",
                "jurisdiction_name": "Broward County",
                "schema_template": "esri_voting_locations_currentwait",
                "service_url": (
                    "https://services.arcgis.com/JMAJrTsHNLrSsWf5/arcgis/rest/services/"
                    "VotingLocations_currentwait/FeatureServer/0"
                ),
                "http_status": 499,
                "probe_latency_ms": 145.0,
                "site_record_count": None,
                "wait_field_detected": None,
                "wait_measurement_type": "unknown",
                "wait_category_field": None,
                "people_in_line_field": None,
                "site_status_field": None,
                "source_edit_field": None,
                "projected_out_fields": None,
                "pii_columns_detected_and_to_strip": "[]",
                "max_record_count": None,
                "last_modified_utc": "2026-12-10T00:00:00Z",
                "is_active_wait_schema": False,
                "ready_for_worker_registry": False,
                "readiness_exclusion_reason": "non_200_http",
                "discovered_at_utc": "2026-12-19T09:45:00Z",
                "owner": "other_gis_staff",
                "Editor": "other_editor",
                "pocemail": "drop@broward.gov",
            },
        ]
    )


def test_odcs_contracts_arrow_parity_and_dim_county_fk(tmp_path: Path) -> None:
    """Both Dream #5 MRP/discovery specs pass ODCS v3.2.0 Arrow parity and dim_county_2022 FK."""
    assert set(wtmi.DATASET_SPECS.keys()) == {
        "polling_wait_times_mrp_county",
        "agol_wait_time_discovery_catalog",
    }

    mrp_spec = wtmi.DATASET_SPECS["polling_wait_times_mrp_county"]
    cat_spec = wtmi.DATASET_SPECS["agol_wait_time_discovery_catalog"]

    for spec in (mrp_spec, cat_spec):
        fks = [
            r
            for r in spec.relationships
            if r.to_dataset == "dim_county_2022"
            and r.relationship_type == "foreignKey"
            and r.cardinality == "many_to_one"
        ]
        assert len(fks) == 1

    mrp_contract = build_odcs_contract(wtmi.POLLING_WAIT_TIMES_MRP_COUNTY_SCHEMA, mrp_spec)
    cat_contract = build_odcs_contract(wtmi.AGOL_WAIT_TIME_DISCOVERY_CATALOG_SCHEMA, cat_spec)
    assert_odcs_arrow_parity(wtmi.POLLING_WAIT_TIMES_MRP_COUNTY_SCHEMA, mrp_contract)
    assert_odcs_arrow_parity(wtmi.AGOL_WAIT_TIME_DISCOVERY_CATALOG_SCHEMA, cat_contract)
    assert_concept_type_consistency([mrp_contract, cat_contract])

    mrp_props = {p["name"]: p for p in mrp_contract["schema"][0]["properties"]}

    def _concept_urn(prop: dict[str, object]) -> str:
        for cp in prop.get("customProperties") or []:  # type: ignore[union-attr]
            if cp["vendor"] == "ddk" and cp["property"] == "concept":
                return str(cp["value"])
        raise AssertionError(f"Missing concept URN on {prop['name']}")

    assert (
        _concept_urn(mrp_props["polling_wait_minutes"])
        == CONCEPT_REGISTRY["polling-wait-minutes"].urn
    )
    assert _concept_urn(mrp_props["county_fips_2022"]) == CONCEPT_REGISTRY["county-fips-2022"].urn
    assert _concept_urn(mrp_props["State_Abbr"]) == CONCEPT_REGISTRY["state-abbr"].urn

    mrp_df = wtmi.normalize_polling_wait_times_mrp_county(_sample_mrp_killed_df())
    cat_df = wtmi.normalize_agol_wait_time_discovery_catalog(_sample_discovery_df())

    mrp_pq, _ = write_parquet_with_receipt(
        mrp_df,
        tmp_path / wtmi.WAIT_TIMES_MRP_COUNTY_PARQUET_NAME,
        source_urls=[
            "https://dataverse.harvard.edu/dataset.xhtml?persistentId=doi:10.7910/DVN/GWBAP5"
        ],
        entity_grain="voter_aggregate",
        tier="C",
    )
    cat_pq, _ = write_parquet_with_receipt(
        cat_df,
        tmp_path / wtmi.AGOL_WAIT_DISCOVERY_PARQUET_NAME,
        source_urls=["https://www.arcgis.com/sharing/rest/search"],
        entity_grain="public_facility",
        tier="C",
    )
    assert_odcs_arrow_parity(mrp_pq, build_odcs_contract_from_parquet(mrp_pq, mrp_spec))
    assert_odcs_arrow_parity(cat_pq, build_odcs_contract_from_parquet(cat_pq, cat_spec))


def test_blocker1_ct_planning_regions_county_fips_2020_null_enforced() -> None:
    """All 9 CT Planning Regions (split_m2m_ct_towns) map to NULL county_fips_2020 fail-closed."""
    bridge_df = pd.DataFrame(
        [
            {
                "county_fips_2020": "09001",
                "county_fips_2022": fips,
                "State_Abbr": "CT",
                "bitemporal_relation_type": "split_m2m_ct_towns",
            }
            for fips in sorted(wtmi.CT_PLANNING_REGION_FIPS)
        ]
        + [
            {
                "county_fips_2020": "06037",
                "county_fips_2022": "06037",
                "State_Abbr": "CA",
                "bitemporal_relation_type": "unchanged",
            },
            {
                "county_fips_2020": "46113",
                "county_fips_2022": "46102",
                "State_Abbr": "SD",
                "bitemporal_relation_type": "renamed_1to1",
            },
            {
                "county_fips_2020": "51515",
                "county_fips_2022": "51019",
                "State_Abbr": "VA",
                "bitemporal_relation_type": "merged_bedford",
            },
        ]
    )
    f20_map = fsm.resolve_county_fips_2020_map(bridge_df)
    for ct_fips in wtmi.CT_PLANNING_REGION_FIPS:
        assert ct_fips not in f20_map
    assert f20_map["06037"] == "06037"
    assert f20_map["46102"] == "46113"
    assert "51019" not in f20_map

    # Normalizer MUST fail closed if any CT Planning Region carries non-null county_fips_2020.
    bad_ct = _sample_mrp_killed_df()
    bad_ct.loc[0, "county_fips_2020"] = "09003"
    with pytest.raises(ValueError, match="Bitemporal CT violation"):
        wtmi.normalize_polling_wait_times_mrp_county(bad_ct)


def test_kill_gate_and_blocker3_telemetry_vintage_coverage_enforced() -> None:
    """Enforces KILL gate, cycle-year match, reporting coverage >=5 & >=10%, and coded scale."""
    cleaned = wtmi.normalize_polling_wait_times_mrp_county(_sample_mrp_killed_df())
    assert list(cleaned.columns) == list(wtmi.POLLING_WAIT_TIMES_MRP_COUNTY_ALLOWLIST)
    assert "pocemail" not in cleaned.columns

    for synth_col in wtmi.MRP_SYNTHETIC_COUNTY_COLUMNS:
        assert cleaned[synth_col].isna().all()

    la_row = cleaned.loc[cleaned["county_fips_2022"] == "06037"].iloc[0]
    assert la_row["voting_model"] == "all_mail_vote_center"
    assert la_row["polling_wait_source"] == "live_telemetry_coded_interval"
    assert la_row["mrp_scale_basis"] == "live_telemetry_coded_right_censored"
    assert pd.isna(la_row["polling_wait_minutes"])

    # Synthetic county MRP value when killed MUST fail closed.
    for col in wtmi.MRP_SYNTHETIC_COUNTY_COLUMNS:
        bad = _sample_mrp_killed_df()
        bad.loc[0, col] = 0.25
        with pytest.raises(ValueError, match="KILL-gate violation"):
            wtmi.normalize_polling_wait_times_mrp_county(bad)

    # BLOCKER-3: Off-cycle 2026 telemetry stamped into Year=2024 MUST fail closed.
    bad_vintage = _sample_mrp_killed_df()
    bad_vintage.loc[1, "telemetry_election_year"] = 2026
    with pytest.raises(ValueError, match="Telemetry vintage mismatch"):
        wtmi.normalize_polling_wait_times_mrp_county(bad_vintage)

    # BLOCKER-3: Sparse 2/423 reporting (<5 sites and <10%) MUST fail closed if marked live.
    bad_sparse = _sample_mrp_killed_df()
    bad_sparse.loc[1, "telemetry_sites_observed"] = 423
    bad_sparse.loc[1, "telemetry_sites_reporting"] = 2
    with pytest.raises(ValueError, match="Insufficient telemetry reporting coverage"):
        wtmi.normalize_polling_wait_times_mrp_county(bad_sparse)

    # BLOCKER-3: Coded right-censored feed cannot set continuous polling_wait_minutes.
    bad_coded_min = _sample_mrp_killed_df()
    bad_coded_min.loc[2, "polling_wait_minutes"] = 61.0
    with pytest.raises(ValueError, match="polling_wait_minutes=NULL"):
        wtmi.normalize_polling_wait_times_mrp_county(bad_coded_min)

    # Direct fit_spae_mrp cycle-scoped telemetry helper test:
    # 2026 canary excluded from Year=2024; 2024 sparse 2/423 suppressed; 2024 LA coded labeled;
    # Burlington NJ VMS classified as categorical_text.
    raw_tel = pd.DataFrame(
        [
            # Off-cycle 2026 row (must be excluded from target_year=2024!)
            {
                "site_id": "adams_co:1",
                "county_fips_2022": "08001",
                "wait_minutes": 0.0,
                "wait_category": None,
                "wait_measurement_type": "continuous",
                "polled_utc": "2026-12-19T09:11:27Z",
            },
            # In-cycle 2024 sparse Broward (2 reporting of 30 observed -> <5 sites & <10%)
            *[
                {
                    "site_id": f"broward_fl:{i}",
                    "county_fips_2022": "12011",
                    "wait_minutes": 25.0 if i < 2 else None,
                    "wait_category": None,
                    "wait_measurement_type": "continuous",
                    "polled_utc": "2024-11-05T14:00:00Z",
                }
                for i in range(30)
            ],
            # In-cycle 2024 active LA coded (6 reporting of 6 observed -> coded interval)
            *[
                {
                    "site_id": f"la_county_ca:{i}",
                    "county_fips_2022": "06037",
                    "wait_minutes": 61.0,
                    "wait_category": "More than 1 hour",
                    "wait_measurement_type": "coded_interval_right_censored",
                    "polled_utc": "2024-11-05T14:00:00Z",
                }
                for i in range(6)
            ],
            # In-cycle 2024 Burlington NJ VMS (must reclassify to categorical_text)
            {
                "site_id": "burlington_nj_vms:1",
                "county_fips_2022": "34005",
                "wait_minutes": None,
                "wait_category": "Low",
                "wait_measurement_type": "continuous",
                "polled_utc": "2024-11-05T14:00:00Z",
            },
        ]
    )
    tel_sum, audit = fsm.summarize_cycle_scoped_telemetry(raw_tel, target_year=2024)
    assert audit["off_cycle_rows_excluded"] == 1
    assert audit["off_cycle_years_seen"] == [2026]
    assert "08001" not in set(tel_sum["county_fips_2022"])
    nj_row = tel_sum.loc[tel_sum["county_fips_2022"] == "34005"].iloc[0]
    assert nj_row["telemetry_wait_measurement_type"] == "categorical_text"
    assert pd.isna(nj_row["telemetry_wait_median_minutes"])

    base_out = pd.DataFrame({"county_fips_2022": ["08001", "12011", "06037", "34005"]}).merge(
        tel_sum, on="county_fips_2022", how="left"
    )
    resolved = fsm.apply_telemetry_and_kill_gate_sources(
        base_out, target_year=2024, kill_gate_passed=False
    )
    by_fips = resolved.set_index("county_fips_2022")
    assert by_fips.loc["08001", "polling_wait_source"] == "suppressed_kill_gate"
    assert by_fips.loc["12011", "polling_wait_source"] == "suppressed_kill_gate"
    assert pd.isna(by_fips.loc["12011", "polling_wait_minutes"])
    assert by_fips.loc["06037", "polling_wait_source"] == "live_telemetry_coded_interval"
    assert by_fips.loc["06037", "mrp_scale_basis"] == "live_telemetry_coded_right_censored"
    assert pd.isna(by_fips.loc["06037", "polling_wait_minutes"])

    # Passing frame validates cleanly and rejects inverted PPI bounds.
    ok_pass = wtmi.normalize_polling_wait_times_mrp_county(_sample_mrp_passing_df())
    assert len(ok_pass) == 1
    bad_ppi = _sample_mrp_passing_df()
    bad_ppi.loc[0, "mrp_wait_over_30m_ppi90_lo"] = 0.40
    with pytest.raises(ValueError, match="Inverted 90% PPI bounds"):
        wtmi.normalize_polling_wait_times_mrp_county(bad_ppi)


def test_major1_ordered_logit_expected_fisher_matches_finite_difference_hessian() -> None:
    """Verify exact sign and values of ordered-logit Fisher H_pp, H_cp, and d_cc (< 1e-5)."""
    rng = np.random.default_rng(20260401)
    n_obs, p_lin, n_c = 45, 3, 5
    A_lin = rng.normal(size=(n_obs, p_lin))
    county_idx = rng.integers(0, n_c, size=n_obs)
    weights = rng.uniform(0.5, 2.0, size=n_obs)
    prec = np.array([0.0, 0.0, 0.0, 0.0, 0.4, 0.5, 0.6] + [1.1] * n_c, dtype=np.float64)
    theta = np.array(
        [-0.4, 0.15, 0.2, 0.25, 0.18, -0.12, 0.14, 0.06, -0.09, 0.03, 0.07, -0.05],
        dtype=np.float64,
    )

    H_pp, H_cp, d_cc = fsm.compute_ordered_logit_expected_fisher_blocks(
        theta, A_lin, county_idx, weights, prec, n_c
    )

    # Baseline probabilities P0 at theta for expected NLL E_{Y ~ P0}[-log P(Y | th')] + pen(th')
    alpha0 = fsm._unpack_ordered_thresholds(theta[:4])
    eta0 = A_lin @ theta[4 : 4 + p_lin] + theta[4 + p_lin :][county_idx]
    F0 = np.column_stack(
        [np.zeros(n_obs), fsm._expit(alpha0[None, :] - eta0[:, None]), np.ones(n_obs)]
    )
    P0 = np.maximum(F0[:, 1:] - F0[:, :-1], 1e-12)

    def _expected_nll_grad(th: np.ndarray) -> np.ndarray:
        t_raw = th[:4]
        th_lin = th[4 : 4 + p_lin]
        u_c = th[4 + p_lin :]
        alpha = fsm._unpack_ordered_thresholds(t_raw)
        eta = A_lin @ th_lin + u_c[county_idx]
        F_in = fsm._expit(alpha[None, :] - eta[:, None])
        f_in = F_in * (1.0 - F_in)
        F_pad = np.column_stack([np.zeros(n_obs), F_in, np.ones(n_obs)])
        f_pad = np.column_stack([np.zeros(n_obs), f_in, np.zeros(n_obs)])
        P = np.maximum(F_pad[:, 1:] - F_pad[:, :-1], 1e-12)

        g_a = np.zeros(4, dtype=np.float64)
        d_eta = np.zeros(n_obs, dtype=np.float64)
        for k in range(5):
            w_eff = weights * P0[:, k]
            fk_hi, fk_lo = f_pad[:, k + 1], f_pad[:, k]
            pk = P[:, k]
            d_eta += w_eff * (fk_hi - fk_lo) / pk
            if k < 4:
                g_a[k] -= float(np.sum(w_eff * fk_hi / pk))
            if k > 0:
                g_a[k - 1] += float(np.sum(w_eff * fk_lo / pk))

        d2, d3, d4 = np.exp(t_raw[1]), np.exp(t_raw[2]), np.exp(t_raw[3])
        J_at = np.array(
            [[1, 0, 0, 0], [1, d2, 0, 0], [1, d2, d3, 0], [1, d2, d3, d4]], dtype=np.float64
        )
        grad = np.empty_like(th)
        grad[:4] = J_at.T @ g_a
        grad[4 : 4 + p_lin] = A_lin.T @ d_eta + prec[4 : 4 + p_lin] * th_lin
        grad[4 + p_lin :] = np.bincount(county_idx, weights=d_eta, minlength=n_c) + (
            prec[4 + p_lin :] * u_c
        )
        return grad

    eps = 1e-6
    H_fd = np.zeros((len(theta), len(theta)), dtype=np.float64)
    for j in range(len(theta)):
        e = np.zeros_like(theta)
        e[j] = eps
        H_fd[:, j] = (_expected_nll_grad(theta + e) - _expected_nll_grad(theta - e)) / (2.0 * eps)

    p_main = 4 + p_lin
    assert float(np.max(np.abs(H_pp - H_fd[:p_main, :p_main]))) < 1e-5
    assert float(np.max(np.abs(H_cp - H_fd[p_main:, :p_main]))) < 1e-5
    assert float(np.max(np.abs(d_cc - np.diag(H_fd[p_main:, p_main:])))) < 1e-5


def test_major3_loso_state_ppi_shared_state_and_pooled_county_variance() -> None:
    """LOSO state draws pool independent county REs as sum(w_c^2) while keeping u_state shared."""
    p_indiv_demo = len(fsm._AGE_DUMMIES) + 1 + len(fsm._RACE_DUMMIES) + len(fsm._EDUC_DUMMIES)
    p_income = len(fsm._INCOME_DUMMIES)
    p_cty = 2
    p_beta = 1 + p_indiv_demo + p_income + p_cty
    p_main = 4 + p_beta + 1

    demo_X, _ = fsm._build_demo_cell_matrix()

    def _run_var(k_counties: int, tau_st: float, tau_ct: float) -> float:
        fit = fsm.HierarchicalOrderedFit(
            thresholds=np.array([-0.5, 0.5, 1.5, 2.8], dtype=np.float64),
            beta=np.zeros(p_beta, dtype=np.float64),
            u_state=np.zeros(1, dtype=np.float64),
            u_county=np.zeros(1, dtype=np.float64),
            cov_p=np.eye(p_main, dtype=np.float64) * 1e-10,
            var_county=np.array([1e-10]),
            tau_state=tau_st,
            tau_county=tau_ct,
            state_to_idx={"CA": 0},
            county_to_idx={"06037": 0},
        )
        draws = fsm.draw_loso_state_posterior_predictive_ordered(
            fit,
            X_county=np.zeros((k_counties, p_cty), dtype=np.float64),
            demo_cell_X=demo_X,
            cell_weights_4d=np.full((k_counties, 160), 1.0 / 160.0),
            income_weights=np.full((k_counties, 5), 0.2),
            early_share=np.full(k_counties, 0.4),
            w_cty_rollup=np.full(k_counties, 1.0 / k_counties),
            state_wait_eff_n=1e9,
            p_indiv_demo=p_indiv_demo,
            p_income=p_income,
            n_draws=2500,
            rng=np.random.default_rng(12345),
        )
        return float(np.var(draws))

    # Pure county RE: K=25 equal counties must have ~1/25 the variance of K=1 county!
    var_c1 = _run_var(k_counties=1, tau_st=0.0, tau_ct=0.8)
    var_c25 = _run_var(k_counties=25, tau_st=0.0, tau_ct=0.8)
    assert var_c25 < var_c1 * 0.12

    # Pure shared state RE: K=25 counties must retain essentially the SAME variance as K=1!
    var_s1 = _run_var(k_counties=1, tau_st=0.8, tau_ct=0.0)
    var_s25 = _run_var(k_counties=25, tau_st=0.8, tau_ct=0.0)
    assert 0.80 <= (var_s25 / var_s1) <= 1.25


def test_minor1_voting_model_and_strict_inperson_pollworker_ratio() -> None:
    """Verifies all_mail_vote_center label and NaN preservation when ED or EV turnout missing."""
    assert (
        fsm.classify_voting_model(
            mail_share=0.82, early_share=0.10, ed_share=0.08, vote_center_indicator=True
        )
        == "all_mail_vote_center"
    )
    assert (
        fsm.classify_voting_model(
            mail_share=0.82, early_share=0.0, ed_share=0.18, vote_center_indicator=False
        )
        == "all_mail_primary"
    )

    df = pd.DataFrame(
        [
            {
                "eavs_turnout_ed_2024": 100.0,
                "eavs_turnout_ev_2024": 100.0,
                "eavs_pworker_tot_2024": 10.0,
                "inperson_ed_voters_per_site": 50.0,
                "pop_density_sqmi": 100.0,
                "lodes_commute_inflow_share": 0.2,
                "lodes_jobs_to_res_ratio": 1.0,
                "eavs_early_ev_share_2024": 0.4,
                "eavs_mail_share_2024": 0.2,
                "noaa_ed_prcp_mean_mm": 0.0,
                "bpc_equipment_age_years": 5.0,
                "pct_rural_pop_cen_2020": 20.0,
                "cdc_svi_rpl_themes": 0.5,
                "ces_vv_turnout_rate": 0.6,
                "consolidation_load_spike_gt100pct": False,
                "distance_jump_gt025mi": False,
                "vote_center_indicator": False,
                "noaa_ed_freeze_flag": False,
                "has_paperless_dre_2024": False,
            },
            {
                # Missing EV turnout must not coerce to 0 (v_per_pw stays NaN -> imputed to row 0).
                "eavs_turnout_ed_2024": 5000.0,
                "eavs_turnout_ev_2024": np.nan,
                "eavs_pworker_tot_2024": 10.0,
                "inperson_ed_voters_per_site": 50.0,
                "pop_density_sqmi": 100.0,
                "lodes_commute_inflow_share": 0.2,
                "lodes_jobs_to_res_ratio": 1.0,
                "eavs_early_ev_share_2024": 0.4,
                "eavs_mail_share_2024": 0.2,
                "noaa_ed_prcp_mean_mm": 0.0,
                "bpc_equipment_age_years": 5.0,
                "pct_rural_pop_cen_2020": 20.0,
                "cdc_svi_rpl_themes": 0.5,
                "ces_vv_turnout_rate": 0.6,
                "consolidation_load_spike_gt100pct": False,
                "distance_jump_gt025mi": False,
                "vote_center_indicator": False,
                "noaa_ed_freeze_flag": False,
                "has_paperless_dre_2024": False,
            },
        ]
    )
    X, cols, _ = fsm._standardize_county_covariates(df)
    idx_pw = cols.index("log_voters_per_pollworker")
    # Row 1 had NaN EV turnout -> imputed to median (row 0), so standardized values are identical!
    assert X[0, idx_pw] == pytest.approx(X[1, idx_pw])


def test_blocker2_agol_discovery_readiness_gating_and_pii_guards() -> None:
    """Discovery gating excludes mock/DEV/UAT/checklist/0-row/120K-row/stale/unresolved feeds."""
    # 1. inspect_layer_fields rejects poll-worker inspection checklist field & strips PII fields.
    inspected = dawf.inspect_layer_fields(
        [
            {"name": "OBJECTID", "type": "esriFieldTypeOID"},
            {"name": "field_10_review_the_wait_time_t", "type": "esriFieldTypeString"},
            {"name": "POCname", "type": "esriFieldTypeString"},
            {"name": "LASTEDITOR", "type": "esriFieldTypeString"},
            {"name": "CONTACT", "type": "esriFieldTypeString"},
        ]
    )
    assert inspected["is_active_wait_schema"] is False
    assert inspected["wait_field_detected"] is None
    assert set(json.loads(inspected["pii_columns_detected_and_to_strip"])) == {
        "CONTACT",
        "LASTEDITOR",
        "POCname",
    }

    # 2. Readiness gating + unambiguous single-county owner_org propagation.
    base_row = {
        "discovery_run_date": "2026-12-19",
        "layer_id": 0,
        "owner_org": "ORG_SINGLE",
        "State_Abbr": "CA",
        "county_fips_2022": "06037",
        "jurisdiction_name": "Los Angeles County",
        "schema_template": "esri_voting_locations_currentwait",
        "service_url": "https://services.arcgis.com/ORG_SINGLE/arcgis/rest/services/VotingLocations_currentwait/FeatureServer/0",
        "http_status": 200,
        "probe_latency_ms": 200.0,
        "site_record_count": 40,
        "wait_field_detected": "waittime",
        "wait_measurement_type": "continuous",
        "wait_category_field": None,
        "people_in_line_field": None,
        "site_status_field": None,
        "source_edit_field": "EditDate",
        "projected_out_fields": "ObjectId,name,waittime",
        "pii_columns_detected_and_to_strip": "[]",
        "max_record_count": 2000,
        "last_modified_utc": "2026-10-15T12:00:00Z",
        "is_active_wait_schema": True,
        "ready_for_worker_registry": False,
        "readiness_exclusion_reason": None,
        "discovered_at_utc": "2026-12-19T09:45:00Z",
    }
    cases = [
        dict(base_row, agol_item_id="a" * 32, feed_slug="good_prod"),
        # Sibling under unambiguous ORG_SINGLE with missing county -> rescued by propagation!
        dict(
            base_row,
            agol_item_id="b" * 32,
            feed_slug="rescued_org_sibling",
            State_Abbr=None,
            county_fips_2022=None,
        ),
        dict(
            base_row,
            agol_item_id="c" * 32,
            feed_slug="mock_vc",
            service_url="https://services.arcgis.com/X/arcgis/rest/services/MockVoteCenters_Locator/FeatureServer/0",
        ),
        dict(
            base_row,
            agol_item_id="d" * 32,
            feed_slug="dev_layer",
            jurisdiction_name="2026VotingLocations_DEV",
        ),
        dict(
            base_row,
            agol_item_id="e" * 32,
            feed_slug="uat_layer",
            jurisdiction_name="2026AdvanceVotingLocations_UAT",
        ),
        dict(
            base_row,
            agol_item_id="f" * 32,
            feed_slug="zero_rows",
            site_record_count=0,
        ),
        dict(
            base_row,
            agol_item_id="1" * 32,
            feed_slug="address_master_120k",
            service_url="https://services.arcgis.com/X/arcgis/rest/services/Election_Address_Master_Join/FeatureServer/0",
            site_record_count=120234,
        ),
        dict(
            base_row,
            agol_item_id="2" * 32,
            feed_slug="survey_checklist",
            wait_field_detected="field_10_review_the_wait_time_t",
        ),
        dict(
            base_row,
            agol_item_id="3" * 32,
            feed_slug="stale_2022",
            last_modified_utc="2022-11-01T00:00:00Z",
        ),
        dict(
            base_row,
            agol_item_id="4" * 32,
            feed_slug="legacy_2016",
            service_url="https://services.arcgis.com/X/arcgis/rest/services/ElectionPollingPlaces_2016/FeatureServer/0",
        ),
        dict(
            base_row,
            agol_item_id="5" * 32,
            feed_slug="unresolved_geo",
            owner_org="ORG_UNKNOWN",
            State_Abbr=None,
            county_fips_2022=None,
        ),
    ]
    df_raw = pd.DataFrame(cases)
    df_prop = dawf.propagate_unambiguous_owner_org_geography(df_raw, valid_county_fips={"06037"})
    df_gated = dawf.apply_strict_worker_readiness_gating(df_prop)
    normed = wtmi.normalize_agol_wait_time_discovery_catalog(df_gated)
    by_slug = normed.set_index("feed_slug")

    assert bool(by_slug.loc["good_prod", "ready_for_worker_registry"]) is True
    assert bool(by_slug.loc["rescued_org_sibling", "ready_for_worker_registry"]) is True
    assert by_slug.loc["rescued_org_sibling", "county_fips_2022"] == "06037"

    for bad_slug in (
        "mock_vc",
        "dev_layer",
        "uat_layer",
        "zero_rows",
        "address_master_120k",
        "survey_checklist",
        "stale_2022",
        "legacy_2016",
        "unresolved_geo",
    ):
        assert bool(by_slug.loc[bad_slug, "ready_for_worker_registry"]) is False
        assert pd.notna(by_slug.loc[bad_slug, "readiness_exclusion_reason"])

    # Normalizer MUST reject wildcard, PII outFields, and invalid ready_for_worker_registry=True.
    bad_wild = _sample_discovery_df()
    bad_wild.loc[0, "projected_out_fields"] = "*"
    with pytest.raises(ValueError, match="Wildcard"):
        wtmi.normalize_agol_wait_time_discovery_catalog(bad_wild)

    for pii_tok in (
        "Editor",
        "pocemail",
        "POCname",
        "POCphone",
        "LASTEDITOR",
        "CONTACT",
        "last_edited_user",
        "owner",
    ):
        bad_pii = _sample_discovery_df()
        bad_pii.loc[0, "projected_out_fields"] = f"ObjectId,WaitTime,{pii_tok}"
        with pytest.raises(ValueError, match="PII/audit field"):
            wtmi.normalize_agol_wait_time_discovery_catalog(bad_pii)

    bad_zero = _sample_discovery_df()
    bad_zero.loc[0, "site_record_count"] = 0
    with pytest.raises(ValueError, match="strict readiness gate"):
        wtmi.normalize_agol_wait_time_discovery_catalog(bad_zero)


def test_tier_c_run_emits_odcs_sidecars_and_fails_closed_on_tamper(tmp_path: Path) -> None:
    """Tier C run() ingests Parquets, emits .odcs.json sidecars, and detects receipt tampering."""
    staging = tmp_path / "staging"
    mrp_src, _ = write_parquet_with_receipt(
        wtmi.normalize_polling_wait_times_mrp_county(_sample_mrp_killed_df()),
        staging / wtmi.WAIT_TIMES_MRP_COUNTY_PARQUET_NAME,
        source_urls=[
            "https://dataverse.harvard.edu/dataset.xhtml?persistentId=doi:10.7910/DVN/GWBAP5"
        ],
        entity_grain="voter_aggregate",
        tier="C",
    )
    cat_src, _ = write_parquet_with_receipt(
        wtmi.normalize_agol_wait_time_discovery_catalog(_sample_discovery_df()),
        staging / wtmi.AGOL_WAIT_DISCOVERY_PARQUET_NAME,
        source_urls=["https://www.arcgis.com/sharing/rest/search"],
        entity_grain="public_facility",
        tier="C",
    )

    data_dir = tmp_path / "data"
    outputs = wtmi.run(
        data_dir=data_dir,
        mrp_county_path=mrp_src,
        discovery_catalog_path=cat_src,
        verify_receipt=True,
    )
    assert set(outputs.keys()) == {
        "polling_wait_times_mrp_county",
        "agol_wait_time_discovery_catalog",
    }

    mrp_out = outputs["polling_wait_times_mrp_county"]
    cat_out = outputs["agol_wait_time_discovery_catalog"]
    assert mrp_out.with_suffix(".odcs.json").is_file()
    assert cat_out.with_suffix(".odcs.json").is_file()
    assert verify_parquet_receipt(mrp_out)["row_count"] == 3
    assert verify_parquet_receipt(cat_out)["row_count"] == 2
    assert_entity_grain_pii_clean(
        wtmi.load_agol_wait_time_discovery_catalog(cat_out, verify_receipt=True),
        entity_grain="public_facility",
    )

    rec_p = receipt_path_for(mrp_out)
    rec = json.loads(rec_p.read_text(encoding="utf-8"))
    rec["parquet_sha256"] = "0" * 64
    rec_p.write_text(json.dumps(rec), encoding="utf-8")
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        wtmi.load_polling_wait_times_mrp_county(mrp_out, verify_receipt=True)

    bad_pq = tmp_path / "bad.parquet"
    pq.write_table(pa.table({"county_fips_2022": pa.array(["06037"], type=pa.string())}), bad_pq)
    with pytest.raises(ValueError, match="Arrow schema mismatch"):
        wtmi.load_agol_wait_time_discovery_catalog(bad_pq, verify_receipt=False)


def test_w2_d5_owned_files_hygiene_zero_dashes_and_home_paths() -> None:
    """Owned W2-D5 repo modules contain zero em/en dashes and zero local home paths."""
    owned = (
        REPO_ROOT / "companions" / "shocks_polls" / "wait_times_mrp_ingest.py",
        REPO_ROOT / "scripts" / "dreams" / "wait_times_mrp" / "fit_spae_mrp.py",
        REPO_ROOT / "scripts" / "dreams" / "wait_times_mrp" / "discover_agol_wait_feeds.py",
        REPO_ROOT / "tests" / "test_wait_times_mrp.py",
    )
    for path in owned:
        text = path.read_text(encoding="utf-8")
        assert "\u2014" not in text, f"Em-dash found in {path.name}"
        assert "\u2013" not in text, f"En-dash found in {path.name}"
        for bad_prefix in ("/" + "Users/", "/" + "home/"):
            assert bad_prefix not in text, f"Local home path {bad_prefix!r} found in {path.name}"
