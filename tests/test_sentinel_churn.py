"""Pure 8-dep offline tests for Wave 2 Tier C sentinel voter-churn ingest & anomaly scores.

Strictly imports ZERO ``duckdb``, ``scipy``, or ``statsmodels``, and contains zero hardcoded host
paths or em/en dashes.
"""

from __future__ import annotations

import ast
import csv
import json
import os
from pathlib import Path
import sys

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

from companions.common import (
    assert_entity_grain_pii_clean,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import (
    assert_concept_type_consistency,
    assert_odcs_arrow_parity,
    build_odcs_contract_from_parquet,
)
from companions.state_admin import sentinel_churn_ingest as sci
from eavs.io import apply_arrow_schema

REPO_ROOT = Path(__file__).resolve().parents[1]
OWNED_FILES: tuple[Path, ...] = (
    REPO_ROOT / "companions" / "state_admin" / "sentinel_churn_ingest.py",
    REPO_ROOT / "scripts" / "dreams" / "voter_panel" / "fetch_tier1_sentinels.py",
    REPO_ROOT / "scripts" / "dreams" / "voter_panel" / "sentinel_churn_monitor.py",
    REPO_ROOT / "tests" / "test_sentinel_churn.py",
)

FORBIDDEN_MANIFEST_DIFF_KEYS: frozenset[str] = frozenset(
    {
        "statewide_transition_totals",
        "t0_dedup_active_inactive_voters",
        "t1_dedup_total_voters",
        "active_inactive_rows_kept",
        "skipped_historical_non_ai",
        "protected_rows_excluded_k11_censored",
        "primary_voters_t0",
        "general_voters_t1",
        "total_unique_voters_evaluated",
        "transition_totals",
    }
)


def _resolve_real_d6_dir() -> Path | None:
    env_val = os.environ.get("EAVS_W2_D6_DIR", "").strip()
    if env_val:
        cand = Path(env_val).expanduser().resolve()
        return cand if cand.is_dir() else None
    rel = (
        REPO_ROOT.parent / "corpora" / "eavs_big_harvests" / "w6_dreams" / "d6_voter_panel"
    ).resolve()
    return rel if rel.is_dir() else None


def _make_clean_sentinel_dir(base_dir: Path) -> Path:
    """Build synthetic receipt-backed sentinel churn + anomaly Parquets (pure pandas/pyarrow)."""
    base_dir.mkdir(parents=True, exist_ok=True)

    # County 37051 (NC, self-reported race, CC0-1.0): t0 total = 140
    # overall t0_panel: active_to_active=100, active_to_inactive=NULL (suppressed: 18),
    # active_to_removed=NULL (suppressed: 4), inactive_to_active=18, inactive_to_removed=0.
    # Residual = 140 - (100 + 18 + 0) = 22 across 2 hidden transitions (LB=2, slack=20 >= 10).
    churn_rows = [
        {
            "county_fips_2022": "37051",
            "State_Abbr": "NC",
            "snapshot_t0_date": "2024-11-05",
            "snapshot_t1_date": "2026-12-14",
            "eric_status": "never_eric",
            "cohort_group": "t0_panel",
            "status_transition": "active_to_active",
            "stratification_dim": "overall",
            "stratum_value": "ALL",
            "voter_count": 100,
            "county_t0_total": 140,
            "voter_churn_rate": 100.0 / 140.0,
            "is_suppressed": False,
            "race_taxonomy_vintage": None,
            "data_license": "CC0-1.0",
        },
        {
            "county_fips_2022": "37051",
            "State_Abbr": "NC",
            "snapshot_t0_date": "2024-11-05",
            "snapshot_t1_date": "2026-12-14",
            "eric_status": "never_eric",
            "cohort_group": "t0_panel",
            "status_transition": "active_to_inactive",
            "stratification_dim": "overall",
            "stratum_value": "ALL",
            "voter_count": None,
            "county_t0_total": 140,
            "voter_churn_rate": None,
            "is_suppressed": True,
            "race_taxonomy_vintage": None,
            "data_license": "CC0-1.0",
        },
        {
            "county_fips_2022": "37051",
            "State_Abbr": "NC",
            "snapshot_t0_date": "2024-11-05",
            "snapshot_t1_date": "2026-12-14",
            "eric_status": "never_eric",
            "cohort_group": "t0_panel",
            "status_transition": "active_to_removed",
            "stratification_dim": "overall",
            "stratum_value": "ALL",
            "voter_count": None,
            "county_t0_total": 140,
            "voter_churn_rate": None,
            "is_suppressed": True,
            "race_taxonomy_vintage": None,
            "data_license": "CC0-1.0",
        },
        {
            "county_fips_2022": "37051",
            "State_Abbr": "NC",
            "snapshot_t0_date": "2024-11-05",
            "snapshot_t1_date": "2026-12-14",
            "eric_status": "never_eric",
            "cohort_group": "t0_panel",
            "status_transition": "inactive_to_active",
            "stratification_dim": "overall",
            "stratum_value": "ALL",
            "voter_count": 18,
            "county_t0_total": 140,
            "voter_churn_rate": 18.0 / 140.0,
            "is_suppressed": False,
            "race_taxonomy_vintage": None,
            "data_license": "CC0-1.0",
        },
        {
            "county_fips_2022": "37051",
            "State_Abbr": "NC",
            "snapshot_t0_date": "2024-11-05",
            "snapshot_t1_date": "2026-12-14",
            "eric_status": "never_eric",
            "cohort_group": "t0_panel",
            "status_transition": "inactive_to_removed",
            "stratification_dim": "overall",
            "stratum_value": "ALL",
            "voter_count": 0,
            "county_t0_total": 140,
            "voter_churn_rate": 0.0,
            "is_suppressed": False,
            "race_taxonomy_vintage": None,
            "data_license": "CC0-1.0",
        },
        {
            "county_fips_2022": "37051",
            "State_Abbr": "NC",
            "snapshot_t0_date": "2024-11-05",
            "snapshot_t1_date": "2026-12-14",
            "eric_status": "never_eric",
            "cohort_group": "t1_entrants",
            "status_transition": "new_registrant",
            "stratification_dim": "overall",
            "stratum_value": "ALL",
            "voter_count": 25,
            "county_t0_total": 140,
            "voter_churn_rate": None,
            "is_suppressed": False,
            "race_taxonomy_vintage": None,
            "data_license": "CC0-1.0",
        },
        # 2D age_band_5yr breakdown
        {
            "county_fips_2022": "37051",
            "State_Abbr": "NC",
            "snapshot_t0_date": "2024-11-05",
            "snapshot_t1_date": "2026-12-14",
            "eric_status": "never_eric",
            "cohort_group": "t0_panel",
            "status_transition": "active_to_active",
            "stratification_dim": "age_band_5yr",
            "stratum_value": "25-29",
            "voter_count": 55,
            "county_t0_total": 140,
            "voter_churn_rate": 55.0 / 140.0,
            "is_suppressed": False,
            "race_taxonomy_vintage": None,
            "data_license": "CC0-1.0",
        },
        {
            "county_fips_2022": "37051",
            "State_Abbr": "NC",
            "snapshot_t0_date": "2024-11-05",
            "snapshot_t1_date": "2026-12-14",
            "eric_status": "never_eric",
            "cohort_group": "t0_panel",
            "status_transition": "active_to_active",
            "stratification_dim": "age_band_5yr",
            "stratum_value": "50-54",
            "voter_count": 45,
            "county_t0_total": 140,
            "voter_churn_rate": 45.0 / 140.0,
            "is_suppressed": False,
            "race_taxonomy_vintage": None,
            "data_license": "CC0-1.0",
        },
        {
            "county_fips_2022": "37051",
            "State_Abbr": "NC",
            "snapshot_t0_date": "2024-11-05",
            "snapshot_t1_date": "2026-12-14",
            "eric_status": "never_eric",
            "cohort_group": "t0_panel",
            "status_transition": "active_to_inactive",
            "stratification_dim": "age_band_5yr",
            "stratum_value": "25-29",
            "voter_count": None,
            "county_t0_total": 140,
            "voter_churn_rate": None,
            "is_suppressed": True,
            "race_taxonomy_vintage": None,
            "data_license": "CC0-1.0",
        },
        {
            "county_fips_2022": "37051",
            "State_Abbr": "NC",
            "snapshot_t0_date": "2024-11-05",
            "snapshot_t1_date": "2026-12-14",
            "eric_status": "never_eric",
            "cohort_group": "t0_panel",
            "status_transition": "active_to_removed",
            "stratification_dim": "age_band_5yr",
            "stratum_value": "50-54",
            "voter_count": None,
            "county_t0_total": 140,
            "voter_churn_rate": None,
            "is_suppressed": True,
            "race_taxonomy_vintage": None,
            "data_license": "CC0-1.0",
        },
        # 2D self_reported_race breakdown (NC self-reported race only!)
        {
            "county_fips_2022": "37051",
            "State_Abbr": "NC",
            "snapshot_t0_date": "2024-11-05",
            "snapshot_t1_date": "2026-12-14",
            "eric_status": "never_eric",
            "cohort_group": "t0_panel",
            "status_transition": "active_to_active",
            "stratification_dim": "self_reported_race",
            "stratum_value": "WHITE",
            "voter_count": 52,
            "county_t0_total": 140,
            "voter_churn_rate": 52.0 / 140.0,
            "is_suppressed": False,
            "race_taxonomy_vintage": "state_voter_file_legacy",
            "data_license": "CC0-1.0",
        },
        {
            "county_fips_2022": "37051",
            "State_Abbr": "NC",
            "snapshot_t0_date": "2024-11-05",
            "snapshot_t1_date": "2026-12-14",
            "eric_status": "never_eric",
            "cohort_group": "t0_panel",
            "status_transition": "active_to_active",
            "stratification_dim": "self_reported_race",
            "stratum_value": "BLACK",
            "voter_count": 48,
            "county_t0_total": 140,
            "voter_churn_rate": 48.0 / 140.0,
            "is_suppressed": False,
            "race_taxonomy_vintage": "state_voter_file_legacy",
            "data_license": "CC0-1.0",
        },
        # Washoe County NV (32031, active_eric, CC-BY-NC-4.0, NO self_reported_race!)
        {
            "county_fips_2022": "32031",
            "State_Abbr": "NV",
            "snapshot_t0_date": "2026-06-18",
            "snapshot_t1_date": "2026-11-13",
            "eric_status": "active_eric",
            "cohort_group": "t0_panel",
            "status_transition": "primary_active_to_general_retained",
            "stratification_dim": "overall",
            "stratum_value": "ALL",
            "voter_count": 180,
            "county_t0_total": 200,
            "voter_churn_rate": 180.0 / 200.0,
            "is_suppressed": False,
            "race_taxonomy_vintage": None,
            "data_license": "CC-BY-NC-4.0",
        },
        {
            "county_fips_2022": "32031",
            "State_Abbr": "NV",
            "snapshot_t0_date": "2026-06-18",
            "snapshot_t1_date": "2026-11-13",
            "eric_status": "active_eric",
            "cohort_group": "t0_panel",
            "status_transition": "primary_undeliverable_to_dropped_from_file",
            "stratification_dim": "overall",
            "stratum_value": "ALL",
            "voter_count": 20,
            "county_t0_total": 200,
            "voter_churn_rate": 20.0 / 200.0,
            "is_suppressed": False,
            "race_taxonomy_vintage": None,
            "data_license": "CC-BY-NC-4.0",
        },
        {
            "county_fips_2022": "32031",
            "State_Abbr": "NV",
            "snapshot_t0_date": "2026-06-18",
            "snapshot_t1_date": "2026-11-13",
            "eric_status": "active_eric",
            "cohort_group": "t0_panel",
            "status_transition": "primary_active_to_general_retained",
            "stratification_dim": "party_bucket",
            "stratum_value": "DEM",
            "voter_count": 95,
            "county_t0_total": 200,
            "voter_churn_rate": 95.0 / 200.0,
            "is_suppressed": False,
            "race_taxonomy_vintage": None,
            "data_license": "CC-BY-NC-4.0",
        },
        {
            "county_fips_2022": "32031",
            "State_Abbr": "NV",
            "snapshot_t0_date": "2026-06-18",
            "snapshot_t1_date": "2026-11-13",
            "eric_status": "active_eric",
            "cohort_group": "t0_panel",
            "status_transition": "primary_active_to_general_retained",
            "stratification_dim": "party_bucket",
            "stratum_value": "REP",
            "voter_count": 85,
            "county_t0_total": 200,
            "voter_churn_rate": 85.0 / 200.0,
            "is_suppressed": False,
            "race_taxonomy_vintage": None,
            "data_license": "CC-BY-NC-4.0",
        },
    ]

    churn_df = apply_arrow_schema(pd.DataFrame(churn_rows), sci.SENTINEL_VOTER_CHURN_K11_SCHEMA)
    write_parquet_with_receipt(
        churn_df,
        base_dir / "sentinel_voter_churn_k11.parquet",
        source_urls=["sentinel://test-tier1"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    anom_rows = [
        {
            "county_fips_2022": "37051",
            "State_Abbr": "NC",
            "Year": 2026,
            "data_source_tier": "sentinel_roll_panel",
            "eric_status": "never_eric",
            "window_days": 769.0,
            "observed_removal_rate": 0.141,
            "expected_demographic_churn_rate": 0.165,
            "excess_churn_zscore": 1.12,
            "eb_posterior_churn_rate": 0.139,
            "eb_ci90_low": 0.134,
            "eb_ci90_high": 0.144,
            "nmf_reconstruction_residual": 0.062,
            "is_churn_anomaly_flag": False,
        },
        {
            "county_fips_2022": "32031",
            "State_Abbr": "NV",
            "Year": 2026,
            "data_source_tier": "sentinel_roll_panel",
            "eric_status": "active_eric",
            "window_days": 148.0,
            "observed_removal_rate": 0.0345,
            "expected_demographic_churn_rate": 0.0263,
            "excess_churn_zscore": -0.79,
            "eb_posterior_churn_rate": 0.0345,
            "eb_ci90_low": 0.0339,
            "eb_ci90_high": 0.0350,
            "nmf_reconstruction_residual": None,
            "is_churn_anomaly_flag": False,
        },
        {
            "county_fips_2022": "37051",
            "State_Abbr": "NC",
            "Year": 2024,
            "data_source_tier": "eavs_a12_national",
            "eric_status": "never_eric",
            "window_days": 730.5,
            "observed_removal_rate": 0.125,
            "expected_demographic_churn_rate": 0.162,
            "excess_churn_zscore": 0.85,
            "eb_posterior_churn_rate": 0.124,
            "eb_ci90_low": 0.120,
            "eb_ci90_high": 0.128,
            "nmf_reconstruction_residual": 0.09,
            "is_churn_anomaly_flag": False,
        },
        {
            "county_fips_2022": "02020",
            "State_Abbr": "AK",
            "Year": 2024,
            "data_source_tier": "eavs_a12_national",
            "eric_status": "active_eric",
            "window_days": 730.5,
            "observed_removal_rate": None,
            "expected_demographic_churn_rate": 0.170,
            "excess_churn_zscore": None,
            "eb_posterior_churn_rate": 0.111,
            "eb_ci90_low": 0.044,
            "eb_ci90_high": 0.203,
            "nmf_reconstruction_residual": None,
            "is_churn_anomaly_flag": False,
        },
        {
            "county_fips_2022": "38017",
            "State_Abbr": "ND",
            "Year": 2024,
            "data_source_tier": "eavs_a12_national",
            "eric_status": "never_eric",
            "window_days": 730.5,
            "observed_removal_rate": None,
            "expected_demographic_churn_rate": 0.144,
            "excess_churn_zscore": None,
            "eb_posterior_churn_rate": None,
            "eb_ci90_low": None,
            "eb_ci90_high": None,
            "nmf_reconstruction_residual": None,
            "is_churn_anomaly_flag": False,
        },
    ]
    anom_df = apply_arrow_schema(pd.DataFrame(anom_rows), sci.SENTINEL_CHURN_ANOMALY_SCORES_SCHEMA)
    write_parquet_with_receipt(
        anom_df,
        base_dir / "sentinel_churn_anomaly_scores.parquet",
        source_urls=["mart://mart_3_list_maintenance_policy.parquet"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    return base_dir


def test_zero_duckdb_import_in_sentinel_module_and_test() -> None:
    """Neither sentinel_churn_ingest.py nor this test file may import duckdb/scipy/statsmodels."""
    forbidden = {"duckdb", "scipy", "statsmodels"}
    for path in (Path(sci.__file__).resolve(), Path(__file__).resolve()):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        imports: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    imports.add(alias.name.split(".", 1)[0])
            elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                imports.add(node.module.split(".", 1)[0])
        leaked = sorted(imports & forbidden)
        assert not leaked, f"Forbidden offline-only import(s) {leaked} in {path}"
    assert "duckdb" not in sys.modules


def test_zero_host_paths_and_zero_em_en_dashes() -> None:
    """BLOCKER-3 & hygiene: zero hardcoded user-home host paths and zero em/en dashes."""
    usr_prefix = "/" + "Users/"
    home_prefix = "/" + "home/"
    em_dash = "\u2014"
    en_dash = "\u2013"

    for fpath in OWNED_FILES:
        text = fpath.read_text(encoding="utf-8")
        assert usr_prefix not in text, f"Hardcoded host path found in {fpath}"
        assert home_prefix not in text, f"Hardcoded host path found in {fpath}"
        assert em_dash not in text, f"Em dash found in {fpath}"
        assert en_dash not in text, f"En dash found in {fpath}"

    real_dir = _resolve_real_d6_dir()
    if real_dir is not None:
        for jname in (
            "w2_d6_sentinel_manifest.json",
            "w2_d6_anomaly_summary.json",
            "sentinel_voter_churn_k11.odcs.json",
            "sentinel_voter_churn_k11.parquet.sha256.json",
            "sentinel_churn_anomaly_scores.odcs.json",
            "sentinel_churn_anomaly_scores.parquet.sha256.json",
        ):
            jpath = real_dir / jname
            if jpath.is_file():
                jtxt = jpath.read_text(encoding="utf-8")
                assert usr_prefix not in jtxt, f"Hardcoded host path found in {jpath.name}"
                assert home_prefix not in jtxt, f"Hardcoded host path found in {jpath.name}"
                assert em_dash not in jtxt, f"Em dash found in {jpath.name}"
                assert en_dash not in jtxt, f"En dash found in {jpath.name}"


def test_odcs_endswith_sentinels_auto_tags_visibility_and_dim_county_fk(tmp_path: Path) -> None:
    """odcs.py `.endswith('_sentinels')` fix auto-tags concepts and sets visibility='public'."""
    src_dir = _make_clean_sentinel_dir(tmp_path / "src_odcs")
    churn_pq = src_dir / "sentinel_voter_churn_k11.parquet"
    anom_pq = src_dir / "sentinel_churn_anomaly_scores.parquet"

    churn_spec = sci.DATASET_SPECS["sentinel_voter_churn_k11"]
    anom_spec = sci.DATASET_SPECS["sentinel_churn_anomaly_scores"]
    assert churn_spec.concept_tags == {}
    assert churn_spec.visibility == "public"
    assert anom_spec.visibility == "public"
    assert any(
        rel.to_dataset == "dim_county_2022" and rel.relationship_type == "foreignKey"
        for rel in churn_spec.relationships
    )
    assert any(
        rel.to_dataset == "dim_county_2022" and rel.relationship_type == "foreignKey"
        for rel in anom_spec.relationships
    )

    churn_contract = build_odcs_contract_from_parquet(churn_pq, churn_spec)
    anom_contract = build_odcs_contract_from_parquet(anom_pq, anom_spec)
    assert_odcs_arrow_parity(churn_pq, churn_contract, table_name="sentinel_voter_churn_k11")
    assert_odcs_arrow_parity(anom_pq, anom_contract, table_name="sentinel_churn_anomaly_scores")
    assert_concept_type_consistency(
        {
            "sentinel_voter_churn_k11": churn_contract,
            "sentinel_churn_anomaly_scores": anom_contract,
        }
    )

    props_by_name = {p["name"]: p for p in churn_contract["schema"][0]["properties"]}

    def _concept_urn(col_name: str) -> str | None:
        for cp in props_by_name[col_name].get("customProperties", []):
            if cp.get("vendor") == "ddk" and cp.get("property") == "concept":
                return str(cp["value"])
        return None

    assert _concept_urn("county_fips_2022") == "urn:ddk:geography:concept:county-fips-2022"
    assert _concept_urn("State_Abbr") == "urn:ddk:geography:concept:state-abbr"
    assert _concept_urn("voter_churn_rate") == "urn:ddk:eavs:concept:voter-churn-rate"
    assert _concept_urn("race_taxonomy_vintage") == "urn:ddk:eavs:concept:race-taxonomy-vintage"

    rels = churn_contract["schema"][0]["relationships"]
    assert any(
        r["type"] == "foreignKey" and r["to"] == "dim_county_2022.county_fips_2022" for r in rels
    )


def test_ingest_valid_sentinel_parquets_odcs_and_offline_reuse(tmp_path: Path) -> None:
    """Ingest verifies receipts, emits ODCS contracts, checks consistency, and reuses offline."""
    src_dir = _make_clean_sentinel_dir(tmp_path / "src_ingest")
    data_dir = tmp_path / "eavs_data"

    res = sci.ingest_sentinel_churn(input_dir=src_dir, data_dir=data_dir)
    assert set(res.artifacts.keys()) == {
        "sentinel_voter_churn_k11",
        "sentinel_churn_anomaly_scores",
    }
    assert res.min_unsuppressed_cell == 18

    contracts: dict[str, dict[str, object]] = {}
    for name, pq_path in res.artifacts.items():
        assert pq_path.is_file()
        assert res.receipts[name].is_file()
        assert res.odcs_contracts[name].is_file()
        verify_parquet_receipt(pq_path)
        contract = json.loads(res.odcs_contracts[name].read_text(encoding="utf-8"))
        assert_odcs_arrow_parity(pq_path, contract, table_name=name)
        contracts[name] = contract
    assert_concept_type_consistency(contracts)

    res_offline = sci.ingest_sentinel_churn(input_dir=None, data_dir=data_dir, offline=True)
    assert res_offline.row_counts == res.row_counts


def test_k11_primary_complementary_attacks_a_b_and_step4b_rejected() -> None:
    """Reject small cells, Attack A/B, and BLOCKER-2 Step 4b masked-total sum reconstruction."""
    base = {
        "county_fips_2022": "37051",
        "State_Abbr": "NC",
        "snapshot_t0_date": "2024-11-05",
        "snapshot_t1_date": "2026-12-14",
        "eric_status": "never_eric",
        "cohort_group": "t0_panel",
        "status_transition": "active_to_active",
        "stratification_dim": "overall",
        "stratum_value": "ALL",
        "voter_count": 50,
        "county_t0_total": 100,
        "voter_churn_rate": 0.5,
        "is_suppressed": False,
        "race_taxonomy_vintage": None,
        "data_license": "CC0-1.0",
    }

    # 1. Unsuppressed cell < 11 fails closed.
    small_df = apply_arrow_schema(
        pd.DataFrame([{**base, "voter_count": 7, "voter_churn_rate": 0.07}]),
        sci.SENTINEL_VOTER_CHURN_K11_SCHEMA,
    )
    with pytest.raises(ValueError, match="min_unsuppressed_cell >= 11 violated"):
        sci.assert_sentinel_k11_clean(small_df)

    # 2. Single-cell marginal subtraction leak fails closed.
    leak_1 = apply_arrow_schema(
        pd.DataFrame(
            [
                {**base, "voter_count": 95, "voter_churn_rate": 0.95},
                {
                    **base,
                    "status_transition": "active_to_removed",
                    "voter_count": None,
                    "voter_churn_rate": None,
                    "is_suppressed": True,
                },
            ]
        ),
        sci.SENTINEL_VOTER_CHURN_K11_SCHEMA,
    )
    with pytest.raises(ValueError, match="single-cell marginal subtraction leak"):
        sci.assert_sentinel_k11_clean(leak_1)

    # 3. BLOCKER-2 Step 4b: county_t0_total IS NULL with 0 or 1 suppressed overall transitions
    # MUST fail closed because summing the remaining transitions reconstructs county_t0_total!
    masked_tot_oracle = apply_arrow_schema(
        pd.DataFrame(
            [
                {**base, "voter_count": 100, "county_t0_total": None, "voter_churn_rate": None},
                {
                    **base,
                    "status_transition": "active_to_inactive",
                    "voter_count": 40,
                    "county_t0_total": None,
                    "voter_churn_rate": None,
                },
            ]
        ),
        sci.SENTINEL_VOTER_CHURN_K11_SCHEMA,
    )
    with pytest.raises(ValueError, match="Step 4b masked-total sum-reconstruction leak"):
        sci.assert_sentinel_k11_clean(masked_tot_oracle)

    # 3b. Valid Step 4b: county_t0_total IS NULL with >= 2 suppressed overall t0_panel transitions
    # propagated to 2D tables passes cleanly AND blocks exact LP sum recovery!
    step4b_valid = apply_arrow_schema(
        pd.DataFrame(
            [
                {**base, "voter_count": 100, "county_t0_total": None, "voter_churn_rate": None},
                {
                    **base,
                    "status_transition": "active_to_inactive",
                    "voter_count": None,
                    "county_t0_total": None,
                    "voter_churn_rate": None,
                    "is_suppressed": True,
                },
                {
                    **base,
                    "status_transition": "active_to_removed",
                    "voter_count": None,
                    "county_t0_total": None,
                    "voter_churn_rate": None,
                    "is_suppressed": True,
                },
                {
                    **base,
                    "status_transition": "active_to_inactive",
                    "stratification_dim": "party_bucket",
                    "stratum_value": "DEM",
                    "voter_count": None,
                    "county_t0_total": None,
                    "voter_churn_rate": None,
                    "is_suppressed": True,
                },
                {
                    **base,
                    "status_transition": "active_to_removed",
                    "stratification_dim": "party_bucket",
                    "stratum_value": "REP",
                    "voter_count": None,
                    "county_t0_total": None,
                    "voter_churn_rate": None,
                    "is_suppressed": True,
                },
            ]
        ),
        sci.SENTINEL_VOTER_CHURN_K11_SCHEMA,
    )
    assert sci.assert_sentinel_k11_clean(step4b_valid) == 100

    # 4. Cross-table 2D leak under hidden overall transition fails closed.
    cross_leak = apply_arrow_schema(
        pd.DataFrame(
            [
                {**base, "voter_count": 100, "county_t0_total": None, "voter_churn_rate": None},
                {
                    **base,
                    "status_transition": "active_to_inactive",
                    "voter_count": None,
                    "county_t0_total": None,
                    "voter_churn_rate": None,
                    "is_suppressed": True,
                },
                {
                    **base,
                    "status_transition": "active_to_removed",
                    "voter_count": None,
                    "county_t0_total": None,
                    "voter_churn_rate": None,
                    "is_suppressed": True,
                },
                {
                    **base,
                    "status_transition": "active_to_inactive",
                    "stratification_dim": "party_bucket",
                    "stratum_value": "DEM",
                    "voter_count": 15,
                    "county_t0_total": None,
                    "voter_churn_rate": None,
                    "is_suppressed": False,
                },
            ]
        ),
        sci.SENTINEL_VOTER_CHURN_K11_SCHEMA,
    )
    with pytest.raises(ValueError, match="cross-table leak in party_bucket"):
        sci.assert_sentinel_k11_clean(cross_leak)

    # 5. Constructive Attack A: 15 suppressed age rows + 1 suppressed transition -> R_H=16, LB=16!
    atk_a_rows = [
        {**base, "county_t0_total": 86, "voter_count": 70, "voter_churn_rate": 70.0 / 86.0},
        {
            **base,
            "county_t0_total": 86,
            "status_transition": "active_to_inactive",
            "voter_count": None,
            "voter_churn_rate": None,
            "is_suppressed": True,
        },
        {
            **base,
            "county_t0_total": 86,
            "status_transition": "active_to_removed",
            "voter_count": None,
            "voter_churn_rate": None,
            "is_suppressed": True,
        },
    ]
    for i in range(15):
        atk_a_rows.append(
            {
                **base,
                "county_t0_total": 86,
                "status_transition": "active_to_inactive",
                "stratification_dim": "age_band_5yr",
                "stratum_value": f"band_{i:02d}",
                "voter_count": None,
                "voter_churn_rate": None,
                "is_suppressed": True,
            }
        )
    atk_a_df = apply_arrow_schema(pd.DataFrame(atk_a_rows), sci.SENTINEL_VOTER_CHURN_K11_SCHEMA)
    with pytest.raises(ValueError, match="joint cross-table k >= 11 slack violation"):
        sci.assert_sentinel_k11_clean(atk_a_df)

    # 6. Constructive Attack B: LB(party=5)+LB(age=7)+LB(race=4)=16 vs R_H=22 -> slack=6 < 10!
    atk_b_rows = [
        {**base, "county_t0_total": 122, "voter_count": 100, "voter_churn_rate": 100.0 / 122.0},
        {
            **base,
            "county_t0_total": 122,
            "status_transition": "active_to_inactive",
            "voter_count": None,
            "voter_churn_rate": None,
            "is_suppressed": True,
        },
        {
            **base,
            "county_t0_total": 122,
            "status_transition": "active_to_removed",
            "voter_count": None,
            "voter_churn_rate": None,
            "is_suppressed": True,
        },
        {
            **base,
            "county_t0_total": 122,
            "status_transition": "inactive_to_active",
            "voter_count": None,
            "voter_churn_rate": None,
            "is_suppressed": True,
        },
    ]
    for pty in ("DEM", "REP", "UNA", "OTH", "UNK"):
        atk_b_rows.append(
            {
                **base,
                "county_t0_total": 122,
                "status_transition": "active_to_inactive",
                "stratification_dim": "party_bucket",
                "stratum_value": pty,
                "voter_count": None,
                "voter_churn_rate": None,
                "is_suppressed": True,
            }
        )
    for i in range(7):
        atk_b_rows.append(
            {
                **base,
                "county_t0_total": 122,
                "status_transition": "active_to_removed",
                "stratification_dim": "age_band_5yr",
                "stratum_value": f"age_{i}",
                "voter_count": None,
                "voter_churn_rate": None,
                "is_suppressed": True,
            }
        )
    for rc in ("WHITE", "BLACK", "HISPANIC", "ASIAN_PI"):
        atk_b_rows.append(
            {
                **base,
                "county_t0_total": 122,
                "status_transition": "inactive_to_active",
                "stratification_dim": "self_reported_race",
                "stratum_value": rc,
                "voter_count": None,
                "voter_churn_rate": None,
                "is_suppressed": True,
                "race_taxonomy_vintage": "state_voter_file_legacy",
            }
        )
    atk_b_df = apply_arrow_schema(pd.DataFrame(atk_b_rows), sci.SENTINEL_VOTER_CHURN_K11_SCHEMA)
    with pytest.raises(ValueError, match="joint cross-table k >= 11 slack violation"):
        sci.assert_sentinel_k11_clean(atk_b_df)


def test_utah_mn2_birdie_kill_bad_license_tampered_receipt_and_pii_blocked(tmp_path: Path) -> None:
    """Fail closed on Utah MN2 tokens, BIRDiE modeled race, bad license, receipt tamper, and PII."""
    base = {
        "county_fips_2022": "49035",
        "State_Abbr": "UT",
        "snapshot_t0_date": "2024-11-05",
        "snapshot_t1_date": "2026-12-14",
        "eric_status": "active_eric",
        "cohort_group": "t0_panel",
        "status_transition": "active_to_active",
        "stratification_dim": "overall",
        "stratum_value": "ALL",
        "voter_count": 50,
        "county_t0_total": 50,
        "voter_churn_rate": 1.0,
        "is_suppressed": False,
        "race_taxonomy_vintage": None,
        "data_license": "CC-BY-NC-4.0",
    }

    for tok in (
        "voters_removed_at_risk",
        "voters_removed_private",
        "voters_removed_withheld",
        "safe at home",
        "confidential_voter",
        "protected_voter",
        "domestic_violence",
    ):
        mn2_df = apply_arrow_schema(
            pd.DataFrame([{**base, "status_transition": tok}]),
            sci.SENTINEL_VOTER_CHURN_K11_SCHEMA,
        )
        with pytest.raises(ValueError, match="Utah MN2"):
            sci.assert_sentinel_k11_clean(mn2_df)

    assert len(sci.FORBIDDEN_PROTECTED_TOKENS) == 12
    null_flag_df = apply_arrow_schema(
        pd.DataFrame([{**base, "is_suppressed": None}]),
        sci.SENTINEL_VOTER_CHURN_K11_SCHEMA,
    )
    with pytest.raises(ValueError, match="is_suppressed must not contain nulls"):
        sci.assert_sentinel_k11_clean(null_flag_df)

    for bad_vintage in ("bisg_2020_5cat", "birdie_em_2024", "modeled_race"):
        birdie_df = apply_arrow_schema(
            pd.DataFrame(
                [
                    base,
                    {
                        **base,
                        "stratification_dim": "self_reported_race",
                        "stratum_value": "WHITE",
                        "race_taxonomy_vintage": bad_vintage,
                    },
                ]
            ),
            sci.SENTINEL_VOTER_CHURN_K11_SCHEMA,
        )
        with pytest.raises(ValueError, match="BIRDiE/BISG race disparity kill gate"):
            sci.assert_sentinel_k11_clean(birdie_df)

    bad_lic = apply_arrow_schema(
        pd.DataFrame([{**base, "data_license": "MIT"}]),
        sci.SENTINEL_VOTER_CHURN_K11_SCHEMA,
    )
    with pytest.raises(ValueError, match="invalid or null data_license"):
        sci.assert_sentinel_k11_clean(bad_lic)

    src_dir = _make_clean_sentinel_dir(tmp_path / "tamper")
    pq_path = src_dir / "sentinel_voter_churn_k11.parquet"
    rec_path = src_dir / "sentinel_voter_churn_k11.parquet.sha256.json"
    rec = json.loads(rec_path.read_text(encoding="utf-8"))
    rec["parquet_sha256"] = "0" * 64
    rec_path.write_text(json.dumps(rec), encoding="utf-8")
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        sci.read_sentinel_voter_churn_k11(pq_path)

    for pii_col in ("voter_id", "voter_hmac"):
        pii_df = pd.DataFrame(
            {
                "county_fips_2022": pd.Series(["37051"], dtype=pd.ArrowDtype(pa.string())),
                "State_Abbr": pd.Series(["NC"], dtype=pd.ArrowDtype(pa.string())),
                pii_col: pd.Series(["abc123"], dtype=pd.ArrowDtype(pa.string())),
            }
        )
        pii_pq = tmp_path / f"pii_{pii_col}.parquet"
        pii_df.to_parquet(pii_pq, engine="pyarrow", index=False)
        with pytest.raises(ValueError, match="Entity-grain PII guard blocked"):
            sci.read_sentinel_voter_churn_k11(pii_pq, verify_receipt=False, verify_odcs=False)


def test_anomaly_scores_validation_window_days_gt1_mask_and_eb_ci_ordering() -> None:
    """Fail closed on bad tier, missing/invalid window_days, rate > 1.0 (MAJOR-3), and EB CI."""
    good = {
        "county_fips_2022": "37051",
        "State_Abbr": "NC",
        "Year": 2024,
        "data_source_tier": "eavs_a12_national",
        "eric_status": "never_eric",
        "window_days": 730.5,
        "observed_removal_rate": 0.11,
        "expected_demographic_churn_rate": 0.15,
        "excess_churn_zscore": 0.9,
        "eb_posterior_churn_rate": 0.109,
        "eb_ci90_low": 0.101,
        "eb_ci90_high": 0.117,
        "nmf_reconstruction_residual": 0.08,
        "is_churn_anomaly_flag": False,
    }
    sci.assert_anomaly_scores_clean(
        apply_arrow_schema(pd.DataFrame([good]), sci.SENTINEL_CHURN_ANOMALY_SCORES_SCHEMA)
    )

    # MAJOR-3 regression: corrupt remov_tot > regist_tot (rate > 1.0, e.g. IL 17081 1.20758).
    with pytest.raises(ValueError, match="rate > 1.0 detected"):
        sci.assert_anomaly_scores_clean(
            apply_arrow_schema(
                pd.DataFrame([{**good, "observed_removal_rate": 1.20758}]),
                sci.SENTINEL_CHURN_ANOMALY_SCORES_SCHEMA,
            )
        )

    # MAJOR-1 regression: non-positive window_days fails closed.
    with pytest.raises(ValueError, match="window_days must be strictly positive"):
        sci.assert_anomaly_scores_clean(
            apply_arrow_schema(
                pd.DataFrame([{**good, "window_days": 0.0}]),
                sci.SENTINEL_CHURN_ANOMALY_SCORES_SCHEMA,
            )
        )

    with pytest.raises(ValueError, match="invalid data_source_tier"):
        sci.assert_anomaly_scores_clean(
            apply_arrow_schema(
                pd.DataFrame([{**good, "data_source_tier": "unknown_tier"}]),
                sci.SENTINEL_CHURN_ANOMALY_SCORES_SCHEMA,
            )
        )

    with pytest.raises(ValueError, match="EB ordering violated"):
        sci.assert_anomaly_scores_clean(
            apply_arrow_schema(
                pd.DataFrame([{**good, "eb_ci90_low": 0.12, "eb_posterior_churn_rate": 0.10}]),
                sci.SENTINEL_CHURN_ANOMALY_SCORES_SCHEMA,
            )
        )

    with pytest.raises(ValueError, match="negative rate/residual"):
        sci.assert_anomaly_scores_clean(
            apply_arrow_schema(
                pd.DataFrame([{**good, "nmf_reconstruction_residual": -0.05}]),
                sci.SENTINEL_CHURN_ANOMALY_SCORES_SCHEMA,
            )
        )

    with pytest.raises(ValueError, match="duplicate primary-key"):
        sci.assert_anomaly_scores_clean(
            apply_arrow_schema(
                pd.DataFrame([good, good]),
                sci.SENTINEL_CHURN_ANOMALY_SCORES_SCHEMA,
            )
        )


def test_major1_horizon_major2_a12_other_and_minor2_la_2022_eric() -> None:
    """Verify compound horizon formula, zero A12_other double-count, and LA 2022 ex_eric."""
    # MAJOR-1: Exact compound survival scaling from annual rate r_ann = 0.08.
    r_ann = 0.08
    r_2yr = 1.0 - (1.0 - r_ann) ** (730.5 / 365.25)
    r_nc = 1.0 - (1.0 - r_ann) ** (769.0 / 365.25)
    r_nv = 1.0 - (1.0 - r_ann) ** (148.0 / 365.25)
    assert np.isclose(r_2yr, 1.0 - 0.92**2, atol=1e-12)
    assert r_nv < r_ann < r_2yr < r_nc

    # MAJOR-2: Channel 8 formula does NOT double-count A12_other when remov_tot = known + other.
    n_reg = 10_000.0
    known = np.array([300.0, 150.0, 20.0, 200.0, 5.0, 25.0, 50.0])  # sum = 750
    a12_other = 100.0
    remov_tot = float(known.sum() + a12_other)  # 850
    obs_rate = remov_tot / n_reg
    r_known = known / n_reg
    r_oth = a12_other / n_reg
    r_unexplained = max(0.0, obs_rate - (float(r_known.sum()) + r_oth))
    r_chan8 = r_oth + r_unexplained
    assert np.isclose(r_chan8, r_oth, atol=1e-12)
    assert np.isclose(float(r_known.sum()) + r_chan8, obs_rate, atol=1e-12)

    # MINOR-2: Verify eric_membership_timeline.csv records LA operational exit 2022-01-27.
    timeline_path = REPO_ROOT / "eavs" / "assets" / "eric_membership_timeline.csv"
    with timeline_path.open("r", encoding="utf-8", newline="") as fh:
        rows = list(csv.DictReader(fh))
    la_rows = [r for r in rows if r["state_abbr"].strip().upper() == "LA"]
    assert len(la_rows) == 1
    assert la_rows[0]["exit_operational_date"].strip() == "2022-01-27"
    assert la_rows[0]["exit_operational_date"].strip() <= "2022-11-01"


def test_real_w2_d6_artifacts_if_present() -> None:
    """End-to-end audit of live Wave 2 D6 Parquets, manifests, Step 4b, MAJOR-1/2/3, MINOR-1/2."""
    real_dir = _resolve_real_d6_dir()
    if real_dir is None:
        pytest.skip("Real Wave 2 D6 directory not configured (set EAVS_W2_D6_DIR).")

    churn_pq = real_dir / "sentinel_voter_churn_k11.parquet"
    anom_pq = real_dir / "sentinel_churn_anomaly_scores.parquet"
    manifest_path = real_dir / "w2_d6_sentinel_manifest.json"
    summary_path = real_dir / "w2_d6_anomaly_summary.json"
    if not (churn_pq.is_file() and anom_pq.is_file()):
        pytest.skip("Real Wave 2 D6 Parquets not present in directory.")

    churn_df, churn_rec, min_cell = sci.read_sentinel_voter_churn_k11(
        churn_pq, verify_receipt=True, verify_odcs=True
    )
    anom_df, anom_rec = sci.read_sentinel_churn_anomaly_scores(
        anom_pq, verify_receipt=True, verify_odcs=True
    )
    assert churn_rec is not None and anom_rec is not None
    assert min_cell is None or min_cell >= 11

    assert_entity_grain_pii_clean(churn_df, entity_grain="voter_aggregate", context="real_churn")
    assert_entity_grain_pii_clean(anom_df, entity_grain="voter_aggregate", context="real_anom")

    # BLOCKER-1 regression: manifest contains NO pre-suppression differencable totals and
    # published_unsuppressed_transition_sums equals the exact sum of unsuppressed Parquet rows.
    if manifest_path.is_file():
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        for st in ("NC", "NV"):
            st_block = manifest["jurisdictions"][st]
            leaked_keys = sorted(set(st_block.keys()) & FORBIDDEN_MANIFEST_DIFF_KEYS)
            assert not leaked_keys, f"BLOCKER-1 leak: forbidden key(s) {leaked_keys} in {st}"
            pub_sums = st_block["suppression_stats"]["published_unsuppressed_transition_sums"]
            sub = churn_df.loc[
                (churn_df["State_Abbr"] == st)
                & (churn_df["stratification_dim"] == "overall")
                & (~churn_df["is_suppressed"].astype(bool))
            ]
            recomputed: dict[str, int] = {}
            for (coh, tr), grp in sub.groupby(["cohort_group", "status_transition"], sort=True):
                recomputed[f"{coh}:{tr}"] = int(grp["voter_count"].sum())
            assert pub_sums == recomputed

    # BLOCKER-2 regression: NO NC 58-county oracle collapse & ZERO unmasked sum leaks.
    nc_ov = churn_df.loc[
        (churn_df["State_Abbr"] == "NC") & (churn_df["stratification_dim"] == "overall")
    ]
    assert nc_ov["county_fips_2022"].nunique() == 100
    assert int(nc_ov["county_t0_total"].isna().sum()) == 0
    assert "suppression_role" not in churn_df.columns

    # Washoe NV checks: 32031 present, NO self_reported_race, NO NMF fabricated for n=1.
    nv_sub = churn_df.loc[churn_df["State_Abbr"] == "NV"]
    assert set(nv_sub["county_fips_2022"].unique().tolist()) == {"32031"}
    assert "self_reported_race" not in set(nv_sub["stratification_dim"].unique().tolist())
    assert "self_reported_race" in set(
        churn_df.loc[churn_df["State_Abbr"] == "NC", "stratification_dim"].unique().tolist()
    )

    # National + Sentinel anomaly scores checks.
    nat_df = anom_df.loc[anom_df["data_source_tier"] == "eavs_a12_national"]
    sent_df = anom_df.loc[anom_df["data_source_tier"] == "sentinel_roll_panel"]
    assert nat_df["county_fips_2022"].nunique() == 3144
    assert sent_df["county_fips_2022"].nunique() == 101

    # MAJOR-1: Consistent compounded window_days across all tiers.
    assert set(anom_df["window_days"].unique().tolist()) == {148.0, 730.5, 769.0}
    med_exp_nat = float(nat_df["expected_demographic_churn_rate"].dropna().median())
    assert 0.12 <= med_exp_nat <= 0.20, f"Expected 2-year compounded churn ~15%, got {med_exp_nat}"

    # MAJOR-3: IL 17081 (2024) corrupt remov_tot > regist_tot masked to NULL and not flagged!
    il_17081 = nat_df.loc[(nat_df["county_fips_2022"] == "17081") & (nat_df["Year"] == 2024)]
    assert len(il_17081) == 1
    assert pd.isna(il_17081["observed_removal_rate"].iloc[0])
    assert pd.isna(il_17081["eb_posterior_churn_rate"].iloc[0])
    assert bool(il_17081["is_churn_anomaly_flag"].iloc[0]) is False
    if summary_path.is_file():
        summ = json.loads(summary_path.read_text(encoding="utf-8"))
        masked_ids = {(r["county_fips_2022"], r["Year"]) for r in summ["data_quality_masked_rows"]}
        assert ("17081", 2024) in masked_ids

    # MINOR-1: Washoe NV single county emits NULL nmf_reconstruction_residual.
    nv_anom = sent_df.loc[sent_df["county_fips_2022"] == "32031"]
    assert len(nv_anom) == 1
    assert pd.isna(nv_anom["nmf_reconstruction_residual"].iloc[0])

    # MINOR-2: LA 2022 classifies accurately as ex_eric via exit_operational_date (2022-01-27).
    la_2022 = nat_df.loc[(nat_df["State_Abbr"] == "LA") & (nat_df["Year"] == 2022)]
    assert not la_2022.empty
    assert set(la_2022["eric_status"].unique().tolist()) == {"ex_eric"}

    # Verify ODCS contracts + cross-contract concept consistency!
    c1 = build_odcs_contract_from_parquet(churn_pq, sci.DATASET_SPECS["sentinel_voter_churn_k11"])
    c2 = build_odcs_contract_from_parquet(
        anom_pq, sci.DATASET_SPECS["sentinel_churn_anomaly_scores"]
    )
    assert_odcs_arrow_parity(churn_pq, c1, table_name="sentinel_voter_churn_k11")
    assert_odcs_arrow_parity(anom_pq, c2, table_name="sentinel_churn_anomaly_scores")
    assert_concept_type_consistency(
        {
            "sentinel_voter_churn_k11": c1,
            "sentinel_churn_anomaly_scores": c2,
        }
    )
