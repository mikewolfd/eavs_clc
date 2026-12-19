"""Pure 8-dep offline tests for Wave 2 Tier C sentinel voter-churn ingest & anomaly scores.

Strictly imports ZERO ``duckdb``, ``scipy``, or ``statsmodels``.
"""

from __future__ import annotations

import ast
import json
from pathlib import Path
import sys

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

REAL_D6_DIR = Path("/Users/mikewolfd/Work/corpora/eavs_big_harvests/w6_dreams/d6_voter_panel")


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
            "observed_removal_rate": 0.141,
            "expected_demographic_churn_rate": 0.082,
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
            "observed_removal_rate": 0.042,
            "expected_demographic_churn_rate": 0.026,
            "excess_churn_zscore": -0.24,
            "eb_posterior_churn_rate": 0.0419,
            "eb_ci90_low": 0.0413,
            "eb_ci90_high": 0.0425,
            "nmf_reconstruction_residual": 0.11,
            "is_churn_anomaly_flag": False,
        },
        {
            "county_fips_2022": "37051",
            "State_Abbr": "NC",
            "Year": 2024,
            "data_source_tier": "eavs_a12_national",
            "eric_status": "never_eric",
            "observed_removal_rate": 0.125,
            "expected_demographic_churn_rate": 0.085,
            "excess_churn_zscore": 0.85,
            "eb_posterior_churn_rate": 0.124,
            "eb_ci90_low": 0.120,
            "eb_ci90_high": 0.128,
            "nmf_reconstruction_residual": 0.09,
            "is_churn_anomaly_flag": False,
        },
        # Alaska statewide-only EAVS reporting: observed_removal_rate is NULL, EB prior populated.
        {
            "county_fips_2022": "02020",
            "State_Abbr": "AK",
            "Year": 2024,
            "data_source_tier": "eavs_a12_national",
            "eric_status": "active_eric",
            "observed_removal_rate": None,
            "expected_demographic_churn_rate": 0.089,
            "excess_churn_zscore": None,
            "eb_posterior_churn_rate": 0.083,
            "eb_ci90_low": 0.026,
            "eb_ci90_high": 0.167,
            "nmf_reconstruction_residual": None,
            "is_churn_anomaly_flag": False,
        },
        # North Dakota EAVS -88 (no voter registration): rates stay NULL cleanly.
        {
            "county_fips_2022": "38017",
            "State_Abbr": "ND",
            "Year": 2024,
            "data_source_tier": "eavs_a12_national",
            "eric_status": "never_eric",
            "observed_removal_rate": None,
            "expected_demographic_churn_rate": 0.075,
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


def test_odcs_endswith_sentinels_auto_tags_and_dim_county_fk(tmp_path: Path) -> None:
    """odcs.py `.endswith('_sentinels')` fix auto-tags voter_churn_rate & race_taxonomy_vintage."""
    src_dir = _make_clean_sentinel_dir(tmp_path / "src_odcs")
    churn_pq = src_dir / "sentinel_voter_churn_k11.parquet"
    anom_pq = src_dir / "sentinel_churn_anomaly_scores.parquet"

    # Confirm DATASET_SPECS relies on automatic concept tagging (no manual override masking a bug).
    churn_spec = sci.DATASET_SPECS["sentinel_voter_churn_k11"]
    anom_spec = sci.DATASET_SPECS["sentinel_churn_anomaly_scores"]
    assert churn_spec.concept_tags == {}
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

    # Extract auto-tagged concept URNs from `sentinel_voter_churn_k11` ODCS properties.
    props_by_name = {p["name"]: p for p in churn_contract["schema"][0]["properties"]}

    def _concept_urn(col_name: str) -> str | None:
        for cp in props_by_name[col_name].get("customProperties", []):
            if cp.get("vendor") == "ddk" and cp.get("property") == "concept":
                return str(cp["value"])
        return None

    assert _concept_urn("county_fips_2022") == "urn:ddk:eavs:concept:county-fips-2022"
    assert _concept_urn("State_Abbr") == "urn:ddk:eavs:concept:state-abbr"
    assert _concept_urn("voter_churn_rate") == "urn:ddk:eavs:concept:voter-churn-rate"
    assert _concept_urn("race_taxonomy_vintage") == "urn:ddk:eavs:concept:race-taxonomy-vintage"

    # Verify dim_county_2022 foreignKey serialized cleanly in ODCS schema relationships.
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


def test_k11_primary_complementary_and_constructive_attacks_a_and_b_rejected() -> None:
    """Reject small cells, single-cell leaks, cross-table 2D leaks, and Attack A / Attack B."""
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

    # 3. Cross-table 2D leak under hidden overall transition fails closed.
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

    # 4. Constructive Attack A: 15 suppressed age rows + 1 suppressed transition -> R_H=16, LB=16!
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

    # 5. Constructive Attack B: LB(party=5)+LB(age=7)+LB(race=4)=16 vs R_H=22 -> slack=6 < 10!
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

    # 1. Utah MN2 protected tokens blocked.
    for tok in ("voters_removed_at_risk", "voters_removed_private", "voters_removed_withheld"):
        mn2_df = apply_arrow_schema(
            pd.DataFrame([{**base, "status_transition": tok}]),
            sci.SENTINEL_VOTER_CHURN_K11_SCHEMA,
        )
        with pytest.raises(ValueError, match="Utah MN2"):
            sci.assert_sentinel_k11_clean(mn2_df)

    # 2. W1-D6 BIRDiE KILL gate blocks BISG/BIRDiE modeled race taxonomy vintages.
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

    # 3. Disallowed license fails closed.
    bad_lic = apply_arrow_schema(
        pd.DataFrame([{**base, "data_license": "MIT"}]),
        sci.SENTINEL_VOTER_CHURN_K11_SCHEMA,
    )
    with pytest.raises(ValueError, match="invalid or null data_license"):
        sci.assert_sentinel_k11_clean(bad_lic)

    # 4. Tampered SHA-256 receipt fails closed.
    src_dir = _make_clean_sentinel_dir(tmp_path / "tamper")
    pq_path = src_dir / "sentinel_voter_churn_k11.parquet"
    rec_path = src_dir / "sentinel_voter_churn_k11.parquet.sha256.json"
    rec = json.loads(rec_path.read_text(encoding="utf-8"))
    rec["parquet_sha256"] = "0" * 64
    rec_path.write_text(json.dumps(rec), encoding="utf-8")
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        sci.read_sentinel_voter_churn_k11(pq_path)

    # 5. Direct PII columns (voter_id & voter_hmac) fail closed via PII guards.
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


def test_anomaly_scores_validation_and_eb_ci_ordering() -> None:
    """Fail closed on bad data_source_tier, inverted EB CI, negative residual, or duplicate PK."""
    good = {
        "county_fips_2022": "37051",
        "State_Abbr": "NC",
        "Year": 2024,
        "data_source_tier": "eavs_a12_national",
        "eric_status": "never_eric",
        "observed_removal_rate": 0.11,
        "expected_demographic_churn_rate": 0.08,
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


def test_real_w2_d6_artifacts_if_present() -> None:
    """End-to-end audit of live Wave 2 D6 Parquets, receipts, ODCS contracts, and coverage."""
    churn_pq = REAL_D6_DIR / "sentinel_voter_churn_k11.parquet"
    anom_pq = REAL_D6_DIR / "sentinel_churn_anomaly_scores.parquet"
    if not (churn_pq.is_file() and anom_pq.is_file()):
        pytest.skip("Real Wave 2 D6 artifacts not present in local corpora dir.")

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

    # Verify NC 100/100 counties + Washoe NV 32031 (and strictly NO modeled race for NV!).
    nc_counties = churn_df.loc[churn_df["State_Abbr"] == "NC", "county_fips_2022"].nunique()
    assert nc_counties == 100
    nv_sub = churn_df.loc[churn_df["State_Abbr"] == "NV"]
    assert set(nv_sub["county_fips_2022"].unique().tolist()) == {"32031"}
    assert "self_reported_race" not in set(nv_sub["stratification_dim"].unique().tolist())
    assert "self_reported_race" in set(
        churn_df.loc[churn_df["State_Abbr"] == "NC", "stratification_dim"].unique().tolist()
    )

    # Verify national anomaly scores cover all 3,144 U.S. counties + 101 sentinel counties!
    nat_df = anom_df.loc[anom_df["data_source_tier"] == "eavs_a12_national"]
    sent_df = anom_df.loc[anom_df["data_source_tier"] == "sentinel_roll_panel"]
    assert nat_df["county_fips_2022"].nunique() == 3144
    assert sent_df["county_fips_2022"].nunique() == 101

    # Verify ODCS contracts + cross-contract concept type consistency + auto-tagging!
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
