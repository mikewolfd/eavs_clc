"""Pure 8-dep offline tests for Tier C k >= 11 voter-panel aggregate ingest (ZERO duckdb)."""

from __future__ import annotations

import ast
import json
from pathlib import Path
import sys

import pandas as pd
import pyarrow as pa
import pytest

from companions.common import write_parquet_with_receipt
from companions.odcs import (
    assert_concept_type_consistency,
    assert_odcs_arrow_parity,
    build_odcs_contract_from_parquet,
)
from companions.state_admin import voter_panel_agg_ingest as vpa
from eavs.io import apply_arrow_schema


def _make_clean_partner_dir(base_dir: Path, *, include_race: bool = True) -> Path:
    """Build synthetic receipt-backed k >= 11 Parquets using pure pandas/pyarrow (no duckdb)."""
    base_dir.mkdir(parents=True, exist_ok=True)

    # County 37051 (Cumberland NC): t0 total = 140
    # active_to_active=100, active_to_inactive=NULL (suppressed: true=18),
    # active_to_removed=NULL (suppressed: true=4), inactive_to_active=18,
    # inactive_to_removed=0 (unsuppressed explicit zero!)
    # Residual = 140 - (100 + 18 + 0) = 22 across 2 suppressed cells -> U = 21 >= 11!
    t1_df = apply_arrow_schema(
        pd.DataFrame(
            [
                {
                    "State_Abbr": "NC",
                    "county_fips_2022": "37051",
                    "snapshot_t0_date": "2024-11-05",
                    "snapshot_t1_date": "2026-11-03",
                    "cohort_group": "t0_panel",
                    "status_transition": "active_to_active",
                    "voter_count": 100,
                    "is_suppressed": False,
                    "suppression_role": "none",
                    "county_t0_total": 140,
                    "voter_churn_rate": 100.0 / 140.0,
                    "data_license": "CC0-1.0",
                },
                {
                    "State_Abbr": "NC",
                    "county_fips_2022": "37051",
                    "snapshot_t0_date": "2024-11-05",
                    "snapshot_t1_date": "2026-11-03",
                    "cohort_group": "t0_panel",
                    "status_transition": "active_to_inactive",
                    "voter_count": None,
                    "is_suppressed": True,
                    "suppression_role": "suppressed",
                    "county_t0_total": 140,
                    "voter_churn_rate": None,
                    "data_license": "CC0-1.0",
                },
                {
                    "State_Abbr": "NC",
                    "county_fips_2022": "37051",
                    "snapshot_t0_date": "2024-11-05",
                    "snapshot_t1_date": "2026-11-03",
                    "cohort_group": "t0_panel",
                    "status_transition": "active_to_removed",
                    "voter_count": None,
                    "is_suppressed": True,
                    "suppression_role": "suppressed",
                    "county_t0_total": 140,
                    "voter_churn_rate": None,
                    "data_license": "CC0-1.0",
                },
                {
                    "State_Abbr": "NC",
                    "county_fips_2022": "37051",
                    "snapshot_t0_date": "2024-11-05",
                    "snapshot_t1_date": "2026-11-03",
                    "cohort_group": "t0_panel",
                    "status_transition": "inactive_to_active",
                    "voter_count": 18,
                    "is_suppressed": False,
                    "suppression_role": "none",
                    "county_t0_total": 140,
                    "voter_churn_rate": 18.0 / 140.0,
                    "data_license": "CC0-1.0",
                },
                {
                    "State_Abbr": "NC",
                    "county_fips_2022": "37051",
                    "snapshot_t0_date": "2024-11-05",
                    "snapshot_t1_date": "2026-11-03",
                    "cohort_group": "t0_panel",
                    "status_transition": "inactive_to_removed",
                    "voter_count": 0,
                    "is_suppressed": False,
                    "suppression_role": "none",
                    "county_t0_total": 140,
                    "voter_churn_rate": 0.0,
                    "data_license": "CC0-1.0",
                },
                {
                    "State_Abbr": "NC",
                    "county_fips_2022": "37051",
                    "snapshot_t0_date": "2024-11-05",
                    "snapshot_t1_date": "2026-11-03",
                    "cohort_group": "t1_entrants",
                    "status_transition": "new_active",
                    "voter_count": 25,
                    "is_suppressed": False,
                    "suppression_role": "none",
                    "county_t0_total": 140,
                    "voter_churn_rate": None,
                    "data_license": "CC0-1.0",
                },
            ]
        ),
        vpa.COUNTY_STATUS_TRANSITIONS_SCHEMA,
    )
    write_parquet_with_receipt(
        t1_df,
        base_dir / "county_status_transitions.parquet",
        source_urls=["partner://offline-local-voter-panel"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    age_df = apply_arrow_schema(
        pd.DataFrame(
            [
                {
                    "State_Abbr": "NC",
                    "county_fips_2022": "37051",
                    "snapshot_t0_date": "2024-11-05",
                    "snapshot_t1_date": "2026-11-03",
                    "cohort_group": "t0_panel",
                    "age_band_5yr": "25-29",
                    "status_transition": "active_to_active",
                    "voter_count": 55,
                    "is_suppressed": False,
                    "suppression_role": "none",
                    "county_t0_total": 140,
                    "voter_churn_rate": 55.0 / 140.0,
                    "data_license": "CC0-1.0",
                },
                {
                    "State_Abbr": "NC",
                    "county_fips_2022": "37051",
                    "snapshot_t0_date": "2024-11-05",
                    "snapshot_t1_date": "2026-11-03",
                    "cohort_group": "t0_panel",
                    "age_band_5yr": "50-54",
                    "status_transition": "active_to_active",
                    "voter_count": 45,
                    "is_suppressed": False,
                    "suppression_role": "none",
                    "county_t0_total": 140,
                    "voter_churn_rate": 45.0 / 140.0,
                    "data_license": "CC0-1.0",
                },
                {
                    "State_Abbr": "NC",
                    "county_fips_2022": "37051",
                    "snapshot_t0_date": "2024-11-05",
                    "snapshot_t1_date": "2026-11-03",
                    "cohort_group": "t0_panel",
                    "age_band_5yr": "25-29",
                    "status_transition": "inactive_to_active",
                    "voter_count": 18,
                    "is_suppressed": False,
                    "suppression_role": "none",
                    "county_t0_total": 140,
                    "voter_churn_rate": 18.0 / 140.0,
                    "data_license": "CC0-1.0",
                },
                {
                    "State_Abbr": "NC",
                    "county_fips_2022": "37051",
                    "snapshot_t0_date": "2024-11-05",
                    "snapshot_t1_date": "2026-11-03",
                    "cohort_group": "t0_panel",
                    "age_band_5yr": "25-29",
                    "status_transition": "active_to_inactive",
                    "voter_count": None,
                    "is_suppressed": True,
                    "suppression_role": "suppressed",
                    "county_t0_total": 140,
                    "voter_churn_rate": None,
                    "data_license": "CC0-1.0",
                },
                {
                    "State_Abbr": "NC",
                    "county_fips_2022": "37051",
                    "snapshot_t0_date": "2024-11-05",
                    "snapshot_t1_date": "2026-11-03",
                    "cohort_group": "t0_panel",
                    "age_band_5yr": "50-54",
                    "status_transition": "active_to_removed",
                    "voter_count": None,
                    "is_suppressed": True,
                    "suppression_role": "suppressed",
                    "county_t0_total": 140,
                    "voter_churn_rate": None,
                    "data_license": "CC0-1.0",
                },
            ]
        ),
        vpa.COUNTY_AGE_TRANSITIONS_SCHEMA,
    )
    write_parquet_with_receipt(
        age_df,
        base_dir / "county_age_transitions.parquet",
        source_urls=["partner://offline-local-voter-panel"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    party_df = apply_arrow_schema(
        pd.DataFrame(
            [
                {
                    "State_Abbr": "NC",
                    "county_fips_2022": "37051",
                    "snapshot_t0_date": "2024-11-05",
                    "snapshot_t1_date": "2026-11-03",
                    "cohort_group": "t0_panel",
                    "party_bucket": "DEM",
                    "status_transition": "active_to_active",
                    "voter_count": 60,
                    "is_suppressed": False,
                    "suppression_role": "none",
                    "county_t0_total": 140,
                    "voter_churn_rate": 60.0 / 140.0,
                    "data_license": "CC0-1.0",
                },
                {
                    "State_Abbr": "NC",
                    "county_fips_2022": "37051",
                    "snapshot_t0_date": "2024-11-05",
                    "snapshot_t1_date": "2026-11-03",
                    "cohort_group": "t0_panel",
                    "party_bucket": "REP",
                    "status_transition": "active_to_active",
                    "voter_count": 40,
                    "is_suppressed": False,
                    "suppression_role": "none",
                    "county_t0_total": 140,
                    "voter_churn_rate": 40.0 / 140.0,
                    "data_license": "CC0-1.0",
                },
                {
                    "State_Abbr": "NC",
                    "county_fips_2022": "37051",
                    "snapshot_t0_date": "2024-11-05",
                    "snapshot_t1_date": "2026-11-03",
                    "cohort_group": "t0_panel",
                    "party_bucket": "UNA",
                    "status_transition": "inactive_to_active",
                    "voter_count": 18,
                    "is_suppressed": False,
                    "suppression_role": "none",
                    "county_t0_total": 140,
                    "voter_churn_rate": 18.0 / 140.0,
                    "data_license": "CC0-1.0",
                },
                {
                    "State_Abbr": "NC",
                    "county_fips_2022": "37051",
                    "snapshot_t0_date": "2024-11-05",
                    "snapshot_t1_date": "2026-11-03",
                    "cohort_group": "t0_panel",
                    "party_bucket": "DEM",
                    "status_transition": "active_to_inactive",
                    "voter_count": None,
                    "is_suppressed": True,
                    "suppression_role": "suppressed",
                    "county_t0_total": 140,
                    "voter_churn_rate": None,
                    "data_license": "CC0-1.0",
                },
                {
                    "State_Abbr": "NC",
                    "county_fips_2022": "37051",
                    "snapshot_t0_date": "2024-11-05",
                    "snapshot_t1_date": "2026-11-03",
                    "cohort_group": "t0_panel",
                    "party_bucket": "REP",
                    "status_transition": "active_to_removed",
                    "voter_count": None,
                    "is_suppressed": True,
                    "suppression_role": "suppressed",
                    "county_t0_total": 140,
                    "voter_churn_rate": None,
                    "data_license": "CC0-1.0",
                },
            ]
        ),
        vpa.COUNTY_PARTY_TRANSITIONS_SCHEMA,
    )
    write_parquet_with_receipt(
        party_df,
        base_dir / "county_party_transitions.parquet",
        source_urls=["partner://offline-local-voter-panel"],
        entity_grain="voter_aggregate",
        tier="C",
    )

    if include_race:
        race_df = apply_arrow_schema(
            pd.DataFrame(
                [
                    {
                        "State_Abbr": "NC",
                        "county_fips_2022": "37051",
                        "snapshot_t0_date": "2024-11-05",
                        "snapshot_t1_date": "2026-11-03",
                        "cohort_group": "t0_panel",
                        "self_reported_race": "WHITE",
                        "race_taxonomy_vintage": "state_voter_file_legacy",
                        "status_transition": "active_to_active",
                        "voter_count": 52,
                        "is_suppressed": False,
                        "suppression_role": "none",
                        "county_t0_total": 140,
                        "voter_churn_rate": 52.0 / 140.0,
                        "data_license": "CC0-1.0",
                    },
                    {
                        "State_Abbr": "NC",
                        "county_fips_2022": "37051",
                        "snapshot_t0_date": "2024-11-05",
                        "snapshot_t1_date": "2026-11-03",
                        "cohort_group": "t0_panel",
                        "self_reported_race": "BLACK",
                        "race_taxonomy_vintage": "state_voter_file_legacy",
                        "status_transition": "active_to_active",
                        "voter_count": 48,
                        "is_suppressed": False,
                        "suppression_role": "none",
                        "county_t0_total": 140,
                        "voter_churn_rate": 48.0 / 140.0,
                        "data_license": "CC0-1.0",
                    },
                    {
                        "State_Abbr": "NC",
                        "county_fips_2022": "37051",
                        "snapshot_t0_date": "2024-11-05",
                        "snapshot_t1_date": "2026-11-03",
                        "cohort_group": "t0_panel",
                        "self_reported_race": "WHITE",
                        "race_taxonomy_vintage": "state_voter_file_legacy",
                        "status_transition": "inactive_to_active",
                        "voter_count": 18,
                        "is_suppressed": False,
                        "suppression_role": "none",
                        "county_t0_total": 140,
                        "voter_churn_rate": 18.0 / 140.0,
                        "data_license": "CC0-1.0",
                    },
                    {
                        "State_Abbr": "NC",
                        "county_fips_2022": "37051",
                        "snapshot_t0_date": "2024-11-05",
                        "snapshot_t1_date": "2026-11-03",
                        "cohort_group": "t0_panel",
                        "self_reported_race": "BLACK",
                        "race_taxonomy_vintage": "state_voter_file_legacy",
                        "status_transition": "active_to_inactive",
                        "voter_count": None,
                        "is_suppressed": True,
                        "suppression_role": "suppressed",
                        "county_t0_total": 140,
                        "voter_churn_rate": None,
                        "data_license": "CC0-1.0",
                    },
                    {
                        "State_Abbr": "NC",
                        "county_fips_2022": "37051",
                        "snapshot_t0_date": "2024-11-05",
                        "snapshot_t1_date": "2026-11-03",
                        "cohort_group": "t0_panel",
                        "self_reported_race": "HISPANIC",
                        "race_taxonomy_vintage": "state_voter_file_legacy",
                        "status_transition": "active_to_removed",
                        "voter_count": None,
                        "is_suppressed": True,
                        "suppression_role": "suppressed",
                        "county_t0_total": 140,
                        "voter_churn_rate": None,
                        "data_license": "CC0-1.0",
                    },
                ]
            ),
            vpa.COUNTY_RACE_TRANSITIONS_SCHEMA,
        )
        write_parquet_with_receipt(
            race_df,
            base_dir / "county_race_transitions.parquet",
            source_urls=["partner://offline-local-voter-panel"],
            entity_grain="voter_aggregate",
            tier="C",
        )

    return base_dir


def test_zero_duckdb_import_in_module_and_test() -> None:
    """Neither voter_panel_agg_ingest.py nor this test file may import duckdb."""
    for path in (Path(vpa.__file__).resolve(), Path(__file__).resolve()):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        imports: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    imports.add(alias.name.split(".", 1)[0])
            elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                imports.add(node.module.split(".", 1)[0])
        assert "duckdb" not in imports, f"Forbidden duckdb import in {path}"
    assert "duckdb" not in sys.modules


def test_ingest_valid_k11_parquets_odcs_and_offline_reuse(tmp_path: Path) -> None:
    """Ingest verifies receipts, emits ODCS v3.2.0 contracts with parity, and supports offline."""
    src_dir = _make_clean_partner_dir(tmp_path / "partner_out", include_race=True)
    data_dir = tmp_path / "eavs_data"

    res = vpa.ingest_voter_panel_aggregates(input_dir=src_dir, data_dir=data_dir)
    assert set(res.artifacts.keys()) == {
        "county_status_transitions",
        "county_age_transitions",
        "county_party_transitions",
        "county_race_transitions",
    }
    assert res.min_unsuppressed_cells["county_status_transitions"] == 18
    assert res.min_unsuppressed_cells["county_race_transitions"] == 18

    contracts: dict[str, dict[str, object]] = {}
    for name, pq_path in res.artifacts.items():
        assert pq_path.is_file()
        assert res.receipts[name].is_file()
        assert res.odcs_contracts[name].is_file()
        contract = json.loads(res.odcs_contracts[name].read_text(encoding="utf-8"))
        assert_odcs_arrow_parity(pq_path, contract, table_name=name)
        rebuilt = build_odcs_contract_from_parquet(pq_path, vpa.DATASET_SPECS[name])
        assert_odcs_arrow_parity(pq_path, rebuilt, table_name=name)
        contracts[name] = contract
    assert_concept_type_consistency(contracts)

    # Offline in-place verification reuses staged Tier C Parquets cleanly.
    res_offline = vpa.ingest_voter_panel_aggregates(input_dir=None, data_dir=data_dir, offline=True)
    assert res_offline.row_counts == res.row_counts


def test_reader_rejects_unsuppressed_cell_below_11(tmp_path: Path) -> None:
    """Reader MUST fail closed whenever any unsuppressed positive cell has 1 <= count < 11."""
    bad_df = apply_arrow_schema(
        pd.DataFrame(
            [
                {
                    "State_Abbr": "NC",
                    "county_fips_2022": "37051",
                    "snapshot_t0_date": "2024-11-05",
                    "snapshot_t1_date": "2026-11-03",
                    "cohort_group": "t0_panel",
                    "status_transition": "active_to_removed",
                    "voter_count": 7,
                    "is_suppressed": False,
                    "suppression_role": "none",
                    "county_t0_total": 100,
                    "voter_churn_rate": 0.07,
                    "data_license": "CC0-1.0",
                }
            ]
        ),
        vpa.COUNTY_STATUS_TRANSITIONS_SCHEMA,
    )
    pq_path, _ = write_parquet_with_receipt(
        bad_df,
        tmp_path / "county_status_transitions.parquet",
        source_urls=["partner://test"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    with pytest.raises(ValueError, match="min_unsuppressed_cell >= 11 violated"):
        vpa.read_voter_panel_agg_table(pq_path, table_name="county_status_transitions")


def test_reader_rejects_single_cell_subtraction_leak(tmp_path: Path) -> None:
    """Reader MUST fail closed when 1 cell is suppressed beside a published county_t0_total."""
    leak_df = apply_arrow_schema(
        pd.DataFrame(
            [
                {
                    "State_Abbr": "NC",
                    "county_fips_2022": "37051",
                    "snapshot_t0_date": "2024-11-05",
                    "snapshot_t1_date": "2026-11-03",
                    "cohort_group": "t0_panel",
                    "status_transition": "active_to_active",
                    "voter_count": 95,
                    "is_suppressed": False,
                    "suppression_role": "none",
                    "county_t0_total": 100,
                    "voter_churn_rate": 0.95,
                    "data_license": "CC0-1.0",
                },
                {
                    "State_Abbr": "NC",
                    "county_fips_2022": "37051",
                    "snapshot_t0_date": "2024-11-05",
                    "snapshot_t1_date": "2026-11-03",
                    "cohort_group": "t0_panel",
                    "status_transition": "active_to_removed",
                    "voter_count": None,
                    "is_suppressed": True,
                    "suppression_role": "suppressed",
                    "county_t0_total": 100,
                    "voter_churn_rate": None,
                    "data_license": "CC0-1.0",
                },
            ]
        ),
        vpa.COUNTY_STATUS_TRANSITIONS_SCHEMA,
    )
    pq_path, _ = write_parquet_with_receipt(
        leak_df,
        tmp_path / "county_status_transitions.parquet",
        source_urls=["partner://test"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    with pytest.raises(ValueError, match="single-cell marginal subtraction leak"):
        vpa.read_voter_panel_agg_table(pq_path, table_name="county_status_transitions")


def test_reader_rejects_suppressed_rate_leak_and_utah_mn2_and_bad_license(tmp_path: Path) -> None:
    """Fail closed on suppressed rate leaks, Utah MN2 at_risk rows, and disallowed licenses."""
    base_row = {
        "State_Abbr": "UT",
        "county_fips_2022": "49035",
        "snapshot_t0_date": "2024-11-05",
        "snapshot_t1_date": "2026-11-03",
        "cohort_group": "t0_panel",
        "status_transition": "active_to_active",
        "voter_count": 50,
        "is_suppressed": False,
        "suppression_role": "none",
        "county_t0_total": 50,
        "voter_churn_rate": 1.0,
        "data_license": "CC-BY-NC-4.0",
    }

    # Case A: Utah MN2 forbidden tokens (at_risk, private, withheld).
    for tok in ("voters_removed_at_risk", "voters_removed_private", "voters_removed_withheld"):
        mn2_df = apply_arrow_schema(
            pd.DataFrame([{**base_row, "status_transition": tok}]),
            vpa.COUNTY_STATUS_TRANSITIONS_SCHEMA,
        )
        with pytest.raises(ValueError, match="Utah MN2"):
            vpa.assert_k11_suppression_clean(mn2_df, table_name="county_status_transitions")

    # Case B: Suppressed row with non-null voter_churn_rate.
    rate_leak_df = apply_arrow_schema(
        pd.DataFrame(
            [
                {
                    **base_row,
                    "voter_count": None,
                    "is_suppressed": True,
                    "suppression_role": "suppressed",
                    "voter_churn_rate": 0.04,
                }
            ]
        ),
        vpa.COUNTY_STATUS_TRANSITIONS_SCHEMA,
    )
    with pytest.raises(ValueError, match="leaked non-null voter_churn_rate"):
        vpa.assert_k11_suppression_clean(rate_leak_df, table_name="county_status_transitions")

    # Case B2: NULL county_t0_total with non-null voter_churn_rate (total-recovery exploit!).
    tot_rate_leak_df = apply_arrow_schema(
        pd.DataFrame(
            [
                {
                    **base_row,
                    "county_t0_total": None,
                    "voter_churn_rate": 0.5,
                }
            ]
        ),
        vpa.COUNTY_STATUS_TRANSITIONS_SCHEMA,
    )
    with pytest.raises(ValueError, match="NULL county_t0_total leaked non-null voter_churn_rate"):
        vpa.assert_k11_suppression_clean(tot_rate_leak_df, table_name="county_status_transitions")

    # Case B3: Non-uniform county_t0_total within the same county-snapshot.
    non_unif_df = apply_arrow_schema(
        pd.DataFrame(
            [
                base_row,
                {
                    **base_row,
                    "status_transition": "inactive_to_active",
                    "county_t0_total": 60,
                },
            ]
        ),
        vpa.COUNTY_STATUS_TRANSITIONS_SCHEMA,
    )
    with pytest.raises(ValueError, match="non-uniform county_t0_total"):
        vpa.assert_k11_suppression_clean(non_unif_df, table_name="county_status_transitions")

    # Case C: Disallowed data_license (e.g., MIT applied directly to restricted derived data).
    lic_df = apply_arrow_schema(
        pd.DataFrame([{**base_row, "data_license": "MIT"}]),
        vpa.COUNTY_STATUS_TRANSITIONS_SCHEMA,
    )
    with pytest.raises(ValueError, match="invalid or null data_license"):
        vpa.assert_k11_suppression_clean(lic_df, table_name="county_status_transitions")

    # Case D: Canonical 12-token MN2 guardrail includes expanded protected-voter tokens.
    assert len(vpa.FORBIDDEN_PROTECTED_TOKENS) == 12
    for tok in ("safe at home", "confidential_voter", "protected_voter", "domestic_violence"):
        ext_mn2 = apply_arrow_schema(
            pd.DataFrame([{**base_row, "status_transition": tok}]),
            vpa.COUNTY_STATUS_TRANSITIONS_SCHEMA,
        )
        with pytest.raises(ValueError, match="Utah MN2"):
            vpa.assert_k11_suppression_clean(ext_mn2, table_name="county_status_transitions")

    # Case E: Granular/null/mismatched suppression_role fails closed (only opaque none/suppressed).
    for bad_role in ("primary", "secondary_county", "secondary_cross_table", "none", None):
        bad_role_df = apply_arrow_schema(
            pd.DataFrame(
                [
                    {
                        **base_row,
                        "voter_count": None,
                        "is_suppressed": True,
                        "suppression_role": bad_role,
                        "voter_churn_rate": None,
                    }
                ]
            ),
            vpa.COUNTY_STATUS_TRANSITIONS_SCHEMA,
        )
        with pytest.raises(ValueError, match="suppression_role"):
            vpa.assert_k11_suppression_clean(bad_role_df, table_name="county_status_transitions")

    mismatch_unsupp_df = apply_arrow_schema(
        pd.DataFrame([{**base_row, "is_suppressed": False, "suppression_role": "suppressed"}]),
        vpa.COUNTY_STATUS_TRANSITIONS_SCHEMA,
    )
    with pytest.raises(ValueError, match="suppression_role"):
        vpa.assert_k11_suppression_clean(mismatch_unsupp_df, table_name="county_status_transitions")

    null_flag_df = apply_arrow_schema(
        pd.DataFrame([{**base_row, "is_suppressed": None, "suppression_role": "none"}]),
        vpa.COUNTY_STATUS_TRANSITIONS_SCHEMA,
    )
    with pytest.raises(ValueError, match="is_suppressed must not contain nulls"):
        vpa.assert_k11_suppression_clean(null_flag_df, table_name="county_status_transitions")


def test_reader_rejects_tampered_receipt_and_pii_column(tmp_path: Path) -> None:
    """Tampered SHA-256 receipts and unexpected PII columns fail closed."""
    src_dir = _make_clean_partner_dir(tmp_path / "partner_tamper", include_race=False)
    pq_path = src_dir / "county_status_transitions.parquet"
    rec_path = src_dir / "county_status_transitions.parquet.sha256.json"
    rec = json.loads(rec_path.read_text(encoding="utf-8"))
    rec["parquet_sha256"] = "0" * 64
    rec_path.write_text(json.dumps(rec), encoding="utf-8")

    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        vpa.read_voter_panel_agg_table(pq_path, table_name="county_status_transitions")

    # Direct parquet containing a forbidden PII column fails closed even with verify_receipt=False.
    pii_df = pd.DataFrame(
        {
            "State_Abbr": pd.Series(["NC"], dtype=pd.ArrowDtype(pa.string())),
            "county_fips_2022": pd.Series(["37051"], dtype=pd.ArrowDtype(pa.string())),
            "voter_id": pd.Series(["NC123"], dtype=pd.ArrowDtype(pa.string())),
        }
    )
    pii_path = tmp_path / "pii_leak.parquet"
    pii_df.to_parquet(pii_path, engine="pyarrow", index=False)
    with pytest.raises(ValueError, match="Entity-grain PII guard blocked"):
        vpa.read_voter_panel_agg_table(
            pii_path,
            table_name="county_status_transitions",
            verify_receipt=False,
            verify_odcs=False,
        )


def test_blocker2_cross_table_t1_supp_and_joint_attack_b_and_pk(tmp_path: Path) -> None:
    """Reject unsuppressed 2D under hidden T1, Attack A/B joint slack leaks, and verify PK."""
    # Verify cohort_group is present in primary_key on all 4 DATASET_SPECS.
    for name, spec in vpa.DATASET_SPECS.items():
        assert "cohort_group" in spec.primary_key, f"{name} missing cohort_group in primary_key"

    # 1. Cross-table t1_supp leak: Table 1 suppresses active_to_inactive, but party publishes 18!
    t1_df = apply_arrow_schema(
        pd.DataFrame(
            [
                {
                    "State_Abbr": "NC",
                    "county_fips_2022": "37002",
                    "snapshot_t0_date": "2024-11-05",
                    "snapshot_t1_date": "2026-11-03",
                    "cohort_group": "t0_panel",
                    "status_transition": "active_to_active",
                    "voter_count": 100,
                    "is_suppressed": False,
                    "suppression_role": "none",
                    "county_t0_total": 122,
                    "voter_churn_rate": 100.0 / 122.0,
                    "data_license": "CC0-1.0",
                },
                {
                    "State_Abbr": "NC",
                    "county_fips_2022": "37002",
                    "snapshot_t0_date": "2024-11-05",
                    "snapshot_t1_date": "2026-11-03",
                    "cohort_group": "t0_panel",
                    "status_transition": "active_to_inactive",
                    "voter_count": None,
                    "is_suppressed": True,
                    "suppression_role": "suppressed",
                    "county_t0_total": 122,
                    "voter_churn_rate": None,
                    "data_license": "CC0-1.0",
                },
                {
                    "State_Abbr": "NC",
                    "county_fips_2022": "37002",
                    "snapshot_t0_date": "2024-11-05",
                    "snapshot_t1_date": "2026-11-03",
                    "cohort_group": "t0_panel",
                    "status_transition": "active_to_removed",
                    "voter_count": None,
                    "is_suppressed": True,
                    "suppression_role": "suppressed",
                    "county_t0_total": 122,
                    "voter_churn_rate": None,
                    "data_license": "CC0-1.0",
                },
                {
                    "State_Abbr": "NC",
                    "county_fips_2022": "37002",
                    "snapshot_t0_date": "2024-11-05",
                    "snapshot_t1_date": "2026-11-03",
                    "cohort_group": "t0_panel",
                    "status_transition": "inactive_to_active",
                    "voter_count": None,
                    "is_suppressed": True,
                    "suppression_role": "suppressed",
                    "county_t0_total": 122,
                    "voter_churn_rate": None,
                    "data_license": "CC0-1.0",
                },
            ]
        ),
        vpa.COUNTY_STATUS_TRANSITIONS_SCHEMA,
    )

    t1_null_tot = t1_df.copy()
    t1_null_tot["county_t0_total"] = pd.Series(
        [None] * len(t1_null_tot), dtype=pd.ArrowDtype(pa.int64())
    )
    t1_null_tot["voter_churn_rate"] = pd.Series(
        [None] * len(t1_null_tot), dtype=pd.ArrowDtype(pa.float64())
    )
    leaking_party = apply_arrow_schema(
        pd.DataFrame(
            [
                {
                    "State_Abbr": "NC",
                    "county_fips_2022": "37002",
                    "snapshot_t0_date": "2024-11-05",
                    "snapshot_t1_date": "2026-11-03",
                    "cohort_group": "t0_panel",
                    "party_bucket": "DEM",
                    "status_transition": "active_to_active",
                    "voter_count": 100,
                    "is_suppressed": False,
                    "suppression_role": "none",
                    "county_t0_total": None,
                    "voter_churn_rate": None,
                    "data_license": "CC0-1.0",
                },
                {
                    "State_Abbr": "NC",
                    "county_fips_2022": "37002",
                    "snapshot_t0_date": "2024-11-05",
                    "snapshot_t1_date": "2026-11-03",
                    "cohort_group": "t0_panel",
                    "party_bucket": "DEM",
                    "status_transition": "active_to_inactive",
                    "voter_count": 11,
                    "is_suppressed": False,
                    "suppression_role": "none",
                    "county_t0_total": None,
                    "voter_churn_rate": None,
                    "data_license": "CC0-1.0",
                },
                {
                    "State_Abbr": "NC",
                    "county_fips_2022": "37002",
                    "snapshot_t0_date": "2024-11-05",
                    "snapshot_t1_date": "2026-11-03",
                    "cohort_group": "t0_panel",
                    "party_bucket": "DEM",
                    "status_transition": "active_to_removed",
                    "voter_count": None,
                    "is_suppressed": True,
                    "suppression_role": "suppressed",
                    "county_t0_total": None,
                    "voter_churn_rate": None,
                    "data_license": "CC0-1.0",
                },
                {
                    "State_Abbr": "NC",
                    "county_fips_2022": "37002",
                    "snapshot_t0_date": "2024-11-05",
                    "snapshot_t1_date": "2026-11-03",
                    "cohort_group": "t0_panel",
                    "party_bucket": "DEM",
                    "status_transition": "inactive_to_active",
                    "voter_count": None,
                    "is_suppressed": True,
                    "suppression_role": "suppressed",
                    "county_t0_total": None,
                    "voter_churn_rate": None,
                    "data_license": "CC0-1.0",
                },
            ]
        ),
        vpa.COUNTY_PARTY_TRANSITIONS_SCHEMA,
    )
    with pytest.raises(ValueError, match="cross-table leak under hidden Table 1 cell"):
        vpa.assert_k11_suppression_clean(
            leaking_party,
            table_name="county_party_transitions",
            status_transitions_df=t1_null_tot,
        )

    # 2. Constructive Attack B (tot=122, pub=100 -> R_H=22; party=5 on inactive,
    # age=7 on removed, race=4 on inactive_to_active -> sum_LB=16, slack=6 < 10!).
    # Each table individually looks safe (R=22 with <=9 suppressed rows), yet jointly leaks!
    def _mk_2d(
        dim_col: str, schema: tuple[tuple[str, pa.DataType], ...], extras: list[dict[str, object]]
    ) -> pd.DataFrame:
        rows = [
            {
                "State_Abbr": "NC",
                "county_fips_2022": "37002",
                "snapshot_t0_date": "2024-11-05",
                "snapshot_t1_date": "2026-11-03",
                "cohort_group": "t0_panel",
                dim_col: "BASE",
                "status_transition": "active_to_active",
                "voter_count": 100,
                "is_suppressed": False,
                "suppression_role": "none",
                "county_t0_total": 122,
                "voter_churn_rate": 100.0 / 122.0,
                "data_license": "CC0-1.0",
                **(
                    {"race_taxonomy_vintage": "state_voter_file_legacy"}
                    if dim_col == "self_reported_race"
                    else {}
                ),
            },
            *extras,
        ]
        return apply_arrow_schema(pd.DataFrame(rows), schema)

    def _supp_row(dim_col: str, dim_val: str, trans: str) -> dict[str, object]:
        return {
            "State_Abbr": "NC",
            "county_fips_2022": "37002",
            "snapshot_t0_date": "2024-11-05",
            "snapshot_t1_date": "2026-11-03",
            "cohort_group": "t0_panel",
            dim_col: dim_val,
            "status_transition": trans,
            "voter_count": None,
            "is_suppressed": True,
            "suppression_role": "suppressed",
            "county_t0_total": 122,
            "voter_churn_rate": None,
            "data_license": "CC0-1.0",
            **(
                {"race_taxonomy_vintage": "state_voter_file_legacy"}
                if dim_col == "self_reported_race"
                else {}
            ),
        }

    atk_b_party = _mk_2d(
        "party_bucket",
        vpa.COUNTY_PARTY_TRANSITIONS_SCHEMA,
        [
            *[
                _supp_row("party_bucket", p, "active_to_inactive")
                for p in ("DEM", "REP", "UNA", "OTH", "UNK")
            ],
            _supp_row("party_bucket", "DEM", "active_to_removed"),
            _supp_row("party_bucket", "DEM", "inactive_to_active"),
        ],
    )
    atk_b_age = _mk_2d(
        "age_band_5yr",
        vpa.COUNTY_AGE_TRANSITIONS_SCHEMA,
        [
            _supp_row("age_band_5yr", "30-34", "active_to_inactive"),
            *[
                _supp_row("age_band_5yr", b, "active_to_removed")
                for b in ("18-19", "20-24", "25-29", "30-34", "35-39", "40-44", "45-49")
            ],
            _supp_row("age_band_5yr", "30-34", "inactive_to_active"),
        ],
    )
    atk_b_race = _mk_2d(
        "self_reported_race",
        vpa.COUNTY_RACE_TRANSITIONS_SCHEMA,
        [
            _supp_row("self_reported_race", "WHITE", "active_to_inactive"),
            _supp_row("self_reported_race", "WHITE", "active_to_removed"),
            *[
                _supp_row("self_reported_race", r, "inactive_to_active")
                for r in ("WHITE", "BLACK", "HISPANIC", "ASIAN_PI")
            ],
        ],
    )

    # Write all 4 tables to a temp input dir and verify ingest_voter_panel_aggregates rejects
    # Attack B BEFORE staging ANY Parquet under data_dir!
    atk_dir = tmp_path / "atk_b_in"
    for name, frame in (
        ("county_status_transitions", t1_df),
        ("county_age_transitions", atk_b_age),
        ("county_party_transitions", atk_b_party),
        ("county_race_transitions", atk_b_race),
    ):
        write_parquet_with_receipt(
            frame,
            atk_dir / f"{name}.parquet",
            source_urls=["partner://attack-b"],
            entity_grain="voter_aggregate",
            tier="C",
        )
    out_data_dir = tmp_path / "atk_b_staged"
    with pytest.raises(ValueError, match="Joint cross-table k >= 11 slack violation"):
        vpa.ingest_voter_panel_aggregates(input_dir=atk_dir, data_dir=out_data_dir)
    # Fail-closed atomic check: zero Parquets were staged before joint check failed!
    assert not list(out_data_dir.rglob("*.parquet"))
