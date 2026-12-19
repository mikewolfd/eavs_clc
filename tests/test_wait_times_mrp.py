"""Pure 8-dependency unit and ODCS contract tests for Dream #5 MRP and AGOL discovery."""

from __future__ import annotations

import json
from pathlib import Path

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
            "mrp_cv_spearman_weighted": 0.509,
            "mrp_cv_ppi90_coverage": 0.878,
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
            "telemetry_sites_observed": 423,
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
            "mrp_cv_spearman_weighted": 0.509,
            "mrp_cv_ppi90_coverage": 0.878,
        }
    )

    row_la_coded = dict(base)
    row_la_coded.update(
        {
            "Year": 2024,
            "State_Abbr": "CA",
            "county_fips_2022": "06037",
            "county_fips_2020": "06037",
            "voting_model": "vote_center",
            "polling_wait_minutes": None,
            "polling_wait_source": "suppressed_kill_gate",
            "mrp_scale_basis": "suppressed_kill_gate",
            "state_mrp_wait_mean_minutes": 13.8,
            "state_mrp_wait_over_30m_prob": 0.138,
            "state_mrp_wait_over_60m_prob": 0.028,
            "telemetry_sites_observed": 646,
            "telemetry_wait_measurement_type": "coded_interval_right_censored",
            "telemetry_wait_median_minutes": None,
            "telemetry_wait_p90_minutes": None,
            "consolidation_load_spike_gt100pct": False,
            "consolidation_shock_source": "no_spike",
            "distance_jump_gt025mi_flag": False,
            "mrp_point_estimates_killed": True,
            "mrp_kill_gate_passed": False,
            "mrp_cv_spearman_weighted": 0.509,
            "mrp_cv_ppi90_coverage": 0.878,
        }
    )

    df = pd.DataFrame([row_ct, row_fl_live, row_la_coded])
    # Inject forbidden PII column to verify positive allowlist projection drops it.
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
            "voting_model": "all_mail_primary",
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
                "discovered_at_utc": "2026-12-19T09:45:00Z",
                # Injected staff/owner PII columns must be dropped by allowlist projection.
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


def test_kill_gate_semantics_enforced_fail_closed() -> None:
    """Killed MRP rows MUST null all synthetic county estimates while keeping shocks & telemetry."""
    cleaned = wtmi.normalize_polling_wait_times_mrp_county(_sample_mrp_killed_df())
    assert list(cleaned.columns) == list(wtmi.POLLING_WAIT_TIMES_MRP_COUNTY_ALLOWLIST)
    assert "pocemail" not in cleaned.columns
    assert set(cleaned["county_fips_2022"].tolist()) == {"06037", "09110", "12011"}

    for synth_col in wtmi.MRP_SYNTHETIC_COUNTY_COLUMNS:
        assert cleaned[synth_col].isna().all()

    fl_row = cleaned.loc[cleaned["county_fips_2022"] == "12011"].iloc[0]
    assert fl_row["polling_wait_source"] == "live_telemetry_observed"
    assert float(fl_row["polling_wait_minutes"]) == 27.5
    assert bool(fl_row["consolidation_load_spike_gt100pct"]) is True
    assert bool(fl_row["distance_jump_gt025mi_flag"]) is True
    assert float(fl_row["state_mrp_wait_over_30m_prob"]) == pytest.approx(0.145)

    ct_row = cleaned.loc[cleaned["county_fips_2022"] == "09110"].iloc[0]
    assert ct_row["polling_wait_source"] == "suppressed_kill_gate"
    assert pd.isna(ct_row["polling_wait_minutes"])
    assert pd.isna(ct_row["county_fips_2020"])

    # Any non-null synthetic county MRP point estimate when killed MUST fail closed!
    for col in wtmi.MRP_SYNTHETIC_COUNTY_COLUMNS:
        bad = _sample_mrp_killed_df()
        bad.loc[0, col] = 0.25
        with pytest.raises(ValueError, match="KILL-gate violation"):
            wtmi.normalize_polling_wait_times_mrp_county(bad)

    # polling_wait_source='mrp_spae_2024_calibrated' when killed MUST fail closed.
    bad_src = _sample_mrp_killed_df()
    bad_src.loc[0, "polling_wait_source"] = "mrp_spae_2024_calibrated"
    with pytest.raises(ValueError, match="KILL-gate violation"):
        wtmi.normalize_polling_wait_times_mrp_county(bad_src)

    # Non-null polling_wait_minutes on suppressed_kill_gate row MUST fail closed.
    bad_min = _sample_mrp_killed_df()
    bad_min.loc[0, "polling_wait_minutes"] = 12.0
    with pytest.raises(ValueError, match="KILL-gate violation"):
        wtmi.normalize_polling_wait_times_mrp_county(bad_min)

    # Contradictory killed / passed flags MUST fail closed.
    bad_flags = _sample_mrp_killed_df()
    bad_flags["mrp_kill_gate_passed"] = True
    with pytest.raises(ValueError, match="Contradictory KILL-gate flags"):
        wtmi.normalize_polling_wait_times_mrp_county(bad_flags)

    # Coded right-censored telemetry populating continuous median MUST fail closed.
    bad_coded = _sample_mrp_killed_df()
    bad_coded.loc[2, "telemetry_wait_median_minutes"] = 61.0
    with pytest.raises(ValueError, match="Coded right-censored telemetry"):
        wtmi.normalize_polling_wait_times_mrp_county(bad_coded)

    # Passing frame validates cleanly and rejects inverted PPI bounds.
    ok_pass = wtmi.normalize_polling_wait_times_mrp_county(_sample_mrp_passing_df())
    assert len(ok_pass) == 1
    assert float(ok_pass.iloc[0]["mrp_wait_over_30m_prob"]) == pytest.approx(0.15)

    bad_ppi = _sample_mrp_passing_df()
    bad_ppi.loc[0, "mrp_wait_over_30m_ppi90_lo"] = 0.40
    with pytest.raises(ValueError, match="Inverted 90% PPI bounds"):
        wtmi.normalize_polling_wait_times_mrp_county(bad_ppi)


def test_discovery_catalog_pii_allowlist_and_guards() -> None:
    """Discovery normalizer strips owner/staff PII and fails closed on wildcard or unsafe fields."""
    cleaned = wtmi.normalize_agol_wait_time_discovery_catalog(_sample_discovery_df())
    assert list(cleaned.columns) == list(wtmi.AGOL_WAIT_TIME_DISCOVERY_CATALOG_ALLOWLIST)
    for blocked in ("owner", "Editor", "pocemail"):
        assert blocked not in cleaned.columns
    assert_entity_grain_pii_clean(cleaned, entity_grain="public_facility")

    la_row = cleaned.loc[cleaned["feed_slug"] == "la_county_ca"].iloc[0]
    assert la_row["county_fips_2022"] == "06037"
    assert la_row["State_Abbr"] == "CA"
    assert la_row["wait_measurement_type"] == "coded_interval_right_censored"
    assert bool(la_row["ready_for_worker_registry"]) is True

    # Wildcard outFields='*' MUST fail closed.
    bad_wild = _sample_discovery_df()
    bad_wild.loc[0, "projected_out_fields"] = "*"
    with pytest.raises(ValueError, match="Wildcard"):
        wtmi.normalize_agol_wait_time_discovery_catalog(bad_wild)

    # PII tokens inside projected_out_fields fail closed (incl. POCname/LASTEDITOR/CONTACT).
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

    # ready_for_worker_registry=True on non-200 auth-walled feed MUST fail closed.
    bad_ready = _sample_discovery_df()
    bad_ready.loc[1, "ready_for_worker_registry"] = True
    with pytest.raises(ValueError, match="ready_for_worker_registry=True"):
        wtmi.normalize_agol_wait_time_discovery_catalog(bad_ready)

    # Invalid JSON in pii_columns_detected_and_to_strip MUST fail closed.
    bad_json = _sample_discovery_df()
    bad_json.loc[0, "pii_columns_detected_and_to_strip"] = "not-json"
    with pytest.raises(ValueError, match="Invalid JSON"):
        wtmi.normalize_agol_wait_time_discovery_catalog(bad_json)


def test_tier_c_run_receipt_verification_and_tamper_detection(tmp_path: Path) -> None:
    """Tier C run() ingests verified Parquets and loaders fail closed on receipt/schema tamper."""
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
    assert verify_parquet_receipt(mrp_out)["row_count"] == 3
    assert verify_parquet_receipt(cat_out)["row_count"] == 2
    assert len(wtmi.load_polling_wait_times_mrp_county(mrp_out, verify_receipt=True)) == 3
    assert len(wtmi.load_agol_wait_time_discovery_catalog(cat_out, verify_receipt=True)) == 2

    # Tampered receipt fails closed
    rec_p = receipt_path_for(mrp_out)
    rec = json.loads(rec_p.read_text(encoding="utf-8"))
    rec["parquet_sha256"] = "0" * 64
    rec_p.write_text(json.dumps(rec), encoding="utf-8")
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        wtmi.load_polling_wait_times_mrp_county(mrp_out, verify_receipt=True)

    # Mismatched Arrow schema fails closed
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
        # Construct forbidden prefix dynamically so this test file itself stays clean.
        for bad_prefix in ("/" + "Users/", "/" + "home/"):
            assert bad_prefix not in text, f"Local home path {bad_prefix!r} found in {path.name}"
