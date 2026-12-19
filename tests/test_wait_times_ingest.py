"""Pure 8-dependency offline tests for Tier C polling wait-time telemetry & shock features."""

from __future__ import annotations

import gzip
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
from companions.shocks_polls import wait_times_ingest as wti


def _sample_telemetry_df() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "site_id": "la_county_ca:35443",
                "facility_name": "Bonita Center for the Arts",
                "county_fips_2022": "6037",
                "state_abbr": "ca",
                "lat": 34.098087,
                "lon": -117.82546,
                "wait_minutes": 23.0,
                "wait_category": "16 - 30 minutes",
                "people_in_line": 50,
                "site_status": "Active",
                "source_edit_utc": "2026-11-03T14:00:00Z",
                "polled_utc": "2026-11-03T14:05:00Z",
                "Editor": "staff_editor_drop_me",
                "pocemail": "staff@county.gov",
                "pocphone": "555-0199",
            },
            {
                "site_id": "adams_co:1",
                "facility_name": "Adams County Commerce City Motor Vehicle",
                "county_fips_2022": "08001",
                "state_abbr": "CO",
                "lat": 39.826738,
                "lon": -104.938967,
                "wait_minutes": 12.0,
                "wait_category": None,
                "people_in_line": 14,
                "site_status": "Yes",
                "source_edit_utc": "2026-11-03T14:02:00Z",
                "polled_utc": "2026-11-03T14:05:00Z",
                "Editor": "other_editor",
                "pocemail": "drop@adamscountyco.gov",
                "pocphone": "303-555-0100",
            },
        ]
    )


def _sample_shock_features_df() -> pd.DataFrame:
    row_base = {col: None for col in wti.COUNTY_POLLING_SHOCK_FEATURES_ALLOWLIST}
    row_ct = dict(row_base)
    row_ct.update(
        {
            "Year": 2024,
            "State_Abbr": "ct",
            "county_fips_2022": "9110",
            "eavs_active_voters_2024": 642810.0,
            "eavs_pollplace_ed_2024": 193.0,
            "area_sqmi": 750.0,
            "pop_total_2022": 713000.0,
            "pop_density_sqmi": 950.67,
            "consolidation_load_spike_gt100pct": False,
            "consolidation_shock_source": "none",
            "distance_jump_gt025mi": False,
            "ces_vv_turnout_rate": 0.602,
            "ces_effective_n": 74.4,
            "ces_geo_bridged_ct_flag": True,
            "has_paperless_dre_2024": False,
        }
    )
    row_fl = dict(row_base)
    row_fl.update(
        {
            "Year": 2024,
            "State_Abbr": "FL",
            "county_fips_2022": "12011",
            "eavs_active_voters_2024": 1_200_000.0,
            "eavs_pollplace_ed_2020": 577.0,
            "eavs_pollplace_ed_2024": 279.0,
            "eavs_turnout_ed_2024": 220_000.0,
            "inperson_ed_voters_per_site": 788.5,
            "eavs_site_load_pct_change_2020_2024": 112.5,
            "area_sqmi": 1209.8,
            "pop_total_2022": 1_944_000.0,
            "pop_density_sqmi": 1606.9,
            "lodes_commute_inflow_share": 0.18,
            "catchment_radius_jump_miles": 0.36,
            "site_load_spike_pct": 112.5,
            "consolidation_load_spike_gt100pct": True,
            "consolidation_shock_source": "eavs_2020_2024",
            "distance_jump_gt025mi": True,
            "density_calibrated_site_load": 1580.4,
            "noaa_ed_prcp_mean_mm": 0.0,
            "noaa_ed_rain_any_flag": False,
            "noaa_ed_heavy_rain_flag": False,
            "ces_vv_turnout_rate": 0.71,
            "ces_effective_n": 185.0,
            "ces_geo_bridged_ct_flag": False,
            "spae_wait_valid_n": 11,
            "spae_effective_n": 10.2,
            "spae_wait_over_30m_share": 0.18,
        }
    )
    df = pd.DataFrame([row_ct, row_fl])
    # Inject unlisted PII column to prove positive allowlist strips it cleanly.
    df["pocemail"] = "should_be_dropped@county.gov"
    return df


def test_odcs_contracts_and_arrow_parity_for_wait_times_specs(tmp_path: Path) -> None:
    """Both wait-time DatasetSpecs pass ODCS v3.2.0 Arrow parity and concept consistency."""
    assert set(wti.DATASET_SPECS.keys()) == {
        "polling_wait_times_telemetry",
        "county_polling_shock_features",
    }

    tel_spec = wti.DATASET_SPECS["polling_wait_times_telemetry"]
    shk_spec = wti.DATASET_SPECS["county_polling_shock_features"]

    tel_contract = build_odcs_contract(wti.POLLING_WAIT_TIMES_TELEMETRY_SCHEMA, tel_spec)
    shk_contract = build_odcs_contract(wti.COUNTY_POLLING_SHOCK_FEATURES_SCHEMA, shk_spec)
    assert_odcs_arrow_parity(wti.POLLING_WAIT_TIMES_TELEMETRY_SCHEMA, tel_contract)
    assert_odcs_arrow_parity(wti.COUNTY_POLLING_SHOCK_FEATURES_SCHEMA, shk_contract)
    assert_concept_type_consistency([tel_contract, shk_contract])

    # Confirm key DDK concept URNs attached on telemetry columns.
    tel_props = {p["name"]: p for p in tel_contract["schema"][0]["properties"]}

    def _concept_urn(prop: dict[str, object]) -> str:
        for cp in prop.get("customProperties") or []:  # type: ignore[union-attr]
            if cp["vendor"] == "ddk" and cp["property"] == "concept":
                return str(cp["value"])
        raise AssertionError(f"Missing concept URN on {prop['name']}")

    assert _concept_urn(tel_props["wait_minutes"]) == CONCEPT_REGISTRY["polling-wait-minutes"].urn
    assert _concept_urn(tel_props["facility_name"]) == CONCEPT_REGISTRY["polling-place-site"].urn
    assert _concept_urn(tel_props["county_fips_2022"]) == CONCEPT_REGISTRY["county-fips-2022"].urn
    assert _concept_urn(tel_props["state_abbr"]) == CONCEPT_REGISTRY["state-abbr"].urn

    # Verify Parquet round-trip Arrow parity on disk.
    tel_df = wti.normalize_wait_times_telemetry(_sample_telemetry_df())
    shk_df = wti.normalize_county_polling_shock_features(_sample_shock_features_df())

    tel_pq, _ = write_parquet_with_receipt(
        tel_df,
        tmp_path / wti.WAIT_TIMES_TELEMETRY_PARQUET_NAME,
        source_urls=["https://services.arcgis.com/example/FeatureServer/0"],
        entity_grain="public_facility",
        tier="C",
    )
    shk_pq, _ = write_parquet_with_receipt(
        shk_df,
        tmp_path / wti.COUNTY_POLLING_SHOCK_FEATURES_PARQUET_NAME,
        source_urls=[
            "https://dataverse.harvard.edu/dataset.xhtml?persistentId=doi:10.7910/DVN/GWBAP5"
        ],
        entity_grain="voter_aggregate",
        tier="C",
    )

    assert_odcs_arrow_parity(tel_pq, build_odcs_contract_from_parquet(tel_pq, tel_spec))
    assert_odcs_arrow_parity(shk_pq, build_odcs_contract_from_parquet(shk_pq, shk_spec))


def test_normalize_telemetry_drops_pii_and_sanitizes_bounds() -> None:
    """Normalizer strips unlisted PII columns, normalizes FIPS/state, and bounds values."""
    raw = _sample_telemetry_df()
    # Add an out-of-range wait_minutes/coord row plus a duplicate (site_id, polled_utc) key.
    extra = pd.DataFrame(
        [
            {
                "site_id": "adams_co:2",
                "facility_name": "Bad Bounds Site",
                "county_fips_2022": "08001",
                "state_abbr": "co",
                "lat": 999.0,
                "lon": -999.0,
                "wait_minutes": -5.0,
                "wait_category": "Short",
                "people_in_line": -3,
                "site_status": "Yes",
                "source_edit_utc": None,
                "polled_utc": "2026-11-03T14:05:00Z",
                "Editor": "drop_me",
                "pocemail": "drop@example.gov",
                "pocphone": "000-000-0000",
            },
            # Duplicate primary key (site_id, polled_utc) updates wait_minutes to 25.0.
            {
                "site_id": "la_county_ca:35443",
                "facility_name": "Bonita Center for the Arts",
                "county_fips_2022": "06037",
                "state_abbr": "CA",
                "lat": 34.098087,
                "lon": -117.82546,
                "wait_minutes": 25.0,
                "wait_category": "16 - 30 minutes",
                "people_in_line": 55,
                "site_status": "Active",
                "source_edit_utc": "2026-11-03T14:04:00Z",
                "polled_utc": "2026-11-03T14:05:00Z",
                "Editor": "drop_me",
                "pocemail": "drop@example.gov",
                "pocphone": "000-000-0000",
            },
        ]
    )
    cleaned = wti.normalize_wait_times_telemetry(pd.concat([raw, extra], ignore_index=True))

    assert list(cleaned.columns) == list(wti.WAIT_TIMES_TELEMETRY_ALLOWLIST)
    assert len(cleaned) == 3
    assert set(cleaned["county_fips_2022"].tolist()) == {"06037", "08001"}
    assert set(cleaned["state_abbr"].tolist()) == {"CA", "CO"}

    la_row = cleaned.loc[cleaned["site_id"] == "la_county_ca:35443"].iloc[0]
    assert float(la_row["wait_minutes"]) == 25.0
    assert int(la_row["people_in_line"]) == 55

    bad_row = cleaned.loc[cleaned["site_id"] == "adams_co:2"].iloc[0]
    assert pd.isna(bad_row["lat"])
    assert pd.isna(bad_row["lon"])
    assert pd.isna(bad_row["wait_minutes"])
    assert pd.isna(bad_row["people_in_line"])

    assert_entity_grain_pii_clean(cleaned, entity_grain="public_facility")


def test_compact_ndjson_gz_ticks_and_fail_closed_receipt_verification(tmp_path: Path) -> None:
    """Compacts immutable `.ndjson.gz` ticks, drops injected PII, and fails closed on tampering."""
    tick1 = tmp_path / "14_05.ndjson.gz"
    tick2 = tmp_path / "14_10.ndjson.gz"

    lines_1 = [
        {
            "site_id": "burlington_nj_vms:34-2",
            "facility_name": "Jacksonville Comm Center",
            "county_fips_2022": "34005",
            "state_abbr": "NJ",
            "lat": 40.050483,
            "lon": -74.76263,
            "wait_minutes": 15.0,
            "wait_category": None,
            "people_in_line": None,
            "site_status": "Y",
            "source_edit_utc": "2026-11-03T14:01:00Z",
            "polled_utc": "2026-11-03T14:05:00Z",
            "POCEmail": "must_never_appear@nj.gov",
            "Editor": "gis_admin",
        }
    ]
    lines_2 = [
        {
            "site_id": "burlington_nj_vms:34-2",
            "facility_name": "Jacksonville Comm Center",
            "county_fips_2022": "34005",
            "state_abbr": "NJ",
            "lat": 40.050483,
            "lon": -74.76263,
            "wait_minutes": 25.0,
            "wait_category": None,
            "people_in_line": None,
            "site_status": "Y",
            "source_edit_utc": "2026-11-03T14:08:00Z",
            "polled_utc": "2026-11-03T14:10:00Z",
            "last_edited_user": "gis_admin",
        }
    ]
    for path, payload_lines in ((tick1, lines_1), (tick2, lines_2)):
        with gzip.open(path, "wt", encoding="utf-8") as fh:
            for item in payload_lines:
                fh.write(json.dumps(item) + "\n")

    out_pq = tmp_path / wti.WAIT_TIMES_TELEMETRY_PARQUET_NAME
    compacted = wti.compact_ndjson_gz_ticks([tick1, tick2], out_parquet=out_pq)
    assert len(compacted) == 2
    assert list(compacted.columns) == list(wti.WAIT_TIMES_TELEMETRY_ALLOWLIST)

    loaded = wti.load_wait_times_telemetry(out_pq, verify_receipt=True)
    assert len(loaded) == 2

    summary = wti.summarize_telemetry_by_county(loaded)
    assert len(summary) == 1
    assert summary.iloc[0]["county_fips_2022"] == "34005"
    assert int(summary.iloc[0]["observed_site_count"]) == 1
    assert int(summary.iloc[0]["distinct_poll_ticks"]) == 2
    assert float(summary.iloc[0]["telemetry_wait_median_minutes"]) == 20.0
    assert float(summary.iloc[0]["telemetry_wait_max_minutes"]) == 25.0

    # Tamper with receipt SHA-256 and confirm fail-closed rejection.
    rec_path = receipt_path_for(out_pq)
    rec = json.loads(rec_path.read_text(encoding="utf-8"))
    rec["parquet_sha256"] = "0" * 64
    rec_path.write_text(json.dumps(rec), encoding="utf-8")
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        wti.load_wait_times_telemetry(out_pq, verify_receipt=True)


def test_county_shock_features_pk_guard_and_tier_c_run(tmp_path: Path) -> None:
    """Shock-feature loader rejects duplicate PKs, enforces schema, and wires Tier C run()."""
    shk_df = _sample_shock_features_df()
    cleaned = wti.normalize_county_polling_shock_features(shk_df)
    assert list(cleaned.columns) == list(wti.COUNTY_POLLING_SHOCK_FEATURES_ALLOWLIST)
    assert "pocemail" not in cleaned.columns
    assert set(cleaned["county_fips_2022"].tolist()) == {"09110", "12011"}

    # Duplicate (Year, county_fips_2022) must fail closed.
    dup_df = pd.concat([shk_df, shk_df.iloc[[0]]], ignore_index=True)
    with pytest.raises(ValueError, match="Duplicate"):
        wti.normalize_county_polling_shock_features(dup_df)

    # Write verified source Parquets into staging dir, then ingest via run().
    staging = tmp_path / "staging"
    tel_src, _ = write_parquet_with_receipt(
        wti.normalize_wait_times_telemetry(_sample_telemetry_df()),
        staging / wti.WAIT_TIMES_TELEMETRY_PARQUET_NAME,
        source_urls=["https://services.arcgis.com/example/FeatureServer/0"],
        entity_grain="public_facility",
        tier="C",
    )
    shk_src, _ = write_parquet_with_receipt(
        cleaned,
        staging / wti.COUNTY_POLLING_SHOCK_FEATURES_PARQUET_NAME,
        source_urls=[
            "https://dataverse.harvard.edu/dataset.xhtml?persistentId=doi:10.7910/DVN/GWBAP5"
        ],
        entity_grain="voter_aggregate",
        tier="C",
    )

    data_dir = tmp_path / "data"
    outputs = wti.run(
        data_dir=data_dir,
        telemetry_path=tel_src,
        shock_features_path=shk_src,
        verify_receipt=True,
    )
    assert set(outputs.keys()) == {
        "polling_wait_times_telemetry",
        "county_polling_shock_features",
    }
    for key, out_pq in outputs.items():
        assert out_pq.is_file()
        assert "companions_local" in out_pq.parts
        rec = verify_parquet_receipt(out_pq)
        assert rec["tier"] == "C"
        assert rec["row_count"] == 2
        if key == "county_polling_shock_features":
            loaded = wti.load_county_polling_shock_features(out_pq, verify_receipt=True)
            assert (
                bool(
                    loaded.loc[
                        loaded["county_fips_2022"] == "09110", "ces_geo_bridged_ct_flag"
                    ].iloc[0]
                )
                is True
            )

    # Schema mismatch must fail closed.
    bad_pq = tmp_path / "bad_schema.parquet"
    pq.write_table(pa.table({"site_id": pa.array(["x"], type=pa.string())}), bad_pq)
    with pytest.raises(ValueError, match="Arrow schema mismatch"):
        wti.load_wait_times_telemetry(bad_pq, verify_receipt=False)
