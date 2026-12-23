"""Pure 8-dep offline tests for Tier C Dream #3 precinct-to-block spine reader and ODCS parity."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

from companions.common import receipt_path_for
from companions.crosswalks.precinct_block_spine import (
    CONNECTOR_NAME,
    CONNECTOR_TIER,
    DAS_SMALL_AREA_VAP_THRESHOLD,
    DATASET_SPECS,
    ENTITY_GRAIN,
    PRECINCT_BLOCK_WEIGHTS_2020_SCHEMA,
    PRECINCT_CANONICAL_CROSSWALK_SCHEMA,
    RACE_TAXONOMY_VINTAGE_OMB_1997,
    WEIGHT_BASIS_BLOCK_VAP_EXACT,
    WEIGHT_BASIS_BLOCK_VAP_NLCD,
    WEIGHT_BASIS_NON_GEO_QUARANTINED,
    WEIGHT_BASIS_UNMATCHED_NO_GEOMETRY,
    build_spine_odcs_contracts,
    load_canary_oracle_receipt,
    load_precinct_block_weights_2020,
    load_precinct_canonical_crosswalk,
    odcs_path_for,
    run_precinct_block_spine,
    summarize_precinct_vote_conservation,
    write_precinct_block_weights_2020,
    write_precinct_canonical_crosswalk,
)
from companions.odcs import (
    CORE_DATASET_SPECS,
    DDK_ARROW_EXACT_PROFILE,
    ODCS_API_VERSION,
    assert_concept_type_consistency,
    assert_odcs_arrow_parity,
    build_ddk_project,
    build_odcs_contract,
    verify_catalog_graph_topology,
    verify_odcs_arrow_parity,
)


def _sample_crosswalk_df(state: str = "NC", county: str = "37183") -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "election_year": 2024,
                "State_Abbr": state,
                "county_fips_2020": county,
                "county_fips_2022": county,
                "precinct_raw": "01-01",
                "precinct_id_canonical": f"2024:{state}:{county}:01-01",
                "sub_precinct_token": None,
                "is_geographic_precinct": True,
                "non_geo_bucket_reason": None,
                "canonicalizer_rule": "nc_preserve_hyphenated_precinct",
                "gis_match_status": "exact_gis",
                "gis_source_vintage": "nc_sbe_20240723",
                "gis_precinct_key": f"{county}:01-01",
                "votes_geographic_only": 1200.0,
                "votes_non_geo_quarantined": 0.0,
                "votes_mode_reallocated": 1350.0,
                "vap_2020_est": 2100.0,
                "hvap_share_2020": 0.14,
                "bvap_share_2020": 0.22,
                "wvap_share_2020": 0.56,
                "avap_share_2020": 0.05,
                "racial_entropy_2020": 1.12,
                "das_vap_se": 14.5,
                "das_hisp_share_se": 0.008,
                "das_black_share_se": 0.009,
                "das_white_share_se": 0.010,
                "das_small_area_risk_flag": False,
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
                "race_alone_or_in_comb_json": None,
                "weight_basis": WEIGHT_BASIS_BLOCK_VAP_NLCD,
            },
            {
                "election_year": 2024,
                "State_Abbr": state,
                "county_fips_2020": county,
                "county_fips_2022": county,
                "precinct_raw": "01-02",
                "precinct_id_canonical": f"2024:{state}:{county}:01-02",
                "sub_precinct_token": None,
                "is_geographic_precinct": True,
                "non_geo_bucket_reason": None,
                "canonicalizer_rule": "nc_preserve_hyphenated_precinct",
                "gis_match_status": "exact_gis",
                "gis_source_vintage": "nc_sbe_20240723",
                "gis_precinct_key": f"{county}:01-02",
                "votes_geographic_only": 140.0,
                "votes_non_geo_quarantined": 0.0,
                "votes_mode_reallocated": 157.5,
                "vap_2020_est": 180.0,
                "hvap_share_2020": 0.25,
                "bvap_share_2020": 0.30,
                "wvap_share_2020": 0.40,
                "avap_share_2020": 0.03,
                "racial_entropy_2020": 1.18,
                "das_vap_se": 19.2,
                "das_hisp_share_se": 0.032,
                "das_black_share_se": 0.034,
                "das_white_share_se": 0.036,
                "das_small_area_risk_flag": True,
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
                "race_alone_or_in_comb_json": None,
                "weight_basis": WEIGHT_BASIS_BLOCK_VAP_EXACT,
            },
            {
                "election_year": 2024,
                "State_Abbr": state,
                "county_fips_2020": county,
                "county_fips_2022": county,
                "precinct_raw": "ABSENTEE BY MAIL",
                "precinct_id_canonical": f"2024:{state}:{county}:NONGEO:ABSENTEE_BY_MAIL",
                "sub_precinct_token": None,
                "is_geographic_precinct": False,
                "non_geo_bucket_reason": "absentee_mail",
                "canonicalizer_rule": "nongeo_absentee_mail",
                "gis_match_status": "non_geographic_quarantined",
                "gis_source_vintage": None,
                "gis_precinct_key": None,
                "votes_geographic_only": 0.0,
                "votes_non_geo_quarantined": 167.5,
                "votes_mode_reallocated": 0.0,
                "vap_2020_est": None,
                "hvap_share_2020": None,
                "bvap_share_2020": None,
                "wvap_share_2020": None,
                "avap_share_2020": None,
                "racial_entropy_2020": None,
                "das_vap_se": None,
                "das_hisp_share_se": None,
                "das_black_share_se": None,
                "das_white_share_se": None,
                "das_small_area_risk_flag": False,
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
                "race_alone_or_in_comb_json": None,
                "weight_basis": WEIGHT_BASIS_NON_GEO_QUARANTINED,
            },
        ]
    )


def _sample_weights_df(state: str = "NC", county: str = "37183") -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "election_year": 2024,
                "State_Abbr": state,
                "county_fips_2020": county,
                "county_fips_2022": county,
                "precinct_id_canonical": f"2024:{state}:{county}:01-01",
                "block_geoid_2020": f"{county}0501001000",
                "block_to_precinct_weight": 1.0,
                "precinct_to_block_vap_weight": 0.60,
                "is_straddling_block": False,
                "allocation_method": "exact_containment",
                "weight_basis": WEIGHT_BASIS_BLOCK_VAP_NLCD,
                "block_vap_2020": 1260,
                "block_hvap_2020": 176,
                "block_bvap_2020": 277,
                "block_wvap_2020": 706,
                "block_avap_2020": 63,
                "block_hu_2020": 610,
                "precinct_vap_2020_total": 2100.0,
                "das_small_area_risk_flag": False,
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
                "race_alone_or_in_comb_json": None,
            },
            {
                "election_year": 2024,
                "State_Abbr": state,
                "county_fips_2020": county,
                "county_fips_2022": county,
                "precinct_id_canonical": f"2024:{state}:{county}:01-01",
                "block_geoid_2020": f"{county}0501001001",
                "block_to_precinct_weight": 0.70,
                "precinct_to_block_vap_weight": 0.40,
                "is_straddling_block": True,
                "allocation_method": "nlcd_dasymetric",
                "weight_basis": WEIGHT_BASIS_BLOCK_VAP_NLCD,
                "block_vap_2020": 1200,
                "block_hvap_2020": 168,
                "block_bvap_2020": 264,
                "block_wvap_2020": 672,
                "block_avap_2020": 60,
                "block_hu_2020": 540,
                "precinct_vap_2020_total": 2100.0,
                "das_small_area_risk_flag": False,
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
                "race_alone_or_in_comb_json": None,
            },
            {
                "election_year": 2024,
                "State_Abbr": state,
                "county_fips_2020": county,
                "county_fips_2022": county,
                "precinct_id_canonical": f"2024:{state}:{county}:01-02",
                "block_geoid_2020": f"{county}0501001002",
                "block_to_precinct_weight": 1.0,
                "precinct_to_block_vap_weight": 1.0,
                "is_straddling_block": False,
                "allocation_method": "exact_containment",
                "weight_basis": WEIGHT_BASIS_BLOCK_VAP_EXACT,
                "block_vap_2020": 180,
                "block_hvap_2020": 45,
                "block_bvap_2020": 54,
                "block_wvap_2020": 72,
                "block_avap_2020": 5,
                "block_hu_2020": 95,
                "precinct_vap_2020_total": 180.0,
                "das_small_area_risk_flag": True,
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
                "race_alone_or_in_comb_json": None,
            },
        ]
    )


def test_odcs_dataset_specs_and_arrow_parity() -> None:
    assert CONNECTOR_NAME == "crosswalks_precinct_block_spine"
    assert CONNECTOR_TIER == "C"
    assert ENTITY_GRAIN == "voter_aggregate"
    assert set(DATASET_SPECS.keys()) == {
        "precinct_canonical_crosswalk",
        "precinct_block_weights_2020",
        "precinct_monotone_ei_diagnostics",
        "precinct_crosswalk_2024",
        "precinct_block_weights_2024",
        "precinct_crosswalk_2024_qa",
    }

    contracts = build_spine_odcs_contracts()
    assert_concept_type_consistency(contracts)
    assert_odcs_arrow_parity(
        PRECINCT_CANONICAL_CROSSWALK_SCHEMA, contracts["precinct_canonical_crosswalk"]
    )
    assert_odcs_arrow_parity(
        PRECINCT_BLOCK_WEIGHTS_2020_SCHEMA, contracts["precinct_block_weights_2020"]
    )

    for key, contract in contracts.items():
        assert contract["apiVersion"] == ODCS_API_VERSION
        serialized = json.dumps(contract)
        assert DDK_ARROW_EXACT_PROFILE in serialized
        if key != "precinct_crosswalk_2024_qa":
            assert "urn:ddk:geography:concept:county-fips-2022" in serialized
            assert "urn:ddk:eavs:concept:race-taxonomy-vintage" in serialized
        else:
            assert "urn:ddk:geography:concept:state-fips" in serialized
        if key in {
            "precinct_canonical_crosswalk",
            "precinct_block_weights_2020",
            "precinct_crosswalk_2024",
            "precinct_block_weights_2024",
        }:
            assert "urn:ddk:eavs:concept:precinct-id-canonical" in serialized
        assert "\u2014" not in serialized
        assert "\u2013" not in serialized
        assert Path.home().as_posix() not in serialized


def test_odcs_ddk_catalog_graph_topology_dim_county_and_many_to_many(tmp_path: Path) -> None:
    """B1: Spine FKs point to single-PK dim_county_2022 and many_to_many crosswalk with 0 errors."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    xw_spec = DATASET_SPECS["precinct_canonical_crosswalk"]
    wt_spec = DATASET_SPECS["precinct_block_weights_2020"]

    xw_rels = {(r.to_dataset, r.relationship_type, r.cardinality) for r in xw_spec.relationships}
    assert ("dim_county_2022", "foreignKey", "many_to_one") in xw_rels

    wt_rels = {(r.to_dataset, r.relationship_type, r.cardinality) for r in wt_spec.relationships}
    assert ("dim_county_2022", "foreignKey", "many_to_one") in wt_rels
    assert ("precinct_canonical_crosswalk", "foreignKey", "many_to_many") in wt_rels

    # Build a self-contained mini-catalog (dim_county_2022 + both spine tables) and verify
    # build_odcs_contract, verify_odcs_arrow_parity, and verify_catalog_graph_topology.
    dim_county_schema = pa.schema(
        [
            pa.field("county_fips_2022", pa.string(), nullable=False),
            pa.field("state_fips", pa.string(), nullable=False),
            pa.field("State_Abbr", pa.string(), nullable=False),
            pa.field("is_ct_planning_region", pa.bool_(), nullable=False),
            pa.field("is_statistical_county_rollup", pa.bool_(), nullable=False),
            pa.field("eavs_reporting_grain", pa.string(), nullable=False),
        ]
    )
    dim_county_spec = CORE_DATASET_SPECS["dim_county_2022"]

    dim_pq = tmp_path / "dim_county_2022.parquet"
    pq.write_table(
        pa.Table.from_arrays(
            [
                pa.array(["37183"], type=pa.string()),
                pa.array(["37"], type=pa.string()),
                pa.array(["NC"], type=pa.string()),
                pa.array([False], type=pa.bool_()),
                pa.array([False], type=pa.bool_()),
                pa.array(["county"], type=pa.string()),
            ],
            schema=dim_county_schema,
        ),
        dim_pq,
    )
    xw_pq, _, _ = write_precinct_canonical_crosswalk(
        _sample_crosswalk_df("NC", "37183"),
        tmp_path / "precinct_canonical_crosswalk.parquet",
        source_urls=["https://example.org/nc"],
    )
    wt_pq, _, _ = write_precinct_block_weights_2020(
        _sample_weights_df("NC", "37183"),
        tmp_path / "precinct_block_weights_2020.parquet",
        source_urls=["https://example.org/nc"],
    )

    staged = []
    contracts_by_rel: dict[str, dict[str, object]] = {}
    used_concepts: set[str] = set()
    for pq_path, rel_str, spec in (
        (dim_pq, "dim_county_2022.parquet", dim_county_spec),
        (xw_pq, "precinct_canonical_crosswalk.parquet", xw_spec),
        (wt_pq, "precinct_block_weights_2020.parquet", wt_spec),
    ):
        schema = pq.read_schema(pq_path)
        meta = pq.read_metadata(pq_path)
        contract = build_odcs_contract(schema, spec, definition_rel_prefix="definitions")
        assert verify_odcs_arrow_parity(schema, contract) == []
        rel = Path(rel_str)
        contracts_by_rel[rel.with_suffix(".odcs.json").as_posix()] = contract
        for prop in contract["schema"][0]["properties"]:
            for cp in prop.get("customProperties") or ():
                if cp.get("vendor") == "ddk" and cp.get("property") == "concept":
                    used_concepts.add(str(cp["value"]).rsplit(":", 1)[-1])
        staged.append((pq_path, rel, "tier_c", spec, meta, contract))

    ddk_project, _odps_product = build_ddk_project(staged, used_concepts)
    assert verify_catalog_graph_topology(contracts_by_rel, ddk_project) == []

    emitted_edges = {
        (r["source"]["dataset"], r["target"]["dataset"], r["cardinality"])
        for r in ddk_project["catalog"]["relationships"]
    }
    assert ("precinct-canonical-crosswalk", "dim-county-2022", "many_to_one") in emitted_edges
    assert ("precinct-block-weights-2020", "dim-county-2022", "many_to_one") in emitted_edges
    assert (
        "precinct-block-weights-2020",
        "precinct-canonical-crosswalk",
        "many_to_many",
    ) in emitted_edges


def test_write_and_load_partitioned_spine_roundtrip(tmp_path: Path) -> None:
    xw_dir = tmp_path / "precinct_canonical_crosswalk"
    wt_dir = tmp_path / "precinct_block_weights_2020"

    pq_nc, rec_nc, odcs_nc = write_precinct_canonical_crosswalk(
        _sample_crosswalk_df("NC", "37183"),
        xw_dir / "state=NC.parquet",
        source_urls=["https://example.org/nc_precincts"],
    )
    write_precinct_canonical_crosswalk(
        _sample_crosswalk_df("FL", "12086"),
        xw_dir / "state=FL.parquet",
        source_urls=["https://example.org/fl_precincts"],
    )
    assert pq_nc.is_file() and rec_nc.is_file() and odcs_nc is not None and odcs_nc.is_file()

    pq_wt, rec_wt, odcs_wt = write_precinct_block_weights_2020(
        _sample_weights_df("NC", "37183"),
        wt_dir / "state=NC.parquet",
        source_urls=["https://example.org/nc_blocks"],
    )
    assert pq_wt.is_file() and rec_wt.is_file() and odcs_wt is not None and odcs_wt.is_file()

    all_xw = load_precinct_canonical_crosswalk(xw_dir)
    assert len(all_xw) == 6
    assert sorted(all_xw["State_Abbr"].unique().tolist()) == ["FL", "NC"]

    nc_only = load_precinct_canonical_crosswalk(xw_dir, state_abbr="NC")
    assert len(nc_only) == 3
    assert set(nc_only["State_Abbr"].unique().tolist()) == {"NC"}
    assert (nc_only["race_taxonomy_vintage"] == RACE_TAXONOMY_VINTAGE_OMB_1997).all()

    nc_wt = load_precinct_block_weights_2020(wt_dir, state_abbr="NC")
    assert len(nc_wt) == 3
    small_flags = nc_wt.loc[
        nc_wt["precinct_vap_2020_total"] < DAS_SMALL_AREA_VAP_THRESHOLD,
        "das_small_area_risk_flag",
    ]
    assert bool(small_flags.all())


def test_receipt_tampering_and_missing_receipt_fail_closed(tmp_path: Path) -> None:
    pq_path, rec_path, _ = write_precinct_canonical_crosswalk(
        _sample_crosswalk_df("NC", "37183"),
        tmp_path / "state=NC.parquet",
        source_urls=["https://example.org/nc"],
    )

    # Corrupt receipt hash -> fail closed
    bad_rec = json.loads(rec_path.read_text(encoding="utf-8"))
    bad_rec["parquet_sha256"] = "0" * 64
    rec_path.write_text(json.dumps(bad_rec), encoding="utf-8")
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        load_precinct_canonical_crosswalk(pq_path, verify_receipt=True)

    # Missing receipt -> fail closed
    rec_path.unlink()
    with pytest.raises(FileNotFoundError, match="Missing sibling provenance receipt"):
        load_precinct_canonical_crosswalk(pq_path, verify_receipt=True)


def test_quarantine_das_and_race_vintage_guards_fail_closed(tmp_path: Path) -> None:
    # 1. Quarantined bucket with non-zero geographic votes must fail
    bad_geo = _sample_crosswalk_df()
    bad_geo.loc[~bad_geo["is_geographic_precinct"], "votes_geographic_only"] = 42.0
    with pytest.raises(ValueError, match="votes_geographic_only"):
        write_precinct_canonical_crosswalk(
            bad_geo, tmp_path / "bad_geo.parquet", source_urls=["https://example.org"]
        )

    # 2. Small-area precinct (VAP < 250) without das_small_area_risk_flag=True must fail
    bad_das = _sample_crosswalk_df()
    bad_das.loc[bad_das["vap_2020_est"] == 180.0, "das_small_area_risk_flag"] = False
    with pytest.raises(ValueError, match="das_small_area_risk_flag"):
        write_precinct_canonical_crosswalk(
            bad_das, tmp_path / "bad_das.parquet", source_urls=["https://example.org"]
        )

    # 3. Unknown race_taxonomy_vintage must fail
    bad_race = _sample_crosswalk_df()
    bad_race["race_taxonomy_vintage"] = "unrecognized_race_v0"
    with pytest.raises(ValueError, match="race_taxonomy_vintage"):
        write_precinct_canonical_crosswalk(
            bad_race, tmp_path / "bad_race.parquet", source_urls=["https://example.org"]
        )

    # 4. Unlisted staff PII column is stripped cleanly via positive allowlist projection
    with_pii = _sample_crosswalk_df()
    with_pii["contact_email"] = "staff@example.gov"
    with_pii["Editor"] = "gis_admin"
    pq_clean, _, _ = write_precinct_canonical_crosswalk(
        with_pii, tmp_path / "clean.parquet", source_urls=["https://example.org"]
    )
    loaded = load_precinct_canonical_crosswalk(pq_clean)
    assert "contact_email" not in loaded.columns
    assert "Editor" not in loaded.columns

    # 5. Unmatched / central_admin_polygon_no_vap rows must carry weight_basis=unmatched_no_geometry
    for bad_status in ("unmatched_geographic", "central_admin_polygon_no_vap"):
        bad_wb = _sample_crosswalk_df()
        bad_wb.loc[0, "gis_match_status"] = bad_status
        bad_wb.loc[0, "vap_2020_est"] = None
        bad_wb.loc[0, "weight_basis"] = WEIGHT_BASIS_BLOCK_VAP_EXACT
        with pytest.raises(ValueError, match=WEIGHT_BASIS_UNMATCHED_NO_GEOMETRY):
            write_precinct_canonical_crosswalk(
                bad_wb, tmp_path / f"bad_{bad_status}.parquet", source_urls=["https://example.org"]
            )
        bad_wb.loc[0, "weight_basis"] = WEIGHT_BASIS_UNMATCHED_NO_GEOMETRY
        ok_pq, _, _ = write_precinct_canonical_crosswalk(
            bad_wb, tmp_path / f"ok_{bad_status}.parquet", source_urls=["https://example.org"]
        )
        ok_loaded = load_precinct_canonical_crosswalk(ok_pq)
        assert ok_loaded.loc[0, "weight_basis"] == WEIGHT_BASIS_UNMATCHED_NO_GEOMETRY


def test_vote_conservation_and_canary_oracle_staging(tmp_path: Path) -> None:
    src_dir = tmp_path / "w6_dreams" / "d3_precinct_spine"
    write_precinct_canonical_crosswalk(
        _sample_crosswalk_df("NC", "37183"),
        src_dir / "precinct_canonical_crosswalk" / "state=NC.parquet",
        source_urls=["https://example.org/nc"],
    )
    write_precinct_block_weights_2020(
        _sample_weights_df("NC", "37183"),
        src_dir / "precinct_block_weights_2020" / "state=NC.parquet",
        source_urls=["https://example.org/nc"],
    )

    cons = summarize_precinct_vote_conservation(
        _sample_crosswalk_df("NC", "37183"),
        official_county_totals={"37183": 1507.5},
    )
    assert len(cons) == 1
    assert cons.loc[0, "conservation_drift_pct"] == pytest.approx(0.0, abs=1e-9)
    assert not bool(cons.loc[0, "exceeds_0_5pct_drift"])

    oracle_payload = {
        "schema_version": "1.0.0",
        "generated_at_utc": "2026-12-19T00:00:00+00:00",
        "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
        "kill_gate_thresholds": {
            "max_geo_unmatched_vote_share_pct": 2.0,
            "max_demographic_mae_pp": 3.0,
            "max_vote_conservation_drift_pct": 0.5,
        },
        "overall_verdict": "PASS",
        "canary_states": {
            "NC": {
                "verdict": "PASS",
                "geo_unmatched_vote_share_pct": 0.26,
                "max_demo_mae_pp": 0.45,
                "vote_conservation_drift_pct": 0.02,
            }
        },
    }
    oracle_path = src_dir / "w1_d3_canary_oracle.json"
    oracle_path.write_text(json.dumps(oracle_payload, indent=2), encoding="utf-8")

    loaded_oracle = load_canary_oracle_receipt(oracle_path)
    assert loaded_oracle["overall_verdict"] == "PASS"

    data_dir = tmp_path / "data"
    staged = run_precinct_block_spine(data_dir=data_dir, source_dir=src_dir, skip_downloads=True)
    assert staged["canary_oracle_verdict"] == "PASS"
    assert staged["tables"]["precinct_canonical_crosswalk"]["rows"] == 3
    assert staged["tables"]["precinct_block_weights_2020"]["rows"] == 3

    staged_pq = (
        data_dir
        / "external"
        / "companions_local"
        / "crosswalks"
        / "precinct_block_spine"
        / "precinct_canonical_crosswalk"
        / "state=NC.parquet"
    )
    assert staged_pq.is_file()
    assert receipt_path_for(staged_pq).is_file()
    assert odcs_path_for(staged_pq).is_file()


def test_canonicalizer_bitemporal_state_rules_and_quarantine() -> None:
    """Verify state rules, bitemporal keys, non-geo quarantine, and place-name guards."""
    from scripts.dreams.precinct_spine.canonicalize import canonicalize_precinct
    from scripts.dreams.precinct_spine.das_uncertainty import estimate_das_uncertainty

    # PA leading-zero collapse & ward/division normalization
    pa_vest = canonicalize_precinct(
        "000720", state_abbr="PA", county_fips_2022="42021", election_year=2024
    )
    pa_medsl = canonicalize_precinct(
        "720", state_abbr="PA", county_fips_2022="42021", election_year=2024
    )
    assert pa_vest.precinct_id_canonical == pa_medsl.precinct_id_canonical == "2024:PA:42021:720"
    assert pa_vest.is_geographic_precinct
    pa_2020 = canonicalize_precinct(
        "720", state_abbr="PA", county_fips_2022="42021", election_year=2020
    )
    assert pa_2020.precinct_id_canonical != pa_medsl.precinct_id_canonical

    # CA SVPREC VBM suffix stripping (_A and A) vs GIS SRPREC preservation
    ca_humboldt = canonicalize_precinct(
        "5MK-1_A", state_abbr="CA", county_fips_2022="06023", election_year=2024
    )
    assert ca_humboldt.precinct_id_canonical == "2024:CA:06023:5MK-1"
    assert ca_humboldt.sub_precinct_token == "A"
    ca_la_sv = canonicalize_precinct(
        "5150001AA", state_abbr="CA", county_fips_2022="06037", election_year=2024
    )
    ca_la_sr = canonicalize_precinct(
        "5150001A",
        state_abbr="CA",
        county_fips_2022="06037",
        election_year=2024,
        strip_ca_vbm_suffix=False,
    )
    assert ca_la_sv.precinct_id_canonical == ca_la_sr.precinct_id_canonical

    # FL Miami-Dade decimal sub-precincts & Broward/BAF leading-zero unification
    fl_sub = canonicalize_precinct(
        "373.1", state_abbr="FL", county_fips_2022="12086", election_year=2024
    )
    assert fl_sub.precinct_id_canonical == "2024:FL:12086:373"
    assert fl_sub.sub_precinct_token == "1"
    fl_baf = canonicalize_precinct(
        "00A001", state_abbr="FL", county_fips_2022="12011", election_year=2024
    )
    fl_gis = canonicalize_precinct(
        "A001", state_abbr="FL", county_fips_2022="12011", election_year=2024
    )
    assert fl_baf.precinct_id_canonical == fl_gis.precinct_id_canonical

    # Mandatory non-geographic quarantine
    for raw_bucket, st, fips in (
        ("ABSENTEE BY MAIL", "NC", "37119"),
        ("EARLYVOTE", "NC", "37081"),
        ("EVJB", "NC", "37183"),
        ("ONE STOP 1", "NC", "37063"),
        ("PROVISIONAL", "NC", "37119"),
        ("PROVSIONAL", "NC", "37005"),
        ("PROVI", "NC", "37183"),  # Wake County provisional bucket (3,127 votes)
        ("ROCKFISH", "NC", "37093"),  # Hoke County One-Stop Early Voting site (ED=0)
        ("99999", "CA", "06059"),  # Orange County CA zero-geometry sentinel bucket
        ("99999A", "CA", "06059"),
        ("UOCAVA", "FL", "12086"),
        ("COUNTY_WIDE", "PA", "42101"),
        ("CENTRAL COUNT", "CA", "06037"),
        ("CURBSIDE", "NC", "37183"),
        ("POSTAL", "UT", "49035"),
        ("Federal District 2", "UT", "49023"),
    ):
        res = canonicalize_precinct(
            raw_bucket, state_abbr=st, county_fips_2022=fips, election_year=2024
        )
        assert not res.is_geographic_precinct, f"Expected quarantine for {raw_bucket!r}"
        assert res.non_geo_bucket_reason is not None
        assert ":NONGEO:" in res.precinct_id_canonical

    # Place-name & real-precinct false-positive guards
    for real_prec, st, fips in (
        ("Central Valley 4", "UT", "49041"),
        ("31 CENTRAL PRICE", "UT", "49007"),
        ("FEDERAL WAY 01", "WA", "53033"),
        ("EV", "NC", "37089"),  # Henderson County Edneyville
        ("PROVI", "NC", "37033"),  # Caswell County Providence
    ):
        res = canonicalize_precinct(
            real_prec, state_abbr=st, county_fips_2022=fips, election_year=2024
        )
        assert res.is_geographic_precinct, (
            f"False quarantine on real geographic precinct {real_prec!r}"
        )

    # DAS uncertainty small-area risk flag
    small_est = estimate_das_uncertainty(180.0, 0.25, 0.25, 0.45, 0.05, n_blocks=4)
    large_est = estimate_das_uncertainty(3500.0, 0.15, 0.15, 0.65, 0.05, n_blocks=20)
    assert small_est.das_small_area_risk_flag
    assert not large_est.das_small_area_risk_flag
    assert small_est.das_hisp_share_se > large_est.das_hisp_share_se


def test_build_state_spine_fails_closed_on_orphan_weight_canonical_ids(tmp_path: Path) -> None:
    """Block weights emitting canonical precinct IDs absent from crosswalk fail closed."""
    from companions.crosswalks.precinct_block_spine import (
        assert_weights_canonical_ids_in_crosswalk,
    )

    xw = _sample_crosswalk_df("NC", "37183")
    wt = _sample_weights_df("NC", "37183")
    assert_weights_canonical_ids_in_crosswalk(xw, wt, state_abbr="NC")

    orphan_wt = wt.copy()
    orphan_wt.loc[0, "precinct_id_canonical"] = "2020:NC:37183:NONE"
    with pytest.raises(ValueError, match="absent from precinct_canonical_crosswalk"):
        assert_weights_canonical_ids_in_crosswalk(xw, orphan_wt, state_abbr="NC")

    # write_precinct_block_weights_2020 populates has_canonical_precinct accurately from crosswalk
    pq_scoped, _, _ = write_precinct_block_weights_2020(
        orphan_wt,
        tmp_path / "pbw_scoped.parquet",
        source_urls=["https://example.org/nc"],
        crosswalk_df=xw,
    )
    loaded = load_precinct_block_weights_2020(pq_scoped, verify_receipt=True, verify_odcs=True)
    by_pid = loaded.groupby("precinct_id_canonical")["has_canonical_precinct"].all().to_dict()
    assert by_pid["2020:NC:37183:NONE"] is False
    assert by_pid["2024:NC:37183:01-01"] is True
