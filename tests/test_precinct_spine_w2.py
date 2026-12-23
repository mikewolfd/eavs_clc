"""Pure 8-dep root tests for Wave 2 Dream #3 Monotone EI schema, CT rules, and spine invariants."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from companions.common import receipt_path_for
from companions.crosswalks.precinct_block_spine import (
    CT_PLANNING_REGION_FIPS,
    DATASET_SPECS,
    PRECINCT_MONOTONE_EI_DIAGNOSTICS_SCHEMA,
    RACE_TAXONOMY_VINTAGE_OMB_1997,
    WEIGHT_BASIS_BLOCK_VAP_EXACT,
    WEIGHT_BASIS_BLOCK_VAP_NLCD,
    build_spine_odcs_contracts,
    load_national_spine_manifest,
    load_precinct_monotone_ei_diagnostics,
    odcs_path_for,
    run_precinct_block_spine,
    validate_state_spine_invariants,
    write_precinct_block_weights_2020,
    write_precinct_canonical_crosswalk,
    write_precinct_monotone_ei_diagnostics,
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


def _sample_monotone_ei_df() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "Year": 2024,
                "State_Abbr": "CT",
                "geo_level": "state",
                "geo_id": "CT",
                "county_fips_2022": None,
                "county_fips_2020": None,
                "contest_basis": "presidential_turnout_vap",
                "race_group": "white_nh",
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
                "n_precincts_evaluated": 169,
                "state_county_coverage_share": 1.0,
                "is_partial_state_scope": False,
                "total_vap_2020": 2880000.0,
                "group_vap_2020": 1900000.0,
                "group_vap_share": 0.659722,
                "votes_geographic_only_total": 1758429.0,
                "votes_mode_reallocated_total": 1758429.0,
                "votes_clipped_exceeding_vap_share": 0.0,
                "n_precincts_votes_exceeding_vap": 0,
                "dd_lower": 0.45,
                "dd_upper": 0.85,
                "dd_lower_reallocated": 0.45,
                "dd_upper_reallocated": 0.85,
                "mode_reallocation_dd_shift_pp": 0.0,
                "mei_lower": 0.58,
                "mei_upper": 0.72,
                "mei_nondec_lower": 0.58,
                "mei_nondec_upper": 0.72,
                "mei_noninc_lower": 0.50,
                "mei_noninc_upper": 0.82,
                "mei_point_est": 0.65,
                "width_reduction_pp": 26.0,
                "monotone_direction": "monotone_union_both_directions",
                "monotone_assumption_caveat": (
                    "Finite-sample single-group Manski-Pepper MIV union across both monotone "
                    "directions without complement-sign assumptions."
                ),
                "das_bound_se_pp": 0.14,
                "das_small_area_vap_share": 0.002,
                "unmatched_geo_vote_share": 0.0,
                "non_geo_quarantined_vote_share": 0.0,
            },
            {
                "Year": 2024,
                "State_Abbr": "CT",
                "geo_level": "state",
                "geo_id": "CT",
                "county_fips_2022": None,
                "county_fips_2020": None,
                "contest_basis": "presidential_dem_share_vap",
                "race_group": "white_nh",
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
                "n_precincts_evaluated": 169,
                "state_county_coverage_share": 1.0,
                "is_partial_state_scope": False,
                "total_vap_2020": 2880000.0,
                "group_vap_2020": 1900000.0,
                "group_vap_share": 0.659722,
                "votes_geographic_only_total": 990000.0,
                "votes_mode_reallocated_total": 990000.0,
                "votes_clipped_exceeding_vap_share": 0.0,
                "n_precincts_votes_exceeding_vap": 0,
                "dd_lower": 0.20,
                "dd_upper": 0.55,
                "dd_lower_reallocated": 0.20,
                "dd_upper_reallocated": 0.55,
                "mode_reallocation_dd_shift_pp": 0.0,
                "mei_lower": 0.28,
                "mei_upper": 0.42,
                "mei_nondec_lower": 0.28,
                "mei_nondec_upper": 0.42,
                "mei_noninc_lower": 0.22,
                "mei_noninc_upper": 0.50,
                "mei_point_est": 0.35,
                "width_reduction_pp": 21.0,
                "monotone_direction": "monotone_union_both_directions",
                "monotone_assumption_caveat": (
                    "Finite-sample single-group Manski-Pepper MIV union for votes_dem/VAP."
                ),
                "das_bound_se_pp": 0.12,
                "das_small_area_vap_share": 0.002,
                "unmatched_geo_vote_share": 0.0,
                "non_geo_quarantined_vote_share": 0.0,
            },
            {
                "Year": 2024,
                "State_Abbr": "CT",
                "geo_level": "county",
                "geo_id": "09110",
                "county_fips_2022": "09110",
                "county_fips_2020": None,
                "contest_basis": "presidential_turnout_vap",
                "race_group": "black_nh",
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
                "n_precincts_evaluated": 38,
                "state_county_coverage_share": 1.0,
                "is_partial_state_scope": False,
                "total_vap_2020": 760000.0,
                "group_vap_2020": 95000.0,
                "group_vap_share": 0.125,
                "votes_geographic_only_total": 450000.0,
                "votes_mode_reallocated_total": 450000.0,
                "votes_clipped_exceeding_vap_share": 0.0,
                "n_precincts_votes_exceeding_vap": 0,
                "dd_lower": 0.10,
                "dd_upper": 0.82,
                "dd_lower_reallocated": 0.10,
                "dd_upper_reallocated": 0.82,
                "mode_reallocation_dd_shift_pp": 0.0,
                "mei_lower": 0.30,
                "mei_upper": 0.65,
                "mei_nondec_lower": 0.30,
                "mei_nondec_upper": 0.65,
                "mei_noninc_lower": 0.30,
                "mei_noninc_upper": 0.65,
                "mei_point_est": None,
                "width_reduction_pp": 37.0,
                "monotone_direction": "monotone_union_both_directions",
                "monotone_assumption_caveat": (
                    "Finite-sample MIV union; width > 20 pp so mei_point_est is intentionally null."
                ),
                "das_bound_se_pp": 0.42,
                "das_small_area_vap_share": 0.01,
                "unmatched_geo_vote_share": 0.0,
                "non_geo_quarantined_vote_share": 0.0,
            },
        ]
    )


def _sample_ct_crosswalk_and_weights() -> tuple[pd.DataFrame, pd.DataFrame]:
    xw = pd.DataFrame(
        [
            {
                "election_year": 2024,
                "State_Abbr": "CT",
                "county_fips_2020": None,
                "county_fips_2022": "09110",
                "precinct_raw": "09110-110-Andover",
                "precinct_id_canonical": "2024:CT:09110:110-ANDOVER",
                "sub_precinct_token": None,
                "is_geographic_precinct": True,
                "non_geo_bucket_reason": None,
                "canonicalizer_rule": "generic_normalize",
                "gis_match_status": "exact_gis",
                "gis_source_vintage": "nyt_2024_official_boundary",
                "gis_precinct_key": "09110-110-Andover",
                "votes_geographic_only": 1900.0,
                "votes_non_geo_quarantined": 0.0,
                "votes_mode_reallocated": 1900.0,
                "vap_2020_est": 2500.0,
                "hvap_share_2020": 0.05,
                "bvap_share_2020": 0.02,
                "wvap_share_2020": 0.89,
                "avap_share_2020": 0.02,
                "racial_entropy_2020": 0.45,
                "das_vap_se": 18.5,
                "das_hisp_share_se": 0.005,
                "das_black_share_se": 0.004,
                "das_white_share_se": 0.006,
                "das_small_area_risk_flag": False,
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
                "race_alone_or_in_comb_json": None,
                "weight_basis": WEIGHT_BASIS_BLOCK_VAP_EXACT,
            }
        ]
    )
    wt = pd.DataFrame(
        [
            {
                "election_year": 2024,
                "State_Abbr": "CT",
                "county_fips_2020": None,
                "county_fips_2022": "09110",
                "precinct_id_canonical": "2024:CT:09110:110-ANDOVER",
                "block_geoid_2020": "090135301001001",
                "block_to_precinct_weight": 1.0,
                "precinct_to_block_vap_weight": 0.60,
                "is_straddling_block": False,
                "allocation_method": "exact_containment",
                "weight_basis": WEIGHT_BASIS_BLOCK_VAP_EXACT,
                "block_vap_2020": 1500,
                "block_hvap_2020": 75,
                "block_bvap_2020": 30,
                "block_wvap_2020": 1335,
                "block_avap_2020": 30,
                "block_hu_2020": 700,
                "precinct_vap_2020_total": 2500.0,
                "das_small_area_risk_flag": False,
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
                "race_alone_or_in_comb_json": None,
            },
            {
                "election_year": 2024,
                "State_Abbr": "CT",
                "county_fips_2020": None,
                "county_fips_2022": "09110",
                "precinct_id_canonical": "2024:CT:09110:110-ANDOVER",
                "block_geoid_2020": "090135301001002",
                "block_to_precinct_weight": 1.0,
                "precinct_to_block_vap_weight": 0.40,
                "is_straddling_block": False,
                "allocation_method": "exact_containment",
                "weight_basis": WEIGHT_BASIS_BLOCK_VAP_NLCD,
                "block_vap_2020": 1000,
                "block_hvap_2020": 50,
                "block_bvap_2020": 20,
                "block_wvap_2020": 890,
                "block_avap_2020": 20,
                "block_hu_2020": 450,
                "precinct_vap_2020_total": 2500.0,
                "das_small_area_risk_flag": False,
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
                "race_alone_or_in_comb_json": None,
            },
        ]
    )
    return xw, wt


def test_monotone_ei_odcs_spec_fk_topology_and_hygiene(tmp_path: Path) -> None:
    spec = DATASET_SPECS["precinct_monotone_ei_diagnostics"]
    assert spec.visibility == "public"
    assert spec.entity_grain == "voter_aggregate"
    assert spec.concept_tags["Year"] == "election-year"
    assert spec.concept_tags["county_fips_2022"] == "county-fips-2022"
    assert spec.concept_tags["race_taxonomy_vintage"] == "race-taxonomy-vintage"

    rels = {(r.to_dataset, r.relationship_type, r.cardinality) for r in spec.relationships}
    assert ("dim_county_2022", "foreignKey", "many_to_one") in rels

    contracts = build_spine_odcs_contracts()
    assert_concept_type_consistency(contracts)
    ei_contract = contracts["precinct_monotone_ei_diagnostics"]
    assert_odcs_arrow_parity(PRECINCT_MONOTONE_EI_DIAGNOSTICS_SCHEMA, ei_contract)
    assert ei_contract["apiVersion"] == ODCS_API_VERSION
    serialized = json.dumps(ei_contract)
    assert DDK_ARROW_EXACT_PROFILE in serialized
    assert "\u2014" not in serialized
    assert "\u2013" not in serialized
    assert Path.home().as_posix() not in serialized

    # Verify DDK catalog graph topology with dim_county_2022
    dim_schema = pa.schema(
        [
            pa.field("county_fips_2022", pa.string(), nullable=False),
            pa.field("state_fips", pa.string(), nullable=False),
            pa.field("State_Abbr", pa.string(), nullable=False),
            pa.field("is_ct_planning_region", pa.bool_(), nullable=False),
            pa.field("is_statistical_county_rollup", pa.bool_(), nullable=False),
            pa.field("eavs_reporting_grain", pa.string(), nullable=False),
        ]
    )
    dim_pq = tmp_path / "dim_county_2022.parquet"
    pq.write_table(
        pa.Table.from_arrays(
            [
                pa.array(["09110"], type=pa.string()),
                pa.array(["09"], type=pa.string()),
                pa.array(["CT"], type=pa.string()),
                pa.array([True], type=pa.bool_()),
                pa.array([True], type=pa.bool_()),
                pa.array(["municipality"], type=pa.string()),
            ],
            schema=dim_schema,
        ),
        dim_pq,
    )
    ei_pq, rec_pq, odcs_pq = write_precinct_monotone_ei_diagnostics(
        _sample_monotone_ei_df(),
        tmp_path / "precinct_monotone_ei_diagnostics.parquet",
        source_urls=["https://example.org/ei"],
    )
    assert ei_pq.is_file() and rec_pq.is_file() and odcs_pq is not None and odcs_pq.is_file()

    staged = []
    contracts_by_rel: dict[str, dict[str, object]] = {}
    used_concepts: set[str] = set()
    for pq_path, rel_str, ds_spec in (
        (dim_pq, "dim_county_2022.parquet", CORE_DATASET_SPECS["dim_county_2022"]),
        (ei_pq, "precinct_monotone_ei_diagnostics.parquet", spec),
    ):
        schema = pq.read_schema(pq_path)
        meta = pq.read_metadata(pq_path)
        contract = build_odcs_contract(schema, ds_spec, definition_rel_prefix="definitions")
        assert verify_odcs_arrow_parity(schema, contract) == []
        rel = Path(rel_str)
        contracts_by_rel[rel.with_suffix(".odcs.json").as_posix()] = contract
        for prop in contract["schema"][0]["properties"]:
            for cp in prop.get("customProperties") or ():
                if cp.get("vendor") == "ddk" and cp.get("property") == "concept":
                    used_concepts.add(str(cp["value"]).rsplit(":", 1)[-1])
        staged.append((pq_path, rel, "tier_c", ds_spec, meta, contract))

    ddk_proj, _odps = build_ddk_project(staged, used_concepts)
    assert verify_catalog_graph_topology(contracts_by_rel, ddk_proj) == []
    edges = {
        (r["source"]["dataset"], r["target"]["dataset"], r["cardinality"])
        for r in ddk_proj["catalog"]["relationships"]
    }
    assert ("precinct-monotone-ei-diagnostics", "dim-county-2022", "many_to_one") in edges


def test_monotone_ei_roundtrip_and_fail_closed_guards(tmp_path: Path) -> None:
    ei_pq, _, _ = write_precinct_monotone_ei_diagnostics(
        _sample_monotone_ei_df(),
        tmp_path / "precinct_monotone_ei_diagnostics.parquet",
        source_urls=["https://example.org/ei"],
    )
    loaded = load_precinct_monotone_ei_diagnostics(ei_pq, state_abbr="CT")
    assert len(loaded) == 3
    assert loaded.loc[loaded["geo_level"] == "state", "county_fips_2022"].isna().all()
    assert loaded["county_fips_2020"].isna().all()

    # 1. Inverted Duncan-Davis bounds fail closed
    bad_dd = _sample_monotone_ei_df()
    bad_dd.loc[0, "dd_lower"] = 0.90
    bad_dd.loc[0, "dd_upper"] = 0.40
    with pytest.raises(ValueError, match="Duncan-Davis"):
        write_precinct_monotone_ei_diagnostics(
            bad_dd, tmp_path / "bad_dd.parquet", source_urls=["https://example.org/ei"]
        )

    # 2. Monotone EI bounds escaping Duncan-Davis fail closed
    bad_mei = _sample_monotone_ei_df()
    bad_mei.loc[0, "mei_lower"] = 0.20
    with pytest.raises(ValueError, match="nest inside"):
        write_precinct_monotone_ei_diagnostics(
            bad_mei, tmp_path / "bad_mei.parquet", source_urls=["https://example.org/ei"]
        )

    # 3. Point estimate outside [mei_lower, mei_upper] fails closed
    bad_pt = _sample_monotone_ei_df()
    bad_pt.loc[0, "mei_point_est"] = 0.80
    with pytest.raises(ValueError, match="mei_point_est"):
        write_precinct_monotone_ei_diagnostics(
            bad_pt, tmp_path / "bad_pt.parquet", source_urls=["https://example.org/ei"]
        )

    # 4. CT Planning Region row with legacy county_fips_2020 stamped fails closed
    bad_ct = _sample_monotone_ei_df()
    bad_ct.loc[2, "county_fips_2020"] = "09003"
    with pytest.raises(ValueError, match="county_fips_2020=NULL"):
        write_precinct_monotone_ei_diagnostics(
            bad_ct, tmp_path / "bad_ct.parquet", source_urls=["https://example.org/ei"]
        )

    # 5. State-level row with non-null county_fips_2022 fails closed
    bad_state_fk = _sample_monotone_ei_df()
    bad_state_fk.loc[0, "county_fips_2022"] = "09110"
    with pytest.raises(ValueError, match="county_fips_2022=NULL"):
        write_precinct_monotone_ei_diagnostics(
            bad_state_fk, tmp_path / "bad_st.parquet", source_urls=["https://example.org/ei"]
        )

    # 6. Partial-state rollup (< 80% statewide CVAP coverage) fails closed (MAJOR-1)
    bad_partial_state = _sample_monotone_ei_df()
    bad_partial_state.loc[0, "state_county_coverage_share"] = 0.183
    with pytest.raises(ValueError, match="state_county_coverage_share < 0.80"):
        write_precinct_monotone_ei_diagnostics(
            bad_partial_state,
            tmp_path / "bad_partial_state.parquet",
            source_urls=["https://example.org/ei"],
        )

    # 7. Cross-contest contradiction (dem_mei_lower > turnout_mei_upper) fails closed (BLOCKER-1)
    bad_cross = _sample_monotone_ei_df()
    bad_cross.loc[1, "dd_lower"] = 0.45
    bad_cross.loc[1, "dd_upper"] = 0.85
    bad_cross.loc[1, "mei_lower"] = 0.75
    bad_cross.loc[1, "mei_upper"] = 0.80
    bad_cross.loc[1, "mei_nondec_lower"] = 0.75
    bad_cross.loc[1, "mei_nondec_upper"] = 0.80
    bad_cross.loc[1, "mei_noninc_lower"] = 0.75
    bad_cross.loc[1, "mei_noninc_upper"] = 0.80
    bad_cross.loc[1, "mei_point_est"] = 0.775
    with pytest.raises(ValueError, match="cross-contest"):
        write_precinct_monotone_ei_diagnostics(
            bad_cross, tmp_path / "bad_cross.parquet", source_urls=["https://example.org/ei"]
        )

    # 8. Directional MIV bounds escaping Duncan-Davis fail closed
    bad_dir = _sample_monotone_ei_df()
    bad_dir.loc[0, "mei_nondec_lower"] = 0.10
    with pytest.raises(ValueError, match="mei_nondec"):
        write_precinct_monotone_ei_diagnostics(
            bad_dir, tmp_path / "bad_dir.parquet", source_urls=["https://example.org/ei"]
        )


def test_ct_planning_region_rule_and_validate_state_spine_invariants(tmp_path: Path) -> None:
    xw, wt = _sample_ct_crosswalk_and_weights()

    # Valid CT Planning Region 09110 with county_fips_2020 = NULL passes
    res = validate_state_spine_invariants(
        xw, wt, valid_county_fips_2022=set(CT_PLANNING_REGION_FIPS)
    )
    assert res["ok"] is True
    assert res["das_flag_disagreements"] == 0
    assert res["invalid_county_fips_count"] == 0
    assert res["max_block_weight_sum_err"] == pytest.approx(0.0, abs=1e-9)
    assert res["max_precinct_weight_sum_err"] == pytest.approx(0.0, abs=1e-9)

    # Bogus legacy CT county_fips_2020 stamped onto Planning Region fails closed
    bad_ct_xw = xw.copy()
    bad_ct_xw["county_fips_2020"] = "09013"
    with pytest.raises(ValueError, match="county_fips_2020=NULL"):
        write_precinct_canonical_crosswalk(
            bad_ct_xw, tmp_path / "bad_ct_xw.parquet", source_urls=["https://example.org/ct"]
        )

    # Weight sum drift > 1e-6 detected
    bad_wt = wt.copy()
    bad_wt.loc[0, "precinct_to_block_vap_weight"] = 0.75
    res_wt = validate_state_spine_invariants(xw, bad_wt)
    assert res_wt["ok"] is False
    assert any("precinct_to_block_vap_weight" in e for e in res_wt["errors"])

    # Cross-table DAS risk disagreement detected
    bad_das_wt = wt.copy()
    bad_das_wt["das_small_area_risk_flag"] = True
    res_das = validate_state_spine_invariants(xw, bad_das_wt)
    assert res_das["ok"] is False
    assert res_das["das_flag_disagreements"] == 1

    # Invalid dim_county_2022 FK detected
    res_fk = validate_state_spine_invariants(xw, wt, valid_county_fips_2022={"37183"})
    assert res_fk["ok"] is False
    assert res_fk["invalid_county_fips_count"] == 1


def test_national_manifest_validation_and_tier_c_staging(tmp_path: Path) -> None:
    src_dir = tmp_path / "w6_dreams" / "d3_precinct_spine"
    xw, wt = _sample_ct_crosswalk_and_weights()
    write_precinct_canonical_crosswalk(
        xw,
        src_dir / "precinct_canonical_crosswalk" / "state=CT.parquet",
        source_urls=["https://example.org/ct"],
    )
    write_precinct_block_weights_2020(
        wt,
        src_dir / "precinct_block_weights_2020" / "state=CT.parquet",
        source_urls=["https://example.org/ct"],
    )
    write_precinct_monotone_ei_diagnostics(
        _sample_monotone_ei_df(),
        src_dir / "precinct_monotone_ei_diagnostics.parquet",
        source_urls=["https://example.org/ct"],
    )

    all_51 = [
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
    ]
    manifest = {
        "schema_version": "2.0.0",
        "generated_at_utc": "2026-12-19T10:30:00+00:00",
        "election_year": 2024,
        "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
        "gate_thresholds": {"max_geographic_unmatched_vote_share": 0.02},
        "jurisdiction_count": 51,
        "states": {
            st: {
                "state_abbr": st,
                "status": "passed_verified" if st == "CT" else "queued_resumable_runner",
            }
            for st in all_51
        },
    }
    manifest_path = src_dir / "w2_d3_national_spine_manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")

    loaded_m = load_national_spine_manifest(manifest_path)
    assert loaded_m["jurisdiction_count"] == 51

    data_dir = tmp_path / "data"
    staged = run_precinct_block_spine(data_dir=data_dir, source_dir=src_dir, skip_downloads=True)
    assert staged["tables"]["precinct_monotone_ei_diagnostics"]["rows"] == 3
    assert staged["national_spine_manifest_jurisdictions"] == 51

    staged_ei = (
        data_dir
        / "external"
        / "companions_local"
        / "crosswalks"
        / "precinct_block_spine"
        / "precinct_monotone_ei_diagnostics.parquet"
    )
    assert staged_ei.is_file()
    assert receipt_path_for(staged_ei).is_file()
    assert odcs_path_for(staged_ei).is_file()
