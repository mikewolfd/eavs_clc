"""Offline unit, contract, and conservation tests for 51-state 2024 precinct unification."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from companions.crosswalks._precinct_2024_unify import (
    _estimate_das_uncertainty,
    _filter_uninhabited_bef_unassigned_blocks,
    prune_uninhabited_bef_unassigned_from_staged_spine,
    unify_precinct_2024_spine,
)
from companions.crosswalks.precinct_block_spine import (
    DATASET_SPECS,
    NON_GEO_REASON_UNASSIGNED_GIS_POLYGON,
    PRECINCT_BLOCK_WEIGHTS_2024_SCHEMA,
    PRECINCT_CROSSWALK_2024_QA_SCHEMA,
    PRECINCT_CROSSWALK_2024_SCHEMA,
    PRECINCT_CROSSWALK_SERIES_ID,
    PRECINCT_CROSSWALK_SERIES_MEMBERS,
    RACE_TAXONOMY_VINTAGE_OMB_1997,
    SPINE_WAVE_W6_CERTIFIED,
    SPINE_WAVE_W7B_EXPANSION,
    UNIFIED_2024_ALL_STATES,
    UNIFIED_2024_W6_STATES,
    UNIFIED_2024_W7B_STATES,
    WEIGHT_BASIS_BLOCK_VAP_AREAL,
    WEIGHT_BASIS_BLOCK_VAP_EXACT,
    load_precinct_block_weights_2024,
    load_precinct_crosswalk_2024,
    load_precinct_crosswalk_2024_qa,
    write_precinct_block_weights_2020,
    write_precinct_canonical_crosswalk,
)
from companions.crosswalks.rdh_precinct_expansion import (
    PRECINCT_2026_SERIES_VINTAGE,
    write_precinct_2024_block_weights,
    write_precinct_2024_expansion,
    write_precinct_2024_expansion_qa,
)
from companions.odcs import assert_odcs_arrow_parity, build_odcs_contract

REPO_ROOT = Path(__file__).resolve().parents[1]


def _make_w6_ca_fixture() -> tuple[pd.DataFrame, pd.DataFrame]:
    """Synthetic CA Wave-6 fixture with M:1 SVPREC VBM pair AND a :NONE GIS-only orphan."""
    xw = pd.DataFrame(
        [
            {
                "election_year": 2024,
                "State_Abbr": "CA",
                "county_fips_2020": "06073",
                "county_fips_2022": "06073",
                "precinct_raw": "100100",
                "precinct_id_canonical": "2024:CA:06073:100100",
                "sub_precinct_token": None,
                "is_geographic_precinct": True,
                "non_geo_bucket_reason": None,
                "canonicalizer_rule": "ca_srprec_preserve",
                "gis_match_status": "exact_gis",
                "gis_source_vintage": "ca_swdb_srprec_g24_v01",
                "gis_precinct_key": "100100",
                "votes_geographic_only": 300.0,
                "votes_non_geo_quarantined": 0.0,
                "votes_mode_reallocated": 300.0,
                "vap_2020_est": 850.0,
                "hvap_share_2020": 0.30,
                "bvap_share_2020": 0.10,
                "wvap_share_2020": 0.45,
                "avap_share_2020": 0.12,
                "racial_entropy_2020": 1.25,
                "das_vap_se": 17.5,
                "das_hisp_share_se": 0.015,
                "das_black_share_se": 0.010,
                "das_white_share_se": 0.018,
                "das_small_area_risk_flag": False,
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
                "race_alone_or_in_comb_json": None,
                "weight_basis": WEIGHT_BASIS_BLOCK_VAP_AREAL,
            },
            {
                "election_year": 2024,
                "State_Abbr": "CA",
                "county_fips_2020": "06073",
                "county_fips_2022": "06073",
                "precinct_raw": "100100V",
                "precinct_id_canonical": "2024:CA:06073:100100",
                "sub_precinct_token": "V",
                "is_geographic_precinct": True,
                "non_geo_bucket_reason": None,
                "canonicalizer_rule": "ca_svprec_strip_vbm_suffix",
                "gis_match_status": "canonical_gis",
                "gis_source_vintage": "ca_swdb_srprec_g24_v01",
                "gis_precinct_key": "100100",
                "votes_geographic_only": 420.0,
                "votes_non_geo_quarantined": 0.0,
                "votes_mode_reallocated": 420.0,
                "vap_2020_est": 850.0,
                "hvap_share_2020": 0.30,
                "bvap_share_2020": 0.10,
                "wvap_share_2020": 0.45,
                "avap_share_2020": 0.12,
                "racial_entropy_2020": 1.25,
                "das_vap_se": 17.5,
                "das_hisp_share_se": 0.015,
                "das_black_share_se": 0.010,
                "das_white_share_se": 0.018,
                "das_small_area_risk_flag": False,
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
                "race_alone_or_in_comb_json": None,
                "weight_basis": WEIGHT_BASIS_BLOCK_VAP_AREAL,
            },
        ]
    )
    wt = pd.DataFrame(
        [
            # Block 1: straddling 85% normal precinct, 15% :NONE orphan (1000 VAP -> 850 + 150)
            {
                "election_year": 2024,
                "State_Abbr": "CA",
                "county_fips_2020": "06073",
                "county_fips_2022": "06073",
                "precinct_id_canonical": "2024:CA:06073:100100",
                "block_geoid_2020": "060730001001001",
                "block_to_precinct_weight": 0.85,
                "precinct_to_block_vap_weight": 1.0,
                "is_straddling_block": True,
                "allocation_method": "areal_subsplit",
                "weight_basis": WEIGHT_BASIS_BLOCK_VAP_AREAL,
                "block_vap_2020": 1000,
                "block_hvap_2020": 300,
                "block_bvap_2020": 100,
                "block_wvap_2020": 450,
                "block_avap_2020": 120,
                "block_hu_2020": 400,
                "precinct_vap_2020_total": 850.0,
                "das_small_area_risk_flag": False,
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
                "race_alone_or_in_comb_json": None,
            },
            {
                "election_year": 2024,
                "State_Abbr": "CA",
                "county_fips_2020": "06073",
                "county_fips_2022": "06073",
                "precinct_id_canonical": "2024:CA:06073:NONE",
                "block_geoid_2020": "060730001001001",
                "block_to_precinct_weight": 0.15,
                "precinct_to_block_vap_weight": 150.0 / 160.0,
                "is_straddling_block": True,
                "allocation_method": "areal_subsplit",
                "weight_basis": WEIGHT_BASIS_BLOCK_VAP_AREAL,
                "block_vap_2020": 1000,
                "block_hvap_2020": 300,
                "block_bvap_2020": 100,
                "block_wvap_2020": 450,
                "block_avap_2020": 120,
                "block_hu_2020": 400,
                "precinct_vap_2020_total": 160.0,
                "das_small_area_risk_flag": True,
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
                "race_alone_or_in_comb_json": None,
            },
            # Block 2: exclusive to :NONE (10 VAP)
            {
                "election_year": 2024,
                "State_Abbr": "CA",
                "county_fips_2020": "06073",
                "county_fips_2022": "06073",
                "precinct_id_canonical": "2024:CA:06073:NONE",
                "block_geoid_2020": "060730001001002",
                "block_to_precinct_weight": 1.0,
                "precinct_to_block_vap_weight": 10.0 / 160.0,
                "is_straddling_block": False,
                "allocation_method": "exact_containment",
                "weight_basis": WEIGHT_BASIS_BLOCK_VAP_EXACT,
                "block_vap_2020": 10,
                "block_hvap_2020": 2,
                "block_bvap_2020": 1,
                "block_wvap_2020": 6,
                "block_avap_2020": 1,
                "block_hu_2020": 4,
                "precinct_vap_2020_total": 160.0,
                "das_small_area_risk_flag": True,
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
                "race_alone_or_in_comb_json": None,
            },
        ]
    )
    return xw, wt


def _make_w7_state_fixture(
    state_abbr: str,
    county_fips: str,
    prec_raw: str,
    *,
    vap: float = 900.0,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    cid = f"2024:{state_abbr}:{county_fips}:{prec_raw}"
    xw = pd.DataFrame(
        [
            {
                "election_year": 2024,
                "State_Abbr": state_abbr,
                "county_fips_2020": county_fips,
                "county_fips_2022": county_fips,
                "precinct_raw": prec_raw,
                "precinct_id_canonical": cid,
                "is_geographic_precinct": True,
                "non_geo_bucket_reason": None,
                "gis_match_status": "exact_gis",
                "geometry_vintage": "2024_rdh_precinct",
                "source_name": "rdh_2024_gen_prec",
                "source_dataset_id": "61179",
                "source_license": "RDH Non-Commercial / VEST CC BY 4.0",
                "votes_pres_dem": 310.0,
                "votes_pres_rep": 290.0,
                "votes_pres_other": 10.0,
                "votes_pres_total": 610.0,
                "votes_geographic_only": 610.0,
                "votes_non_geo_quarantined": 0.0,
                "votes_mode_reallocated": 610.0,
                "vap_2020_est": vap,
                "hvap_share_2020": 0.15,
                "bvap_share_2020": 0.20,
                "wvap_share_2020": 0.55,
                "avap_share_2020": 0.08,
                "racial_entropy_2020": 1.15,
                "das_vap_se": 18.0,
                "das_hisp_share_se": 0.012,
                "das_black_share_se": 0.014,
                "das_white_share_se": 0.016,
                "das_small_area_risk_flag": False,
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
                "weight_basis": WEIGHT_BASIS_BLOCK_VAP_EXACT,
                "n_blocks_2020": 1,
                "block_weight_sum_max_err": 0.0,
            }
        ]
    )
    wt = pd.DataFrame(
        [
            {
                "election_year": 2024,
                "State_Abbr": state_abbr,
                "county_fips_2020": county_fips,
                "county_fips_2022": county_fips,
                "precinct_id_canonical": cid,
                "block_geoid_2020": f"{county_fips}0001001001",
                "block_to_precinct_weight": 1.0,
                "precinct_to_block_vap_weight": 1.0,
                "is_straddling_block": False,
                "allocation_method": "exact_containment",
                "weight_basis": WEIGHT_BASIS_BLOCK_VAP_EXACT,
                "block_vap_2020": int(vap),
                "block_hvap_2020": int(vap * 0.15),
                "block_bvap_2020": int(vap * 0.20),
                "block_wvap_2020": int(vap * 0.55),
                "block_avap_2020": int(vap * 0.08),
                "block_hu_2020": 420,
                "precinct_vap_2020_total": vap,
                "das_small_area_risk_flag": False,
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
                "race_alone_or_in_comb_json": None,
            }
        ]
    )
    return xw, wt


def test_51_state_partition_lists_and_dcat3_series_alignment() -> None:
    assert len(UNIFIED_2024_W6_STATES) == 20
    assert len(UNIFIED_2024_W7B_STATES) == 31
    assert "FL" not in UNIFIED_2024_W6_STATES
    assert "FL" in UNIFIED_2024_W7B_STATES
    assert set(UNIFIED_2024_W6_STATES).isdisjoint(set(UNIFIED_2024_W7B_STATES))
    assert len(UNIFIED_2024_ALL_STATES) == 51
    assert PRECINCT_CROSSWALK_SERIES_ID == "precinct-crosswalk"
    assert PRECINCT_2026_SERIES_VINTAGE == "2026"
    assert ("2024", "crosswalks_precinct_crosswalk_2024", "precinct_crosswalk_2024") in (
        PRECINCT_CROSSWALK_SERIES_MEMBERS
    )
    assert ("2026", "crosswalks_precinct_2026_rdh", "precinct_2026_rdh") in (
        PRECINCT_CROSSWALK_SERIES_MEMBERS
    )

    for key, schema in (
        ("precinct_crosswalk_2024", PRECINCT_CROSSWALK_2024_SCHEMA),
        ("precinct_block_weights_2024", PRECINCT_BLOCK_WEIGHTS_2024_SCHEMA),
        ("precinct_crosswalk_2024_qa", PRECINCT_CROSSWALK_2024_QA_SCHEMA),
    ):
        contract = build_odcs_contract(schema, DATASET_SPECS[key], enforce_concept_types=True)
        assert_odcs_arrow_parity(schema, contract)
    assert DATASET_SPECS["precinct_crosswalk_2024_qa"].visibility == "internal"
    assert DATASET_SPECS["precinct_crosswalk_2024_qa"].ddk_role == "evidence"


def test_unify_precinct_2024_handles_fl_upgrade_qa_gate_and_ca_none_quarantine(
    tmp_path: Path,
) -> None:
    w6_dir = tmp_path / "w6"
    w7_dir = tmp_path / "w7"
    out_dir = tmp_path / "out"

    # Stage Wave-6 CA (with :NONE orphan) + stale 2-county Wave-6 FL (MUST be ignored!)
    ca_xw, ca_wt = _make_w6_ca_fixture()
    write_precinct_canonical_crosswalk(
        ca_xw,
        w6_dir / "precinct_canonical_crosswalk" / "state=CA.parquet",
        source_urls=[
            "https://statewidedatabase.org/pub/data/G24/state/srprec_state_g24_v01_shp.zip"
        ],
        extra_meta={"gis_vintage": "ca_swdb_srprec_g24_v01", "verdict": "PASS"},
    )
    write_precinct_block_weights_2020(
        ca_wt,
        w6_dir / "precinct_block_weights_2020" / "state=CA.parquet",
        source_urls=[
            "https://statewidedatabase.org/pub/data/G24/state/srprec_state_g24_v01_shp.zip"
        ],
    )
    # Write a bogus Wave-6 FL file to prove it is dropped in favor of Wave-7B FL
    fl_w6_xw = ca_xw.iloc[:1].copy()
    fl_w6_xw["State_Abbr"] = "FL"
    fl_w6_xw["county_fips_2020"] = "12086"
    fl_w6_xw["county_fips_2022"] = "12086"
    fl_w6_xw["precinct_raw"] = "STALE_W6_FL"
    fl_w6_xw["precinct_id_canonical"] = "2024:FL:12086:STALE_W6_FL"
    write_precinct_canonical_crosswalk(
        fl_w6_xw,
        w6_dir / "precinct_canonical_crosswalk" / "state=FL.parquet",
        source_urls=["https://example.org/w6_fl"],
    )

    # Stage Wave-7B FL (PASS), IN (WARN_DRIFT), and AK (GATED)
    for st, fips, praw in (
        ("FL", "12086", "FL_W7B_01"),
        ("IN", "18097", "IN_01"),
        ("AK", "02020", "HD_01"),
    ):
        xw7, wt7 = _make_w7_state_fixture(st, fips, praw)
        write_precinct_2024_expansion(
            xw7,
            w7_dir / "precinct_2024_expansion" / f"state={st}.parquet",
            source_urls=["https://redistrictingdatahub.org/"],
        )
        write_precinct_2024_block_weights(
            wt7,
            w7_dir / "precinct_2024_block_weights" / f"state={st}.parquet",
            source_urls=["https://redistrictingdatahub.org/"],
        )

    qa7 = pd.DataFrame(
        [
            {
                "election_year": 2024,
                "State_Abbr": "FL",
                "state_fips": "12",
                "polygon_count": 1,
                "precinct_row_count": 1,
                "block_crosswalk_count": 1,
                "county_count_observed": 1,
                "county_count_reference": 67,
                "votes_pres_total_observed": 610.0,
                "votes_pres_total_reference": 610.0,
                "state_vote_drift_pct": 0.0,
                "max_county_drift_pct": 0.01,
                "median_county_drift_pct": 0.01,
                "max_block_weight_sum_err": 0.0,
                "max_precinct_weight_sum_err": 0.0,
                "benchmark_source": "medsl_2024_official_precinct_certified",
                "geometry_vintage": "2024_rdh_precinct",
                "source_name": "rdh_2024_gen_prec",
                "source_dataset_id": "61179",
                "source_license": "RDH Non-Commercial / VEST CC BY 4.0",
                "qa_status": "PASS",
                "qa_notes": "certified_pass",
            },
            {
                "election_year": 2024,
                "State_Abbr": "IN",
                "state_fips": "18",
                "polygon_count": 1,
                "precinct_row_count": 1,
                "block_crosswalk_count": 1,
                "county_count_observed": 1,
                "county_count_reference": 92,
                "votes_pres_total_observed": 610.0,
                "votes_pres_total_reference": 614.0,
                "state_vote_drift_pct": 0.08,
                "max_county_drift_pct": 0.65,
                "median_county_drift_pct": 0.05,
                "max_block_weight_sum_err": 0.0,
                "max_precinct_weight_sum_err": 0.0,
                "benchmark_source": "medsl_2024_official_precinct_certified",
                "geometry_vintage": "2024_rdh_precinct",
                "source_name": "rdh_2024_gen_prec",
                "source_dataset_id": "61180",
                "source_license": "RDH Non-Commercial / VEST CC BY 4.0",
                "qa_status": "WARN_DRIFT",
                "qa_notes": "max_county_drift=0.65%",
            },
            {
                "election_year": 2024,
                "State_Abbr": "AK",
                "state_fips": "02",
                "polygon_count": 1,
                "precinct_row_count": 1,
                "block_crosswalk_count": 1,
                "county_count_observed": 1,
                "county_count_reference": 30,
                "votes_pres_total_observed": 610.0,
                "votes_pres_total_reference": 610.0,
                "state_vote_drift_pct": 0.0,
                "max_county_drift_pct": 159.5,
                "median_county_drift_pct": 12.0,
                "max_block_weight_sum_err": 0.0,
                "max_precinct_weight_sum_err": 0.0,
                "benchmark_source": "medsl_2024_official_precinct_certified",
                "geometry_vintage": "2024_rdh_precinct",
                "source_name": "rdh_2024_gen_prec",
                "source_dataset_id": "61181",
                "source_license": "RDH Non-Commercial / VEST CC BY 4.0",
                "qa_status": "GATED",
                "qa_notes": "ak_house_district_cross_borough",
            },
        ]
    )
    write_precinct_2024_expansion_qa(
        qa7,
        w7_dir / "precinct_2024_expansion_qa.parquet",
        source_urls=["https://redistrictingdatahub.org/"],
    )

    dim_pq = tmp_path / "dim_county_2022.parquet"
    pd.DataFrame(
        [
            {"State_Abbr": "CA", "county_fips_2022": "06073"},
            {"State_Abbr": "FL", "county_fips_2022": "12086"},
            {"State_Abbr": "IN", "county_fips_2022": "18097"},
            {"State_Abbr": "AK", "county_fips_2022": "02020"},
        ]
    ).to_parquet(dim_pq, index=False)

    receipt = unify_precinct_2024_spine(
        w6_dir=w6_dir,
        w7b_dir=w7_dir,
        out_dir=out_dir,
        dim_county_parquet=dim_pq,
        states=["CA", "FL", "IN", "AK"],
        verify_inputs=True,
        write_odcs=True,
    )

    assert receipt["states_unified"] == 4
    assert receipt["orphan_precinct_id_canonical_count_post_unify"] == 0
    assert receipt["quarantined_unassigned_gis_polygon_count"] == 1
    assert receipt["qa_status_counts"] == {"GATED": 1, "PASS": 2, "WARN_DRIFT": 1}
    assert receipt["spine_wave_counts"] == {
        SPINE_WAVE_W6_CERTIFIED: 1,
        SPINE_WAVE_W7B_EXPANSION: 3,
    }

    # Verify CA crosswalk: 2 SVPREC rows + 1 quarantined :NONE row, explicit NULL votes_pres_*
    ca_out = load_precinct_crosswalk_2024(out_dir / "precinct_crosswalk_2024", state_abbr="CA")
    ca_bw_out = load_precinct_block_weights_2024(
        out_dir / "precinct_block_weights_2024", state_abbr="CA"
    )
    assert len(ca_out) == 3
    assert set(ca_out["qa_status"].unique()) == {"PASS"}
    assert set(ca_out["spine_wave"].unique()) == {SPINE_WAVE_W6_CERTIFIED}
    assert ca_out["votes_pres_total"].isna().all()
    assert set(ca_bw_out["precinct_id_canonical"]) - set(ca_out["precinct_id_canonical"]) == set()
    none_row = ca_out.loc[ca_out["precinct_id_canonical"] == "2024:CA:06073:NONE"].iloc[0]
    assert bool(none_row["is_geographic_precinct"]) is False
    assert none_row["non_geo_bucket_reason"] == NON_GEO_REASON_UNASSIGNED_GIS_POLYGON
    assert float(none_row["votes_geographic_only"]) == 0.0
    assert float(none_row["vap_2020_est"]) == pytest.approx(160.0)
    assert bool(none_row["das_small_area_risk_flag"]) is True
    assert int(none_row["n_blocks_2020"]) == 2
    # 100% block VAP conserved (1000 + 10 = 1010)
    assert float(
        (
            ca_bw_out["block_vap_2020"].astype(float)
            * ca_bw_out["block_to_precinct_weight"].astype(float)
        ).sum()
    ) == pytest.approx(1010.0)

    # Verify FL used Wave-7B (NOT stale Wave-6 FL!)
    fl_out = load_precinct_crosswalk_2024(out_dir / "precinct_crosswalk_2024", state_abbr="FL")
    assert list(fl_out["precinct_raw"]) == ["FL_W7B_01"]
    assert set(fl_out["spine_wave"].unique()) == {SPINE_WAVE_W7B_EXPANSION}
    assert set(fl_out["qa_status"].unique()) == {"PASS"}
    assert float(fl_out["votes_pres_total"].iloc[0]) == pytest.approx(610.0)

    # Verify IN is WARN_DRIFT and AK fails closed when allow_gated=False
    in_out = load_precinct_crosswalk_2024(out_dir / "precinct_crosswalk_2024", state_abbr="IN")
    assert set(in_out["qa_status"].unique()) == {"WARN_DRIFT"}
    with pytest.raises(ValueError, match="GATED"):
        load_precinct_crosswalk_2024(
            out_dir / "precinct_crosswalk_2024", state_abbr="AK", allow_gated=False
        )

    # Verify unified QA ledger covers BOTH Wave-6 (CA) and Wave-7B (AK, FL, IN)
    qa_out = load_precinct_crosswalk_2024_qa(out_dir / "precinct_crosswalk_2024_qa.parquet")
    assert sorted(qa_out["State_Abbr"].tolist()) == ["AK", "CA", "FL", "IN"]
    assert int(qa_out.set_index("State_Abbr").loc["CA", "unassigned_gis_polygon_count"]) == 1

    # Verify 1 row group ZSTD-3 on every output Parquet
    for pq_file in sorted(out_dir.rglob("*.parquet")):
        meta = pq.read_metadata(pq_file)
        assert meta.num_row_groups == 1
        assert meta.row_group(0).column(0).compression == "ZSTD"


def test_unify_fails_closed_without_w7b_qa_ledger(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match="Missing Wave-7B QA"):
        unify_precinct_2024_spine(
            w6_dir=tmp_path / "w6",
            w7b_dir=tmp_path / "w7",
            out_dir=tmp_path / "out",
            states=["FL"],
        )


def test_unify_prunes_uninhabited_nonbef_water_blocks_and_syncs_counts(tmp_path: Path) -> None:
    """Uninhabited non-BEF water blocks are pruned during unify and staged reconciliation."""
    w6_dir = tmp_path / "w6"
    w7_dir = tmp_path / "w7"
    out_dir = tmp_path / "out"

    # Wave-6 CT fixture: Planning Region 09120 precinct holding 1 land block + 1 water block
    ca_xw, ca_wt = _make_w6_ca_fixture()
    ct_xw = ca_xw.iloc[[0]].copy()
    ct_xw["State_Abbr"] = "CT"
    ct_xw["county_fips_2020"] = None
    ct_xw["county_fips_2022"] = "09120"
    ct_xw["precinct_raw"] = "120-FAIRFIELD"
    ct_xw["precinct_id_canonical"] = "2024:CT:09120:120-FAIRFIELD"
    ct_xw["n_blocks_2020"] = 2

    ct_land = ca_wt.iloc[[0]].copy()
    ct_land["State_Abbr"] = "CT"
    ct_land["county_fips_2020"] = None
    ct_land["county_fips_2022"] = "09120"
    ct_land["precinct_id_canonical"] = "2024:CT:09120:120-FAIRFIELD"
    ct_land["block_geoid_2020"] = "090010101001000"
    ct_land["block_to_precinct_weight"] = 1.0
    ct_land["precinct_to_block_vap_weight"] = 1.0
    ct_land["is_straddling_block"] = False
    ct_land["allocation_method"] = "exact_containment"
    ct_land["weight_basis"] = WEIGHT_BASIS_BLOCK_VAP_EXACT

    ct_water = ct_land.copy()
    ct_water["block_geoid_2020"] = "090019900000001"
    ct_water["block_vap_2020"] = 0
    ct_water["block_hvap_2020"] = 0
    ct_water["block_bvap_2020"] = 0
    ct_water["block_wvap_2020"] = 0
    ct_water["block_avap_2020"] = 0
    ct_water["block_hu_2020"] = 0
    ct_water["precinct_to_block_vap_weight"] = 0.0
    ct_wt = pd.concat([ct_land, ct_water], ignore_index=True)

    write_precinct_canonical_crosswalk(
        ct_xw,
        w6_dir / "precinct_canonical_crosswalk" / "state=CT.parquet",
        source_urls=["https://example.org/ct_xw"],
    )
    write_precinct_block_weights_2020(
        ct_wt,
        w6_dir / "precinct_block_weights_2020" / "state=CT.parquet",
        source_urls=["https://example.org/ct_wt"],
    )

    # Wave-7B IL fixture holding 1 land block + 1 uninhabited water block
    il_xw, il_land = _make_w7_state_fixture("IL", "17031", "IL_01")
    il_xw["n_blocks_2020"] = 2
    il_water = il_land.copy()
    il_water["block_geoid_2020"] = "170310104003000"
    il_water["block_vap_2020"] = 0
    il_water["block_hvap_2020"] = 0
    il_water["block_bvap_2020"] = 0
    il_water["block_wvap_2020"] = 0
    il_water["block_avap_2020"] = 0
    il_water["block_hu_2020"] = 0
    il_water["precinct_to_block_vap_weight"] = 0.0
    il_wt = pd.concat([il_land, il_water], ignore_index=True)

    write_precinct_2024_expansion(
        il_xw,
        w7_dir / "precinct_2024_expansion" / "state=IL.parquet",
        source_urls=["https://example.org/il_xw"],
    )
    write_precinct_2024_block_weights(
        il_wt,
        w7_dir / "precinct_2024_block_weights" / "state=IL.parquet",
        source_urls=["https://example.org/il_wt"],
    )
    write_precinct_2024_expansion_qa(
        pd.DataFrame(
            [
                {
                    "election_year": 2024,
                    "State_Abbr": "IL",
                    "state_fips": "17",
                    "polygon_count": 1,
                    "precinct_row_count": 1,
                    "block_crosswalk_count": 2,
                    "county_count_observed": 1,
                    "county_count_reference": 102,
                    "votes_pres_total_observed": 610.0,
                    "votes_pres_total_reference": 610.0,
                    "state_vote_drift_pct": 0.0,
                    "max_county_drift_pct": 0.01,
                    "median_county_drift_pct": 0.01,
                    "max_block_weight_sum_err": 0.0,
                    "max_precinct_weight_sum_err": 0.0,
                    "benchmark_source": "medsl_2024_official_precinct_certified",
                    "geometry_vintage": "2024_rdh_precinct",
                    "source_name": "rdh_2024_gen_prec",
                    "source_dataset_id": "61179",
                    "source_license": "RDH Non-Commercial / VEST CC BY 4.0",
                    "qa_status": "PASS",
                    "qa_notes": "certified_pass",
                }
            ]
        ),
        w7_dir / "precinct_2024_expansion_qa.parquet",
        source_urls=["https://example.org/qa"],
    )

    dim_pq = tmp_path / "dim_county_2022.parquet"
    pd.DataFrame(
        [
            {"State_Abbr": "CT", "county_fips_2022": "09120"},
            {"State_Abbr": "IL", "county_fips_2022": "17031"},
        ]
    ).to_parquet(dim_pq, index=False)

    bef_pq = tmp_path / "census_rdo_2027_bef_cd120_sld26.parquet"
    pd.DataFrame({"block_geoid_2020": ["090010101001000", "170310001001001"]}).to_parquet(
        bef_pq, index=False
    )

    receipt = unify_precinct_2024_spine(
        w6_dir=w6_dir,
        w7b_dir=w7_dir,
        out_dir=out_dir,
        dim_county_parquet=dim_pq,
        census_rdo_bef_parquet=bef_pq,
        states=["CT", "IL"],
        verify_inputs=True,
        write_odcs=True,
    )
    assert receipt["uninhabited_nonbef_water_blocks_pruned"] == 2
    assert receipt["uninhabited_nonbef_water_blocks_pruned_by_state"] == {"CT": 1, "IL": 1}

    for st, kept_block in (("CT", "090010101001000"), ("IL", "170310001001001")):
        bw = load_precinct_block_weights_2024(
            out_dir / "precinct_block_weights_2024", state_abbr=st
        )
        xw = load_precinct_crosswalk_2024(out_dir / "precinct_crosswalk_2024", state_abbr=st)
        assert list(bw["block_geoid_2020"]) == [kept_block]
        assert list(xw["n_blocks_2020"]) == [1]

    # Positive-VAP unassigned block fails closed
    bad_wt = ct_land.copy()
    bad_wt["block_geoid_2020"] = "090019900000002"
    write_precinct_block_weights_2020(
        bad_wt,
        w6_dir / "precinct_block_weights_2020" / "state=CT.parquet",
        source_urls=["https://example.org/ct_wt"],
    )
    with pytest.raises(ValueError, match="nonzero VAP/HU/weight"):
        unify_precinct_2024_spine(
            w6_dir=w6_dir,
            w7b_dir=w7_dir,
            out_dir=tmp_path / "out_fail",
            census_rdo_bef_parquet=bef_pq,
            states=["CT"],
        )

    # Staged reconciliation prunes unpruned outputs cleanly and is idempotent on second run
    staged_dir = tmp_path / "staged"
    write_precinct_block_weights_2020(
        ct_wt,
        w6_dir / "precinct_block_weights_2020" / "state=CT.parquet",
        source_urls=["https://example.org/ct_wt"],
    )
    unify_precinct_2024_spine(
        w6_dir=w6_dir,
        w7b_dir=w7_dir,
        out_dir=staged_dir,
        dim_county_parquet=dim_pq,
        census_rdo_bef_parquet=None,
        states=["CT", "IL"],
        write_odcs=True,
    )
    qa_before = load_precinct_crosswalk_2024_qa(
        staged_dir / "precinct_crosswalk_2024_qa.parquet", verify_receipt=True, verify_odcs=True
    )
    assert dict(zip(qa_before["State_Abbr"], qa_before["block_crosswalk_count"], strict=True)) == {
        "CT": 2,
        "IL": 2,
    }
    audit_before = json.loads(
        (staged_dir / "unification_audit_receipt.json").read_text(encoding="utf-8")
    )
    assert audit_before["total_block_weight_rows"] == 4
    assert audit_before["uninhabited_nonbef_water_blocks_pruned"] == 0

    pruned = prune_uninhabited_bef_unassigned_from_staged_spine(
        staged_dir, bef_pq, dim_county_parquet=dim_pq, states=["CT", "IL"], write_odcs=True
    )
    assert pruned == {"CT": 1, "IL": 1}
    qa_after = load_precinct_crosswalk_2024_qa(
        staged_dir / "precinct_crosswalk_2024_qa.parquet", verify_receipt=True, verify_odcs=True
    )
    assert dict(zip(qa_after["State_Abbr"], qa_after["block_crosswalk_count"], strict=True)) == {
        "CT": 1,
        "IL": 1,
    }
    audit_after = json.loads(
        (staged_dir / "unification_audit_receipt.json").read_text(encoding="utf-8")
    )
    assert audit_after["total_block_weight_rows"] == 2
    assert audit_after["uninhabited_nonbef_water_blocks_pruned"] == 2
    assert audit_after["uninhabited_nonbef_water_blocks_pruned_by_state"] == {"CT": 1, "IL": 1}
    assert (
        prune_uninhabited_bef_unassigned_from_staged_spine(
            staged_dir, bef_pq, dim_county_parquet=dim_pq, states=["CT", "IL"], write_odcs=True
        )
        == {}
    )
    assert (
        json.loads((staged_dir / "unification_audit_receipt.json").read_text(encoding="utf-8"))[
            "total_block_weight_rows"
        ]
        == 2
    )


def _make_das_cliff_fixture(
    tmp_path: Path,
) -> tuple[Path, Path, Path, Path, dict[str, tuple[float, float, float, float, float, bool]]]:
    """Build Wave-7B IL fixture spanning small (3->1, 2->1) and saturated (>=98) precincts."""
    w6_dir = tmp_path / "w6"
    w7_dir = tmp_path / "w7"
    w6_dir.mkdir(parents=True, exist_ok=True)

    # Small precinct: 1 land block (600 VAP) + 2 uninhabited non-BEF water blocks (3 -> 1)
    # Mixed risk precinct: 1 land block (300 VAP, high entropy) + 1 water block (2 -> 1)
    # Large precinct: 99 land blocks (990 VAP) + 1 water block (100 -> 99, >= 98 cliff)
    pre_small = _estimate_das_uncertainty(600.0, 0.2, 0.2, 0.5, 0.1, n_blocks=3)
    pre_risk = _estimate_das_uncertainty(300.0, 0.30, 0.30, 0.30, 0.10, n_blocks=2)
    pre_large = _estimate_das_uncertainty(990.0, 0.2, 0.2, 0.5, 0.1, n_blocks=100)

    xw = pd.DataFrame(
        [
            {
                "election_year": 2024,
                "State_Abbr": "IL",
                "county_fips_2020": "17031",
                "county_fips_2022": "17031",
                "precinct_raw": "SMALL_01",
                "precinct_id_canonical": "2024:IL:17031:SMALL_01",
                "is_geographic_precinct": True,
                "non_geo_bucket_reason": None,
                "gis_match_status": "exact_gis",
                "geometry_vintage": "2024_rdh_precinct",
                "source_name": "rdh_2024_gen_prec",
                "source_dataset_id": "61179",
                "source_license": "RDH Non-Commercial / VEST CC BY 4.0",
                "votes_pres_dem": 200.0,
                "votes_pres_rep": 150.0,
                "votes_pres_other": 10.0,
                "votes_pres_total": 360.0,
                "votes_geographic_only": 360.0,
                "votes_non_geo_quarantined": 0.0,
                "votes_mode_reallocated": 360.0,
                "vap_2020_est": 600.0,
                "hvap_share_2020": 0.2,
                "bvap_share_2020": 0.2,
                "wvap_share_2020": 0.5,
                "avap_share_2020": 0.1,
                "racial_entropy_2020": pre_small[0],
                "das_vap_se": pre_small[1],
                "das_hisp_share_se": pre_small[2],
                "das_black_share_se": pre_small[3],
                "das_white_share_se": pre_small[4],
                "das_small_area_risk_flag": pre_small[5],
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
                "weight_basis": WEIGHT_BASIS_BLOCK_VAP_EXACT,
                "n_blocks_2020": 3,
                "block_weight_sum_max_err": 0.0,
            },
            {
                "election_year": 2024,
                "State_Abbr": "IL",
                "county_fips_2020": "17031",
                "county_fips_2022": "17031",
                "precinct_raw": "RISK_01",
                "precinct_id_canonical": "2024:IL:17031:RISK_01",
                "is_geographic_precinct": True,
                "non_geo_bucket_reason": None,
                "gis_match_status": "exact_gis",
                "geometry_vintage": "2024_rdh_precinct",
                "source_name": "rdh_2024_gen_prec",
                "source_dataset_id": "61179",
                "source_license": "RDH Non-Commercial / VEST CC BY 4.0",
                "votes_pres_dem": 110.0,
                "votes_pres_rep": 90.0,
                "votes_pres_other": 5.0,
                "votes_pres_total": 205.0,
                "votes_geographic_only": 205.0,
                "votes_non_geo_quarantined": 0.0,
                "votes_mode_reallocated": 205.0,
                "vap_2020_est": 300.0,
                "hvap_share_2020": 0.30,
                "bvap_share_2020": 0.30,
                "wvap_share_2020": 0.30,
                "avap_share_2020": 0.10,
                "racial_entropy_2020": pre_risk[0],
                "das_vap_se": pre_risk[1],
                "das_hisp_share_se": pre_risk[2],
                "das_black_share_se": pre_risk[3],
                "das_white_share_se": pre_risk[4],
                # Intentionally stale False pre-prune to verify risk flag sync onto both tables
                "das_small_area_risk_flag": False,
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
                "weight_basis": WEIGHT_BASIS_BLOCK_VAP_EXACT,
                "n_blocks_2020": 2,
                "block_weight_sum_max_err": 0.0,
            },
            {
                "election_year": 2024,
                "State_Abbr": "IL",
                "county_fips_2020": "17031",
                "county_fips_2022": "17031",
                "precinct_raw": "LARGE_01",
                "precinct_id_canonical": "2024:IL:17031:LARGE_01",
                "is_geographic_precinct": True,
                "non_geo_bucket_reason": None,
                "gis_match_status": "exact_gis",
                "geometry_vintage": "2024_rdh_precinct",
                "source_name": "rdh_2024_gen_prec",
                "source_dataset_id": "61179",
                "source_license": "RDH Non-Commercial / VEST CC BY 4.0",
                "votes_pres_dem": 400.0,
                "votes_pres_rep": 350.0,
                "votes_pres_other": 20.0,
                "votes_pres_total": 770.0,
                "votes_geographic_only": 770.0,
                "votes_non_geo_quarantined": 0.0,
                "votes_mode_reallocated": 770.0,
                "vap_2020_est": 990.0,
                "hvap_share_2020": 0.2,
                "bvap_share_2020": 0.2,
                "wvap_share_2020": 0.5,
                "avap_share_2020": 0.1,
                "racial_entropy_2020": pre_large[0],
                "das_vap_se": pre_large[1],
                "das_hisp_share_se": pre_large[2],
                "das_black_share_se": pre_large[3],
                "das_white_share_se": pre_large[4],
                "das_small_area_risk_flag": pre_large[5],
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
                "weight_basis": WEIGHT_BASIS_BLOCK_VAP_EXACT,
                "n_blocks_2020": 100,
                "block_weight_sum_max_err": 0.0,
            },
        ]
    )

    def _blk_row(
        cid: str,
        geoid: str,
        *,
        vap: int,
        hvap: int,
        bvap: int,
        wvap: int,
        avap: int,
        hu: int,
        p2b: float,
        prec_vap: float,
        risk: bool,
    ) -> dict[str, object]:
        return {
            "election_year": 2024,
            "State_Abbr": "IL",
            "county_fips_2020": "17031",
            "county_fips_2022": "17031",
            "precinct_id_canonical": cid,
            "block_geoid_2020": geoid,
            "block_to_precinct_weight": 1.0,
            "precinct_to_block_vap_weight": p2b,
            "is_straddling_block": False,
            "allocation_method": "exact_containment",
            "weight_basis": WEIGHT_BASIS_BLOCK_VAP_EXACT,
            "block_vap_2020": vap,
            "block_hvap_2020": hvap,
            "block_bvap_2020": bvap,
            "block_wvap_2020": wvap,
            "block_avap_2020": avap,
            "block_hu_2020": hu,
            "precinct_vap_2020_total": prec_vap,
            "das_small_area_risk_flag": risk,
            "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
            "race_alone_or_in_comb_json": None,
        }

    wt_rows: list[dict[str, object]] = [
        _blk_row(
            "2024:IL:17031:SMALL_01",
            "170310001001001",
            vap=600,
            hvap=120,
            bvap=120,
            wvap=300,
            avap=60,
            hu=250,
            p2b=1.0,
            prec_vap=600.0,
            risk=False,
        ),
        _blk_row(
            "2024:IL:17031:SMALL_01",
            "170319900000001",
            vap=0,
            hvap=0,
            bvap=0,
            wvap=0,
            avap=0,
            hu=0,
            p2b=0.0,
            prec_vap=600.0,
            risk=False,
        ),
        _blk_row(
            "2024:IL:17031:SMALL_01",
            "170319900000002",
            vap=0,
            hvap=0,
            bvap=0,
            wvap=0,
            avap=0,
            hu=0,
            p2b=0.0,
            prec_vap=600.0,
            risk=False,
        ),
        _blk_row(
            "2024:IL:17031:RISK_01",
            "170310002001001",
            vap=300,
            hvap=90,
            bvap=90,
            wvap=90,
            avap=30,
            hu=120,
            p2b=1.0,
            prec_vap=300.0,
            risk=False,
        ),
        _blk_row(
            "2024:IL:17031:RISK_01",
            "170319900000003",
            vap=0,
            hvap=0,
            bvap=0,
            wvap=0,
            avap=0,
            hu=0,
            p2b=0.0,
            prec_vap=300.0,
            risk=False,
        ),
    ]
    land_large_blocks = [f"170310003001{i:03d}" for i in range(99)]
    for geoid in land_large_blocks:
        wt_rows.append(
            _blk_row(
                "2024:IL:17031:LARGE_01",
                geoid,
                vap=10,
                hvap=2,
                bvap=2,
                wvap=5,
                avap=1,
                hu=4,
                p2b=10.0 / 990.0,
                prec_vap=990.0,
                risk=False,
            )
        )
    wt_rows.append(
        _blk_row(
            "2024:IL:17031:LARGE_01",
            "170319900000004",
            vap=0,
            hvap=0,
            bvap=0,
            wvap=0,
            avap=0,
            hu=0,
            p2b=0.0,
            prec_vap=990.0,
            risk=False,
        )
    )

    write_precinct_2024_expansion(
        xw,
        w7_dir / "precinct_2024_expansion" / "state=IL.parquet",
        source_urls=["https://example.org/il_xw"],
    )
    write_precinct_2024_block_weights(
        pd.DataFrame(wt_rows),
        w7_dir / "precinct_2024_block_weights" / "state=IL.parquet",
        source_urls=["https://example.org/il_wt"],
    )
    write_precinct_2024_expansion_qa(
        pd.DataFrame(
            [
                {
                    "election_year": 2024,
                    "State_Abbr": "IL",
                    "state_fips": "17",
                    "polygon_count": 3,
                    "precinct_row_count": 3,
                    "block_crosswalk_count": len(wt_rows),
                    "county_count_observed": 1,
                    "county_count_reference": 102,
                    "votes_pres_total_observed": 1335.0,
                    "votes_pres_total_reference": 1335.0,
                    "state_vote_drift_pct": 0.0,
                    "max_county_drift_pct": 0.01,
                    "median_county_drift_pct": 0.01,
                    "max_block_weight_sum_err": 0.0,
                    "max_precinct_weight_sum_err": 0.0,
                    "benchmark_source": "medsl_2024_official_precinct_certified",
                    "geometry_vintage": "2024_rdh_precinct",
                    "source_name": "rdh_2024_gen_prec",
                    "source_dataset_id": "61179",
                    "source_license": "RDH Non-Commercial / VEST CC BY 4.0",
                    "qa_status": "PASS",
                    "qa_notes": "certified_pass",
                }
            ]
        ),
        w7_dir / "precinct_2024_expansion_qa.parquet",
        source_urls=["https://example.org/qa"],
    )
    dim_pq = tmp_path / "dim_county_2022.parquet"
    pd.DataFrame([{"State_Abbr": "IL", "county_fips_2022": "17031"}]).to_parquet(
        dim_pq, index=False
    )
    bef_pq = tmp_path / "census_rdo_2027_bef_cd120_sld26.parquet"
    pd.DataFrame(
        {"block_geoid_2020": ["170310001001001", "170310002001001", *land_large_blocks]}
    ).to_parquet(bef_pq, index=False)
    return (
        w6_dir,
        w7_dir,
        dim_pq,
        bef_pq,
        {"SMALL_01": pre_small, "RISK_01": pre_risk, "LARGE_01": pre_large},
    )


def test_unify_and_staged_prune_recompute_das_uncertainty_around_block_cliff(
    tmp_path: Path,
) -> None:
    """Pruning below n_blocks=98 updates DAS SEs and syncs risk flags; >=98 stays invariant."""
    w6_dir, w7_dir, dim_pq, bef_pq, pre_das = _make_das_cliff_fixture(tmp_path)
    exp_small = _estimate_das_uncertainty(600.0, 0.2, 0.2, 0.5, 0.1, n_blocks=1)
    exp_risk = _estimate_das_uncertainty(300.0, 0.30, 0.30, 0.30, 0.10, n_blocks=1)
    exp_large = _estimate_das_uncertainty(990.0, 0.2, 0.2, 0.5, 0.1, n_blocks=99)

    assert exp_small[1] < pre_das["SMALL_01"][1]
    assert exp_small[2] < pre_das["SMALL_01"][2]
    assert exp_risk[5] is True
    # Saturated above 2.5^5 = 97.66: 100 and 99 produce identical SEs
    assert exp_large == pytest.approx(pre_das["LARGE_01"])

    def _assert_post_prune(root: Path) -> None:
        xw = load_precinct_crosswalk_2024(
            root / "precinct_crosswalk_2024", state_abbr="IL"
        ).set_index("precinct_raw")
        bw = load_precinct_block_weights_2024(root / "precinct_block_weights_2024", state_abbr="IL")
        assert int(xw.loc["SMALL_01", "n_blocks_2020"]) == 1
        assert int(xw.loc["RISK_01", "n_blocks_2020"]) == 1
        assert int(xw.loc["LARGE_01", "n_blocks_2020"]) == 99

        for label, exp in (
            ("SMALL_01", exp_small),
            ("RISK_01", exp_risk),
            ("LARGE_01", pre_das["LARGE_01"]),
        ):
            row = xw.loc[label]
            assert float(row["racial_entropy_2020"]) == pytest.approx(exp[0])
            assert float(row["das_vap_se"]) == pytest.approx(exp[1])
            assert float(row["das_hisp_share_se"]) == pytest.approx(exp[2])
            assert float(row["das_black_share_se"]) == pytest.approx(exp[3])
            assert float(row["das_white_share_se"]) == pytest.approx(exp[4])
            assert bool(row["das_small_area_risk_flag"]) is exp[5]

        # Cross-table das_small_area_risk_flag parity on block weights (RISK_01 updated to True)
        bw_flags = (
            bw[["precinct_id_canonical", "das_small_area_risk_flag"]]
            .drop_duplicates("precinct_id_canonical")
            .set_index("precinct_id_canonical")["das_small_area_risk_flag"]
        )
        assert bool(bw_flags["2024:IL:17031:SMALL_01"]) is False
        assert bool(bw_flags["2024:IL:17031:RISK_01"]) is True
        assert bool(bw_flags["2024:IL:17031:LARGE_01"]) is False

    # 1. Direct unify with BEF pruning
    direct_out = tmp_path / "direct_out"
    receipt = unify_precinct_2024_spine(
        w6_dir=w6_dir,
        w7b_dir=w7_dir,
        out_dir=direct_out,
        dim_county_parquet=dim_pq,
        census_rdo_bef_parquet=bef_pq,
        states=["IL"],
        verify_inputs=True,
        write_odcs=True,
    )
    assert receipt["uninhabited_nonbef_water_blocks_pruned_by_state"] == {"IL": 4}
    _assert_post_prune(direct_out)

    # 2. Staged unify without BEF followed by prune_uninhabited_bef_unassigned_from_staged_spine
    staged_out = tmp_path / "staged_out"
    unify_precinct_2024_spine(
        w6_dir=w6_dir,
        w7b_dir=w7_dir,
        out_dir=staged_out,
        dim_county_parquet=dim_pq,
        census_rdo_bef_parquet=None,
        states=["IL"],
        verify_inputs=True,
        write_odcs=True,
    )
    xw_before = load_precinct_crosswalk_2024(
        staged_out / "precinct_crosswalk_2024", state_abbr="IL"
    ).set_index("precinct_raw")
    assert int(xw_before.loc["SMALL_01", "n_blocks_2020"]) == 3
    assert int(xw_before.loc["LARGE_01", "n_blocks_2020"]) == 100
    assert float(xw_before.loc["SMALL_01", "das_vap_se"]) == pytest.approx(pre_das["SMALL_01"][1])

    pruned = prune_uninhabited_bef_unassigned_from_staged_spine(
        staged_out, bef_pq, dim_county_parquet=dim_pq, states=["IL"], write_odcs=True
    )
    assert pruned == {"IL": 4}
    _assert_post_prune(staged_out)


@pytest.mark.parametrize(
    "race_col",
    ["block_hvap_2020", "block_bvap_2020", "block_wvap_2020", "block_avap_2020"],
)
def test_uninhabited_nonbef_nonzero_race_vap_fails_closed(tmp_path: Path, race_col: str) -> None:
    """Non-BEF block with nonzero race VAP fails closed even when block_vap_2020 == 0."""
    _, il_land = _make_w7_state_fixture("IL", "17031", "IL_01")
    il_bad = il_land.copy()
    il_bad["block_geoid_2020"] = "170319900000999"
    il_bad["block_vap_2020"] = 0
    il_bad["block_hvap_2020"] = 0
    il_bad["block_bvap_2020"] = 0
    il_bad["block_wvap_2020"] = 0
    il_bad["block_avap_2020"] = 0
    il_bad["block_hu_2020"] = 0
    il_bad["precinct_to_block_vap_weight"] = 0.0
    il_bad[race_col] = 2

    wt_tbl = pa.Table.from_pandas(
        pd.concat([il_land, il_bad], ignore_index=True),
        schema=PRECINCT_BLOCK_WEIGHTS_2024_SCHEMA,
        preserve_index=False,
    )
    valid_bef = frozenset({"170310001001001"})
    with pytest.raises(ValueError, match="nonzero VAP/HU/weight"):
        _filter_uninhabited_bef_unassigned_blocks(wt_tbl, valid_bef, state_abbr="IL")

    # End-to-end unify also fails closed on nonzero race VAP
    w6_dir = tmp_path / "w6"
    w7_dir = tmp_path / "w7"
    w6_dir.mkdir(parents=True)
    il_xw, _ = _make_w7_state_fixture("IL", "17031", "IL_01")
    write_precinct_2024_expansion(
        il_xw,
        w7_dir / "precinct_2024_expansion" / "state=IL.parquet",
        source_urls=["https://example.org/il_xw"],
    )
    write_precinct_2024_block_weights(
        pd.concat([il_land, il_bad], ignore_index=True),
        w7_dir / "precinct_2024_block_weights" / "state=IL.parquet",
        source_urls=["https://example.org/il_wt"],
    )
    write_precinct_2024_expansion_qa(
        pd.DataFrame(
            [
                {
                    "election_year": 2024,
                    "State_Abbr": "IL",
                    "state_fips": "17",
                    "polygon_count": 1,
                    "precinct_row_count": 1,
                    "block_crosswalk_count": 2,
                    "county_count_observed": 1,
                    "county_count_reference": 102,
                    "votes_pres_total_observed": 610.0,
                    "votes_pres_total_reference": 610.0,
                    "state_vote_drift_pct": 0.0,
                    "max_county_drift_pct": 0.01,
                    "median_county_drift_pct": 0.01,
                    "max_block_weight_sum_err": 0.0,
                    "max_precinct_weight_sum_err": 0.0,
                    "benchmark_source": "medsl_2024_official_precinct_certified",
                    "geometry_vintage": "2024_rdh_precinct",
                    "source_name": "rdh_2024_gen_prec",
                    "source_dataset_id": "61179",
                    "source_license": "RDH Non-Commercial / VEST CC BY 4.0",
                    "qa_status": "PASS",
                    "qa_notes": "certified_pass",
                }
            ]
        ),
        w7_dir / "precinct_2024_expansion_qa.parquet",
        source_urls=["https://example.org/qa"],
    )
    bef_pq = tmp_path / "bef.parquet"
    pd.DataFrame({"block_geoid_2020": ["170310001001001"]}).to_parquet(bef_pq, index=False)
    with pytest.raises(ValueError, match="nonzero VAP/HU/weight"):
        unify_precinct_2024_spine(
            w6_dir=w6_dir,
            w7b_dir=w7_dir,
            out_dir=tmp_path / "out_fail",
            census_rdo_bef_parquet=bef_pq,
            states=["IL"],
        )


def test_unified_precinct_files_zero_em_en_dashes_and_zero_host_paths() -> None:
    """All new/edited precinct unification files avoid em/en dashes and hardcoded host paths."""
    owned = [
        REPO_ROOT / "companions" / "crosswalks" / "precinct_block_spine.py",
        REPO_ROOT / "companions" / "crosswalks" / "_precinct_2024_unify.py",
        REPO_ROOT / "companions" / "crosswalks" / "rdh_precinct_expansion.py",
        REPO_ROOT / "scripts" / "dreams" / "precinct_spine" / "unify_precinct_2024.py",
        REPO_ROOT / "tests" / "test_precinct_spine_unify.py",
    ]
    home_str = Path.home().as_posix()
    for p in owned:
        text = p.read_text(encoding="utf-8")
        assert "\u2014" not in text, f"Em-dash found in {p.name}"
        assert "\u2013" not in text, f"En-dash found in {p.name}"
        assert home_str not in text, f"Host path leaked in {p.name}"


@pytest.mark.real_data
def test_real_unified_51_state_outputs_if_present() -> None:
    """Verify locally built 51-state unified Parquets under /private/tmp/wave1_out/1d_geo."""
    out = Path("/private/tmp/wave1_out/1d_geo")
    qa_path = out / "precinct_crosswalk_2024_qa.parquet"
    if not qa_path.is_file():
        pytest.skip("No unified 1d_geo verification outputs present.")

    qa = load_precinct_crosswalk_2024_qa(qa_path, verify_receipt=True, verify_odcs=True)
    assert len(qa) == 51
    assert int((qa["qa_status"] == "PASS").sum()) == 45
    assert sorted(qa.loc[qa["qa_status"] == "WARN_DRIFT", "State_Abbr"].tolist()) == [
        "IN",
        "MI",
        "NY",
        "SD",
        "UT",
    ]
    assert qa.loc[qa["qa_status"] == "GATED", "State_Abbr"].tolist() == ["AK"]
    assert len(list((out / "precinct_crosswalk_2024").glob("state=*.parquet"))) == 51
    assert len(list((out / "precinct_block_weights_2024").glob("state=*.parquet"))) == 51

    fl_xw = load_precinct_crosswalk_2024(out / "precinct_crosswalk_2024", state_abbr="FL")
    assert fl_xw["county_fips_2022"].nunique() == 67
    assert len(fl_xw) == 5703
    assert set(fl_xw["qa_status"].unique()) == {"PASS"}

    audit = json.loads((out / "unification_audit_receipt.json").read_text(encoding="utf-8"))
    assert audit["orphan_precinct_id_canonical_count_post_unify"] == 0
    assert audit["quarantined_unassigned_gis_polygon_count"] == 19
