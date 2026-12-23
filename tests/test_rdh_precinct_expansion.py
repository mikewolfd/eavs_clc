"""Unit, contract, invariant, and hygiene tests for Wave 7-B RDH expansion and DAS/BlueDown."""

from __future__ import annotations

import importlib.util
import os
from pathlib import Path
import shutil

from loguru import logger
import pandas as pd
import pytest

from companions.crosswalks.das_bluedown_crosswalk import (
    BLUEDOWN_DATAVERSE_DOI,
    RACE_TAXONOMY_VINTAGE_OMB_1997,
    build_das_bluedown_odcs_contracts,
    load_bluedown_blocks,
    load_bluedown_diagnostics,
    load_census_rdo_2027_bef,
    load_das_ppmf_replicate_canary,
    run_das_bluedown_crosswalk,
    write_bluedown_blocks,
    write_bluedown_diagnostics,
    write_census_rdo_2027_bef,
    write_das_ppmf_replicate_canary,
)
from companions.crosswalks.das_bluedown_crosswalk import (
    DATASET_SPECS as DAS_DATASET_SPECS,
)
from companions.crosswalks.precinct_block_spine import (
    WEIGHT_BASIS_BLOCK_VAP_EXACT,
    WEIGHT_BASIS_NON_GEO_QUARANTINED,
)
from companions.crosswalks.rdh_precinct_expansion import (
    DATASET_SPECS as RDH_DATASET_SPECS,
)
from companions.crosswalks.rdh_precinct_expansion import (
    STRICT_BLOCK_WEIGHT_TOL,
    build_rdh_expansion_odcs_contracts,
    load_precinct_2024_expansion,
    load_precinct_2024_expansion_qa,
    load_precinct_2026_rdh,
    load_precinct_2026_rdh_qa,
    parse_g26_contest_column,
    run_rdh_precinct_expansion,
    validate_strict_block_weights,
    write_precinct_2024_block_weights,
    write_precinct_2024_expansion,
    write_precinct_2024_expansion_qa,
    write_precinct_2026_rdh,
    write_precinct_2026_rdh_qa,
)

REPO_ROOT = Path(__file__).resolve().parents[1]


def _require_ddk_and_duckdb() -> str:
    try:
        has_ddk = (
            importlib.util.find_spec("ddk") is not None
            and importlib.util.find_spec("ddk.odcs_sql_counters") is not None
        )
    except ModuleNotFoundError:
        has_ddk = False
    require_env = os.environ.get("EAVS_REQUIRE_DDK_QUALITY", "").strip() == "1"
    if not has_ddk:
        msg = "ddk.odcs_sql_counters not installed / not on PYTHONPATH"
        if require_env:
            pytest.fail(f"EAVS_REQUIRE_DDK_QUALITY=1: {msg}")
        pytest.skip(msg)
    engines: list[str] = []
    if importlib.util.find_spec("duckdb") is not None:
        engines.append("duckdb-python")
    if shutil.which("duckdb"):
        engines.append("duckdb-cli")
    if not engines:
        msg = "Neither duckdb Python package nor duckdb CLI is available"
        if require_env:
            pytest.fail(f"EAVS_REQUIRE_DDK_QUALITY=1: {msg}")
        pytest.skip(msg)
    return engines[0]


def _sample_2024_expansion_df(
    *,
    state_abbr: str = "PA",
    county_fips_2020: str | None = "42101",
    county_fips_2022: str = "42101",
    geometry_vintage: str = "2024_rdh_precinct",
    vap: float = 820.0,
    das_flag: bool = False,
    weight_err: float = 2.2e-16,
) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "election_year": 2024,
                "State_Abbr": state_abbr,
                "county_fips_2020": county_fips_2020,
                "county_fips_2022": county_fips_2022,
                "precinct_raw": "WARD 01 DIV 01",
                "precinct_id_canonical": f"2024:{state_abbr}:{county_fips_2022}:W01D01",
                "is_geographic_precinct": True,
                "non_geo_bucket_reason": None,
                "gis_match_status": "exact_gis",
                "geometry_vintage": geometry_vintage,
                "source_name": "rdh_2024_gen_prec",
                "source_dataset_id": "61179",
                "source_license": "RDH Non-Commercial / VEST CC BY 4.0",
                "votes_pres_dem": 420.0,
                "votes_pres_rep": 180.0,
                "votes_pres_other": 12.0,
                "votes_pres_total": 612.0,
                "votes_geographic_only": 612.0,
                "votes_non_geo_quarantined": 0.0,
                "votes_mode_reallocated": 612.0,
                "vap_2020_est": vap,
                "hvap_share_2020": 0.12,
                "bvap_share_2020": 0.31,
                "wvap_share_2020": 0.45,
                "avap_share_2020": 0.09,
                "racial_entropy_2020": 1.21,
                "das_vap_se": 23.0,
                "das_hisp_share_se": 0.014,
                "das_black_share_se": 0.019,
                "das_white_share_se": 0.021,
                "das_small_area_risk_flag": das_flag,
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
                "weight_basis": WEIGHT_BASIS_BLOCK_VAP_EXACT,
                "n_blocks_2020": 14,
                "block_weight_sum_max_err": weight_err,
            },
            {
                "election_year": 2024,
                "State_Abbr": state_abbr,
                "county_fips_2020": county_fips_2020,
                "county_fips_2022": county_fips_2022,
                "precinct_raw": "CENTRAL ABSENTEE",
                "precinct_id_canonical": f"2024:{state_abbr}:{county_fips_2022}:NONGEO_ABS",
                "is_geographic_precinct": False,
                "non_geo_bucket_reason": "absentee_central_count",
                "gis_match_status": "non_geographic_quarantined",
                "geometry_vintage": geometry_vintage,
                "source_name": "rdh_2024_gen_prec",
                "source_dataset_id": "61179",
                "source_license": "RDH Non-Commercial / VEST CC BY 4.0",
                "votes_pres_dem": 30.0,
                "votes_pres_rep": 20.0,
                "votes_pres_other": 1.0,
                "votes_pres_total": 51.0,
                "votes_geographic_only": 0.0,
                "votes_non_geo_quarantined": 51.0,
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
                "weight_basis": WEIGHT_BASIS_NON_GEO_QUARANTINED,
                "n_blocks_2020": 0,
                "block_weight_sum_max_err": 0.0,
            },
        ]
    )


def _sample_2024_qa_df(*, qa_status: str = "PASS", drift: float = 0.12) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "election_year": 2024,
                "State_Abbr": "PA",
                "state_fips": "42",
                "polygon_count": 9165,
                "precinct_row_count": 9165,
                "block_crosswalk_count": 336985,
                "county_count_observed": 67,
                "county_count_reference": 67,
                "votes_pres_total_observed": 7034200.0,
                "votes_pres_total_reference": 7034206.0,
                "state_vote_drift_pct": 0.0001,
                "max_county_drift_pct": drift,
                "median_county_drift_pct": 0.01,
                "max_block_weight_sum_err": 2.2e-16,
                "max_precinct_weight_sum_err": 4.4e-16,
                "benchmark_source": "medsl_2024_official_precinct_certified",
                "geometry_vintage": "2024_rdh_precinct",
                "source_name": "rdh_2024_gen_prec",
                "source_dataset_id": "61179",
                "source_license": "RDH Non-Commercial / VEST CC BY 4.0",
                "qa_status": qa_status,
                "qa_notes": "certified_pass",
            }
        ]
    )


def _sample_2026_df(*, cycle: int = 2026) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "cycle": cycle,
                "election_year": cycle,
                "State_Abbr": "FL",
                "county_fips_2020": "12086",
                "county_fips_2022": "12086",
                "precinct_raw": "PCT 001",
                "precinct_id_canonical": f"{cycle}:FL:12086:PCT_001",
                "is_geographic_precinct": True,
                "geometry_vintage": "2026_rdh_precinct",
                "source_name": "rdh_2026_gen_prec",
                "source_dataset_id": "61475",
                "source_license": "RDH Non-Commercial / VEST CC BY 4.0",
                "top_contest_office": "GOV",
                "votes_top_dem": 510.0,
                "votes_top_rep": 490.0,
                "votes_top_other": 15.0,
                "votes_top_total": 1015.0,
                "contest_count": 8,
                "vap_2020_est": 1800.0,
                "hvap_share_2020": 0.62,
                "bvap_share_2020": 0.14,
                "wvap_share_2020": 0.21,
                "avap_share_2020": 0.02,
                "das_small_area_risk_flag": False,
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
                "weight_basis": WEIGHT_BASIS_BLOCK_VAP_EXACT,
                "n_blocks_2020": 22,
            }
        ]
    )


def _sample_2026_qa_df() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "cycle": 2026,
                "State_Abbr": "FL",
                "state_fips": "12",
                "polygon_count": 5723,
                "precinct_row_count": 5723,
                "block_crosswalk_count": 480000,
                "county_count_observed": 67,
                "top_contest_office": "GOV",
                "votes_top_total": 7250000.0,
                "medsl_2026_reference_total": None,
                "medsl_2026_drift_pct": None,
                "max_block_weight_sum_err": 1.1e-16,
                "geometry_vintage": "2026_rdh_precinct",
                "source_name": "rdh_2026_gen_prec",
                "source_dataset_id": "61475",
                "source_license": "RDH Non-Commercial / VEST CC BY 4.0",
                "qa_status": "PASS",
                "qa_notes": "top_office=GOV; counties=67",
            }
        ]
    )


def _sample_block_weights_df(*, split_w1: float = 0.6, split_w2: float = 0.4) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "election_year": 2024,
                "State_Abbr": "PA",
                "county_fips_2020": "42101",
                "county_fips_2022": "42101",
                "precinct_id_canonical": "2024:PA:42101:P1",
                "block_geoid_2020": "421010001001001",
                "block_to_precinct_weight": split_w1,
                "precinct_to_block_vap_weight": 1.0,
                "is_straddling_block": True,
                "allocation_method": "nlcd_dasymetric",
                "weight_basis": "block_vap_2020_nlcd_dasymetric",
                "block_vap_2020": 500,
                "block_hvap_2020": 50,
                "block_bvap_2020": 150,
                "block_wvap_2020": 250,
                "block_avap_2020": 40,
                "block_hu_2020": 220,
                "precinct_vap_2020_total": 500.0 * split_w1,
                "das_small_area_risk_flag": False,
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
                "race_alone_or_in_comb_json": None,
            },
            {
                "election_year": 2024,
                "State_Abbr": "PA",
                "county_fips_2020": "42101",
                "county_fips_2022": "42101",
                "precinct_id_canonical": "2024:PA:42101:P2",
                "block_geoid_2020": "421010001001001",
                "block_to_precinct_weight": split_w2,
                "precinct_to_block_vap_weight": 1.0,
                "is_straddling_block": True,
                "allocation_method": "nlcd_dasymetric",
                "weight_basis": "block_vap_2020_nlcd_dasymetric",
                "block_vap_2020": 500,
                "block_hvap_2020": 50,
                "block_bvap_2020": 150,
                "block_wvap_2020": 250,
                "block_avap_2020": 40,
                "block_hu_2020": 220,
                "precinct_vap_2020_total": 500.0 * split_w2,
                "das_small_area_risk_flag": True,
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
                "race_alone_or_in_comb_json": None,
            },
        ]
    )


def test_odcs_contracts_parity_all_tables() -> None:
    c_rdh = build_rdh_expansion_odcs_contracts()
    c_das = build_das_bluedown_odcs_contracts()
    assert set(c_rdh) == {
        "precinct_2024_block_weights",
        "precinct_2024_expansion",
        "precinct_2024_expansion_qa",
        "precinct_2026_rdh",
        "precinct_2026_rdh_qa",
    }
    assert set(c_das) == {
        "census_rdo_2027_bef_cd120_sld26",
        "bluedown_2020_county_tract_diagnostics",
        "bluedown_2020_blocks",
        "das_ppmf_replicate_canary",
    }
    for contract in (*c_rdh.values(), *c_das.values()):
        assert contract["apiVersion"] == "v3.2.0"

    # Explicit caveats for AK cross-borough GATED, IN State=118 19-person AIAN leaf,
    # and partial coverage of bluedown_2020_blocks
    ak_cav = " ".join(RDH_DATASET_SPECS["precinct_2024_expansion"].caveats)
    assert "AK" in ak_cav and "precinct_2024_block_weights/state=AK.parquet" in ak_cav
    bd_cav = " ".join(DAS_DATASET_SPECS["bluedown_2020_county_tract_diagnostics"].caveats)
    assert "State=118" in bd_cav and "18141" in bd_cav and "19" in bd_cav
    blk_cav = " ".join(DAS_DATASET_SPECS["bluedown_2020_blocks"].caveats)
    assert "5,830,413" in blk_cav and "96.39%" in blk_cav


def test_precinct_2024_expansion_roundtrip_and_tamper_detection(tmp_path: Path) -> None:
    exp_path = tmp_path / "precinct_2024_expansion" / "state=PA.parquet"
    qa_path = tmp_path / "precinct_2024_expansion_qa.parquet"
    wt_path = tmp_path / "precinct_2024_block_weights" / "state=PA.parquet"

    write_precinct_2024_expansion(
        _sample_2024_expansion_df(),
        exp_path,
        source_urls=["https://redistrictingdatahub.org/wp-json/download/file/pa_2024_gen_prec.zip"],
    )
    write_precinct_2024_expansion_qa(
        _sample_2024_qa_df(),
        qa_path,
        source_urls=["https://redistrictingdatahub.org/wp-json/download/list"],
    )
    write_precinct_2024_block_weights(
        _sample_block_weights_df(),
        wt_path,
        source_urls=["https://redistrictingdatahub.org/wp-json/download/file/pa_2024_gen_prec.zip"],
    )

    loaded_exp = load_precinct_2024_expansion(tmp_path / "precinct_2024_expansion", state_abbr="PA")
    loaded_qa = load_precinct_2024_expansion_qa(qa_path)
    assert len(loaded_exp) == 2
    assert loaded_qa["qa_status"].iloc[0] == "PASS"

    # Staging runner copies verified tables cleanly
    staged = run_rdh_precinct_expansion(data_dir=tmp_path / "staged", source_dir=tmp_path)
    assert set(staged["tables"]) == {
        "precinct_2024_expansion",
        "precinct_2024_block_weights",
        "precinct_2024_expansion_qa",
    }

    # Tampering fails closed
    exp_path.write_bytes(exp_path.read_bytes() + b"corrupt")
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        load_precinct_2024_expansion(exp_path)


def test_strict_block_weight_tolerance_and_drift_gate_fail_closed(tmp_path: Path) -> None:
    ok_res = validate_strict_block_weights(_sample_block_weights_df(split_w1=0.6, split_w2=0.4))
    assert ok_res["ok"] is True
    assert float(ok_res["max_block_weight_sum_err"]) <= STRICT_BLOCK_WEIGHT_TOL

    bad_res = validate_strict_block_weights(
        _sample_block_weights_df(split_w1=0.6, split_w2=0.400001)
    )
    assert bad_res["ok"] is False

    # Out-of-bounds [+1.5, -0.5] summing to 1.0 MUST be rejected fail-closed
    signed_res = validate_strict_block_weights(
        _sample_block_weights_df(split_w1=1.5, split_w2=-0.5)
    )
    assert signed_res["ok"] is False
    assert signed_res["bounds_ok"] is False

    # NaN weight MUST be rejected fail-closed
    nan_df = _sample_block_weights_df(split_w1=1.0, split_w2=0.0)
    nan_df.loc[1, "block_to_precinct_weight"] = float("nan")
    nan_res = validate_strict_block_weights(nan_df)
    assert nan_res["ok"] is False
    assert nan_res["bounds_ok"] is False

    # Negative precinct_to_block_vap_weight MUST be rejected fail-closed
    neg_prec_df = _sample_block_weights_df(split_w1=0.6, split_w2=0.4)
    neg_prec_df.loc[0, "precinct_to_block_vap_weight"] = 1.5
    neg_prec_df.loc[1, "precinct_to_block_vap_weight"] = -0.5
    neg_prec_res = validate_strict_block_weights(neg_prec_df)
    assert neg_prec_res["ok"] is False
    assert neg_prec_res["bounds_ok"] is False

    # QA PASS row with drift > 0.50% must fail closed
    with pytest.raises(ValueError, match="0.50%"):
        write_precinct_2024_expansion_qa(
            _sample_2024_qa_df(qa_status="PASS", drift=0.55),
            tmp_path / "bad_qa.parquet",
            source_urls=["https://example.org/test"],
        )

    # WARN_DRIFT with drift > 0.50% is accepted honestly
    pq_ok, _, _ = write_precinct_2024_expansion_qa(
        _sample_2024_qa_df(qa_status="WARN_DRIFT", drift=0.85),
        tmp_path / "warn_qa.parquet",
        source_urls=["https://example.org/test"],
    )
    assert load_precinct_2024_expansion_qa(pq_ok)["qa_status"].iloc[0] == "WARN_DRIFT"

    # DRA v08 fallback vintage accepted; invalid vintage rejected
    write_precinct_2024_expansion(
        _sample_2024_expansion_df(geometry_vintage="2020_vtd_reaggregated"),
        tmp_path / "dra_vtd.parquet",
        source_urls=["https://example.org/dra"],
    )
    with pytest.raises(ValueError, match="invalid geometry_vintage"):
        write_precinct_2024_expansion(
            _sample_2024_expansion_df(geometry_vintage="bogus_vintage"),
            tmp_path / "bad_vint.parquet",
            source_urls=["https://example.org/bad"],
        )


def test_ct_planning_region_and_small_area_das_guards(tmp_path: Path) -> None:
    # Valid CT Planning Region with county_fips_2020=NULL passes
    write_precinct_2024_expansion(
        _sample_2024_expansion_df(state_abbr="CT", county_fips_2020=None, county_fips_2022="09110"),
        tmp_path / "ct_ok.parquet",
        source_urls=["https://example.org/ct"],
    )
    # Legacy CT county_fips_2022 fails closed
    with pytest.raises(ValueError, match="Planning-Region"):
        write_precinct_2024_expansion(
            _sample_2024_expansion_df(
                state_abbr="CT", county_fips_2020=None, county_fips_2022="09001"
            ),
            tmp_path / "ct_bad_f22.parquet",
            source_urls=["https://example.org/ct"],
        )
    # Non-null county_fips_2020 for CT fails closed
    with pytest.raises(ValueError, match="county_fips_2020=NULL"):
        write_precinct_2024_expansion(
            _sample_2024_expansion_df(
                state_abbr="CT", county_fips_2020="09001", county_fips_2022="09110"
            ),
            tmp_path / "ct_bad_f20.parquet",
            source_urls=["https://example.org/ct"],
        )
    # Small-area VAP < 250 without das_small_area_risk_flag=True fails closed
    with pytest.raises(ValueError, match="das_small_area_risk_flag"):
        write_precinct_2024_expansion(
            _sample_2024_expansion_df(vap=120.0, das_flag=False),
            tmp_path / "small_vap_bad.parquet",
            source_urls=["https://example.org/vap"],
        )


def test_precinct_2026_roundtrip_and_cycle_guard(tmp_path: Path) -> None:
    p26 = tmp_path / "precinct_2026_rdh" / "state=FL.parquet"
    q26 = tmp_path / "precinct_2026_rdh_qa.parquet"
    write_precinct_2026_rdh(
        _sample_2026_df(cycle=2026),
        p26,
        source_urls=["https://redistrictingdatahub.org/wp-json/download/file/fl_2026_gen_prec.zip"],
    )
    write_precinct_2026_rdh_qa(
        _sample_2026_qa_df(),
        q26,
        source_urls=["https://redistrictingdatahub.org/wp-json/download/list"],
    )
    df26 = load_precinct_2026_rdh(tmp_path / "precinct_2026_rdh", state_abbr="FL")
    qa26 = load_precinct_2026_rdh_qa(q26)
    assert int(df26["cycle"].iloc[0]) == 2026
    assert int(qa26["county_count_observed"].iloc[0]) == 67

    with pytest.raises(ValueError, match="2026"):
        write_precinct_2026_rdh(
            _sample_2026_df(cycle=2024),
            tmp_path / "bad_cycle.parquet",
            source_urls=["https://example.org/2024"],
        )


def test_bef_bluedown_and_ppmf_roundtrip_and_guards(tmp_path: Path) -> None:
    bef_df = pd.DataFrame(
        [
            {
                "block_geoid_2020": "100010401001000",
                "state_fips": "10",
                "State_Abbr": "DE",
                "county_fips_2020": "10001",
                "cd120_geoid": "1000",
                "sldl26_geoid": "10028",
                "sldu26_geoid": "10014",
                "bef_release_year": 2027,
            }
        ]
    )
    bd_df = pd.DataFrame(
        [
            {
                "geo_level": "county",
                "geo_id_2020": "10001",
                "state_fips": "10",
                "State_Abbr": "DE",
                "county_fips_2020": "10001",
                "has_aian_subtree": False,
                "bluedown_pop_total": 181851,
                "bluedown_vap_total": 141200,
                "bluedown_hvap": 9400,
                "bluedown_wvap_nh": 88500,
                "bluedown_bvap_nh": 34200,
                "bluedown_aianvap_nh": 750,
                "bluedown_avap_nh": 3600,
                "bluedown_nhpivap_nh": 80,
                "bluedown_oth_multi_vap_nh": 4670,
                "bluedown_hvap_share": 9400 / 141200,
                "bluedown_bvap_share": 34200 / 141200,
                "bluedown_wvap_share": 88500 / 141200,
                "bluedown_avap_share": 3600 / 141200,
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
                "source_doi": BLUEDOWN_DATAVERSE_DOI,
                "source_license": "CC0-1.0",
            }
        ]
    )
    ppmf_df = pd.DataFrame(
        [
            {
                "State_Abbr": "DE",
                "state_fips": "10",
                "geo_level": "county",
                "geo_id": "10001",
                "county_fips_2022": "10001",
                "n_replicates": 10,
                "pl94_vap_official": 141200.0,
                "ppmf_vap_mean": 141204.2,
                "ppmf_vap_bias": 4.2,
                "ppmf_vap_se": 14.8,
                "ppmf_vap_rmse": 15.3,
                "ppmf_vap_ci90_low": 141174.8,
                "ppmf_vap_ci90_high": 141225.2,
                "ppmf_vap_ci90_width": 50.4,
                "ppmf_vap_ci90_rel_width_pct": 0.0357,
                "ppmf_hvap_share_mean": 0.0666,
                "ppmf_hvap_share_se": 0.0002,
                "ppmf_hvap_share_ci90_width_pp": 0.065,
                "ppmf_bvap_share_mean": 0.2422,
                "ppmf_bvap_share_se": 0.0003,
                "ppmf_bvap_share_ci90_width_pp": 0.098,
                "ppmf_wvap_share_mean": 0.6268,
                "ppmf_wvap_share_se": 0.0003,
                "ppmf_wvap_share_ci90_width_pp": 0.099,
                "ppmf_avap_share_mean": 0.0255,
                "ppmf_avap_share_se": 0.0001,
                "ppmf_avap_share_ci90_width_pp": 0.033,
                "parametric_das_vap_se": 21.0,
                "das_small_area_risk_flag": False,
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
            }
        ]
    )

    bef_p = tmp_path / "census_rdo_2027_bef_cd120_sld26.parquet"
    bd_p = tmp_path / "bluedown_2020_county_tract_diagnostics.parquet"
    ppmf_p = tmp_path / "das_ppmf_replicate_canary.parquet"

    write_census_rdo_2027_bef(bef_df, bef_p, source_urls=["https://www2.census.gov/cd120.zip"])
    write_bluedown_diagnostics(bd_df, bd_p, source_urls=["https://dataverse.harvard.edu/14430795"])
    write_das_ppmf_replicate_canary(
        ppmf_df, ppmf_p, source_urls=["https://uscb-2020-product-releases.s3.amazonaws.com/rep1"]
    )

    assert len(load_census_rdo_2027_bef(bef_p)) == 1
    assert len(load_bluedown_diagnostics(bd_p)) == 1
    assert len(load_das_ppmf_replicate_canary(ppmf_p)) == 1

    staged = run_das_bluedown_crosswalk(data_dir=tmp_path / "staged", source_dir=tmp_path)
    assert set(staged["tables"]) == {
        "census_rdo_2027_bef_cd120_sld26",
        "bluedown_2020_county_tract_diagnostics",
        "das_ppmf_replicate_canary",
    }

    # Invalid 14-digit block GEOID fails closed
    bad_bef = bef_df.copy()
    bad_bef["block_geoid_2020"] = "10001040100100"
    with pytest.raises(ValueError, match="length 15"):
        write_census_rdo_2027_bef(
            bad_bef, tmp_path / "bad_bef.parquet", source_urls=["https://example.org"]
        )

    # BlueDown VAP > Pop fails closed
    bad_bd = bd_df.copy()
    bad_bd["bluedown_vap_total"] = 999999
    with pytest.raises(ValueError, match="exceeds"):
        write_bluedown_diagnostics(
            bad_bd, tmp_path / "bad_bd.parquet", source_urls=["https://example.org"]
        )

    # PPMF n_replicates < 2 fails closed
    bad_ppmf = ppmf_df.copy()
    bad_ppmf["n_replicates"] = 1
    with pytest.raises(ValueError, match=">= 2"):
        write_das_ppmf_replicate_canary(
            bad_ppmf, tmp_path / "bad_ppmf.parquet", source_urls=["https://example.org"]
        )


def test_bluedown_blocks_hierarchy_and_zero_vap_null_guards(tmp_path: Path) -> None:
    blk_df = pd.DataFrame(
        [
            {
                "block_geoid_2020": "100010401001000",
                "state_fips": "10",
                "bluedown_pop_total": 120,
                "bluedown_vap_total": 90,
                "bluedown_hvap": 10,
                "bluedown_wvap_nh": 60,
                "bluedown_bvap_nh": 15,
                "bluedown_avap_nh": 5,
            }
        ]
    )
    blk_p = tmp_path / "bluedown_2020_blocks.parquet"
    write_bluedown_blocks(blk_df, blk_p, source_urls=["https://dataverse.harvard.edu/14430795"])
    loaded_blk = load_bluedown_blocks(blk_p)
    assert len(loaded_blk) == 1

    # Duplicate block_geoid_2020 rejected
    with pytest.raises(ValueError, match="duplicate"):
        write_bluedown_blocks(
            pd.concat([blk_df, blk_df], ignore_index=True),
            tmp_path / "dup_blk.parquet",
            source_urls=["https://example.org"],
        )

    # Zero-VAP BlueDown row must emit NULL shares (not 0.0)
    zero_vap_ok = pd.DataFrame(
        [
            {
                "geo_level": "tract",
                "geo_id_2020": "04019980002",
                "state_fips": "04",
                "State_Abbr": "AZ",
                "county_fips_2020": "04019",
                "has_aian_subtree": False,
                "bluedown_pop_total": 0,
                "bluedown_vap_total": 0,
                "bluedown_hvap": 0,
                "bluedown_wvap_nh": 0,
                "bluedown_bvap_nh": 0,
                "bluedown_aianvap_nh": 0,
                "bluedown_avap_nh": 0,
                "bluedown_nhpivap_nh": 0,
                "bluedown_oth_multi_vap_nh": 0,
                "bluedown_hvap_share": None,
                "bluedown_bvap_share": None,
                "bluedown_wvap_share": None,
                "bluedown_avap_share": None,
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
                "source_doi": BLUEDOWN_DATAVERSE_DOI,
                "source_license": "CC0-1.0",
            }
        ]
    )
    write_bluedown_diagnostics(
        zero_vap_ok, tmp_path / "zv_ok.parquet", source_urls=["https://example.org"]
    )

    zero_vap_bad = zero_vap_ok.copy()
    zero_vap_bad["bluedown_hvap_share"] = 0.0
    with pytest.raises(ValueError, match="NULL"):
        write_bluedown_diagnostics(
            zero_vap_bad, tmp_path / "zv_bad.parquet", source_urls=["https://example.org"]
        )

    # County vs tract hierarchy mismatch fails closed
    cnty_rec = zero_vap_ok.iloc[0].to_dict()
    cnty_rec.update(
        {
            "geo_level": "county",
            "geo_id_2020": "04019",
            "bluedown_pop_total": 500,
            "bluedown_vap_total": 400,
            "bluedown_hvap_share": 0.25,
            "bluedown_bvap_share": 0.05,
            "bluedown_wvap_share": 0.65,
            "bluedown_avap_share": 0.05,
        }
    )
    mismatch_df = pd.DataFrame([cnty_rec, zero_vap_ok.iloc[0].to_dict()])
    with pytest.raises(ValueError, match="hierarchy mismatch"):
        write_bluedown_diagnostics(
            mismatch_df, tmp_path / "hier_bad.parquet", source_urls=["https://example.org"]
        )


def test_primary_key_uniqueness_and_2026_invariants_fail_closed(tmp_path: Path) -> None:
    # 1. precinct_2024_expansion duplicate PK & null PK
    df24 = _sample_2024_expansion_df()
    with pytest.raises(ValueError, match="duplicate"):
        write_precinct_2024_expansion(
            pd.concat([df24, df24.iloc[[0]]], ignore_index=True),
            tmp_path / "dup24.parquet",
            source_urls=["https://example.org"],
        )
    null24 = df24.copy()
    null24.loc[0, "precinct_raw"] = None
    with pytest.raises(ValueError, match="null values"):
        write_precinct_2024_expansion(
            null24, tmp_path / "null24.parquet", source_urls=["https://example.org"]
        )

    # 2. precinct_2024_expansion_qa duplicate PK
    qa24 = _sample_2024_qa_df()
    with pytest.raises(ValueError, match="duplicate"):
        write_precinct_2024_expansion_qa(
            pd.concat([qa24, qa24], ignore_index=True),
            tmp_path / "dup24qa.parquet",
            source_urls=["https://example.org"],
        )

    # 3. precinct_2026_rdh duplicate PK, invalid vintage, invalid race, small-area VAP flag
    df26 = _sample_2026_df()
    with pytest.raises(ValueError, match="duplicate"):
        write_precinct_2026_rdh(
            pd.concat([df26, df26], ignore_index=True),
            tmp_path / "dup26.parquet",
            source_urls=["https://example.org"],
        )
    bad_vint26 = df26.copy()
    bad_vint26["geometry_vintage"] = "bogus_2026"
    with pytest.raises(ValueError, match="invalid geometry_vintage"):
        write_precinct_2026_rdh(
            bad_vint26, tmp_path / "bad_vint26.parquet", source_urls=["https://example.org"]
        )
    bad_race26 = df26.copy()
    bad_race26["race_taxonomy_vintage"] = "bogus_race"
    with pytest.raises(ValueError, match="invalid race_taxonomy_vintage"):
        write_precinct_2026_rdh(
            bad_race26, tmp_path / "bad_race26.parquet", source_urls=["https://example.org"]
        )
    bad_vap26 = df26.copy()
    bad_vap26["vap_2020_est"] = 100.0
    bad_vap26["das_small_area_risk_flag"] = False
    with pytest.raises(ValueError, match="das_small_area_risk_flag"):
        write_precinct_2026_rdh(
            bad_vap26, tmp_path / "bad_vap26.parquet", source_urls=["https://example.org"]
        )

    # 4. precinct_2026_rdh_qa duplicate PK & null required columns
    qa26 = _sample_2026_qa_df()
    with pytest.raises(ValueError, match="duplicate"):
        write_precinct_2026_rdh_qa(
            pd.concat([qa26, qa26], ignore_index=True),
            tmp_path / "dup26qa.parquet",
            source_urls=["https://example.org"],
        )
    for null_col in ("State_Abbr", "state_fips", "qa_status"):
        bad_q26 = qa26.copy()
        bad_q26[null_col] = None
        with pytest.raises(ValueError, match="null values"):
            write_precinct_2026_rdh_qa(
                bad_q26,
                tmp_path / f"null26qa_{null_col}.parquet",
                source_urls=["https://example.org"],
            )

    # 5. BEF, BlueDown diagnostics, PPMF duplicate PKs
    bef_row = pd.DataFrame(
        [
            {
                "block_geoid_2020": "100010401001000",
                "state_fips": "10",
                "State_Abbr": "DE",
                "county_fips_2020": "10001",
                "cd120_geoid": "1000",
                "sldl26_geoid": "10028",
                "sldu26_geoid": "10014",
                "bef_release_year": 2027,
            }
        ]
    )
    with pytest.raises(ValueError, match="duplicate"):
        write_census_rdo_2027_bef(
            pd.concat([bef_row, bef_row], ignore_index=True),
            tmp_path / "dup_bef.parquet",
            source_urls=["https://example.org"],
        )

    bd_row = pd.DataFrame(
        [
            {
                "geo_level": "county",
                "geo_id_2020": "10001",
                "state_fips": "10",
                "State_Abbr": "DE",
                "county_fips_2020": "10001",
                "has_aian_subtree": False,
                "bluedown_pop_total": 1000,
                "bluedown_vap_total": 800,
                "bluedown_hvap": 100,
                "bluedown_wvap_nh": 500,
                "bluedown_bvap_nh": 150,
                "bluedown_aianvap_nh": 10,
                "bluedown_avap_nh": 20,
                "bluedown_nhpivap_nh": 5,
                "bluedown_oth_multi_vap_nh": 15,
                "bluedown_hvap_share": 0.125,
                "bluedown_bvap_share": 0.1875,
                "bluedown_wvap_share": 0.625,
                "bluedown_avap_share": 0.025,
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
                "source_doi": BLUEDOWN_DATAVERSE_DOI,
                "source_license": "CC0-1.0",
            }
        ]
    )
    with pytest.raises(ValueError, match="duplicate"):
        write_bluedown_diagnostics(
            pd.concat([bd_row, bd_row], ignore_index=True),
            tmp_path / "dup_bd.parquet",
            source_urls=["https://example.org"],
        )

    ppmf_row = pd.DataFrame(
        [
            {
                "State_Abbr": "DE",
                "state_fips": "10",
                "geo_level": "county",
                "geo_id": "10001",
                "county_fips_2022": "10001",
                "n_replicates": 10,
                "pl94_vap_official": 141200.0,
                "ppmf_vap_mean": 141204.2,
                "ppmf_vap_bias": 4.2,
                "ppmf_vap_se": 14.8,
                "ppmf_vap_rmse": 15.3,
                "ppmf_vap_ci90_low": 141174.8,
                "ppmf_vap_ci90_high": 141225.2,
                "ppmf_vap_ci90_width": 50.4,
                "ppmf_vap_ci90_rel_width_pct": 0.0357,
                "ppmf_hvap_share_mean": 0.0666,
                "ppmf_hvap_share_se": 0.0002,
                "ppmf_hvap_share_ci90_width_pp": 0.065,
                "ppmf_bvap_share_mean": 0.2422,
                "ppmf_bvap_share_se": 0.0003,
                "ppmf_bvap_share_ci90_width_pp": 0.098,
                "ppmf_wvap_share_mean": 0.6268,
                "ppmf_wvap_share_se": 0.0003,
                "ppmf_wvap_share_ci90_width_pp": 0.099,
                "ppmf_avap_share_mean": 0.0255,
                "ppmf_avap_share_se": 0.0001,
                "ppmf_avap_share_ci90_width_pp": 0.033,
                "parametric_das_vap_se": 21.0,
                "das_small_area_risk_flag": False,
                "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
            }
        ]
    )
    with pytest.raises(ValueError, match="duplicate"):
        write_das_ppmf_replicate_canary(
            pd.concat([ppmf_row, ppmf_row], ignore_index=True),
            tmp_path / "dup_ppmf.parquet",
            source_urls=["https://example.org"],
        )


def test_alaska_gated_cross_borough_guard_and_warning(tmp_path: Path) -> None:
    ak_path = tmp_path / "precinct_2024_expansion" / "state=AK.parquet"
    write_precinct_2024_expansion(
        _sample_2024_expansion_df(
            state_abbr="AK", county_fips_2020="02020", county_fips_2022="02020"
        ),
        ak_path,
        source_urls=["https://redistrictingdatahub.org/wp-json/download/file/ak_2024_gen_prec.zip"],
    )
    # allow_gated=False fails closed naming AK & block weights table
    with pytest.raises(ValueError, match="precinct_2024_block_weights/state=AK.parquet"):
        load_precinct_2024_expansion(ak_path, allow_gated=False)

    # allow_gated=True loads with an explicit warning
    warnings_seen: list[str] = []
    sink_id = logger.add(lambda msg: warnings_seen.append(str(msg)), level="WARNING")
    try:
        loaded = load_precinct_2024_expansion(ak_path, allow_gated=True)
    finally:
        logger.remove(sink_id)
    assert len(loaded) == 2
    assert any("AK" in w and "40 House Districts" in w for w in warnings_seen)


def test_g26_column_regex_no_lazy_party_swap() -> None:
    # Regression tests for MAJOR-5 lazy-quantifier party-swap bug
    assert parse_g26_contest_column("G26AUDRSMIT") == ("AUD", "R", "SMIT")
    assert parse_g26_contest_column("G26ATGRJONE") == ("ATG", "R", "JONE")
    assert parse_g26_contest_column("G26LTGDDOE") == ("LTG", "D", "DOE")
    assert parse_g26_contest_column("G26SUPRLEE") == ("SUP", "R", "LEE")
    assert parse_g26_contest_column("G26AGRRBOB") == ("AGR", "R", "BOB")
    assert parse_g26_contest_column("G26GOVDJANE") == ("GOV", "D", "JANE")
    assert parse_g26_contest_column("G26USSRMILL") == ("USS", "R", "MILL")
    assert parse_g26_contest_column("G26CON01RDOE") == ("CON01", "R", "DOE")
    assert parse_g26_contest_column("G26CONRDOE") == ("CON", "R", "DOE")
    assert parse_g26_contest_column("G26SLDL012DABC") == ("SLDL012", "D", "ABC")
    assert parse_g26_contest_column("GEOID20") is None


def test_w7b_owned_files_hygiene_no_dashes_or_host_paths() -> None:
    owned_paths = [
        REPO_ROOT / "companions/crosswalks/rdh_precinct_expansion.py",
        REPO_ROOT / "companions/crosswalks/das_bluedown_crosswalk.py",
        *sorted((REPO_ROOT / "scripts/dreams/precinct_rdh").glob("*.py")),
    ]
    host_prefixes = ("/" + "Users/", "/" + "home/")
    for path in owned_paths:
        text = path.read_text(encoding="utf-8")
        assert "\u2014" not in text, f"Em-dash found in {path.name}"
        assert "\u2013" not in text, f"En-dash found in {path.name}"
        for pfx in host_prefixes:
            assert pfx not in text, f"Host path prefix {pfx!r} found in {path.name}"


def test_precinct_2024_expansion_enforces_unique_canonical_key(tmp_path: Path) -> None:
    """Duplicate or null alternate unique_keys (election_year, precinct_id_canonical) fail."""
    df_dup = _sample_2024_expansion_df()
    # Keep PK (election_year, State_Abbr, county_fips_2022, precinct_raw) distinct while colliding
    # on alternate unique_key (election_year, precinct_id_canonical).
    df_dup.loc[1, "precinct_id_canonical"] = df_dup.loc[0, "precinct_id_canonical"]
    with pytest.raises(ValueError, match="unique_key=.*duplicate"):
        write_precinct_2024_expansion(
            df_dup, tmp_path / "dup_uk.parquet", source_urls=["https://example.org"]
        )

    df_null = _sample_2024_expansion_df()
    df_null.loc[0, "precinct_id_canonical"] = None
    with pytest.raises(ValueError, match="null values in required column 'precinct_id_canonical'"):
        write_precinct_2024_expansion(
            df_null, tmp_path / "null_uk.parquet", source_urls=["https://example.org"]
        )


def test_build_rdh_2024_quarantines_null_county_to_state_sentinel() -> None:
    """Positive-vote null-county rows quarantine to {st_fips}000, never sorted(valid_fips)[0]."""
    import ast

    script_path = REPO_ROOT / "scripts/dreams/precinct_rdh/build_rdh_2024_expansion.py"
    src = script_path.read_text(encoding="utf-8")
    assert "sorted(valid_fips)[0]" not in src

    tree = ast.parse(src, filename=str(script_path))
    fn_node = next(
        node
        for node in tree.body
        if isinstance(node, ast.FunctionDef) and node.name == "_quarantine_unresolvable_county_rows"
    )
    mod = ast.Module(body=[fn_node], type_ignores=[])
    ns: dict[str, object] = {"pd": pd, "logger": logger}
    exec(compile(mod, str(script_path), "exec"), ns)
    quarantine_fn = ns["_quarantine_unresolvable_county_rows"]
    assert callable(quarantine_fn)

    df = pd.DataFrame(
        [
            {
                "county_fips_2022": "42001",
                "precinct_raw": "ADAMS 01",
                "votes_pres_total": 500.0,
                "geometry": "POLY_ADAMS",
                "is_geographic_precinct": True,
                "non_geo_bucket_reason": None,
            },
            {
                "county_fips_2022": None,
                "precinct_raw": "STATEWIDE ABSENTEE",
                "votes_pres_total": 125.0,
                "geometry": "POLY_BAD",
                "is_geographic_precinct": True,
                "non_geo_bucket_reason": None,
            },
            {
                "county_fips_2022": None,
                "precinct_raw": "EMPTY ADMIN",
                "votes_pres_total": 0.0,
                "geometry": None,
                "is_geographic_precinct": False,
                "non_geo_bucket_reason": "empty",
            },
        ]
    )
    out = quarantine_fn(df, state_abbr="PA", state_fips="42")
    assert len(out) == 2
    assert out["county_fips_2022"].tolist() == ["42001", "42000"]
    assert out.loc[0, "geometry"] == "POLY_ADAMS"
    assert pd.isna(out.loc[1, "geometry"])
    assert bool(out.loc[0, "is_geographic_precinct"]) is True
    assert bool(out.loc[1, "is_geographic_precinct"]) is False
    assert str(out.loc[1, "non_geo_bucket_reason"]) == "unassigned_county_quarantined"
    assert out.loc[1, "precinct_raw"] == "UNASSIGNED_COUNTY__STATEWIDE ABSENTEE"
    assert float(out.loc[0, "votes_pres_total"]) == 500.0
    assert float(out.loc[1, "votes_pres_total"]) == 125.0

    # CT must fail closed instead of assigning 09000.
    ct_df = pd.DataFrame(
        [
            {
                "county_fips_2022": None,
                "precinct_raw": "UNMAPPED",
                "votes_pres_total": 10.0,
                "geometry": None,
            }
        ]
    )
    with pytest.raises(ValueError, match="Planning Regions 09110-09190"):
        quarantine_fn(ct_df, state_abbr="CT", state_fips="09")


def test_sentinel_000_county_quarantine_contract_and_ddk_quality(tmp_path: Path) -> None:
    """Quarantined *000 sentinels pass scoped FK and precinct-sentinel-county-non-geo-only."""
    from companions.common import write_parquet_with_receipt
    from companions.crosswalks._precinct_2024_unify import unify_precinct_2024_spine
    from companions.crosswalks.rdh_precinct_expansion import (
        PRECINCT_2024_EXPANSION_SCHEMA,
        PRECINCT_BLOCK_WEIGHTS_2024_SCHEMA,
        write_precinct_2024_expansion_qa,
    )
    from companions.ddk_quality import evaluate_catalog_quality
    from companions.dimensions import build_dim_state
    from companions.odcs import emit_catalog_odcs_contracts
    from eavs.io import apply_arrow_schema, write_parquet_atomic

    w6_dir = tmp_path / "w6"
    w7_dir = tmp_path / "w7"
    out_dir = tmp_path / "unified"
    odcs_dir = tmp_path / "odcs"
    w6_dir.mkdir(parents=True)
    (w7_dir / "precinct_2024_expansion").mkdir(parents=True)
    (w7_dir / "precinct_2024_block_weights").mkdir(parents=True)

    # Geo precinct + quarantined 42000 sentinel row (county_fips_2020=NULL, non-geo)
    xw = apply_arrow_schema(
        pd.DataFrame(
            [
                {
                    "election_year": 2024,
                    "State_Abbr": "PA",
                    "county_fips_2020": "42001",
                    "county_fips_2022": "42001",
                    "precinct_raw": "ADAMS 01",
                    "precinct_id_canonical": "2024:PA:42001:ADAMS01",
                    "is_geographic_precinct": True,
                    "non_geo_bucket_reason": None,
                    "gis_match_status": "matched_polygon",
                    "geometry_vintage": "2024_rdh_precinct",
                    "source_name": "rdh_2024_gen_prec",
                    "source_dataset_id": "61181",
                    "source_license": "RDH",
                    "votes_pres_dem": 200.0,
                    "votes_pres_rep": 300.0,
                    "votes_pres_other": 0.0,
                    "votes_pres_total": 500.0,
                    "votes_geographic_only": 500.0,
                    "votes_non_geo_quarantined": 0.0,
                    "votes_mode_reallocated": 0.0,
                    "vap_2020_est": 1000.0,
                    "das_small_area_risk_flag": False,
                    "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
                    "weight_basis": WEIGHT_BASIS_BLOCK_VAP_EXACT,
                    "n_blocks_2020": 1,
                    "block_weight_sum_max_err": 0.0,
                },
                {
                    "election_year": 2024,
                    "State_Abbr": "PA",
                    "county_fips_2020": None,
                    "county_fips_2022": "42000",
                    "precinct_raw": "UNASSIGNED_COUNTY__ADMIN",
                    "precinct_id_canonical": "2024:PA:42000:UNASSIGNED",
                    "is_geographic_precinct": False,
                    "non_geo_bucket_reason": "unassigned_county_quarantined",
                    "gis_match_status": "unassigned_non_geo_quarantined",
                    "geometry_vintage": "2024_rdh_precinct",
                    "source_name": "rdh_2024_gen_prec",
                    "source_dataset_id": "61181",
                    "source_license": "RDH",
                    "votes_pres_dem": 50.0,
                    "votes_pres_rep": 75.0,
                    "votes_pres_other": 0.0,
                    "votes_pres_total": 125.0,
                    "votes_geographic_only": 0.0,
                    "votes_non_geo_quarantined": 125.0,
                    "votes_mode_reallocated": 0.0,
                    "vap_2020_est": 0.0,
                    "das_small_area_risk_flag": True,
                    "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
                    "weight_basis": WEIGHT_BASIS_BLOCK_VAP_EXACT,
                    "n_blocks_2020": 0,
                    "block_weight_sum_max_err": 0.0,
                },
            ]
        ),
        PRECINCT_2024_EXPANSION_SCHEMA,
    )
    write_parquet_with_receipt(
        xw,
        w7_dir / "precinct_2024_expansion" / "state=PA.parquet",
        source_urls=["https://example.org/"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    bw = apply_arrow_schema(
        pd.DataFrame(
            [
                {
                    "election_year": 2024,
                    "State_Abbr": "PA",
                    "county_fips_2020": "42001",
                    "county_fips_2022": "42001",
                    "precinct_id_canonical": "2024:PA:42001:ADAMS01",
                    "block_geoid_2020": "420010301011000",
                    "block_to_precinct_weight": 1.0,
                    "precinct_to_block_vap_weight": 1.0,
                    "is_straddling_block": False,
                    "allocation_method": "exact_containment",
                    "weight_basis": WEIGHT_BASIS_BLOCK_VAP_EXACT,
                    "block_vap_2020": 1000.0,
                    "block_hu_2020": 400.0,
                    "precinct_vap_2020_total": 1000.0,
                    "das_small_area_risk_flag": False,
                    "race_taxonomy_vintage": RACE_TAXONOMY_VINTAGE_OMB_1997,
                }
            ]
        ),
        PRECINCT_BLOCK_WEIGHTS_2024_SCHEMA,
    )
    write_parquet_with_receipt(
        bw,
        w7_dir / "precinct_2024_block_weights" / "state=PA.parquet",
        source_urls=["https://example.org/"],
        entity_grain="voter_aggregate",
        tier="C",
    )
    write_precinct_2024_expansion_qa(
        pd.DataFrame(
            [
                {
                    "election_year": 2024,
                    "State_Abbr": "PA",
                    "state_fips": "42",
                    "polygon_count": 1,
                    "precinct_row_count": 2,
                    "block_crosswalk_count": 1,
                    "county_count_observed": 1,
                    "county_count_reference": 1,
                    "votes_pres_total_observed": 625.0,
                    "votes_pres_total_reference": 625.0,
                    "state_vote_drift_pct": 0.0,
                    "max_county_drift_pct": 0.0,
                    "median_county_drift_pct": 0.0,
                    "max_block_weight_sum_err": 0.0,
                    "max_precinct_weight_sum_err": 0.0,
                    "benchmark_source": "medsl",
                    "geometry_vintage": "2024_rdh_precinct",
                    "source_name": "rdh_2024_gen_prec",
                    "source_dataset_id": "61181",
                    "source_license": "RDH",
                    "qa_status": "PASS",
                    "qa_notes": "",
                }
            ]
        ),
        w7_dir / "precinct_2024_expansion_qa.parquet",
        source_urls=["https://example.org/"],
    )
    dim_pq = out_dir / "enriched" / "dim_county_2022.parquet"
    write_parquet_atomic(
        pd.DataFrame(
            [
                {
                    "State_Abbr": "PA",
                    "state_fips": "42",
                    "county_fips_2022": "42001",
                    "county_name": "Adams County",
                    "is_ct_planning_region": False,
                    "is_statistical_county_rollup": False,
                    "eavs_reporting_grain": "county",
                }
            ]
        ),
        dim_pq,
    )
    write_parquet_atomic(
        build_dim_state(),
        out_dir / "enriched" / "dim_state.parquet",
    )
    spine_dir = out_dir / "external" / "companions_local" / "crosswalks"
    unify_precinct_2024_spine(
        w6_dir=w6_dir,
        w7b_dir=w7_dir,
        out_dir=spine_dir,
        dim_county_parquet=dim_pq,
        states=["PA"],
        verify_inputs=True,
        write_odcs=True,
    )
    emit_catalog_odcs_contracts(
        out_dir,
        out_dir=odcs_dir,
        include_tiers=("tier_a", "tier_c"),
        strict_quality_columns=True,
    )
    engine = _require_ddk_and_duckdb()
    rep = evaluate_catalog_quality(
        odcs_dir,
        data_dir=out_dir,
        include_join_metrics=True,
        engine=engine,
    )
    assert rep["decision"] == "passed", rep
    assert rep.get("summary", {}).get("orphan_violations", 0) == 0
