"""Unit tests for direct VCU-to-CD block-VAP weights and generalized Manski aggregation."""

from __future__ import annotations

import pandas as pd
import pytest

from companions.crosswalks.cd_sld_manski import (
    MANSKI_AGG_SCHEMA,
    MANSKI_GEO_AGG_SCHEMA,
    VCU_CD_VAP_WEIGHTS_SCHEMA,
    WEIGHT_BASIS_VCU_BLOCK_VAP_2020,
    aggregate_county_to_cd_manski,
    aggregate_geo_to_cd_manski,
    build_vcu_cd_vap_weights,
)


def _sample_dim_vcu() -> pd.DataFrame:
    return pd.DataFrame(
        [
            # MA Middlesex (25017): one unsplit town in MA-03, one split across MA-03/MA-05
            {
                "canonical_geo_id": "2501737000",
                "State_Abbr": "MA",
                "Jurisdiction_Name": "LOWELL CITY",
                "county_fips_2022": "25017",
                "cousub_geoid_10": "2501737000",
                "geo_resolution": "municipality_single_county",
                "is_multi_county_vcu": False,
                "is_sub_county_vcu": True,
            },
            {
                "canonical_geo_id": "2501715060",
                "State_Abbr": "MA",
                "Jurisdiction_Name": "CONCORD TOWN",
                "county_fips_2022": "25017",
                "cousub_geoid_10": "2501715060",
                "geo_resolution": "municipality_single_county",
                "is_multi_county_vcu": False,
                "is_sub_county_vcu": True,
            },
            {
                "canonical_geo_id": "2500937995",
                "State_Abbr": "MA",
                "Jurisdiction_Name": "MANCHESTER-BY-THE-SEA T",
                "county_fips_2022": "25009",
                "cousub_geoid_10": "2500937995",
                "geo_resolution": "municipality_single_county",
                "is_multi_county_vcu": False,
                "is_sub_county_vcu": True,
            },
            {
                "canonical_geo_id": "2500346225",
                "State_Abbr": "MA",
                "Jurisdiction_Name": "NORTH ADAMS CITY",
                "county_fips_2022": "25003",
                "cousub_geoid_10": "2500346225",
                "geo_resolution": "municipality_single_county",
                "is_multi_county_vcu": False,
                "is_sub_county_vcu": True,
            },
            # CT: Waterford in Planning Region 09180
            {
                "canonical_geo_id": "0901180280",
                "State_Abbr": "CT",
                "Jurisdiction_Name": "WATERFORD TOWN",
                "county_fips_2022": "09180",
                "cousub_geoid_10": "0901180280",
                "geo_resolution": "municipality_single_county",
                "is_multi_county_vcu": False,
                "is_sub_county_vcu": True,
            },
            # NH: town + ward
            {
                "canonical_geo_id": "3300140180",
                "State_Abbr": "NH",
                "Jurisdiction_Name": "LACONIA 01",
                "county_fips_2022": "33001",
                "cousub_geoid_10": "3300140180",
                "geo_resolution": "municipality_single_county",
                "is_multi_county_vcu": False,
                "is_sub_county_vcu": True,
            },
            {
                "canonical_geo_id": "3300327540",
                "State_Abbr": "NH",
                "Jurisdiction_Name": "FREEDOM 00",
                "county_fips_2022": "33003",
                "cousub_geoid_10": "3300327540",
                "geo_resolution": "municipality_single_county",
                "is_multi_county_vcu": False,
                "is_sub_county_vcu": True,
            },
            # RI: Westerly
            {
                "canonical_geo_id": "4400977000",
                "State_Abbr": "RI",
                "Jurisdiction_Name": "WESTERLY TOWN",
                "county_fips_2022": "44009",
                "cousub_geoid_10": "4400977000",
                "geo_resolution": "municipality_single_county",
                "is_multi_county_vcu": False,
                "is_sub_county_vcu": True,
            },
            # ME: Kennebec (23011) Benton (ME-01) & Augusta (ME-02) + Aroostook (23003) unsplit
            {
                "canonical_geo_id": "2301104475",
                "State_Abbr": "ME",
                "Jurisdiction_Name": "BENTON",
                "county_fips_2022": "23011",
                "cousub_geoid_10": "2301104475",
                "geo_resolution": "municipality_single_county",
                "is_multi_county_vcu": False,
                "is_sub_county_vcu": True,
            },
            {
                "canonical_geo_id": "2301102100",
                "State_Abbr": "ME",
                "Jurisdiction_Name": "AUGUSTA",
                "county_fips_2022": "23011",
                "cousub_geoid_10": "2301102100",
                "geo_resolution": "municipality_single_county",
                "is_multi_county_vcu": False,
                "is_sub_county_vcu": True,
            },
            # WI: single-county town + multi-county city spanning 2 counties!
            {
                "canonical_geo_id": "WI_02375",
                "State_Abbr": "WI",
                "Jurisdiction_Name": "CITY OF APPLETON - MULTIPLE COUNTIES",
                "county_fips_2022": None,
                "cousub_geoid_10": None,
                "geo_resolution": "multi_county",
                "is_multi_county_vcu": True,
                "is_sub_county_vcu": True,
            },
            {
                "canonical_geo_id": "WI_32775",
                "State_Abbr": "WI",
                "Jurisdiction_Name": "TOWN OF HARMONY - PRICE COUNTY",
                "county_fips_2022": "55099",
                "cousub_geoid_10": None,
                "geo_resolution": "municipality_single_county",
                "is_multi_county_vcu": False,
                "is_sub_county_vcu": True,
            },
        ]
    )


def test_build_vcu_cd_vap_weights_matches_ne_and_recovers_multi_county_wi() -> None:
    """build_vcu_cd_vap_weights maps MA/CT/NH/RI/ME/WI blocks directly to canonical_geo_id."""
    dim_vcu = _sample_dim_vcu()
    pbw = pd.DataFrame(
        [
            # MA Lowell entirely in CD 2503; Concord split 80/20 across 2503/2505
            {
                "State_Abbr": "MA",
                "county_fips_2022": "25017",
                "precinct_id_canonical": "2024:MA:25017:LOWELL PCT 1",
                "block_geoid_2020": "250170001001001",
                "block_vap_2020": 8000.0,
                "block_to_precinct_weight": 1.0,
            },
            {
                "State_Abbr": "MA",
                "county_fips_2022": "25017",
                "precinct_id_canonical": "2024:MA:25017:CONCORD PCT 1",
                "block_geoid_2020": "250170002001001",
                "block_vap_2020": 1600.0,
                "block_to_precinct_weight": 1.0,
            },
            {
                "State_Abbr": "MA",
                "county_fips_2022": "25017",
                "precinct_id_canonical": "2024:MA:25017:CONCORD PCT 2",
                "block_geoid_2020": "250170002001002",
                "block_vap_2020": 400.0,
                "block_to_precinct_weight": 1.0,
            },
            # MA directional prefix + truncated EAVS Manchester-by-the-Sea
            {
                "State_Abbr": "MA",
                "county_fips_2022": "25009",
                "precinct_id_canonical": "2024:MA:25009:MANCHESTER-BY-THE-SEA PCT 1",
                "block_geoid_2020": "250090001001001",
                "block_vap_2020": 4200.0,
                "block_to_precinct_weight": 1.0,
            },
            {
                "State_Abbr": "MA",
                "county_fips_2022": "25003",
                "precinct_id_canonical": "2024:MA:25003:N. ADAMS PCT 1",
                "block_geoid_2020": "250030001001001",
                "block_vap_2020": 9500.0,
                "block_to_precinct_weight": 1.0,
            },
            # CT Waterford (PR prefix 180-)
            {
                "State_Abbr": "CT",
                "county_fips_2022": "09180",
                "precinct_id_canonical": "2024:CT:09180:180-WATERFORD",
                "block_geoid_2020": "090116936002019",
                "block_vap_2020": 15000.0,
                "block_to_precinct_weight": 1.0,
            },
            # NH Laconia Ward 1 + Freedom (small area < 500 VAP triggers DAS flag)
            {
                "State_Abbr": "NH",
                "county_fips_2022": "33001",
                "precinct_id_canonical": "2024:NH:33001:LACONIA WARD 1",
                "block_geoid_2020": "330010001001001",
                "block_vap_2020": 2500.0,
                "block_to_precinct_weight": 1.0,
            },
            {
                "State_Abbr": "NH",
                "county_fips_2022": "33003",
                "precinct_id_canonical": "2024:NH:33003:FREEDOM",
                "block_geoid_2020": "330030001001001",
                "block_vap_2020": 320.0,
                "block_to_precinct_weight": 1.0,
            },
            # RI Westerly
            {
                "State_Abbr": "RI",
                "county_fips_2022": "44009",
                "precinct_id_canonical": "2024:RI:44009:WESTERLY 3603",
                "block_geoid_2020": "440090001001001",
                "block_vap_2020": 18000.0,
                "block_to_precinct_weight": 1.0,
            },
            # ME direct 10-digit COUSUB in precinct_raw
            {
                "State_Abbr": "ME",
                "county_fips_2022": "23011",
                "precinct_raw": "2301104475",
                "precinct_id_canonical": "2024:ME:23011:11040",
                "block_geoid_2020": "230110001001001",
                "block_vap_2020": 2100.0,
                "block_to_precinct_weight": 1.0,
            },
            {
                "State_Abbr": "ME",
                "county_fips_2022": "23011",
                "precinct_raw": "2301102100",
                "precinct_id_canonical": "2024:ME:23011:11020",
                "block_geoid_2020": "230110002001001",
                "block_vap_2020": 15600.0,
                "block_to_precinct_weight": 1.0,
            },
            # WI multi-county Appleton across Outagamie (55087) + Calumet (55015), all in WI-08
            {
                "State_Abbr": "WI",
                "county_fips_2022": "55087",
                "precinct_id_canonical": "2024:WI:55087:CITY OF APPLETON WARDS 1-4",
                "block_geoid_2020": "550870001001001",
                "block_vap_2020": 45000.0,
                "block_to_precinct_weight": 1.0,
            },
            {
                "State_Abbr": "WI",
                "county_fips_2022": "55015",
                "precinct_id_canonical": "2024:WI:55015:CITY OF APPLETON WARD 12",
                "block_geoid_2020": "550150001001001",
                "block_vap_2020": 9000.0,
                "block_to_precinct_weight": 1.0,
            },
            # WI single-county Town of Harmony (Price County 55099)
            {
                "State_Abbr": "WI",
                "county_fips_2022": "55099",
                "precinct_id_canonical": "2024:WI:55099:TOWN OF HARMONY WARD 1",
                "block_geoid_2020": "550990001001001",
                "block_vap_2020": 650.0,
                "block_to_precinct_weight": 1.0,
            },
            # Water-only ZZ sliver must be excluded
            {
                "State_Abbr": "MA",
                "county_fips_2022": "25017",
                "precinct_id_canonical": "2024:MA:25017:LOWELL PCT 1",
                "block_geoid_2020": "250179999999999",
                "block_vap_2020": 100.0,
                "block_to_precinct_weight": 1.0,
            },
        ]
    )
    bef = pd.DataFrame(
        [
            {"block_geoid_2020": "250170001001001", "cd120_geoid": "2503"},
            {"block_geoid_2020": "250170002001001", "cd120_geoid": "2503"},
            {"block_geoid_2020": "250170002001002", "cd120_geoid": "2505"},
            {"block_geoid_2020": "250090001001001", "cd120_geoid": "2506"},
            {"block_geoid_2020": "250030001001001", "cd120_geoid": "2501"},
            {"block_geoid_2020": "090116936002019", "cd120_geoid": "0902"},
            {"block_geoid_2020": "330010001001001", "cd120_geoid": "3301"},
            {"block_geoid_2020": "330030001001001", "cd120_geoid": "3301"},
            {"block_geoid_2020": "440090001001001", "cd120_geoid": "4402"},
            {"block_geoid_2020": "230110001001001", "cd120_geoid": "2301"},
            {"block_geoid_2020": "230110002001001", "cd120_geoid": "2302"},
            {"block_geoid_2020": "550870001001001", "cd120_geoid": "5508"},
            {"block_geoid_2020": "550150001001001", "cd120_geoid": "5508"},
            {"block_geoid_2020": "550990001001001", "cd120_geoid": "5507"},
            {"block_geoid_2020": "250179999999999", "cd120_geoid": "25ZZ"},
        ]
    )

    weights = build_vcu_cd_vap_weights(pbw, dim_vcu, bef_df=bef)
    assert list(weights.columns) == VCU_CD_VAP_WEIGHTS_SCHEMA.names
    assert not weights["cd_geoid"].str.endswith("ZZ").any()
    assert (weights["weight_basis"] == WEIGHT_BASIS_VCU_BLOCK_VAP_2020).all()

    idx = weights.set_index(["canonical_geo_id", "cd_geoid"])
    # MA Lowell unsplit in 2503; Concord split 0.80 / 0.20 across 2503 / 2505
    assert idx.loc[("2501737000", "2503"), "geo_to_cd_vap_share"] == pytest.approx(1.0)
    assert bool(idx.loc[("2501737000", "2503"), "is_split_geo"]) is False
    assert idx.loc[("2501715060", "2503"), "geo_to_cd_vap_share"] == pytest.approx(0.80)
    assert idx.loc[("2501715060", "2505"), "geo_to_cd_vap_share"] == pytest.approx(0.20)
    assert bool(idx.loc[("2501715060", "2503"), "is_split_geo"]) is True
    assert idx.loc[("2500937995", "2506"), "total_vap"] == pytest.approx(4200.0)
    assert idx.loc[("2500346225", "2501"), "total_vap"] == pytest.approx(9500.0)

    # CT, NH (incl. DAS flag on Freedom 320 VAP), RI, ME
    assert idx.loc[("0901180280", "0902"), "geo_to_cd_vap_share"] == pytest.approx(1.0)
    assert idx.loc[("3300140180", "3301"), "geo_to_cd_vap_share"] == pytest.approx(1.0)
    assert bool(idx.loc[("3300327540", "3301"), "das_small_area_risk_flag"]) is True
    assert idx.loc[("4400977000", "4402"), "geo_to_cd_vap_share"] == pytest.approx(1.0)
    assert idx.loc[("2301104475", "2301"), "geo_to_cd_vap_share"] == pytest.approx(1.0)
    assert idx.loc[("2301102100", "2302"), "geo_to_cd_vap_share"] == pytest.approx(1.0)

    # WI multi-county Appleton aggregates BOTH counties cleanly into WI_02375 -> 5508!
    assert idx.loc[("WI_02375", "5508"), "total_vap"] == pytest.approx(54000.0)
    assert idx.loc[("WI_02375", "5508"), "geo_to_cd_vap_share"] == pytest.approx(1.0)
    assert bool(idx.loc[("WI_02375", "5508"), "is_split_geo"]) is False
    assert idx.loc[("WI_32775", "5507"), "total_vap"] == pytest.approx(650.0)


def test_aggregate_geo_to_cd_manski_vcu_beats_county_and_recovers_wi_multicounty() -> None:
    """Direct VCU aggregation tightens split-county MA bounds and recovers WI multi-county VCUs."""
    vcu_weights = pd.DataFrame(
        [
            # MA-03: Lowell (unsplit, 8000 voters) + Concord (80% in MA-03, 2000 voters)
            # In county grain, Middlesex County 25017 is split across CDs -> exact_share = 0.0!
            # In VCU grain, Lowell is unsplit -> exact_share = 8000 / (8000 + 1600) = 0.8333!
            {
                "State_Abbr": "MA",
                "canonical_geo_id": "2501737000",
                "cd_geoid": "2503",
                "vap20": 8000.0,
                "total_vap": 8000.0,
                "geo_to_cd_vap_share": 1.0,
                "cd_vap_share_from_geo": 8000.0 / 9600.0,
                "geo_cd_count": 1,
                "is_split_geo": False,
                "das_small_area_risk_flag": False,
                "weight_basis": WEIGHT_BASIS_VCU_BLOCK_VAP_2020,
            },
            {
                "State_Abbr": "MA",
                "canonical_geo_id": "2501715060",
                "cd_geoid": "2503",
                "vap20": 1600.0,
                "total_vap": 2000.0,
                "geo_to_cd_vap_share": 0.80,
                "cd_vap_share_from_geo": 1600.0 / 9600.0,
                "geo_cd_count": 2,
                "is_split_geo": True,
                "das_small_area_risk_flag": False,
                "weight_basis": WEIGHT_BASIS_VCU_BLOCK_VAP_2020,
            },
            # NH-01: 100% unsplit towns -> exact point_safe estimate, width == 0.0!
            {
                "State_Abbr": "NH",
                "canonical_geo_id": "3300140180",
                "cd_geoid": "3301",
                "vap20": 2500.0,
                "total_vap": 2500.0,
                "geo_to_cd_vap_share": 1.0,
                "cd_vap_share_from_geo": 2500.0 / 2820.0,
                "geo_cd_count": 1,
                "is_split_geo": False,
                "das_small_area_risk_flag": False,
                "weight_basis": WEIGHT_BASIS_VCU_BLOCK_VAP_2020,
            },
            {
                "State_Abbr": "NH",
                "canonical_geo_id": "3300327540",
                "cd_geoid": "3301",
                "vap20": 320.0,
                "total_vap": 320.0,
                "geo_to_cd_vap_share": 1.0,
                "cd_vap_share_from_geo": 320.0 / 2820.0,
                "geo_cd_count": 1,
                "is_split_geo": False,
                "das_small_area_risk_flag": True,
                "weight_basis": WEIGHT_BASIS_VCU_BLOCK_VAP_2020,
            },
            # WI-08: includes multi-county City of Appleton (zero voter drop!)
            {
                "State_Abbr": "WI",
                "canonical_geo_id": "WI_02375",
                "cd_geoid": "5508",
                "vap20": 54000.0,
                "total_vap": 54000.0,
                "geo_to_cd_vap_share": 1.0,
                "cd_vap_share_from_geo": 1.0,
                "geo_cd_count": 1,
                "is_split_geo": False,
                "das_small_area_risk_flag": False,
                "weight_basis": WEIGHT_BASIS_VCU_BLOCK_VAP_2020,
            },
        ]
    )
    vcu_metrics = pd.DataFrame(
        [
            {"canonical_geo_id": "2501737000", "turnout": 5600.0, "regist": 8000.0},
            {"canonical_geo_id": "2501715060", "turnout": 1500.0, "regist": 2000.0},
            {"canonical_geo_id": "3300140180", "turnout": 1800.0, "regist": 2500.0},
            {"canonical_geo_id": "3300327540", "turnout": 240.0, "regist": 320.0},
            {"canonical_geo_id": "WI_02375", "turnout": 40500.0, "regist": 54000.0},
        ]
    )

    res = aggregate_geo_to_cd_manski(
        vcu_metrics,
        vcu_weights,
        metric_col="turnout",
        denom_col="regist",
    )
    assert list(res.columns) == MANSKI_GEO_AGG_SCHEMA.names
    by_cd = res.set_index("cd_geoid")

    # MA-03: 1 unsplit town (8000) + 1 split town (0.8 * 2000 = 1600 -> total 9600)
    # Concord count bounds in 2503: min=max(0, 1500-400)=1100; max=min(1500, 1600)=1500
    assert by_cd.loc["2503", "cd_aggregation_grain"] == "vcu_town"
    assert int(by_cd.loc["2503", "vcu_unit_count"]) == 2
    assert by_cd.loc["2503", "exact_share"] == pytest.approx(8000.0 / 9600.0)
    assert bool(by_cd.loc["2503", "requires_manski_bounds"]) is False
    assert by_cd.loc["2503", "cd_metric_lower"] == pytest.approx((5600.0 + 1100.0) / 9600.0)
    assert by_cd.loc["2503", "cd_metric_upper"] == pytest.approx((5600.0 + 1500.0) / 9600.0)
    assert pd.isna(by_cd.loc["2503", "cd_metric_point_safe"])

    # NH-01: 100% unsplit -> exact_share=1.0, width=0.0, point_safe populated, DAS propagated
    assert by_cd.loc["3301", "exact_share"] == pytest.approx(1.0)
    assert by_cd.loc["3301", "manski_bound_width"] == pytest.approx(0.0)
    assert by_cd.loc["3301", "cd_metric_point_safe"] == pytest.approx(2040.0 / 2820.0)
    assert bool(by_cd.loc["3301", "das_small_area_risk_flag"]) is True

    # WI-08: multi-county Appleton recovered completely
    assert by_cd.loc["5508", "cd_denom_weighted_est"] == pytest.approx(54000.0)
    assert by_cd.loc["5508", "cd_metric_point_safe"] == pytest.approx(0.75)


def test_aggregate_county_to_cd_manski_backwards_compatible_wrapper() -> None:
    """aggregate_county_to_cd_manski delegates to aggregate_geo_to_cd_manski cleanly."""
    cw = pd.DataFrame(
        [
            {
                "county_fips_2022": "01001",
                "cd_geoid_119": "0102",
                "county_vap_share_in_cd": 1.0,
                "vap20": 40000.0,
                "is_split_county": False,
            },
            {
                "county_fips_2022": "01003",
                "cd_geoid_119": "0102",
                "county_vap_share_in_cd": 0.5,
                "vap20": 20000.0,
                "is_split_county": True,
            },
        ]
    )
    metrics = pd.DataFrame(
        [
            {"county_fips_2022": "01001", "rej": 400.0, "ret": 10000.0},
            {"county_fips_2022": "01003", "rej": 600.0, "ret": 10000.0},
        ]
    )
    co_res = aggregate_county_to_cd_manski(metrics, cw, metric_col="rej", denom_col="ret")
    geo_res = aggregate_geo_to_cd_manski(
        metrics, cw, metric_col="rej", denom_col="ret", geo_col="county_fips_2022"
    )
    assert list(co_res.columns) == MANSKI_AGG_SCHEMA.names
    assert geo_res.loc[0, "cd_aggregation_grain"] == "county"
    assert int(geo_res.loc[0, "vcu_unit_count"]) == 0
    pd.testing.assert_frame_equal(co_res, geo_res.loc[:, MANSKI_AGG_SCHEMA.names])


def test_wi_greenville_active_year_and_town_village_unambiguous_fallback() -> None:
    """WI Greenville maps to active WI_31525 via both exact collision ranking and Town<->Village."""
    dim_vcu = pd.DataFrame(
        [
            # Retired 2004-2022 Greenville code vs active 2024 Village of Greenville WI_31525
            {
                "State_Abbr": "WI",
                "canonical_geo_id": "WI_31525",
                "Jurisdiction_Name": "VILLAGE OF GREENVILLE - OUTAGAMIE COUNTY",
                "county_fips_2022": "55087",
                "first_eavs_year": 2024,
                "last_eavs_year": 2024,
                "reporting_years_csv": "2024",
                "is_multi_county_vcu": False,
                "is_sub_county_vcu": True,
            },
            {
                "State_Abbr": "WI",
                "canonical_geo_id": "WI_31550",
                "Jurisdiction_Name": "VILLAGE OF GREENVILLE - OUTAGAMIE COUNTY",
                "county_fips_2022": "55087",
                "first_eavs_year": 2004,
                "last_eavs_year": 2022,
                "reporting_years_csv": "2004,2020,2022",
                "is_multi_county_vcu": False,
                "is_sub_county_vcu": True,
            },
            # Ambiguous same-county pair (both Village & Town of Cottage Grove exist in 55025)
            {
                "State_Abbr": "WI",
                "canonical_geo_id": "WI_17175",
                "Jurisdiction_Name": "VILLAGE OF COTTAGE GROVE - DANE COUNTY",
                "county_fips_2022": "55025",
                "first_eavs_year": 2004,
                "last_eavs_year": 2024,
                "reporting_years_csv": "2004,2024",
                "is_multi_county_vcu": False,
                "is_sub_county_vcu": True,
            },
            {
                "State_Abbr": "WI",
                "canonical_geo_id": "WI_17200",
                "Jurisdiction_Name": "TOWN OF COTTAGE GROVE - DANE COUNTY",
                "county_fips_2022": "55025",
                "first_eavs_year": 2004,
                "last_eavs_year": 2024,
                "reporting_years_csv": "2004,2024",
                "is_multi_county_vcu": False,
                "is_sub_county_vcu": True,
            },
        ]
    )
    pbw = pd.DataFrame(
        [
            # Exact Village label on 2024 pbw -> must select active WI_31525 (NOT WI_31550!)
            {
                "election_year": 2024,
                "State_Abbr": "WI",
                "county_fips_2022": "55087",
                "precinct_id_canonical": "2024:WI:55087:VILLAGE OF GREENVILLE WARDS 1-10",
                "block_geoid_2020": "550870001001001",
                "block_vap_2020": 5000.0,
                "block_to_precinct_weight": 1.0,
                "cd_geoid_120": "5508",
            },
            # Census 2020 Town label (Greenville town, Outagamie County) -> Town<->Village fallback
            {
                "election_year": 2024,
                "State_Abbr": "WI",
                "county_fips_2022": "55087",
                "precinct_id_canonical": "2024:WI:55087:TOWN OF GREENVILLE WARD 1",
                "block_geoid_2020": "550870001001002",
                "block_vap_2020": 4000.0,
                "block_to_precinct_weight": 1.0,
                "cd_geoid_120": "5508",
            },
            # Direct 10-digit COUSUB 5508731525 -> direct match to WI_31525
            {
                "election_year": 2024,
                "State_Abbr": "WI",
                "county_fips_2022": "55087",
                "precinct_raw": "5508731525",
                "precinct_id_canonical": "2024:WI:55087:31525",
                "block_geoid_2020": "550870001001003",
                "block_vap_2020": 271.0,
                "block_to_precinct_weight": 1.0,
                "cd_geoid_120": "5508",
            },
            # Cottage Grove Town vs Village must remain strictly separated!
            {
                "election_year": 2024,
                "State_Abbr": "WI",
                "county_fips_2022": "55025",
                "precinct_id_canonical": "2024:WI:55025:VILLAGE OF COTTAGE GROVE WARD 1",
                "block_geoid_2020": "550250001001001",
                "block_vap_2020": 6000.0,
                "block_to_precinct_weight": 1.0,
                "cd_geoid_120": "5502",
            },
            {
                "election_year": 2024,
                "State_Abbr": "WI",
                "county_fips_2022": "55025",
                "precinct_id_canonical": "2024:WI:55025:TOWN OF COTTAGE GROVE WARD 1",
                "block_geoid_2020": "550250001001002",
                "block_vap_2020": 3000.0,
                "block_to_precinct_weight": 1.0,
                "cd_geoid_120": "5502",
            },
        ]
    )
    weights = build_vcu_cd_vap_weights(pbw, dim_vcu, cd_col="cd_geoid_120").set_index(
        "canonical_geo_id"
    )
    assert "WI_31525" in weights.index
    assert "WI_31550" not in weights.index
    assert float(weights.loc["WI_31525", "total_vap"]) == pytest.approx(9271.0)
    assert float(weights.loc["WI_17175", "total_vap"]) == pytest.approx(6000.0)
    assert float(weights.loc["WI_17200", "total_vap"]) == pytest.approx(3000.0)


def test_aggregate_geo_to_cd_manski_treats_verified_zeros_as_observed() -> None:
    """Verified-zero (denom=0, numer=0) towns must not widen Manski bounds as missing data."""
    vcu_weights = pd.DataFrame(
        [
            {
                "State_Abbr": "WI",
                "canonical_geo_id": "WI_00001",
                "cd_geoid": "5507",
                "vap20": 2000.0,
                "total_vap": 2000.0,
                "geo_to_cd_vap_share": 1.0,
                "cd_vap_share_from_geo": 0.20,
                "geo_cd_count": 1,
                "is_split_geo": False,
                "das_small_area_risk_flag": False,
                "weight_basis": WEIGHT_BASIS_VCU_BLOCK_VAP_2020,
            },
            {
                "State_Abbr": "WI",
                "canonical_geo_id": "WI_00002",
                "cd_geoid": "5507",
                "vap20": 8000.0,
                "total_vap": 8000.0,
                "geo_to_cd_vap_share": 1.0,
                "cd_vap_share_from_geo": 0.80,
                "geo_cd_count": 1,
                "is_split_geo": False,
                "das_small_area_risk_flag": False,
                "weight_basis": WEIGHT_BASIS_VCU_BLOCK_VAP_2020,
            },
        ]
    )
    # WI_00002 genuinely reported 0 provisional ballots cast & 0 rejected (verified zero!)
    metrics = pd.DataFrame(
        [
            {"canonical_geo_id": "WI_00001", "prov_rej": 7.0, "prov_tot": 10.0},
            {"canonical_geo_id": "WI_00002", "prov_rej": 0.0, "prov_tot": 0.0},
        ]
    )
    res = aggregate_geo_to_cd_manski(
        metrics, vcu_weights, metric_col="prov_rej", denom_col="prov_tot"
    ).set_index("cd_geoid")
    row = res.loc["5507"]
    assert float(row["exact_share"]) == pytest.approx(1.0)
    assert float(row["manski_bound_width"]) == pytest.approx(0.0)
    assert float(row["cd_metric_point_safe"]) == pytest.approx(0.70)
    assert bool(row["requires_manski_bounds"]) is False

    # All-zero CD emits 0 rows (no 0/0 NaN rate row)
    all_zero = pd.DataFrame(
        [
            {"canonical_geo_id": "WI_00001", "prov_rej": 0.0, "prov_tot": 0.0},
            {"canonical_geo_id": "WI_00002", "prov_rej": 0.0, "prov_tot": 0.0},
        ]
    )
    res_zero = aggregate_geo_to_cd_manski(
        all_zero, vcu_weights, metric_col="prov_rej", denom_col="prov_tot"
    )
    assert res_zero.empty
