"""Offline unit & integration tests for eavs.geo_bridge (Stream 2B / PR-4)."""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import pytest

from eavs.fips import GEO_RESOLUTIONS, load_ct_planning_region_map
from eavs.geo_bridge import (
    CT_TOWN_NAME_TO_COUSUB_FIPS,
    align_eavs_geo_bridge,
    allocate_split_district_with_bounds,
    build_geo_bridge,
    flag_regist_tot_jumps,
    load_historical_overrides,
    main,
)


def test_load_historical_overrides_integrity_and_validation(tmp_path: Path) -> None:
    overrides = load_historical_overrides()
    assert len(overrides) == 86
    assert set(overrides["geo_resolution"]).issubset(GEO_RESOLUTIONS)

    # Verify all 67 New England 2006 county rows are present.
    ne_2006 = overrides[(overrides["min_year"] == 2006) & (overrides["max_year"] == 2006)]
    counts = ne_2006.groupby("state_abbr").size().to_dict()
    assert counts == {"CT": 8, "MA": 14, "ME": 16, "NH": 10, "RI": 5, "VT": 14}
    # CT 2006 counties have legacy county_fips_2020 only (blank county_fips_2022).
    ct_2006 = ne_2006[ne_2006["state_abbr"] == "CT"]
    assert ct_2006["county_fips_2020"].notna().all()
    assert ct_2006["county_fips_2022"].isna().all()
    # MA/ME/NH/RI/VT 2006 counties have identical 2020 and 2022 FIPS.
    other_ne = ne_2006[ne_2006["state_abbr"] != "CT"]
    assert other_ne["county_fips_2020"].equals(other_ne["county_fips_2022"])

    # Invalid geo_resolution fails closed.
    bad_csv = tmp_path / "bad_res.csv"
    bad_csv.write_text(
        "state_abbr,jurisdiction_name,min_year,max_year,canonical_geo_id,"
        "county_fips_2020,county_fips_2022,geo_resolution,notes\n"
        "IL,PEORIA CITY,2004,2016,IL_BOARD_PEORIA,17143,17143,bogus_res,test\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="invalid geo_resolution"):
        load_historical_overrides(bad_csv)

    # Overlapping intervals fail closed.
    overlap_csv = tmp_path / "overlap.csv"
    overlap_csv.write_text(
        "state_abbr,jurisdiction_name,min_year,max_year,canonical_geo_id,"
        "county_fips_2020,county_fips_2022,geo_resolution,notes\n"
        "IL,PEORIA CITY,2004,2012,IL_BOARD_PEORIA,17143,17143,municipal_board,a\n"
        "IL,PEORIA CITY,2010,2016,IL_BOARD_PEORIA,17143,17143,municipal_board,b\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="Overlapping override"):
        load_historical_overrides(overlap_csv)


def test_bitemporal_ct_towns_and_2006_counties() -> None:
    ct_map = load_ct_planning_region_map()
    assert len(CT_TOWN_NAME_TO_COUSUB_FIPS) == 169
    assert set(CT_TOWN_NAME_TO_COUSUB_FIPS.values()) == set(ct_map.keys())

    ts = pd.DataFrame(
        {
            "Year": [2024, 2024, 2004, 2006, 2006],
            "State_Abbr": ["CT", "CT", "CT", "CT", "CT"],
            "FIPSCode": ["0900108070", "0900337070", "09001", None, None],
            "Jurisdiction_Name": [
                "BRIDGEPORT TOWN",
                "HARTFORD TOWN",
                "BRIDGEPORT TOWN",
                "FAIRFIELD COUNTY",
                "HARTFORD COUNTY",
            ],
            "regist_tot": [80_000, 70_000, 75_000, 500_000, 480_000],
        }
    )
    bridge = build_geo_bridge(ts, out_path=None)
    by_id = bridge.set_index("eavs_row_id")

    # 10-digit CT towns carry BOTH legacy 2020 county FIPS and 2022 Planning Region FIPS.
    assert by_id.loc["2024|CT|0900108070|BRIDGEPORT TOWN|1", "county_fips_2020"] == "09001"
    assert by_id.loc["2024|CT|0900108070|BRIDGEPORT TOWN|1", "county_fips_2022"] == "09120"
    assert (
        by_id.loc["2024|CT|0900108070|BRIDGEPORT TOWN|1", "geo_resolution"]
        == "municipality_single_county"
    )
    assert by_id.loc["2024|CT|0900337070|HARTFORD TOWN|1", "county_fips_2020"] == "09003"
    assert by_id.loc["2024|CT|0900337070|HARTFORD TOWN|1", "county_fips_2022"] == "09110"

    # Legacy 5-digit CT town row unifies onto the exact same canonical_geo_id and dual FIPS.
    assert by_id.loc["2004|CT|09001|BRIDGEPORT TOWN|1", "canonical_geo_id"] == "0900108070"
    assert by_id.loc["2004|CT|09001|BRIDGEPORT TOWN|1", "county_fips_2020"] == "09001"
    assert by_id.loc["2004|CT|09001|BRIDGEPORT TOWN|1", "county_fips_2022"] == "09120"

    # 2006 CT legacy counties map to county_fips_2020 ONLY (county_fips_2022 is NA).
    assert by_id.loc["2006|CT|NA|FAIRFIELD COUNTY|1", "county_fips_2020"] == "09001"
    assert pd.isna(by_id.loc["2006|CT|NA|FAIRFIELD COUNTY|1", "county_fips_2022"])
    assert by_id.loc["2006|CT|NA|FAIRFIELD COUNTY|1", "geo_resolution"] == "county"
    assert by_id.loc["2006|CT|NA|HARTFORD COUNTY|1", "county_fips_2020"] == "09003"
    assert pd.isna(by_id.loc["2006|CT|NA|HARTFORD COUNTY|1", "county_fips_2022"])


def test_historical_overrides_and_canonical_geo_id_unification() -> None:
    ts = pd.DataFrame(
        {
            "Year": [2012, 2012, 2012, 2004, 2024, 2022, 2024, 2024, 2004, 2008, 2020, 2006],
            "State_Abbr": ["IL", "IL", "VA", "SD", "SD", "VA", "VA", "AK", "NY", "NY", "PR", "MA"],
            "FIPSCode": [
                None,
                None,
                None,
                None,
                "4610200000",
                "5109700000",
                "5109700000",
                "02000",
                None,
                None,
                None,
                None,
            ],
            "Jurisdiction_Name": [
                "PEORIA CITY",
                "AURORA CITY",
                "BEDFORD CITY",
                "SHANNON COUNTY",
                "OGLALA LAKOTA COUNTY",
                "KING & QUEEN COUNTY",
                "KING AND QUEEN COUNTY",
                "ALASKA",
                "NEW YORK CITY",
                "NY STATE TOTAL",
                "PUERTO RICO",
                "SUFFOLK COUNTY",
            ],
            "regist_tot": [10_000] * 12,
        }
    )
    bridge = build_geo_bridge(ts, out_path=None).set_index("eavs_row_id")

    assert bridge.loc["2012|IL|NA|PEORIA CITY|1", "canonical_geo_id"] == "IL_BOARD_PEORIA"
    assert bridge.loc["2012|IL|NA|PEORIA CITY|1", "county_fips_2020"] == "17143"
    assert bridge.loc["2012|IL|NA|PEORIA CITY|1", "county_fips_2022"] == "17143"
    assert bridge.loc["2012|IL|NA|PEORIA CITY|1", "geo_resolution"] == "municipal_board"

    assert bridge.loc["2012|IL|NA|AURORA CITY|1", "canonical_geo_id"] == "IL_BOARD_AURORA"
    assert pd.isna(bridge.loc["2012|IL|NA|AURORA CITY|1", "county_fips_2022"])
    assert bridge.loc["2012|IL|NA|AURORA CITY|1", "geo_resolution"] == "multi_county"

    assert bridge.loc["2012|VA|NA|BEDFORD CITY|1", "canonical_geo_id"] == "51515"
    assert bridge.loc["2012|VA|NA|BEDFORD CITY|1", "county_fips_2020"] == "51515"
    assert bridge.loc["2012|VA|NA|BEDFORD CITY|1", "county_fips_2022"] == "51019"
    assert bridge.loc["2012|VA|NA|BEDFORD CITY|1", "geo_resolution"] == "county"

    # SHANNON COUNTY (2004, legacy 46113->46102) and OGLALA LAKOTA COUNTY (2024) unify on "46102".
    assert bridge.loc["2004|SD|NA|SHANNON COUNTY|1", "canonical_geo_id"] == "46102"
    assert bridge.loc["2004|SD|NA|SHANNON COUNTY|1", "county_fips_2020"] == "46113"
    assert bridge.loc["2004|SD|NA|SHANNON COUNTY|1", "county_fips_2022"] == "46102"
    assert bridge.loc["2024|SD|4610200000|OGLALA LAKOTA COUNTY|1", "canonical_geo_id"] == "46102"

    # KING & QUEEN COUNTY and KING AND QUEEN COUNTY unify onto canonical_geo_id == "51097".
    assert bridge.loc["2022|VA|5109700000|KING & QUEEN COUNTY|1", "canonical_geo_id"] == "51097"
    assert bridge.loc["2024|VA|5109700000|KING AND QUEEN COUNTY|1", "canonical_geo_id"] == "51097"

    assert bridge.loc["2024|AK|02000|ALASKA|1", "geo_resolution"] == "statewide"
    assert bridge.loc["2004|NY|NA|NEW YORK CITY|1", "geo_resolution"] == "multi_county"
    assert bridge.loc["2008|NY|NA|NY STATE TOTAL|1", "geo_resolution"] == "statewide"
    assert bridge.loc["2020|PR|NA|PUERTO RICO|1", "geo_resolution"] == "territory_statewide"
    assert bridge.loc["2006|MA|NA|SUFFOLK COUNTY|1", "county_fips_2020"] == "25025"
    assert bridge.loc["2006|MA|NA|SUFFOLK COUNTY|1", "county_fips_2022"] == "25025"


def test_wi_rows_and_parquet_contract_and_cli(tmp_path: Path) -> None:
    ts = pd.DataFrame(
        {
            "Year": [2024, 2024, 2014, 2008, 2004, 2004],
            "State_Abbr": ["WI"] * 6,
            "FIPSCode": ["31000", "00100", None, None, None, None],
            "Jurisdiction_Name": [
                "CITY OF GREEN BAY - BROWN COUNTY",
                "CITY OF ABBOTSFORD - MULTIPLE COUNTIES",
                "TOWN OF HARRISON - CALUMET COUNTY",
                "ST. CROIX COUNTY",
                "APPLETON",
                "APPLETON",
            ],
            "regist_tot": [55_000, 1_200, 6_000, 50_000, 30_000, 12_000],
        }
    )
    in_path = tmp_path / "timeseries.parquet"
    out_path = tmp_path / "eavs_geo_bridge.parquet"
    ts.to_parquet(in_path, index=False)

    main(["--input", str(in_path), "--output", str(out_path)])
    bridge = pd.read_parquet(out_path)

    expected_cols = [
        "eavs_row_id",
        "canonical_geo_id",
        "Year",
        "State_Abbr",
        "FIPSCode",
        "Jurisdiction_Name",
        "county_fips_2020",
        "county_fips_2022",
        "geo_resolution",
        "regist_tot_jump_flag",
    ]
    assert list(bridge.columns) == expected_cols
    assert bridge["eavs_row_id"].is_unique and bridge["eavs_row_id"].notna().all()

    by_id = bridge.set_index("eavs_row_id")
    assert by_id.loc["2024|WI|31000|CITY OF GREEN BAY - BROWN COUNTY|1", "county_fips_2022"] == (
        "55009"
    )
    assert (
        by_id.loc["2024|WI|31000|CITY OF GREEN BAY - BROWN COUNTY|1", "geo_resolution"]
        == "municipality_single_county"
    )
    assert (
        by_id.loc["2024|WI|31000|CITY OF GREEN BAY - BROWN COUNTY|1", "canonical_geo_id"]
        == "WI_31000"
    )
    assert pd.isna(
        by_id.loc["2024|WI|00100|CITY OF ABBOTSFORD - MULTIPLE COUNTIES|1", "county_fips_2022"]
    )
    assert (
        by_id.loc["2024|WI|00100|CITY OF ABBOTSFORD - MULTIPLE COUNTIES|1", "geo_resolution"]
        == "multi_county"
    )
    assert (
        by_id.loc["2014|WI|NA|TOWN OF HARRISON - CALUMET COUNTY|1", "county_fips_2022"] == "55015"
    )
    assert by_id.loc["2008|WI|NA|ST. CROIX COUNTY|1", "canonical_geo_id"] == "55109"
    assert by_id.loc["2008|WI|NA|ST. CROIX COUNTY|1", "county_fips_2022"] == "55109"
    assert by_id.loc["2008|WI|NA|ST. CROIX COUNTY|1", "geo_resolution"] == "county"
    assert {"2004|WI|NA|APPLETON|1", "2004|WI|NA|APPLETON|2"}.issubset(set(bridge["eavs_row_id"]))
    assert by_id.loc["2004|WI|NA|APPLETON|1", "geo_resolution"] == "unmapped"

    pf = pq.ParquetFile(out_path)
    assert pf.metadata.num_row_groups == 1
    rg = pf.metadata.row_group(0)
    assert {rg.column(i).compression for i in range(rg.num_columns)} == {"ZSTD"}
    assert all(rg.column(i).is_stats_set for i in range(rg.num_columns))


def test_flag_regist_tot_jumps_thresholds_and_guards() -> None:
    ts = pd.DataFrame(
        {
            "Year": [2020, 2022, 2024, 2020, 2022, 2020, 2022, 2020, 2022, 2020, 2022],
            "State_Abbr": ["AL"] * 11,
            "FIPSCode": [
                "0100100000",  # exact +15.0% (not flagged), then +20.0% (flagged)
                "0100100000",
                "0100100000",
                "0100300000",  # -16.0% drop (flagged)
                "0100300000",
                "0100500000",  # exact -15.0% drop (not flagged)
                "0100500000",
                "0100700000",  # prior < 100 (50 -> 200, +300%, NOT flagged)
                "0100700000",
                "0100900000",  # prior == 100 (100 -> 120, +20%, flagged)
                "0100900000",
            ],
            "Jurisdiction_Name": [
                "AUTAUGA",
                "AUTAUGA",
                "AUTAUGA",
                "BALDWIN",
                "BALDWIN",
                "BARBOUR",
                "BARBOUR",
                "BIBB",
                "BIBB",
                "BLOUNT",
                "BLOUNT",
            ],
            "regist_tot": [1000, 1150, 1380, 1000, 840, 1000, 850, 50, 200, 100, 120],
        }
    )
    bridge = build_geo_bridge(ts, out_path=None).set_index("eavs_row_id")

    assert not bool(bridge.loc["2020|AL|0100100000|AUTAUGA|1", "regist_tot_jump_flag"])
    assert not bool(bridge.loc["2022|AL|0100100000|AUTAUGA|1", "regist_tot_jump_flag"])
    assert bool(bridge.loc["2024|AL|0100100000|AUTAUGA|1", "regist_tot_jump_flag"])
    assert bool(bridge.loc["2022|AL|0100300000|BALDWIN|1", "regist_tot_jump_flag"])
    assert not bool(bridge.loc["2022|AL|0100500000|BARBOUR|1", "regist_tot_jump_flag"])
    assert not bool(bridge.loc["2022|AL|0100700000|BIBB|1", "regist_tot_jump_flag"])
    assert bool(bridge.loc["2022|AL|0100900000|BLOUNT|1", "regist_tot_jump_flag"])

    # Missing metric_col returns all-False cleanly without error.
    no_metric_flags = flag_regist_tot_jumps(bridge.reset_index(), ts.drop(columns=["regist_tot"]))
    assert not no_metric_flags.any()

    # Zero prior with min_prior_value=0.0 never divides by zero or flags 0 -> 50.
    zero_ts = pd.DataFrame(
        {
            "Year": [2020, 2022],
            "State_Abbr": ["AL", "AL"],
            "FIPSCode": ["0100100000", "0100100000"],
            "Jurisdiction_Name": ["AUTAUGA", "AUTAUGA"],
            "regist_tot": [0, 50],
        }
    )
    zero_bridge = build_geo_bridge(zero_ts, out_path=None)
    assert not flag_regist_tot_jumps(zero_bridge, zero_ts, min_prior_value=0.0).any()


def test_flag_regist_tot_jumps_requires_consecutive_biennial_cycles() -> None:
    """A >15% jump across a multi-cycle gap (e.g. 2016->2020) must NOT be flagged; 2020->2022 IS."""
    ts = pd.DataFrame(
        {
            "Year": [
                2016,
                2020,  # 4-year gap (2018 absent): +50% -> NOT flagged
                2022,  # consecutive 2-year cycle (2020->2022): +20% -> flagged
                2016,
                2018,  # negative sentinel (-99) makes 2018 unobserved
                2020,  # 4-year observed gap (2016->2020): +60% -> NOT flagged
                2022,  # consecutive 2-year cycle (2020->2022): -25% -> flagged
                2004,
                2012,  # 8-year gap (2004->2012): +100% -> NOT flagged
            ],
            "State_Abbr": ["AL"] * 9,
            "FIPSCode": [
                "0100100000",
                "0100100000",
                "0100100000",
                "0100300000",
                "0100300000",
                "0100300000",
                "0100300000",
                "0100500000",
                "0100500000",
            ],
            "Jurisdiction_Name": [
                "AUTAUGA",
                "AUTAUGA",
                "AUTAUGA",
                "BALDWIN",
                "BALDWIN",
                "BALDWIN",
                "BALDWIN",
                "BARBOUR",
                "BARBOUR",
            ],
            "regist_tot": [1_000, 1_500, 1_800, 1_000, -99, 1_600, 1_200, 1_000, 2_000],
        }
    )
    bridge = build_geo_bridge(ts, out_path=None).set_index("eavs_row_id")

    # Absent 2018 row: 2016 -> 2020 (+50%) is NOT flagged, 2020 -> 2022 (+20%) IS flagged.
    assert not bool(bridge.loc["2016|AL|0100100000|AUTAUGA|1", "regist_tot_jump_flag"])
    assert not bool(bridge.loc["2020|AL|0100100000|AUTAUGA|1", "regist_tot_jump_flag"])
    assert bool(bridge.loc["2022|AL|0100100000|AUTAUGA|1", "regist_tot_jump_flag"])

    # Masked 2018 sentinel row: 2016 -> 2020 (+60%) is NOT flagged, 2020 -> 2022 (-25%) IS flagged.
    assert not bool(bridge.loc["2016|AL|0100300000|BALDWIN|1", "regist_tot_jump_flag"])
    assert not bool(bridge.loc["2018|AL|0100300000|BALDWIN|1", "regist_tot_jump_flag"])
    assert not bool(bridge.loc["2020|AL|0100300000|BALDWIN|1", "regist_tot_jump_flag"])
    assert bool(bridge.loc["2022|AL|0100300000|BALDWIN|1", "regist_tot_jump_flag"])

    # 8-year gap (2004 -> 2012, +100%): NOT flagged.
    assert not bool(bridge.loc["2004|AL|0100500000|BARBOUR|1", "regist_tot_jump_flag"])
    assert not bool(bridge.loc["2012|AL|0100500000|BARBOUR|1", "regist_tot_jump_flag"])


def test_stale_or_nullable_eavs_row_id_does_not_disable_jump_flags() -> None:
    ts = pd.DataFrame(
        {
            "eavs_row_id": [None, "stale_dup", "stale_dup"],
            "Year": [2020, 2022, 2024],
            "State_Abbr": ["AL", "AL", "AL"],
            "FIPSCode": ["0100100000", "0100100000", "0100100000"],
            "Jurisdiction_Name": ["AUTAUGA", "AUTAUGA", "AUTAUGA"],
            "regist_tot": [1_000, 1_050, 1_500],
        }
    )
    bridge = build_geo_bridge(ts, out_path=None).set_index("eavs_row_id")
    assert bridge.index.is_unique and bridge.index.notna().all()
    assert not bool(bridge.loc["2020|AL|0100100000|AUTAUGA|1", "regist_tot_jump_flag"])
    assert not bool(bridge.loc["2022|AL|0100100000|AUTAUGA|1", "regist_tot_jump_flag"])
    assert bool(bridge.loc["2024|AL|0100100000|AUTAUGA|1", "regist_tot_jump_flag"])


def test_surviving_municipal_boards_avoid_danville_wabash_collision_on_legacy_5digit_fips() -> None:
    # Both 5-digit legacy FIPS and 10-digit modern FIPS must resolve identically for all 7 boards,
    # keeping DANVILLE CITY (17185 -> Vermilion 17183) distinct from WABASH COUNTY (17185).
    ts = pd.DataFrame(
        {
            "Year": [2024] * 10,
            "State_Abbr": ["IL", "IL", "IL", "IL", "IL", "IL", "IL", "IL", "MO", "MO"],
            "FIPSCode": [
                "17066",
                "17140",
                "17185",  # legacy 5-digit Danville City (collides with Wabash if not overridden!)
                "1718563000",  # 10-digit Danville City
                "17185",  # Wabash County
                "17222",
                "17283",
                "17650",
                "29380",  # legacy 5-digit Kansas City MO
                "29095",  # Jackson County MO
            ],
            "Jurisdiction_Name": [
                "BLOOMINGTON CITY",
                "CHICAGO CITY",
                "DANVILLE CITY",
                "DANVILLE CITY",
                "WABASH COUNTY",
                "EAST ST. LOUIS CITY",
                "GALESBURG CITY",
                "ROCKFORD CITY",
                "KANSAS CITY CITY",
                "JACKSON COUNTY",
            ],
            "regist_tot": [50_000] * 10,
        }
    )
    bridge = build_geo_bridge(ts, out_path=None).set_index("eavs_row_id")

    danville_5 = bridge.loc["2024|IL|17185|DANVILLE CITY|1"]
    danville_10 = bridge.loc["2024|IL|1718563000|DANVILLE CITY|1"]
    wabash = bridge.loc["2024|IL|17185|WABASH COUNTY|1"]
    kc = bridge.loc["2024|MO|29380|KANSAS CITY CITY|1"]
    jackson = bridge.loc["2024|MO|29095|JACKSON COUNTY|1"]

    assert danville_5["county_fips_2022"] == "17183"
    assert danville_5["geo_resolution"] == "municipal_board"
    assert danville_5["canonical_geo_id"] == "1718563000"
    assert danville_5["canonical_geo_id"] == danville_10["canonical_geo_id"]
    assert danville_5["county_fips_2022"] == danville_10["county_fips_2022"]

    assert wabash["county_fips_2022"] == "17185"
    assert wabash["geo_resolution"] == "county"
    assert wabash["canonical_geo_id"] == "17185"
    assert danville_5["canonical_geo_id"] != wabash["canonical_geo_id"]

    assert kc["county_fips_2022"] == "29095"
    assert kc["geo_resolution"] == "municipal_board"
    assert kc["canonical_geo_id"] == "2938000000"
    assert kc["canonical_geo_id"] != jackson["canonical_geo_id"]

    expected_il = {
        "2024|IL|17066|BLOOMINGTON CITY|1": ("1706613000", "17113"),
        "2024|IL|17140|CHICAGO CITY|1": ("1714000000", "17031"),
        "2024|IL|17222|EAST ST. LOUIS CITY|1": ("1722255000", "17163"),
        "2024|IL|17283|GALESBURG CITY|1": ("1728326000", "17095"),
        "2024|IL|17650|ROCKFORD CITY|1": ("1765000000", "17201"),
    }
    for rid, (exp_cid, exp_fips) in expected_il.items():
        assert bridge.loc[rid, "canonical_geo_id"] == exp_cid
        assert bridge.loc[rid, "county_fips_2022"] == exp_fips
        assert bridge.loc[rid, "geo_resolution"] == "municipal_board"


def test_allocate_split_district_with_bounds_whole_and_empirical_splits() -> None:
    # Includes:
    # - PA-16: 100% whole county (Erie 42049)
    # - WI-04: 100% split inside Milwaukee County (55079, w=0.7842, N=227, D=45232)
    # - PA-04: mixed whole county (42015) + split Montgomery County fragment (42091, w=0.7288)
    # - HI-EX: high-rate split (N=900, D=1000, w=0.5) where LB > 0
    county_df = pd.DataFrame(
        {
            "Year": [2024, 2024, 2024, 2024, 2024],
            "State_Abbr": ["PA", "WI", "PA", "PA", "NC"],
            "county_fips_2022": ["42049", "55079", "42015", "42091", "37183"],
            "numerator": [552, 227, 200, 1601, 900],
            "denominator": [50_000, 45_232, 20_000, 172_884, 1_000],
        }
    )
    weights_df = pd.DataFrame(
        {
            "county_fips_2022": ["42049", "55079", "42015", "42091", "37183"],
            "cd119": ["PA-16", "WI-04", "PA-04", "PA-04", "NC-EX"],
            "vap_weight": [1.0, 0.7842, 1.0, 0.7288, 0.5],
        }
    )
    out = allocate_split_district_with_bounds(county_df, weights_df).set_index("cd119")

    # Universal partial-identification ordering across all valid districts.
    assert (out["dd_rate_lb"] >= 0.0).all()
    assert (out["dd_rate_lb"] <= out["point_rate"] + 1e-12).all()
    assert (out["point_rate"] <= out["dd_rate_ub"] + 1e-12).all()
    assert (out["dd_rate_ub"] <= 1.0 + 1e-12).all()
    assert not out["has_invalid_binomial_county"].any()

    # Whole-county district: zero width, whole_county_denominator_share == 1.0.
    pa16 = out.loc["PA-16"]
    assert pa16["point_rate"] == pytest.approx(552 / 50_000)
    assert pa16["dd_rate_lb"] == pytest.approx(pa16["point_rate"])
    assert pa16["dd_rate_ub"] == pytest.approx(pa16["point_rate"])
    assert pa16["dd_bound_width"] == pytest.approx(0.0)
    assert pa16["whole_county_denominator_share"] == pytest.approx(1.0)
    assert int(pa16["n_counties_total"]) == 1 and int(pa16["n_counties_split"]) == 0

    # Pure split district (WI-04 inside Milwaukee): LB=0, UB=227/(0.7842*45232)≈0.64%, whole=0.0.
    wi04 = out.loc["WI-04"]
    assert wi04["point_rate"] == pytest.approx(227 / 45_232)
    assert wi04["dd_rate_lb"] == pytest.approx(0.0)
    assert wi04["dd_rate_ub"] == pytest.approx(227 / (0.7842 * 45_232))
    assert wi04["dd_bound_width"] == pytest.approx(wi04["dd_rate_ub"] - wi04["dd_rate_lb"])
    assert wi04["whole_county_denominator_share"] == pytest.approx(0.0)
    assert int(wi04["n_counties_split"]) == 1

    # Mixed whole + split district (PA-04).
    pa04 = out.loc["PA-04"]
    expected_denom = 20_000 + 0.7288 * 172_884
    assert pa04["allocated_denominator"] == pytest.approx(expected_denom)
    assert pa04["dd_numerator_lb"] == pytest.approx(200.0)
    assert pa04["dd_numerator_ub"] == pytest.approx(200.0 + 1601.0)
    assert pa04["whole_county_denominator_share"] == pytest.approx(20_000 / expected_denom)
    assert int(pa04["n_counties_total"]) == 2 and int(pa04["n_counties_split"]) == 1

    # High-rate split (N=900, D=1000, w=0.5): LB=400/500=0.80, pt=0.90, UB=500/500=1.00.
    ncex = out.loc["NC-EX"]
    assert ncex["dd_rate_lb"] == pytest.approx(0.80)
    assert ncex["point_rate"] == pytest.approx(0.90)
    assert ncex["dd_rate_ub"] == pytest.approx(1.00)
    assert ncex["dd_bound_width"] == pytest.approx(0.20)


def test_allocate_split_district_with_bounds_invalid_binomial_and_weight_guards() -> None:
    county_df = pd.DataFrame(
        {
            "Year": [2024, 2024, 2024],
            "State_Abbr": ["PA", "PA", "PA"],
            "county_fips_2022": ["42001", "42003", "42005"],
            "numerator": [120, 50, 0],  # 42001 violates N > D!
            "denominator": [100, 1_000, 0],
        }
    )
    weights_df = pd.DataFrame(
        {
            "county_fips_2022": ["42001", "42003", "42005"],
            "cd119": ["PA-BAD", "PA-OK", "PA-ZERO"],
            "vap_weight": [0.5, 1.0 + 5e-7, 1.0],  # 1.0 + 5e-7 clips cleanly to 1.0
        }
    )
    out = allocate_split_district_with_bounds(county_df, weights_df).set_index("cd119")

    # Invalid binomial district gets NaN on point_numerator and all rate/bound outputs.
    bad = out.loc["PA-BAD"]
    assert bool(bad["has_invalid_binomial_county"])
    assert not bool(bad["has_missing_county"])
    for col in (
        "point_numerator",
        "point_rate",
        "dd_rate_lb",
        "dd_rate_ub",
        "dd_bound_width",
        "dd_numerator_lb",
        "dd_numerator_ub",
    ):
        assert np.isnan(bad[col])

    # Valid sibling district is unaffected and clips 1.0 + 5e-7 -> 1.0 cleanly.
    ok = out.loc["PA-OK"]
    assert not bool(ok["has_invalid_binomial_county"])
    assert not bool(ok["has_missing_county"])
    assert int(ok["n_counties_reporting"]) == 1 and int(ok["n_counties_missing"]) == 0
    assert ok["missing_county_weight_share"] == pytest.approx(0.0)
    assert ok["point_rate"] == pytest.approx(0.05)
    assert ok["dd_bound_width"] == pytest.approx(0.0)
    assert ok["whole_county_denominator_share"] == pytest.approx(1.0)

    # Zero-denominator district yields NaN rates without division error.
    zero = out.loc["PA-ZERO"]
    assert not bool(zero["has_invalid_binomial_county"])
    assert bool(zero["has_missing_county"])
    assert np.isnan(zero["point_rate"]) and np.isnan(zero["whole_county_denominator_share"])

    # Out-of-range weights (including tiny negative weights like -1e-7) fail closed strictly.
    bad_w = weights_df.copy()
    bad_w.loc[0, "vap_weight"] = 1.05
    with pytest.raises(ValueError, match=r"outside \[0, 1\]"):
        allocate_split_district_with_bounds(county_df, bad_w)

    for bad_neg in (-1e-7, -0.01):
        neg_w = weights_df.copy()
        neg_w.loc[0, "vap_weight"] = bad_neg
        with pytest.raises(ValueError, match=r"outside \[0, 1\]"):
            allocate_split_district_with_bounds(county_df, neg_w)

    # Duplicate county rows fail closed.
    dup_county = pd.concat([county_df.iloc[:1], county_df.iloc[:1]], ignore_index=True)
    with pytest.raises(ValueError, match="duplicate"):
        allocate_split_district_with_bounds(dup_county, weights_df)


def test_allocate_split_district_fails_closed_on_missing_constituent_counties() -> None:
    # Reproduce PA-04 with whole county 42015 reporting and split Montgomery County 42091
    # missing (both NA numerator and completely absent from county_df). Neither case may
    # masquerade as whole_county_denominator_share == 1.0 / dd_bound_width == 0.0.
    weights_df = pd.DataFrame(
        {
            "county_fips_2022": ["42015", "42091", "42049"],
            "cd119": ["PA-04", "PA-04", "PA-16"],
            "vap_weight": [1.0, 0.7288, 1.0],
        }
    )

    # Case 1: Montgomery County row present in county_df with NA numerator.
    county_na = pd.DataFrame(
        {
            "Year": [2024, 2024, 2024],
            "State_Abbr": ["PA", "PA", "PA"],
            "county_fips_2022": ["42015", "42091", "42049"],
            "numerator": [200.0, np.nan, 552.0],
            "denominator": [20_000.0, 172_884.0, 50_000.0],
        }
    )
    # Case 2: Montgomery County row completely absent from county_df.
    county_absent = county_na[county_na["county_fips_2022"] != "42091"].copy()

    for df_in in (county_na, county_absent):
        out = allocate_split_district_with_bounds(df_in, weights_df).set_index("cd119")
        pa04 = out.loc["PA-04"]
        assert bool(pa04["has_missing_county"])
        assert int(pa04["n_counties_total"]) == 2
        assert int(pa04["n_counties_reporting"]) == 1
        assert int(pa04["n_counties_missing"]) == 1
        assert int(pa04["n_counties_split"]) == 1
        assert pa04["missing_county_weight_share"] == pytest.approx(0.7288 / (1.0 + 0.7288))
        for col in (
            "point_numerator",
            "point_rate",
            "dd_numerator_lb",
            "dd_numerator_ub",
            "dd_rate_lb",
            "dd_rate_ub",
            "dd_bound_width",
            "whole_county_denominator_share",
        ):
            assert np.isnan(pa04[col]), f"Expected NaN for {col} on partial district PA-04"

        # Sibling complete district PA-16 remains unaffected.
        pa16 = out.loc["PA-16"]
        assert not bool(pa16["has_missing_county"])
        assert int(pa16["n_counties_reporting"]) == 1
        assert pa16["point_rate"] == pytest.approx(552 / 50_000)
        assert pa16["whole_county_denominator_share"] == pytest.approx(1.0)


def test_align_eavs_geo_bridge_autobuild_row_id_and_4tuple_fallback() -> None:
    ts = pd.DataFrame(
        {
            "Year": [2024, 2004, 2004],
            "State_Abbr": ["CT", "WI", "WI"],
            "FIPSCode": ["0900108070", None, None],
            "Jurisdiction_Name": ["BRIDGEPORT TOWN", "APPLETON", "APPLETON"],
            "regist_tot": [80_000, 30_000, 12_000],
        }
    )

    # 1. Auto-build when geo_bridge_df is None.
    auto = align_eavs_geo_bridge(ts, None, bridge_cols=("canonical_geo_id", "county_fips_2022"))
    assert len(auto) == 3
    assert auto.loc[0, "county_fips_2022"] == "09120"
    assert auto.loc[0, "canonical_geo_id"] == "0900108070"
    assert pd.isna(auto.loc[1, "county_fips_2022"])

    # 2. Pre-built bridge with distinct per-row values on duplicate 4-tuples matches via
    #    deterministic eavs_row_id even when ts omits eavs_row_id.
    bridge = build_geo_bridge(ts, out_path=None)
    bridge["custom_tag"] = [rid.rsplit("|", 1)[-1] for rid in bridge["eavs_row_id"].tolist()]
    attached = align_eavs_geo_bridge(
        ts, bridge, bridge_cols=("canonical_geo_id", "county_fips_2020", "custom_tag")
    )
    assert "eavs_row_id" not in attached.columns
    assert attached["custom_tag"].tolist() == ["1", "1", "2"]
    assert attached.loc[0, "county_fips_2020"] == "09001"

    # 3. Minimal synthetic bridge without eavs_row_id falls back to normalized 4-tuple and
    #    overwrites pre-existing stale bridge columns idempotently.
    ts_with_stale = pd.DataFrame(
        {
            "Year": [2024],
            "State_Abbr": ["ct"],
            "FIPSCode": ["900108070"],
            "Jurisdiction_Name": ["  Bridgeport   Town "],
            "county_fips_2022": ["STALE"],
        }
    )
    min_bridge = pd.DataFrame(
        {
            "Year": [2024],
            "State_Abbr": ["CT"],
            "FIPSCode": ["0900108070"],
            "Jurisdiction_Name": ["BRIDGEPORT TOWN"],
            "county_fips_2022": ["09120"],
        }
    )
    reattached = align_eavs_geo_bridge(ts_with_stale, min_bridge, bridge_cols=("county_fips_2022",))
    assert reattached["county_fips_2022"].tolist() == ["09120"]
