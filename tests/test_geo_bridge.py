"""Offline unit & integration tests for eavs.geo_bridge (Stream 2B / PR-4)."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
import pytest

from eavs.fips import GEO_RESOLUTIONS, load_ct_planning_region_map
import eavs.geo_bridge as geo_bridge_mod
from eavs.geo_bridge import (
    CT_TOWN_NAME_TO_COUSUB_FIPS,
    align_eavs_geo_bridge,
    build_geo_bridge,
    flag_regist_tot_jumps,
    load_historical_overrides,
    load_or_build_geo_bridge,
    main,
)


def test_load_historical_overrides_integrity_and_validation(tmp_path: Path) -> None:
    overrides = load_historical_overrides()
    assert len(overrides) == 144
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
    assert bridge.loc["2012|IL|NA|AURORA CITY|1", "county_fips_2022"] == "17089"
    assert bridge.loc["2012|IL|NA|AURORA CITY|1", "geo_resolution"] == "municipal_board"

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

    # 4. Mixed-case rows in ts_df without eavs_row_id must fall back to case-insensitive 4-tuple
    #    alignment even when another row matches bridge eavs_row_id verbatim (R2-3 Finding 6).
    bridge_ct = build_geo_bridge(
        pd.DataFrame(
            {
                "Year": [2024, 2024],
                "State_Abbr": ["CT", "CT"],
                "FIPSCode": ["0900108070", "0900337070"],
                "Jurisdiction_Name": ["BRIDGEPORT TOWN", "HARTFORD TOWN"],
            }
        ),
        out_path=None,
    )
    ts_mixed_case = pd.DataFrame(
        {
            "Year": [2024, 2024],
            "State_Abbr": ["CT", "ct"],
            "FIPSCode": ["0900108070", "900337070"],
            "Jurisdiction_Name": ["BRIDGEPORT TOWN", "Hartford Town"],
        }
    )
    mixed_attached = align_eavs_geo_bridge(
        ts_mixed_case, bridge_ct, bridge_cols=("canonical_geo_id", "county_fips_2022")
    )
    assert mixed_attached["county_fips_2022"].tolist() == ["09120", "09110"]
    assert mixed_attached["canonical_geo_id"].tolist() == ["0900108070", "0900337070"]


def test_load_or_build_geo_bridge_precedence_and_isolation(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    assert not hasattr(geo_bridge_mod, "PARQUET_KWARGS")
    ts = pd.DataFrame(
        {
            "Year": [2024],
            "State_Abbr": ["CT"],
            "FIPSCode": ["0900108070"],
            "Jurisdiction_Name": ["BRIDGEPORT TOWN"],
        }
    )

    # 1. Explicit path missing -> FileNotFoundError.
    with pytest.raises(FileNotFoundError, match="geo bridge"):
        load_or_build_geo_bridge(ts, geo_bridge_path=tmp_path / "missing_bridge.parquet")

    # 2. Explicit path present -> loaded verbatim.
    explicit_path = tmp_path / "explicit_bridge.parquet"
    explicit_df = build_geo_bridge(ts, out_path=None).assign(marker="explicit")
    explicit_df.to_parquet(explicit_path, index=False)
    loaded_explicit = load_or_build_geo_bridge(ts, geo_bridge_path=explicit_path)
    assert loaded_explicit["marker"].tolist() == ["explicit"]

    # 3. Sibling discovery next to ts_path loads the sibling bridge.
    custom_dir = tmp_path / "custom_run"
    custom_dir.mkdir()
    ts_path = custom_dir / "timeseries.parquet"
    sibling_path = custom_dir / "eavs_geo_bridge.parquet"
    build_geo_bridge(ts, out_path=None).assign(marker="sibling").to_parquet(
        sibling_path, index=False
    )
    loaded_sibling = load_or_build_geo_bridge(ts, ts_path=ts_path)
    assert loaded_sibling["marker"].tolist() == ["sibling"]

    # 4. Custom ts_path WITHOUT sibling auto-builds from ts_df and NEVER leaks global bridge.
    global_bridge_path = tmp_path / "global_repo_data" / "eavs_geo_bridge.parquet"
    global_bridge_path.parent.mkdir()
    build_geo_bridge(ts, out_path=None).assign(marker="GLOBAL_LEAK").to_parquet(
        global_bridge_path, index=False
    )
    monkeypatch.setattr(geo_bridge_mod, "GEO_BRIDGE_PATH", global_bridge_path)

    isolated_dir = tmp_path / "isolated_run"
    isolated_dir.mkdir()
    built_from_ts_path = load_or_build_geo_bridge(ts, ts_path=isolated_dir / "timeseries.parquet")
    assert "marker" not in built_from_ts_path.columns
    assert built_from_ts_path["county_fips_2022"].tolist() == ["09120"]

    # 5. Neither path specified -> auto-builds in memory from ts_df.
    built_auto = load_or_build_geo_bridge(ts)
    assert "marker" not in built_auto.columns
    assert built_auto["county_fips_2022"].tolist() == ["09120"]


def test_maine_synthetic_23099_townships_map_to_real_counties_without_leaking_23099() -> None:
    ts = pd.DataFrame(
        {
            "Year": [2024] * 6,
            "State_Abbr": ["ME"] * 6,
            "FIPSCode": [
                "2309999901",
                "2309999902",
                "2309999903",
                "2309999904",
                "2309999905",
                "2309999999",  # Un-overridden synthetic placeholder must stay unmapped!
            ],
            "Jurisdiction_Name": [
                "ALBANY TWP",
                "CHEBEAGUE ISLAND",
                "EDMUNDS TWP",
                "INDIAN TOWNSHIP",
                "ROCKWOOD STRIP TWP",
                "UNKNOWN UNORGANIZED TWP",
            ],
            "regist_tot": [360, 358, 245, 467, 267, 50],
        }
    )
    bridge = build_geo_bridge(ts, out_path=None).set_index("FIPSCode")
    expected = {
        "2309999901": "23017",  # Oxford County
        "2309999902": "23005",  # Cumberland County
        "2309999903": "23029",  # Washington County
        "2309999904": "23029",  # Washington County
        "2309999905": "23025",  # Somerset County
    }
    for code, county_fips in expected.items():
        row = bridge.loc[code]
        assert row["canonical_geo_id"] == code
        assert row["county_fips_2020"] == county_fips
        assert row["county_fips_2022"] == county_fips
        assert row["geo_resolution"] == "municipality_single_county"

    assert "23099" not in set(bridge["county_fips_2020"].dropna())
    assert "23099" not in set(bridge["county_fips_2022"].dropna())

    unknown = bridge.loc["2309999999"]
    assert pd.isna(unknown["county_fips_2020"])
    assert pd.isna(unknown["county_fips_2022"])
    assert unknown["geo_resolution"] == "unmapped"


def test_nh_low_and_burbanks_grant_override_and_single_owner_parity() -> None:
    """R6 Root Cause 3: NH LOW & BURBANKS GRANT 00 resolves to Coos County (33007) across years."""
    from eavs.fips import derive_county_fips

    ts = pd.DataFrame(
        {
            "Year": [2020, 2024],
            "State_Abbr": ["NH", "NH"],
            "FIPSCode": [None, "3300743620"],
            "Jurisdiction_Name": ["LOW & BURBANKS GRANT 00", "LOW & BURBANKS GRANT 00"],
            "regist_tot": [0, 0],
        }
    )
    bridge = build_geo_bridge(ts, out_path=None).set_index("Year")
    derived = derive_county_fips(
        ts["FIPSCode"], ts["State_Abbr"], ts["Jurisdiction_Name"], year=ts["Year"]
    )
    assert derived.tolist() == ["33007", "33007"]
    for yr in (2020, 2024):
        assert bridge.loc[yr, "canonical_geo_id"] == "3300743620"
        assert bridge.loc[yr, "county_fips_2020"] == "33007"
        assert bridge.loc[yr, "county_fips_2022"] == "33007"
        assert bridge.loc[yr, "geo_resolution"] == "municipality_single_county"


def test_r7_override_year_validation_and_geo_bridge_code_compatibility(tmp_path: Path) -> None:
    """R7: reject blank/fractional min/max_year; enforce _override_code_compatible in geo_bridge."""
    header = (
        "state_abbr,jurisdiction_name,min_year,max_year,canonical_geo_id,"
        "county_fips_2020,county_fips_2022,geo_resolution,notes\n"
    )
    for fname, row_str, match in (
        (
            "blank_min.csv",
            "IL,PEORIA CITY,,2016,IL_BOARD_PEORIA,17143,17143,municipal_board,blank\n",
            "empty/null",
        ),
        (
            "blank_max.csv",
            "IL,PEORIA CITY,2004,,IL_BOARD_PEORIA,17143,17143,municipal_board,blank\n",
            "empty/null",
        ),
        (
            "float_min.csv",
            "IL,PEORIA CITY,2004.5,2016,IL_BOARD_PEORIA,17143,17143,municipal_board,frac\n",
            "non-integer",
        ),
        (
            "float_max.csv",
            "IL,PEORIA CITY,2004,2016.25,IL_BOARD_PEORIA,17143,17143,municipal_board,frac\n",
            "non-integer",
        ),
    ):
        p = tmp_path / fname
        p.write_text(header + row_str, encoding="utf-8")
        with pytest.raises(ValueError, match=match):
            load_historical_overrides(p)

    # Custom overrides: statewide 10-digit 0200000000 matches AK override, while an incompatible
    # county FIPS on a matching jurisdiction name does NOT trigger the override.
    custom_ov = tmp_path / "custom_overrides.csv"
    custom_ov.write_text(
        header
        + "AK,ALASKA,2004,2030,02000,,,statewide,ak\n"
        + "PR,PUERTO RICO,2004,2030,72000,,,territory_statewide,pr\n"
        + "NH,CUSTOM GRANT,2020,2024,3300799999,33007,33007,municipality_single_county,nh\n",
        encoding="utf-8",
    )
    ts = pd.DataFrame(
        {
            "Year": [2024, 2024, 2022, 2022],
            "State_Abbr": ["AK", "PR", "NH", "NH"],
            "FIPSCode": ["0200000000", "7200000000", None, "3301500000"],
            "Jurisdiction_Name": ["ALASKA", "PUERTO RICO", "CUSTOM GRANT", "CUSTOM GRANT"],
            "regist_tot": [100_000, 100_000, 10, 500],
        }
    )
    bridge = build_geo_bridge(ts, out_path=None, overrides_path=custom_ov).set_index("eavs_row_id")
    assert bridge.loc["2024|AK|0200000000|ALASKA|1", "canonical_geo_id"] == "02000"
    assert bridge.loc["2024|AK|0200000000|ALASKA|1", "geo_resolution"] == "statewide"
    assert bridge.loc["2024|PR|7200000000|PUERTO RICO|1", "canonical_geo_id"] == "72000"
    assert bridge.loc["2024|PR|7200000000|PUERTO RICO|1", "geo_resolution"] == "territory_statewide"
    # Compatible null FIPS uses custom NH override.
    assert bridge.loc["2022|NH|NA|CUSTOM GRANT|1", "canonical_geo_id"] == "3300799999"
    assert bridge.loc["2022|NH|NA|CUSTOM GRANT|1", "county_fips_2022"] == "33007"
    # Incompatible Rockingham County FIPS 3301500000 is NOT hijacked by Coos override 33007!
    assert bridge.loc["2022|NH|3301500000|CUSTOM GRANT|1", "canonical_geo_id"] == "33015"
    assert bridge.loc["2022|NH|3301500000|CUSTOM GRANT|1", "county_fips_2022"] == "33015"
    assert bridge.loc["2022|NH|3301500000|CUSTOM GRANT|1", "geo_resolution"] == "county"


def test_r8_pre_recoded_10digit_county_overrides_remain_compatible() -> None:
    """R8 Finding 3: 10-digit SSCCC00000 pre-recoded county FIPS match county overrides."""
    ts = pd.DataFrame(
        {
            "Year": [2012, 2012, 2006],
            "State_Abbr": ["SD", "VA", "CT"],
            "FIPSCode": ["4611300000", "5151500000", "0900100000"],
            "Jurisdiction_Name": ["SHANNON COUNTY", "BEDFORD CITY", "FAIRFIELD COUNTY"],
            "regist_tot": [8_000, 4_000, 500_000],
        }
    )
    bridge = build_geo_bridge(ts, out_path=None).set_index("eavs_row_id")
    assert bridge.loc["2012|SD|4611300000|SHANNON COUNTY|1", "canonical_geo_id"] == "46102"
    assert bridge.loc["2012|SD|4611300000|SHANNON COUNTY|1", "county_fips_2020"] == "46113"
    assert bridge.loc["2012|SD|4611300000|SHANNON COUNTY|1", "county_fips_2022"] == "46102"
    assert bridge.loc["2012|VA|5151500000|BEDFORD CITY|1", "canonical_geo_id"] == "51515"
    assert bridge.loc["2012|VA|5151500000|BEDFORD CITY|1", "county_fips_2020"] == "51515"
    assert bridge.loc["2012|VA|5151500000|BEDFORD CITY|1", "county_fips_2022"] == "51019"
    assert bridge.loc["2006|CT|0900100000|FAIRFIELD COUNTY|1", "county_fips_2020"] == "09001"
    assert pd.isna(bridge.loc["2006|CT|0900100000|FAIRFIELD COUNTY|1", "county_fips_2022"])


def test_swapped_maine_town_codes_go_to_the_named_town() -> None:
    rows = pd.DataFrame(
        {
            "eavs_row_id": ["a", "b", "c"],
            "Year": [2024, 2024, 2024],
            "State_Abbr": ["ME", "ME", "ME"],
            "FIPSCode": ["2301955225", "2303155085", "2300560545"],
            "Jurisdiction_Name": ["OLD ORCHARD BEACH", "OLD TOWN", "PORTLAND"],
            "regist_tot": [9265, 7215, 60000],
        }
    )
    bridge = build_geo_bridge(rows, out_path=None).set_index("Jurisdiction_Name")
    assert bridge.loc["OLD ORCHARD BEACH", "canonical_geo_id"] == "2303155085"
    assert bridge.loc["OLD ORCHARD BEACH", "county_fips_2022"] == "23031"
    assert bridge.loc["OLD TOWN", "canonical_geo_id"] == "2301955225"
    assert bridge.loc["OLD TOWN", "county_fips_2022"] == "23019"
    assert bridge.loc["PORTLAND", "canonical_geo_id"] == "2300560545"
