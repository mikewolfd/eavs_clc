"""Offline unit tests for L2 dimension anchors and ``dim_vcu_jurisdiction``."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from companions.dimensions import (
    ADMIN_AUTHORITY_GRAINS,
    DATASET_SPECS,
    DIM_COUNTY_2022_SCHEMA,
    DIM_STATE_SCHEMA,
    DIM_VCU_JURISDICTION_SCHEMA,
    EAVS_REPORTING_GRAINS,
    MUNICIPALITY_EAVS_STATES,
    VCU_ADMIN_GRAINS,
    build_all_dimensions,
    build_county_dimensions_and_bridge,
    build_dim_state,
    build_dim_vcu_jurisdiction,
    build_vcu_name_lookup,
    normalize_vcu_muni_name,
)
from eavs.io import write_parquet_atomic


def _stage_synthetic_geo_bridge(data_dir: Path) -> Path:
    """Write a realistic multi-state synthetic ``eavs_geo_bridge.parquet`` for offline tests."""
    rows = [
        # CT towns (legacy 2020 county -> 2022 Planning Region)
        {
            "eavs_row_id": "2020|CT|0900104720|BETHEL TOWN|1",
            "canonical_geo_id": "0900104720",
            "Year": 2020,
            "State_Abbr": "CT",
            "FIPSCode": "0900104720",
            "Jurisdiction_Name": "BETHEL TOWN",
            "county_fips_2020": "09001",
            "county_fips_2022": "09190",
            "geo_resolution": "municipality_single_county",
        },
        {
            "eavs_row_id": "2024|CT|0900104720|BETHEL TOWN|1",
            "canonical_geo_id": "0900104720",
            "Year": 2024,
            "State_Abbr": "CT",
            "FIPSCode": "0900104720",
            "Jurisdiction_Name": "BETHEL TOWN",
            "county_fips_2020": "09001",
            "county_fips_2022": "09190",
            "geo_resolution": "municipality_single_county",
        },
        # MA city + town
        {
            "eavs_row_id": "2024|MA|2502507000|BOSTON CITY|1",
            "canonical_geo_id": "2502507000",
            "Year": 2024,
            "State_Abbr": "MA",
            "FIPSCode": "2502507000",
            "Jurisdiction_Name": "BOSTON CITY",
            "county_fips_2020": "25025",
            "county_fips_2022": "25025",
            "geo_resolution": "municipality_single_county",
        },
        {
            "eavs_row_id": "2024|MA|2501711000|CAMBRIDGE CITY|1",
            "canonical_geo_id": "2501711000",
            "Year": 2024,
            "State_Abbr": "MA",
            "FIPSCode": "2501711000",
            "Jurisdiction_Name": "CAMBRIDGE CITY",
            "county_fips_2020": "25017",
            "county_fips_2022": "25017",
            "geo_resolution": "municipality_single_county",
        },
        # ME town + statewide UOCAVA
        {
            "eavs_row_id": "2024|ME|2300102060|AUBURN|1",
            "canonical_geo_id": "2300102060",
            "Year": 2024,
            "State_Abbr": "ME",
            "FIPSCode": "2300102060",
            "Jurisdiction_Name": "AUBURN",
            "county_fips_2020": "23001",
            "county_fips_2022": "23001",
            "geo_resolution": "municipality_single_county",
        },
        {
            "eavs_row_id": "2024|ME|2309900000|UOCAVA-ME|1",
            "canonical_geo_id": "ME_NAME_UOCAVA_ME",
            "Year": 2024,
            "State_Abbr": "ME",
            "FIPSCode": "2309900000",
            "Jurisdiction_Name": "UOCAVA-ME",
            "county_fips_2020": None,
            "county_fips_2022": None,
            "geo_resolution": "statewide",
        },
        # NH town (00) + two wards in the same county (01, 02)
        {
            "eavs_row_id": "2024|NH|3300101060|ALTON 00|1",
            "canonical_geo_id": "3300101060",
            "Year": 2024,
            "State_Abbr": "NH",
            "FIPSCode": "3300101060",
            "Jurisdiction_Name": "ALTON 00",
            "county_fips_2020": "33001",
            "county_fips_2022": "33001",
            "geo_resolution": "municipality_single_county",
        },
        {
            "eavs_row_id": "2024|NH|3300140180|LACONIA 01|1",
            "canonical_geo_id": "3300140180",
            "Year": 2024,
            "State_Abbr": "NH",
            "FIPSCode": "3300140180",
            "Jurisdiction_Name": "LACONIA 01",
            "county_fips_2020": "33001",
            "county_fips_2022": "33001",
            "geo_resolution": "municipality_single_county",
        },
        {
            "eavs_row_id": "2024|NH|3300140181|LACONIA 02|1",
            "canonical_geo_id": "3300140181",
            "Year": 2024,
            "State_Abbr": "NH",
            "FIPSCode": "3300140181",
            "Jurisdiction_Name": "LACONIA 02",
            "county_fips_2020": "33001",
            "county_fips_2022": "33001",
            "geo_resolution": "municipality_single_county",
        },
        # RI town
        {
            "eavs_row_id": "2024|RI|4400977000|WESTERLY TOWN|1",
            "canonical_geo_id": "4400977000",
            "Year": 2024,
            "State_Abbr": "RI",
            "FIPSCode": "4400977000",
            "Jurisdiction_Name": "WESTERLY TOWN",
            "county_fips_2020": "44009",
            "county_fips_2022": "44009",
            "geo_resolution": "municipality_single_county",
        },
        # VT town observed in shifted year (2024), VT town only in clean year (2022), VT county 2006
        {
            "eavs_row_id": "2024|VT|5000764300|SHELBURNE|1",
            "canonical_geo_id": "5000764300",
            "Year": 2024,
            "State_Abbr": "VT",
            "FIPSCode": "5000764300",
            "Jurisdiction_Name": "SHELBURNE",
            "county_fips_2020": "50007",
            "county_fips_2022": "50007",
            "geo_resolution": "municipality_single_county",
        },
        {
            "eavs_row_id": "2022|VT|5000100325|ADDISON|1",
            "canonical_geo_id": "5000100325",
            "Year": 2022,
            "State_Abbr": "VT",
            "FIPSCode": "5000100325",
            "Jurisdiction_Name": "ADDISON",
            "county_fips_2020": "50001",
            "county_fips_2022": "50001",
            "geo_resolution": "municipality_single_county",
        },
        {
            "eavs_row_id": "2006|VT|5000700000|CHITTENDEN COUNTY|1",
            "canonical_geo_id": "50007",
            "Year": 2006,
            "State_Abbr": "VT",
            "FIPSCode": "5000700000",
            "Jurisdiction_Name": "CHITTENDEN COUNTY",
            "county_fips_2020": "50007",
            "county_fips_2022": "50007",
            "geo_resolution": "county",
        },
        # WI single-county city, ambiguous town across 2 counties, and multi-county city
        {
            "eavs_row_id": "2024|WI|39225|CITY OF KENOSHA - KENOSHA COUNTY|1",
            "canonical_geo_id": "WI_39225",
            "Year": 2024,
            "State_Abbr": "WI",
            "FIPSCode": "39225",
            "Jurisdiction_Name": "CITY OF KENOSHA - KENOSHA COUNTY",
            "county_fips_2020": "55059",
            "county_fips_2022": "55059",
            "geo_resolution": "municipality_single_county",
        },
        {
            "eavs_row_id": "2024|WI|32775|TOWN OF HARMONY - PRICE COUNTY|1",
            "canonical_geo_id": "WI_32775",
            "Year": 2024,
            "State_Abbr": "WI",
            "FIPSCode": "32775",
            "Jurisdiction_Name": "TOWN OF HARMONY - PRICE COUNTY",
            "county_fips_2020": "55099",
            "county_fips_2022": "55099",
            "geo_resolution": "municipality_single_county",
        },
        {
            "eavs_row_id": "2024|WI|32800|TOWN OF HARMONY - ROCK COUNTY|1",
            "canonical_geo_id": "WI_32800",
            "Year": 2024,
            "State_Abbr": "WI",
            "FIPSCode": "32800",
            "Jurisdiction_Name": "TOWN OF HARMONY - ROCK COUNTY",
            "county_fips_2020": "55105",
            "county_fips_2022": "55105",
            "geo_resolution": "municipality_single_county",
        },
        {
            "eavs_row_id": "2024|WI|02375|CITY OF APPLETON - MULTIPLE COUNTIES|1",
            "canonical_geo_id": "WI_02375",
            "Year": 2024,
            "State_Abbr": "WI",
            "FIPSCode": "02375",
            "Jurisdiction_Name": "CITY OF APPLETON - MULTIPLE COUNTIES",
            "county_fips_2020": None,
            "county_fips_2022": None,
            "geo_resolution": "multi_county",
        },
        # IL municipal board + MI county
        {
            "eavs_row_id": "2024|IL|1714000000|CHICAGO CITY|1",
            "canonical_geo_id": "1714000000",
            "Year": 2024,
            "State_Abbr": "IL",
            "FIPSCode": "1714000000",
            "Jurisdiction_Name": "CHICAGO CITY",
            "county_fips_2020": "17031",
            "county_fips_2022": "17031",
            "geo_resolution": "municipal_board",
        },
        {
            "eavs_row_id": "2024|MI|2616300000|WAYNE COUNTY|1",
            "canonical_geo_id": "26163",
            "Year": 2024,
            "State_Abbr": "MI",
            "FIPSCode": "2616300000",
            "Jurisdiction_Name": "WAYNE COUNTY",
            "county_fips_2020": "26163",
            "county_fips_2022": "26163",
            "geo_resolution": "county",
        },
    ]
    out = data_dir / "cleaned" / "eavs_geo_bridge.parquet"
    write_parquet_atomic(pd.DataFrame(rows), out)
    return out


def test_dim_state_governance_grains_and_schema() -> None:
    """dim_state keeps existing PK/columns and adds exact NIST governance metadata."""
    df = build_dim_state()
    assert list(df.columns) == DIM_STATE_SCHEMA.names
    assert len(df) == 56
    assert df["State_Abbr"].is_unique
    assert set(df["eavs_reporting_grain"]).issubset(set(EAVS_REPORTING_GRAINS))
    assert set(df["admin_authority_grain"]).issubset(set(ADMIN_AUTHORITY_GRAINS))

    by_st = df.set_index("State_Abbr")
    for st in ("CT", "MA", "ME", "NH", "RI", "VT", "WI"):
        assert by_st.loc[st, "eavs_reporting_grain"] == "municipality"
        assert by_st.loc[st, "admin_authority_grain"] == "municipality"
        assert bool(by_st.loc[st, "has_county_election_admin"]) is False

    # Michigan: county-reported in EAVS, municipality + county administered in practice.
    assert by_st.loc["MI", "eavs_reporting_grain"] == "county"
    assert by_st.loc["MI", "admin_authority_grain"] == "municipality_and_county"
    assert bool(by_st.loc["MI", "has_county_election_admin"]) is True

    for st in ("IL", "MO"):
        assert by_st.loc[st, "eavs_reporting_grain"] == "county_and_board"
        assert by_st.loc[st, "admin_authority_grain"] == "mixed"
        assert bool(by_st.loc[st, "has_county_election_admin"]) is True

    assert by_st.loc["AK", "eavs_reporting_grain"] == "statewide"
    assert by_st.loc["AK", "admin_authority_grain"] == "statewide"
    assert bool(by_st.loc["AK", "has_county_election_admin"]) is False

    for st in ("AS", "GU", "MP", "PR", "VI"):
        assert by_st.loc[st, "eavs_reporting_grain"] == "territory_statewide"
        assert by_st.loc[st, "admin_authority_grain"] == "territory_statewide"
        assert bool(by_st.loc[st, "has_county_election_admin"]) is False

    for st in ("CA", "DC", "FL", "TX", "VA"):
        assert by_st.loc[st, "eavs_reporting_grain"] == "county"
        assert by_st.loc[st, "admin_authority_grain"] == "county"
        assert bool(by_st.loc[st, "has_county_election_admin"]) is True


def test_dim_county_2022_statistical_rollup_flags(tmp_path: Path) -> None:
    """dim_county_2022 flags CT/MA/ME/NH/RI/VT/WI as statistical county rollups."""
    _stage_synthetic_geo_bridge(tmp_path)
    _, dim22, _ = build_county_dimensions_and_bridge(tmp_path)
    assert list(dim22.columns) == DIM_COUNTY_2022_SCHEMA.names
    assert dim22["county_fips_2022"].is_unique

    by_fips = dim22.set_index("county_fips_2022")
    # CT Planning Regions, MA/ME/NH/RI/VT/WI counties are statistical rollups.
    for fips in ("09190", "25025", "23001", "33001", "44009", "50007", "55059"):
        assert bool(by_fips.loc[fips, "is_statistical_county_rollup"]) is True
        assert by_fips.loc[fips, "eavs_reporting_grain"] == "municipality"

    # MI and IL counties are NOT statistical municipality rollups.
    assert bool(by_fips.loc["26163", "is_statistical_county_rollup"]) is False
    assert by_fips.loc["26163", "eavs_reporting_grain"] == "county"
    assert bool(by_fips.loc["17031", "is_statistical_county_rollup"]) is False
    assert by_fips.loc["17031", "eavs_reporting_grain"] == "county_and_board"

    assert set(dim22.loc[dim22["is_statistical_county_rollup"], "State_Abbr"]).issubset(
        MUNICIPALITY_EAVS_STATES
    )


def test_city_election_boards_do_not_name_their_county(tmp_path: Path) -> None:
    """Cook County was published as "Chicago City", because the first override for its code won."""
    results = build_all_dimensions(tmp_path, verify_odcs=False)
    names = pd.read_parquet(results["dim_county_2020"]["parquet_path"]).set_index(
        "county_fips_2020"
    )["county_name"]
    assert "Chicago City" not in set(names.dropna())
    assert "Kansas City City" not in set(names.dropna())
    assert names["51515"] == "Bedford City"
    assert names["46113"] == "Shannon County"


def test_build_dim_vcu_jurisdiction_offline_and_lookup(tmp_path: Path) -> None:
    """Offline Tier-A build creates PK-unique dim_vcu_jurisdiction and 1:1 name lookup."""
    _stage_synthetic_geo_bridge(tmp_path)
    results = build_all_dimensions(tmp_path, verify_odcs=True)

    expected_keys = {
        "dim_state",
        "dim_county_2020",
        "dim_county_2022",
        "dim_cd_118",
        "dim_cd_119",
        "dim_cd_120",
        "bridge_county_2020_2022",
        "dim_vcu_jurisdiction",
    }
    assert set(results) == expected_keys
    assert "dim_vcu_jurisdiction" in DATASET_SPECS

    vcu_pq = results["dim_vcu_jurisdiction"]["parquet_path"]
    vcu = pd.read_parquet(vcu_pq)
    assert list(vcu.columns) == DIM_VCU_JURISDICTION_SCHEMA.names
    assert vcu["canonical_geo_id"].notna().all()
    assert vcu["canonical_geo_id"].is_unique
    assert set(vcu["vcu_admin_grain"]).issubset(set(VCU_ADMIN_GRAINS))

    by_id = vcu.set_index("canonical_geo_id")
    # CT Bethel: 2020 + 2024 reporting years, dual FIPS, 10-digit COUSUB
    assert by_id.loc["0900104720", "county_fips_2020"] == "09001"
    assert by_id.loc["0900104720", "county_fips_2022"] == "09190"
    assert by_id.loc["0900104720", "cousub_geoid_10"] == "0900104720"
    assert by_id.loc["0900104720", "normalized_muni_name"] == "BETHEL"
    assert int(by_id.loc["0900104720", "first_eavs_year"]) == 2020
    assert int(by_id.loc["0900104720", "last_eavs_year"]) == 2024
    assert by_id.loc["0900104720", "reporting_years_csv"] == "2020,2024"

    # NH wards vs towns
    assert by_id.loc["3300101060", "vcu_admin_grain"] == "town"
    assert by_id.loc["3300140180", "vcu_admin_grain"] == "ward"
    assert by_id.loc["3300140180", "normalized_muni_name"] == "LACONIA"

    # WI multi-county has NULL county_fips_2022 and is_multi_county_vcu=True
    assert bool(by_id.loc["WI_02375", "is_multi_county_vcu"]) is True
    assert bool(by_id.loc["WI_02375", "is_sub_county_vcu"]) is True
    assert pd.isna(by_id.loc["WI_02375", "county_fips_2022"])
    assert by_id.loc["WI_02375", "vcu_admin_grain"] == "city"

    # IL municipal board & MI county
    assert by_id.loc["1714000000", "vcu_admin_grain"] == "municipal_board"
    assert bool(by_id.loc["1714000000", "is_sub_county_vcu"]) is True
    assert by_id.loc["26163", "vcu_admin_grain"] == "county"
    assert bool(by_id.loc["26163", "is_sub_county_vcu"]) is False

    # VT shift quarantine: True on 2024 Shelburne, False on 2022-only Addison & 2006 county
    assert bool(by_id.loc["5000764300", "vt_shift_quarantine_flag"]) is True
    assert bool(by_id.loc["5000100325", "vt_shift_quarantine_flag"]) is False
    assert bool(by_id.loc["50007", "vt_shift_quarantine_flag"]) is False

    # Strictly 1:1 unambiguous lookup helper for IRS 990 / ME absentee
    lookup = build_vcu_name_lookup(vcu)
    assert lookup[("MA", "BOSTON")] == "25025"
    assert lookup[("MA", "CAMBRIDGE")] == "25017"
    assert lookup[("ME", "AUBURN")] == "23001"
    assert lookup[("WI", "KENOSHA")] == "55059"
    # NH Laconia wards 01 & 02 agree on Belknap County 33001 -> retained!
    assert lookup[("NH", "LACONIA")] == "33001"
    # WI Town of Harmony spans Price (55099) & Rock (55105) -> ambiguous -> excluded!
    assert ("WI", "HARMONY") not in lookup
    # Multi-county WI Appleton has NULL county_fips_2022 -> excluded!
    assert ("WI", "APPLETON") not in lookup
    # County-level rows excluded from municipal lookup
    assert ("MI", "WAYNE COUNTY") not in lookup


def test_dim_vcu_optional_mi_coa_and_empty_bridge_offline(tmp_path: Path) -> None:
    """Empty data_dir still seeds CT's 169 towns offline; optional MI COA enriches MI VCUs."""
    # 1. Empty data_dir -> offline fallback seeds CT 169 towns from packaged CSV asset
    vcu_empty = build_dim_vcu_jurisdiction(tmp_path)
    assert len(vcu_empty) == 169
    assert (vcu_empty["State_Abbr"] == "CT").all()
    assert vcu_empty["canonical_geo_id"].is_unique

    # 2. Optional MI COA parquet in extra_roots gracefully appends MI townships/cities
    extra = tmp_path / "extra_root"
    mi_coa = pd.DataFrame(
        [
            {
                "State_Abbr": "MI",
                "county_fips_2022": "26163",
                "county_fips_2020": "26163",
                "jurisdiction_id": "MI-8201",
                "jurisdiction_name": "City of Detroit",
                "jurisdiction_type": "city",
            },
            {
                "State_Abbr": "MI",
                "county_fips_2022": "26163",
                "county_fips_2020": "26163",
                "jurisdiction_id": "MI-8202",
                "jurisdiction_name": "Canton Charter Township",
                "jurisdiction_type": "township",
            },
        ]
    )
    write_parquet_atomic(mi_coa, extra / "mi_wa_va_election_coa_actuals.parquet")
    vcu_with_mi = build_dim_vcu_jurisdiction(
        tmp_path,
        extra_roots=[extra],
        valid_county_fips_2022={
            "26163",
            "09110",
            "09120",
            "09130",
            "09140",
            "09150",
            "09160",
            "09170",
            "09180",
            "09190",
        },
    )
    mi_rows = vcu_with_mi.loc[vcu_with_mi["State_Abbr"] == "MI"].set_index("canonical_geo_id")
    assert len(mi_rows) == 2
    assert mi_rows.loc["MI_COA_MI-8201", "vcu_admin_grain"] == "city"
    assert mi_rows.loc["MI_COA_MI-8202", "vcu_admin_grain"] == "township"
    lookup = build_vcu_name_lookup(vcu_with_mi)
    assert lookup[("MI", "DETROIT")] == "26163"
    assert lookup[("MI", "CANTON")] == "26163"


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("CITY OF KENOSHA - KENOSHA COUNTY", "KENOSHA"),
        ("CITY OF APPLETON - MULTIPLE COUNTIES", "APPLETON"),
        ("LACONIA 01", "LACONIA"),
        ("ALTON 00", "ALTON"),
        ("BOSTON CITY", "BOSTON"),
        ("Saint Johnsbury", "ST JOHNSBURY"),
        ("MARTIN'S LOCATION 00", "MARTINS LOCATION"),
    ],
)
def test_normalize_vcu_muni_name(raw: str, expected: str) -> None:
    assert normalize_vcu_muni_name(raw) == expected
