"""Regression tests for PR #33: FIPS preservation, county_fips, Arrow dtypes, ERS join."""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

from eavs.clean_timeseries import clean_timeseries, load_column_mapping
from eavs.fips import (
    EAVS_STATE_ABBRS,
    GEO_RESOLUTIONS,
    MUNICIPAL_BOARD_NAME_TO_PLACE_FIPS,
    PLACE_TO_COUNTY_FIPS,
    STATE_ABBR_TO_FIPS,
    STATE_FIPS_TO_ABBR,
    SYNTHETIC_COUNTY_PREFIXES,
    SYNTHETIC_FIPS_TO_COUNTY_FIPS,
    WI_COUNTY_NAME_TO_FIPS,
    align_by_eavs_row_id_or_4tuple,
    assign_eavs_row_id,
    classify_geo_resolution,
    derive_county_fips,
    has_valid_eavs_row_id,
    make_normalized_4tuple_key,
    normalize_fips_scalar,
    normalize_fips_series,
    normalize_state_full,
    parse_wi_county_fips,
)
from eavs.io import (
    apply_arrow_schema,
    clean_opt_str,
    col_nonneg,
    is_exact_int_array,
    nonneg_float,
    normalize_year_state_keys,
    parse_nonneg_int,
    safe_rate,
    to_arrow_string,
)
from usda_ers.clean import merge_ERS_to_EAVS


def _write_raw_csv(path: Path, rows: list[dict[str, object]]) -> Path:
    cols = [c["raw_name"] for c in load_column_mapping("timeseries", "2.0")]
    pd.DataFrame([{**{c: 0 for c in cols}, **r} for r in rows])[cols].to_csv(path, index=False)
    return path


def test_preserves_jurisdiction_fips_derives_county_fips_and_avoids_zero_na(tmp_path: Path) -> None:
    raw = _write_raw_csv(
        tmp_path / "raw.csv",
        [
            {
                "FIPSCode": "2300300800",
                "Jurisdiction_Name": "ALLAGASH",
                "State_Full": "MAINE",
                "State_Abbr": "ME",
                "Year": 2024,
            },
            {
                "FIPSCode": "2300301220",
                "Jurisdiction_Name": "AMITY",
                "State_Full": "MAINE",
                "State_Abbr": "ME",
                "Year": 2024,
            },
            {
                "FIPSCode": "100100000",
                "Jurisdiction_Name": "AUTAUGA",
                "State_Full": "ALABAMA",
                "State_Abbr": "AL",
                "Year": 2024,
            },
            {
                "FIPSCode": "00100",
                "Jurisdiction_Name": "ABBOTSFORD",
                "State_Full": "WISCONSIN",
                "State_Abbr": "WI",
                "Year": 2024,
            },
            {
                "FIPSCode": "23",
                "Jurisdiction_Name": "UOCAVA-ME",
                "State_Full": "MAINE",
                "State_Abbr": "ME",
                "Year": 2024,
            },
            {
                "FIPSCode": None,
                "Jurisdiction_Name": "PUERTO RICO",
                "State_Full": "PUERTO RICO",
                "State_Abbr": "PR",
                "Year": 2020,
            },
        ],
    )
    df = clean_timeseries(raw_path=raw, out_path=tmp_path / "out.parquet")
    by_name = df.set_index("Jurisdiction_Name")

    assert by_name.loc["ALLAGASH", "FIPSCode"] == "2300300800"
    assert by_name.loc["AMITY", "FIPSCode"] == "2300301220"
    assert by_name.loc["ALLAGASH", "county_fips"] == "23003"
    assert by_name.loc["AMITY", "county_fips"] == "23003"
    assert by_name.loc["AUTAUGA", "FIPSCode"] == "0100100000"
    assert by_name.loc["AUTAUGA", "county_fips"] == "01001"
    assert by_name.loc["ABBOTSFORD", "FIPSCode"] == "00100"
    assert pd.isna(by_name.loc["ABBOTSFORD", "county_fips"])
    assert by_name.loc["UOCAVA-ME", "FIPSCode"] == "23"
    assert pd.isna(by_name.loc["UOCAVA-ME", "county_fips"])
    assert pd.isna(by_name.loc["PUERTO RICO", "FIPSCode"])
    assert (df["FIPSCode"] == "0<NA>").fillna(False).sum() == 0


def test_normalizes_state_full_and_arrow_year_boolean_masks(tmp_path: Path) -> None:
    raw = _write_raw_csv(
        tmp_path / "raw.csv",
        [
            {
                "FIPSCode": "6000000000",
                "Jurisdiction_Name": "AS",
                "State_Full": "AMERICAN SAOMOA",
                "State_Abbr": "AS",
                "Year": 2020,
            },
            {
                "FIPSCode": "6000000000",
                "Jurisdiction_Name": "AS",
                "State_Full": "AMERICAN SAMOA",
                "State_Abbr": "AS",
                "Year": 2024,
            },
            {
                "FIPSCode": "7800000000",
                "Jurisdiction_Name": "VI",
                "State_Full": "VIRGIN ISLANDS",
                "State_Abbr": "VI",
                "Year": 2022,
            },
            {
                "FIPSCode": "7800000000",
                "Jurisdiction_Name": "VI",
                "State_Full": "U.S. VIRGIN ISLANDS",
                "State_Abbr": "VI",
                "Year": 2024,
            },
        ],
    )
    df = clean_timeseries(raw_path=raw, out_path=tmp_path / "out.parquet")
    assert (df.groupby("State_Abbr")["State_Full"].nunique() == 1).all()
    assert df["county_fips"].isna().all()
    assert int(((df["Year"] == 2024) & (df["State_Abbr"] == "AS")).sum()) == 1


def test_merge_ers_to_eavs_handles_counties_and_new_england_towns() -> None:
    eavs_df = pd.DataFrame(
        {
            "FIPSCode": ["0100100000", "2300300800", "2300301220", "00100"],
            "Jurisdiction_Name": ["AUTAUGA", "ALLAGASH", "AMITY", "ABBOTSFORD"],
            "State_Abbr": ["AL", "ME", "ME", "WI"],
            "Year": [2024, 2024, 2024, 2024],
        }
    )
    ers_df = pd.DataFrame(
        {
            "ers_fips_code": ["1001", "23003"],
            "jurisdiction_name": ["AUTAUGA", "AROOSTOOK"],
            "state_abbr": ["AL", "ME"],
            "rural_urban_continuum_code_2023": [2, 7],
        }
    )
    merged = merge_ERS_to_EAVS(ers_df, eavs_df).set_index("Jurisdiction_Name")
    assert merged.loc["AUTAUGA", "rural_urban_continuum_code_2023"] == 2
    assert merged.loc["ALLAGASH", "rural_urban_continuum_code_2023"] == 7
    assert merged.loc["AMITY", "rural_urban_continuum_code_2023"] == 7
    assert pd.isna(merged.loc["ABBOTSFORD", "rural_urban_continuum_code_2023"])


@pytest.mark.parametrize(
    ("raw_val", "expected"),
    [
        ("0100100000", "0100100000"),
        ("100100000.0", "0100100000"),
        ("100", "00100"),
        ("23", "23"),
        ("<NA>", None),
        (None, None),
    ],
)
def test_normalize_fips_series_edge_cases(raw_val: object, expected: str | None) -> None:
    out = normalize_fips_series(pd.Series([raw_val]))
    assert pd.isna(out.iloc[0]) if expected is None else out.iloc[0] == expected


def test_place_coded_municipal_boards_and_ct_planning_regions() -> None:
    eavs_df = pd.DataFrame(
        {
            "FIPSCode": [
                "1718563000",  # Danville City, IL (Vermilion 17183, NOT Wabash 17185)
                "1718500000",  # Wabash County, IL (17185)
                "1714000000",  # Chicago City, IL (Cook 17031)
                "2938000000",  # Kansas City Election Board, MO (Jackson 29095)
                "0900108070",  # Bridgeport, CT (Greater Bridgeport Planning Region 09120)
                "0900337070",  # Hartford, CT (Capitol Planning Region 09110)
                "2309999901",  # Overridden Maine 23099* township -> Oxford County (23017)
                "2309999999",  # Unmapped synthetic Maine 23099* placeholder
            ],
            "Jurisdiction_Name": [
                "DANVILLE CITY",
                "WABASH COUNTY",
                "CHICAGO CITY",
                "KANSAS CITY CITY",
                "BRIDGEPORT TOWN",
                "HARTFORD TOWN",
                "ALBANY TWP",
                "UNKNOWN UNORGANIZED TWP",
            ],
            "State_Abbr": ["IL", "IL", "IL", "MO", "CT", "CT", "ME", "ME"],
            "Year": [2024] * 8,
        }
    )
    ers_df = pd.DataFrame(
        {
            "ers_fips_code": [17183.0, 17185.0, 17031.0, 29095.0, 9120.0, 9110.0],
            "jurisdiction_name": [
                "VERMILION",
                "WABASH",
                "COOK",
                "JACKSON",
                "BRIDGEPORT PR",
                "CAPITOL PR",
            ],
            "state_abbr": ["IL", "IL", "IL", "MO", "CT", "CT"],
            "rural_urban_continuum_code_2023": [4, 7, 1, 1, 1, 1],
        }
    )
    merged = merge_ERS_to_EAVS(ers_df, eavs_df).set_index("Jurisdiction_Name")
    assert merged.loc["DANVILLE CITY", "county_fips"] == "17183"
    assert merged.loc["DANVILLE CITY", "rural_urban_continuum_code_2023"] == 4
    assert merged.loc["WABASH COUNTY", "county_fips"] == "17185"
    assert merged.loc["WABASH COUNTY", "rural_urban_continuum_code_2023"] == 7
    assert merged.loc["CHICAGO CITY", "county_fips"] == "17031"
    assert merged.loc["CHICAGO CITY", "rural_urban_continuum_code_2023"] == 1
    assert merged.loc["KANSAS CITY CITY", "county_fips"] == "29095"
    assert merged.loc["BRIDGEPORT TOWN", "county_fips"] == "09120"
    assert merged.loc["BRIDGEPORT TOWN", "rural_urban_continuum_code_2023"] == 1
    assert merged.loc["HARTFORD TOWN", "county_fips"] == "09110"
    assert merged.loc["HARTFORD TOWN", "rural_urban_continuum_code_2023"] == 1
    assert merged.loc["ALBANY TWP", "county_fips"] == "23017"
    assert pd.isna(merged.loc["UNKNOWN UNORGANIZED TWP", "county_fips"])


def test_derive_county_fips_requires_state_for_five_digit_codes() -> None:
    # Without state_abbr, a 5-digit code could be a WI MCD colliding with Clarke County, AL (01025).
    assert pd.isna(derive_county_fips(pd.Series(["01025"])).iloc[0])
    assert pd.isna(derive_county_fips(pd.Series(["01025"]), pd.Series(["WI"])).iloc[0])
    assert derive_county_fips(pd.Series(["01025"]), pd.Series(["AL"])).iloc[0] == "01025"


def test_parse_wi_county_fips_covers_all_72_counties_and_edge_cases() -> None:
    assert len(set(WI_COUNTY_NAME_TO_FIPS.values())) == 72
    assert WI_COUNTY_NAME_TO_FIPS["MENOMINEE"] == "55078"
    assert parse_wi_county_fips("CITY OF ADAMS - ADAMS COUNTY") == "55001"
    assert parse_wi_county_fips("CITY OF GREEN BAY - BROWN COUNTY") == "55009"
    assert parse_wi_county_fips("TOWN OF HUDSON - ST. CROIX COUNTY") == "55109"
    assert parse_wi_county_fips("TOWN OF HUDSON - SAINT CROIX COUNTY") == "55109"
    assert parse_wi_county_fips("TOWN OF HUDSON - ST CROIX COUNTY") == "55109"
    assert parse_wi_county_fips("FOND DU LAC COUNTY") == "55039"
    assert parse_wi_county_fips("CITY OF ABBOTSFORD - MULTIPLE COUNTIES") is None
    assert parse_wi_county_fips("ABBOTSFORD") is None
    assert parse_wi_county_fips(None) is None


def test_derive_county_fips_resolves_wi_single_county_and_null_fips_dissolved_towns() -> None:
    fips = pd.Series(
        ["00275", "31000", None, None, "00100", "00100", "00023", "17185", "17185", "29380"]
    )
    states = pd.Series(["WI", "WI", "WI", "WI", "WI", "WI", "ME", "IL", "IL", "MO"])
    jnames = pd.Series(
        [
            "CITY OF ADAMS - ADAMS COUNTY",
            "CITY OF GREEN BAY - BROWN COUNTY",
            "TOWN OF HARRISON - CALUMET COUNTY",
            "ADAMS COUNTY",
            "CITY OF ABBOTSFORD - MULTIPLE COUNTIES",
            "ABBOTSFORD",
            "UOCAVA-ME",
            "DANVILLE CITY",
            "WABASH COUNTY",
            "KANSAS CITY CITY",
        ]
    )
    out = derive_county_fips(fips, states, jnames)
    assert out.iloc[0] == "55001"
    assert out.iloc[1] == "55009"
    assert out.iloc[2] == "55015"
    assert out.iloc[3] == "55001"
    assert pd.isna(out.iloc[4])
    assert pd.isna(out.iloc[5])
    assert pd.isna(out.iloc[6])
    # Legacy 5-digit municipal boards resolve identically to 10-digit codes (no Danville collision).
    assert out.iloc[7] == "17183"
    assert out.iloc[8] == "17185"
    assert out.iloc[9] == "29095"


def test_assign_eavs_row_id_disambiguates_duplicates_nulls_blanks_and_pipes() -> None:
    df = pd.DataFrame(
        {
            "Year": [2004, 2004, 2004, 2012, 2012, 2024, 2024, 2024],
            "State_Abbr": ["WI", "WI", "WI", "NH", "NH", "AL", "AL", "AL"],
            "FIPSCode": [None, "0<NA>", "NA", "33007", "33007", "0100100000", "0100100000", None],
            "Jurisdiction_Name": [
                "APPLETON",
                "APPLETON ",
                "APPLETON",
                "THOMPSON & MESERVE'S PURCHASE 00",
                "THOMPSON & MESERVE'S PURCHASE 00",
                "AUTAUGA|NORTH",
                "AUTAUGA/NORTH\n",
                "   ",
            ],
        }
    )
    ids = assign_eavs_row_id(df)
    assert ids.is_unique
    assert ids.notna().all()
    assert ids.tolist() == [
        "2004|WI|NA|APPLETON|1",
        "2004|WI|NA|APPLETON|2",
        "2004|WI|NA|APPLETON|3",
        "2012|NH|33007|THOMPSON & MESERVE'S PURCHASE 00|1",
        "2012|NH|33007|THOMPSON & MESERVE'S PURCHASE 00|2",
        "2024|AL|0100100000|AUTAUGA/NORTH|1",
        "2024|AL|0100100000|AUTAUGA/NORTH|2",
        "2024|AL|NA|NA|1",
    ]
    # Every emitted ID has exactly 5 pipe-separated fields.
    assert all(len(val.split("|")) == 5 for val in ids.tolist())
    assert assign_eavs_row_id(df.iloc[:0]).empty
    with pytest.raises(ValueError, match="missing required"):
        assign_eavs_row_id(df.drop(columns=["FIPSCode"]))


@pytest.mark.parametrize(
    ("code", "state", "jname", "expected"),
    [
        ("0100100000", "AL", "AUTAUGA COUNTY", "county"),
        ("42017", "PA", "BUCKS COUNTY", "county"),
        ("2300300800", "ME", "ALLAGASH", "municipality_single_county"),
        ("0900108070", "CT", "BRIDGEPORT TOWN", "municipality_single_county"),
        ("31000", "WI", "CITY OF GREEN BAY - BROWN COUNTY", "municipality_single_county"),
        (None, "WI", "TOWN OF HARRISON - CALUMET COUNTY", "municipality_single_county"),
        (None, "WI", "ADAMS COUNTY", "county"),
        ("00100", "WI", "CITY OF ABBOTSFORD - MULTIPLE COUNTIES", "multi_county"),
        (None, "WI", "APPLETON", "unmapped"),
        ("00100", "WI", "ABBOTSFORD", "unmapped"),
        ("1714000000", "IL", "CHICAGO CITY", "municipal_board"),
        ("17185", "IL", "DANVILLE CITY", "municipal_board"),
        ("17185", "IL", "WABASH COUNTY", "county"),
        ("2938000000", "MO", "KANSAS CITY CITY", "municipal_board"),
        ("29380", "MO", "KANSAS CITY CITY", "municipal_board"),
        ("02000", "AK", "ALASKA", "statewide"),
        ("23", "ME", "UOCAVA-ME", "statewide"),
        ("00023", "ME", "UOCAVA-ME", "statewide"),
        (None, "PR", "PUERTO RICO", "territory_statewide"),
        ("60000", "AS", "AMERICAN SAMOA", "territory_statewide"),
        ("2309999901", "ME", "ALBANY TWP", "municipality_single_county"),
        ("2309999901", "ME", None, "municipality_single_county"),
        ("2309999999", "ME", "UNKNOWN TWP", "unmapped"),
        ("23099", "ME", "ALBANY TWP", "unmapped"),
        (None, "NH", "LOW & BURBANKS GRANT 00", "municipality_single_county"),
        (None, "NH", "UNKNOWN UNINCORPORATED", "unmapped"),
    ],
)
def test_classify_geo_resolution_covers_all_seven_classes(
    code: str | None, state: str, jname: str, expected: str
) -> None:
    res = classify_geo_resolution(code, state, jname)
    assert res in GEO_RESOLUTIONS
    assert res == expected


def test_canonical_state_and_municipal_board_registries() -> None:
    assert len(STATE_FIPS_TO_ABBR) == 56
    assert len(STATE_ABBR_TO_FIPS) == 56
    assert len(EAVS_STATE_ABBRS) == 56
    assert STATE_FIPS_TO_ABBR["01"] == "AL"
    assert STATE_FIPS_TO_ABBR["11"] == "DC"
    assert STATE_FIPS_TO_ABBR["72"] == "PR"
    assert {"AS", "GU", "MP", "PR", "VI"}.issubset(EAVS_STATE_ABBRS)
    assert all(STATE_ABBR_TO_FIPS[abbr] == fips for fips, abbr in STATE_FIPS_TO_ABBR.items())
    assert len(PLACE_TO_COUNTY_FIPS) == 7
    assert len(MUNICIPAL_BOARD_NAME_TO_PLACE_FIPS) == 7
    assert MUNICIPAL_BOARD_NAME_TO_PLACE_FIPS[("IL", "DANVILLE CITY")] == "1718563000"
    assert PLACE_TO_COUNTY_FIPS["1718563000"] == "17183"
    assert "23099" in SYNTHETIC_COUNTY_PREFIXES
    assert SYNTHETIC_FIPS_TO_COUNTY_FIPS == {
        "2309999901": "23017",
        "2309999902": "23005",
        "2309999903": "23029",
        "2309999904": "23029",
        "2309999905": "23025",
    }
    assert normalize_fips_scalar("100100000.0") == "0100100000"


def test_derive_county_fips_resolves_maine_23099_overrides_and_nulls_unknown() -> None:
    """R5-1 MINOR-1 & R5-2 P1-2: exact 23099* Maine overrides match geo_bridge 1:1."""
    codes = pd.Series(
        [
            "2309999901",  # Albany Twp -> Oxford County (23017)
            "2309999902",  # Chebeague Island -> Cumberland County (23005)
            "2309999903",  # Edmunds Twp -> Washington County (23029)
            "2309999904",  # Indian Township -> Washington County (23029)
            "2309999905",  # Rockwood Strip Twp -> Somerset County (23025)
            "2309999999",  # Unmapped synthetic 23099* -> None fail-closed
            "23099",  # 5-digit synthetic prefix -> None fail-closed
        ]
    )
    states = pd.Series(["ME"] * len(codes))
    out_with_state = derive_county_fips(codes, states)
    out_bare = derive_county_fips(codes)

    expected = ["23017", "23005", "23029", "23029", "23025"]
    assert out_with_state.iloc[:5].tolist() == expected
    assert out_bare.iloc[:5].tolist() == expected
    assert out_with_state.iloc[5:].isna().all()
    assert out_bare.iloc[5:].isna().all()


def test_align_by_eavs_row_id_or_4tuple_edge_cases() -> None:
    # 1. Exact eavs_row_id match disambiguates duplicate 4-tuples (2004 WI APPLETON).
    left_dup4 = pd.DataFrame(
        {
            "eavs_row_id": ["2004|WI|NA|APPLETON|1", "2004|WI|NA|APPLETON|2"],
            "Year": [2004, 2004],
            "State_Abbr": ["WI", "WI"],
            "FIPSCode": [None, None],
            "Jurisdiction_Name": ["APPLETON", "APPLETON"],
        },
        index=[10, 20],
    )
    right_dup4 = pd.DataFrame(
        {
            "eavs_row_id": ["2004|WI|NA|APPLETON|2", "2004|WI|NA|APPLETON|1"],
            "Year": [2004, 2004],
            "State_Abbr": ["WI", "WI"],
            "FIPSCode": [None, None],
            "Jurisdiction_Name": ["APPLETON", "APPLETON"],
            "val": pd.Series([200, 100], dtype=pd.ArrowDtype(pa.int64())),
        }
    )
    aligned = align_by_eavs_row_id_or_4tuple(left_dup4, right_dup4, value_cols=["val"])
    assert list(aligned.index) == [10, 20]
    assert aligned["val"].tolist() == [100, 200]

    # 2. Partial-null, blank/whitespace, and duplicate eavs_row_id all fail validation and
    #    fall back cleanly to normalized 4-tuple (mixed-case, multi-space, unpadded FIPS).
    bad_left_cases = [
        [None, "2024|AL|0100100000|AUTAUGA|1"],  # partial null
        ["   ", "2024|AL|0100100000|AUTAUGA|1"],  # blank / whitespace
        ["dup_id", "dup_id"],  # duplicate eavs_row_id
    ]
    right_norm = pd.DataFrame(
        {
            "eavs_row_id": ["r1", "r2"],
            "Year": [2024, 2024],
            "State_Abbr": ["al", "  ca "],
            "FIPSCode": ["100100000.0", "0600100000"],
            "Jurisdiction_Name": ["autauga   county", "ALAMEDA COUNTY"],
            "tag": pd.Series(["MATCH_AL", "MATCH_CA"], dtype=pd.ArrowDtype(pa.string())),
        }
    )
    for bad_ids in bad_left_cases:
        left_bad = pd.DataFrame(
            {
                "eavs_row_id": bad_ids,
                "Year": [2024, 2024],
                "State_Abbr": ["AL", "CA"],
                "FIPSCode": ["0100100000", "600100000"],
                "Jurisdiction_Name": ["  AUTAUGA\t COUNTY ", "Alameda   County"],
            }
        )
        assert not has_valid_eavs_row_id(left_bad, require_unique=True)
        res = align_by_eavs_row_id_or_4tuple(left_bad, right_norm, value_cols=["tag"])
        assert res["tag"].tolist() == ["MATCH_AL", "MATCH_CA"]

    # 3. Duplicate eavs_row_id on left is allowed ONLY when allow_left_duplicates=True.
    left_multi = pd.DataFrame(
        {
            "eavs_row_id": ["r1", "r1"],
            "Year": [2024, 2024],
            "State_Abbr": ["XX", "YY"],
            "FIPSCode": ["01001", "01001"],
            "Jurisdiction_Name": ["NO_4TUPLE_MATCH_1", "NO_4TUPLE_MATCH_2"],
        }
    )
    assert has_valid_eavs_row_id(left_multi, require_unique=False)
    res_dup_ok = align_by_eavs_row_id_or_4tuple(
        left_multi, right_norm, value_cols=["tag"], allow_left_duplicates=True
    )
    assert res_dup_ok["tag"].tolist() == ["MATCH_AL", "MATCH_AL"]

    # 4. Duplicate normalized 4-tuple on right raises when require_unique_right=True, deduplicates
    #    (keep first) when require_unique_right=False.
    right_dup_4tuple = pd.concat([right_norm.iloc[:1], right_norm.iloc[:1]], ignore_index=True)
    right_dup_4tuple["tag"] = pd.Series(["FIRST", "SECOND"], dtype=pd.ArrowDtype(pa.string()))
    left_no_rid = pd.DataFrame(
        {
            "Year": [2024],
            "State_Abbr": ["AL"],
            "FIPSCode": ["0100100000"],
            "Jurisdiction_Name": ["AUTAUGA COUNTY"],
        }
    )
    with pytest.raises(ValueError, match="duplicate normalized 4-tuple keys"):
        align_by_eavs_row_id_or_4tuple(
            left_no_rid, right_dup_4tuple, value_cols=["tag"], require_unique_right=True
        )
    res_first = align_by_eavs_row_id_or_4tuple(
        left_no_rid, right_dup_4tuple, value_cols=["tag"], require_unique_right=False
    )
    assert res_first["tag"].tolist() == ["FIRST"]

    # make_normalized_4tuple_key handles empty DataFrames cleanly.
    assert make_normalized_4tuple_key(left_no_rid.iloc[:0]).empty


def test_io_arrow_schema_string_numeric_and_exact_int_helpers() -> None:
    schema = pa.schema(
        [
            ("s", pa.string()),
            ("i", pa.int64()),
            ("f", pa.float64()),
            ("b", pa.bool_()),
        ]
    )
    empty = apply_arrow_schema(pd.DataFrame(), schema)
    assert list(empty.columns) == ["s", "i", "f", "b"]
    assert empty["s"].dtype == pd.ArrowDtype(pa.string())
    assert empty["i"].dtype == pd.ArrowDtype(pa.int64())
    assert empty["f"].dtype == pd.ArrowDtype(pa.float64())
    assert empty["b"].dtype == pd.ArrowDtype(pa.bool_())

    populated = apply_arrow_schema(
        pd.DataFrame(
            {
                "b": [True, None],
                "i": pd.Series(["10", None], dtype=pd.ArrowDtype(pa.string())),
                "s": ["ok", None],
            }
        ),
        schema,
    )
    assert list(populated.columns) == ["s", "i", "f", "b"]
    assert populated["i"].tolist() == [10, pd.NA]
    assert populated["f"].isna().all()
    assert populated["b"].tolist() == [True, pd.NA]

    cleaned = clean_opt_str(pd.Series(["  hi  ", "", "   ", "nan", "None", "<NA>", None]))
    assert cleaned.dtype == pd.ArrowDtype(pa.string())
    assert cleaned.iloc[0] == "hi"
    assert cleaned.iloc[1:].isna().all()

    nn = nonneg_float(pd.Series([10, 0, -5, "bad", None]))
    assert nn.dtype == "Float64"
    assert nn.iloc[0] == 10.0 and nn.iloc[1] == 0.0
    assert nn.iloc[2:].isna().all()

    col_df = pd.DataFrame({"present": [10, -2, "bad", None]}, index=[100, 200, 300, 400])
    present_nn = col_nonneg(col_df, "present")
    assert present_nn.dtype == "Float64"
    assert list(present_nn.index) == [100, 200, 300, 400]
    assert present_nn.iloc[0] == 10.0 and present_nn.iloc[1:].isna().all()
    missing_nn = col_nonneg(col_df, "absent")
    assert missing_nn.dtype == "Float64"
    assert list(missing_nn.index) == [100, 200, 300, 400]
    assert missing_nn.isna().all()

    rates = safe_rate(pd.Series([10, 5, 5, None]), pd.Series([20, 0, -2, 10]))
    assert rates.dtype == "Float64"
    assert rates.iloc[0] == pytest.approx(0.5)
    assert rates.iloc[1:].isna().all()

    # parse_nonneg_int handles numpy floating scalars identically to Python float.
    assert parse_nonneg_int(np.float32(5.0)) == 5
    assert parse_nonneg_int(np.float64(0.0)) == 0
    assert parse_nonneg_int(np.float32(5.5)) is None
    assert parse_nonneg_int(np.float32(-1.0)) is None
    assert parse_nonneg_int(np.float32(np.nan)) is None
    with pytest.raises(ValueError, match="Non-integer value"):
        parse_nonneg_int(np.float32(5.5), field_name="x")
    with pytest.raises(ValueError, match="Negative value"):
        parse_nonneg_int(np.float32(-2.0), field_name="x")

    # is_exact_int_array short-circuits integer dtypes (no float loss) and uses strict < 2^53.
    big_odd = (1 << 53) + 1
    assert is_exact_int_array(np.array([], dtype=np.float64))
    assert is_exact_int_array(pd.Series([0.0, 100_000.0, 1_000_000.0]))
    assert is_exact_int_array(pd.Series([float((1 << 53) - 1)]))
    assert is_exact_int_array(pd.Series([1, big_odd], dtype="int64"))
    assert is_exact_int_array(pd.Series([1, big_odd], dtype="Int64"))
    assert is_exact_int_array(pd.Series([1, big_odd], dtype=pd.ArrowDtype(pa.int64())))
    assert is_exact_int_array(np.array([1, big_odd], dtype=np.int64))
    assert not is_exact_int_array(pd.Series([1, pd.NA], dtype="Int64"))
    assert not is_exact_int_array(pd.Series([float(1 << 53)]))
    assert not is_exact_int_array(np.array([float(1 << 53)], dtype=np.float64))
    assert not is_exact_int_array(pd.Series([big_odd], dtype=object))
    assert not is_exact_int_array(pd.Series([100_000.5]))
    assert not is_exact_int_array(pd.Series([10_000.05]))
    assert not is_exact_int_array(np.array([np.inf]))
    assert not is_exact_int_array(np.array([float(1 << 54)]))

    # apply_arrow_schema preserves > 2^53 integers from strings/objects without float rounding.
    big_df = apply_arrow_schema(
        pd.DataFrame(
            {
                "s": ["a", "b", "c", "d"],
                "i": pd.Series(
                    [str(big_odd), "1.0", "bad", None],
                    dtype=pd.ArrowDtype(pa.string()),
                ),
                "f": [1.0, 2.0, 3.0, 4.0],
                "b": [True, False, None, True],
            }
        ),
        schema,
    )
    assert int(big_df["i"].iloc[0]) == big_odd
    assert int(big_df["i"].iloc[1]) == 1
    assert pd.isna(big_df["i"].iloc[2]) and pd.isna(big_df["i"].iloc[3])

    big_obj_df = apply_arrow_schema(
        pd.DataFrame({"i": pd.Series([big_odd, None], dtype=object)}),
        pa.schema([("i", pa.int64())]),
    )
    assert int(big_obj_df["i"].iloc[0]) == big_odd
    assert pd.isna(big_obj_df["i"].iloc[1])

    with pytest.raises(TypeError, match="non-equivalent float"):
        apply_arrow_schema(pd.DataFrame({"i": ["1.5"]}), pa.schema([("i", pa.int64())]))


def test_to_arrow_string_normalize_year_state_keys_and_mixed_state_full() -> None:
    mixed = pd.Series(["Reported", -88, 3.5, None, np.nan, pd.NA], dtype=object)
    arrow_s = to_arrow_string(mixed)
    assert arrow_s.dtype == pd.ArrowDtype(pa.string())
    assert arrow_s.iloc[:3].tolist() == ["Reported", "-88", "3.5"]
    assert arrow_s.iloc[3:].isna().all()

    null_arrow = to_arrow_string(pd.Series([None, None], dtype=pd.ArrowDtype(pa.null())))
    assert null_arrow.dtype == pd.ArrowDtype(pa.string())
    assert null_arrow.isna().all()

    # normalize_state_full handles mixed-type object Series without ArrowTypeError.
    sf_df = pd.DataFrame(
        {
            "State_Abbr": ["AS", "VI", "XX", None],
            "State_Full": pd.Series(["AMERICAN SAOMOA", "VIRGIN ISLANDS", 99, None], dtype=object),
        }
    )
    sf_norm = normalize_state_full(sf_df)
    assert sf_norm["State_Full"].dtype == pd.ArrowDtype(pa.string())
    assert sf_norm["State_Full"].iloc[:3].tolist() == [
        "AMERICAN SAMOA",
        "U.S. VIRGIN ISLANDS",
        "99",
    ]
    assert pd.isna(sf_norm["State_Full"].iloc[3])

    # normalize_year_state_keys normalizes types/case, checks uniqueness, and validates errors.
    raw_keys = pd.DataFrame({"Year": ["2024", 2022.0], "State_Abbr": [" co ", "va"]})
    norm_keys = normalize_year_state_keys(raw_keys, context="test_table")
    assert norm_keys["Year"].dtype == pd.ArrowDtype(pa.int64())
    assert norm_keys["State_Abbr"].dtype == pd.ArrowDtype(pa.string())
    assert norm_keys["Year"].tolist() == [2024, 2022]
    assert norm_keys["State_Abbr"].tolist() == ["CO", "VA"]

    dup_keys = pd.DataFrame({"Year": [2024, 2024], "State_Abbr": ["co", " CO "]})
    with pytest.raises(ValueError, match=r"test_table contains duplicate \(Year, State_Abbr\)"):
        normalize_year_state_keys(dup_keys, context="test_table", require_unique=True)
    allowed_dups = normalize_year_state_keys(dup_keys, context="test_table", require_unique=False)
    assert allowed_dups["State_Abbr"].tolist() == ["CO", "CO"]

    for bad_df, match in (
        (pd.DataFrame({"Year": [2024]}), "missing required join key"),
        (pd.DataFrame({"Year": [None], "State_Abbr": ["CO"]}), "null Year"),
        (pd.DataFrame({"Year": [2024], "State_Abbr": [None]}), "null State_Abbr"),
        (pd.DataFrame({"Year": [2024], "State_Abbr": ["   "]}), "blank State_Abbr"),
        (pd.DataFrame({"Year": [2024.5], "State_Abbr": ["CO"]}), "non-integer Year"),
        (pd.DataFrame({"Year": [True], "State_Abbr": ["CO"]}), "boolean Year"),
    ):
        with pytest.raises(ValueError, match=match):
            normalize_year_state_keys(bad_df, context="bad_table")

    empty_keys = normalize_year_state_keys(pd.DataFrame({"Year": [], "State_Abbr": []}))
    assert empty_keys.empty
    assert empty_keys["Year"].dtype == pd.ArrowDtype(pa.int64())
    assert empty_keys["State_Abbr"].dtype == pd.ArrowDtype(pa.string())


def test_r7_nonneg_float_inf_place_none_and_override_code_compatibility() -> None:
    """R7: nonneg_float rejects +inf/-inf; PLACE_TO_COUNTY_FIPS stores None; statewide 00000 ok."""
    from eavs.fips import (
        GeoOverride,
        _build_override_registries,
        _override_code_compatible,
        index_historical_overrides,
    )

    # 1. nonneg_float masks +inf and -inf as well as negative values.
    out = nonneg_float(pd.Series([0.0, 42.5, -1.0, np.inf, -np.inf, np.nan]))
    assert out.iloc[0] == pytest.approx(0.0)
    assert out.iloc[1] == pytest.approx(42.5)
    assert out.iloc[2:].isna().all()

    # 2. _build_override_registries stores None (never "") in PLACE_TO_COUNTY_FIPS when blank.
    custom_ov_df = pd.DataFrame(
        [
            {
                "state_abbr": "IL",
                "jurisdiction_name": "BLANK COUNTY BOARD",
                "min_year": 2004,
                "max_year": 2030,
                "canonical_geo_id": "1799999999",
                "county_fips_2020": None,
                "county_fips_2022": None,
                "geo_resolution": "municipal_board",
                "notes": "test",
            }
        ]
    )
    place_map, _, _ = _build_override_registries(custom_ov_df)
    assert place_map == {"1799999999": None}
    assert all(
        v is None or (isinstance(v, str) and len(v) == 5) for v in PLACE_TO_COUNTY_FIPS.values()
    )

    # 3. _override_code_compatible accepts 10-digit SS00000000 for statewide/territory_statewide.
    ak_ov = GeoOverride(2004, 2030, "02000", None, None, "statewide")
    pr_ov = GeoOverride(2004, 2030, "72000", None, None, "territory_statewide")
    assert _override_code_compatible(ak_ov, "02000") is True
    assert _override_code_compatible(ak_ov, "0200000000") is True
    assert _override_code_compatible(ak_ov, "0201300000") is False
    assert _override_code_compatible(pr_ov, "7200000000") is True
    assert _override_code_compatible(pr_ov, "7200100000") is False

    # 4. derive_county_fips & classify_geo_resolution accept custom override_index.
    custom_idx = index_historical_overrides(
        pd.DataFrame(
            [
                {
                    "state_abbr": "NH",
                    "jurisdiction_name": "CUSTOM GRANT",
                    "min_year": 2020,
                    "max_year": 2024,
                    "canonical_geo_id": "3300799999",
                    "county_fips_2020": "33007",
                    "county_fips_2022": "33007",
                    "geo_resolution": "municipality_single_county",
                    "notes": "custom",
                }
            ]
        )
    )
    derived = derive_county_fips(
        pd.Series([None, "3300799999"]),
        pd.Series(["NH", "NH"]),
        pd.Series(["CUSTOM GRANT", "CUSTOM GRANT"]),
        year=pd.Series([2022, 2024]),
        override_index=custom_idx,
    )
    assert derived.tolist() == ["33007", "33007"]
    assert (
        classify_geo_resolution(None, "NH", "CUSTOM GRANT", year=2022, override_index=custom_idx)
        == "municipality_single_county"
    )
