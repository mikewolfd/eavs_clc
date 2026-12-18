"""Offline unit tests for USDA ERS RUCC/UIC/ERSCT cleaning and EAVS timeseries joins."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
import pytest
from usda_ers import config as ers_config
from usda_ers.clean import (
    ERSCT_2025_SHEET,
    ERSCT_2025_TYPOLOGY_COLS,
    clean_ersct_2025,
    clean_rucc_2023,
    clean_uic_2024,
    combine_ers_datasets,
    find_file,
    merge_ERS_to_EAVS,
)
from usda_ers.clean import (
    main as run_ers_main,
)

from eavs.config import (
    CLEANED_DATA_DIR,
    DATA_DIR,
    ENRICHED_DATA_DIR,
    EXTERNAL_DATA_DIR,
    PROJ_ROOT,
)
from eavs.geo_bridge import build_geo_bridge


def _write_rucc_xlsx(path: Path) -> Path:
    df = pd.DataFrame(
        {
            "FIPS": [1001, 9110, 17183, 60030],
            "State": ["AL", "CT", "IL", "AS"],
            "County_Name": [
                "Autauga County",
                "Capitol Planning Region",
                "Vermilion County",
                "Rose Island",
            ],
            "Population_2020": [58805, 976248, 74188, 0],
            "RUCC_2023": [2, 1, 4, pd.NA],
            "Description": [
                "Metro - Counties in metro areas of 250,000 to 1 million population",
                "Metro - Counties in metro areas of 1 million population or more",
                "Nonmetro - Urban population of 20,000 or more, adjacent to a metro area",
                "Not Applicable",
            ],
        }
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_excel(path, index=False)
    return path


def _write_uic_xlsx(path: Path) -> Path:
    df = pd.DataFrame(
        {
            "FIPS": [1001, 9110, 17183, 60030],
            "State": ["AL", "CT", "IL", "AS"],
            # Intentional slight name difference vs RUCC to verify join keys on county_fips.
            "County_Name": [
                "Autauga County",
                "Capitol Planning Region ",
                "Vermilion Cnty",
                "Rose Island",
            ],
            "Population_2020": [58805, 976248, 74188, 0],
            "UIC_2024": [4, 1, 5, pd.NA],
            "Description": [
                "Small-in a metro area with fewer than 1 million residents",
                "Large-in a metro area with at least 1 million residents",
                "Micropolitan adjacent to a small metro area",
                "Not Applicable",
            ],
        }
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_excel(path, index=False)
    return path


def _write_ersct_xlsx(path: Path) -> Path:
    df = pd.DataFrame(
        {
            # Stored as ints in Excel: 4-digit leading-zero FIPS + CT legacy & Planning Region.
            "FIPStxt": [1001, 2063, 9001, 9110, 17183],
            "State": ["AL", "AK", "CT", "CT", "IL"],
            "County_Name": [
                "Autauga County",
                "Chugach Census Area",
                "Fairfield County",
                "Capitol Planning Region",
                "Vermilion County",
            ],
            "Metro2023": [1, 0, 1, 1, 0],
            "High_Farming_2025": [0, 0, 0, 99, 1],
            "High_Mining_2025": [0, 0, 0, 99, 0],
            "High_Manufacturing_2025": [0, 0, 0, 99, 1],
            "High_Government_2025": [0, 1, 0, 99, 0],
            "High_Recreation_2025": [0, 0, 0, 99, 0],
            "Nonspecialized_2025": [1, 0, 1, 99, 0],
            "Industry_Dependence_2025": [0, 4, 0, 99, 3],
            "Low_PostSecondary_Ed_2025": [0, 0, 0, 99, 1],
            "Low_Employment_2025": [0, 0, 0, 99, 0],
            "Population_Loss_2025": [0, 0, 0, 99, 1],
            "Housing_Stress_2025": [0, 0, 1, 99, 0],
            "Retirement_Destination_2025": [0, 0, 0, 99, 0],
            "Persistent_Poverty_1721": [0, -1, 0, 99, 0],
        }
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    with pd.ExcelWriter(path, engine="openpyxl") as writer:
        df.to_excel(writer, sheet_name=ERSCT_2025_SHEET, index=False)
        pd.DataFrame({"Notes": ["Documentation sheet"]}).to_excel(
            writer, sheet_name="Documentation", index=False
        )
    return path


def test_clean_ersct_2025_pads_int_fips_preserves_ct_dual_coding_and_cleans_sentinels(
    tmp_path: Path,
) -> None:
    ersct = clean_ersct_2025(_write_ersct_xlsx(tmp_path / "ersct2025.xlsx"))
    assert len(ersct) == 5
    assert ersct["county_fips"].tolist() == ["01001", "02063", "09001", "09110", "17183"]
    assert ersct["ers_fips_code"].tolist() == ["01001", "02063", "09001", "09110", "17183"]

    by_fips = ersct.set_index("county_fips")
    # Both CT legacy county (09001) and Planning Region (09110) are preserved cleanly.
    assert by_fips.loc["09001", "metro_2023"] == 1
    assert by_fips.loc["09001", "housing_stress_2025"] == 1
    assert by_fips.loc["09110", "metro_2023"] == 1
    # Documented ERSCT sentinels (99 = not available, -1 = not determined) become NA.
    assert pd.isna(by_fips.loc["09110", "industry_dependence_2025"])
    assert pd.isna(by_fips.loc["09110", "persistent_poverty_1721"])
    assert pd.isna(by_fips.loc["02063", "persistent_poverty_1721"])
    assert by_fips.loc["17183", "industry_dependence_2025"] == 3


def test_combine_ers_datasets_outer_joins_on_county_fips_without_dropping_partial_matches(
    tmp_path: Path,
) -> None:
    rucc = clean_rucc_2023(_write_rucc_xlsx(tmp_path / "rucc.xlsx"))
    uic = clean_uic_2024(_write_uic_xlsx(tmp_path / "uic.xlsx"))
    ersct = clean_ersct_2025(_write_ersct_xlsx(tmp_path / "ersct.xlsx"))

    combined = combine_ers_datasets([rucc, uic, ersct]).set_index("county_fips")
    # Union of RUCC/UIC (01001, 09110, 17183, 60030) + ERSCT-only (02063, 09001) = 6 rows.
    assert len(combined) == 6
    assert set(combined.index) == {"01001", "02063", "09001", "09110", "17183", "60030"}
    # Spelling difference on 17183 between RUCC and UIC did not drop the row.
    assert combined.loc["17183", "rural_urban_continuum_code_2023"] == 4
    assert combined.loc["17183", "urban_influence_code_2024"] == 5
    assert combined.loc["17183", "industry_dependence_2025"] == 3
    # Partial-match territory (60030) and CT Planning Region (09110) survive without dropna.
    assert pd.isna(combined.loc["60030", "rural_urban_continuum_code_2023"])
    assert pd.isna(combined.loc["60030", "is_in_metro_2023"])
    assert bool(combined.loc["01001", "is_in_metro_2023"]) is True
    assert bool(combined.loc["17183", "is_in_metro_2023"]) is False
    assert combined.loc["09110", "rural_urban_continuum_code_2023"] == 1
    assert combined.loc["09110", "metro_2023"] == 1
    assert combined.loc["09001", "state_abbr"] == "CT"
    assert combined.loc["09001", "jurisdiction_name"] == "FAIRFIELD COUNTY"


def test_usda_ers_main_joins_timeseries_parquet_preserving_all_rows(tmp_path: Path) -> None:
    raw_dir = tmp_path / "ers_raw"
    _write_rucc_xlsx(raw_dir / "RUCC" / "2023" / "2024-01-22" / "rucc2023.xlsx")
    _write_uic_xlsx(raw_dir / "UIC" / "2024" / "2024-12-13" / "uic2024.xlsx")
    _write_ersct_xlsx(raw_dir / "ERSCT" / "2025" / "2025-04-11" / "ersct2025.xlsx")

    eavs_path = tmp_path / "cleaned" / "timeseries.parquet"
    eavs_path.parent.mkdir(parents=True)
    eavs_df = pd.DataFrame(
        {
            "FIPSCode": ["0100100000", "0900337070", "1718563000", "00100"],
            "county_fips": ["01001", "09110", "17183", None],
            "Jurisdiction_Name": ["AUTAUGA", "HARTFORD TOWN", "DANVILLE CITY", "ABBOTSFORD"],
            "State_Abbr": ["AL", "CT", "IL", "WI"],
            "Year": [2024, 2024, 2024, 2024],
        }
    )
    eavs_df.to_parquet(eavs_path, index=False)

    enriched = run_ers_main(
        raw_data_dir=raw_dir,
        proc_data_dir=tmp_path / "ers_proc",
        eavs_path=eavs_path,
        out_dir=tmp_path / "enriched",
    )

    assert len(enriched) == 4
    out_pq = tmp_path / "enriched" / "enr_eavs.parquet"
    assert out_pq.exists()
    # Parquet-first policy: no unsolicited legacy CSV duplicates emitted.
    assert list((tmp_path / "ers_proc").rglob("*.csv")) == []
    assert list((tmp_path / "enriched").rglob("*.csv")) == []
    for pq_path in [
        tmp_path / "ers_proc" / "RUCC" / "2023.parquet",
        tmp_path / "ers_proc" / "UIC" / "2024.parquet",
        tmp_path / "ers_proc" / "ERSCT" / "2025.parquet",
        out_pq,
    ]:
        assert pq_path.exists()
        pf = pq.ParquetFile(pq_path)
        assert pf.metadata.num_row_groups == 1
        assert pf.metadata.row_group(0).column(0).compression == "ZSTD"

    by_j = pd.read_parquet(out_pq).set_index("Jurisdiction_Name")
    assert by_j.loc["AUTAUGA", "rural_urban_continuum_code_2023"] == 2
    assert by_j.loc["AUTAUGA", "urban_influence_code_2024"] == 4
    assert by_j.loc["AUTAUGA", "metro_2023"] == 1
    assert bool(by_j.loc["AUTAUGA", "ers_vintage_applicable"]) is True
    assert by_j.loc["HARTFORD TOWN", "rural_urban_continuum_code_2023"] == 1
    assert by_j.loc["HARTFORD TOWN", "metro_2023"] == 1
    assert pd.isna(by_j.loc["HARTFORD TOWN", "industry_dependence_2025"])
    assert by_j.loc["DANVILLE CITY", "industry_dependence_2025"] == 3
    assert pd.isna(by_j.loc["ABBOTSFORD", "rural_urban_continuum_code_2023"])


def test_merge_ers_to_eavs_handles_both_county_fips_and_ers_fips_code() -> None:
    eavs = pd.DataFrame(
        {
            "FIPSCode": ["0900337070", "0100100000", "00100"],
            "county_fips": [9110, 1001, None],
            "Jurisdiction_Name": ["HARTFORD TOWN", "AUTAUGA", "ABBOTSFORD"],
            "State_Abbr": ["CT", "AL", "WI"],
            "Year": [2024, 2024, 2024],
        }
    )
    # Include a null county_fips row in ERS to ensure pandas NA == NA cannot contaminate EAVS.
    ers = pd.DataFrame({"county_fips": [9110, 1001, None], "metro_2023": [1, 1, 9]})
    merged = merge_ERS_to_EAVS(ers, eavs).set_index("Jurisdiction_Name")
    assert merged.loc["HARTFORD TOWN", "county_fips"] == "09110"
    assert merged.loc["HARTFORD TOWN", "metro_2023"] == 1
    assert merged.loc["AUTAUGA", "county_fips"] == "01001"
    assert merged.loc["AUTAUGA", "metro_2023"] == 1
    assert pd.isna(merged.loc["ABBOTSFORD", "county_fips"])
    assert pd.isna(merged.loc["ABBOTSFORD", "metro_2023"])


def test_ct_ersct_2025_dual_vintage_coalescing_and_historical_county_fallback(
    tmp_path: Path,
) -> None:
    """CT towns coalesce Planning-Region (2022) + legacy-county (2020) ERSCT 2025 columns."""
    # Mirrors real ERSCT 2025 split:
    # - Planning Regions (09120, 09110): metro_2023 + 3 ACS cols populated, 10 legacy cols = 99
    # - Legacy Counties (09001, 09003): metro_2023 + 10 legacy cols populated, 3 ACS cols = 99
    ersct_df = pd.DataFrame(
        {
            "FIPStxt": [9001, 9003, 9110, 9120, 46102, 51019, 51515],
            "State": ["CT", "CT", "CT", "CT", "SD", "VA", "VA"],
            "County_Name": [
                "Fairfield County",
                "Hartford County",
                "Capitol Planning Region",
                "Greater Bridgeport Planning Region",
                "Oglala Lakota County",
                "Bedford County",
                "Bedford City (Legacy)",
            ],
            "Metro2023": [1, 1, 1, 1, 0, 1, 0],
            "High_Farming_2025": [0, 0, 99, 99, 1, 0, 0],
            "High_Mining_2025": [0, 0, 99, 99, 0, 0, 0],
            "High_Manufacturing_2025": [0, 0, 99, 99, 0, 0, 1],
            "High_Government_2025": [0, 0, 99, 99, 1, 0, 0],
            "High_Recreation_2025": [0, 0, 99, 99, 0, 0, 0],
            "Nonspecialized_2025": [1, 1, 99, 99, 0, 1, 0],
            "Industry_Dependence_2025": [0, 0, 99, 99, 4, 0, 3],
            "Low_PostSecondary_Ed_2025": [99, 99, 0, 1, 1, 0, 0],
            "Low_Employment_2025": [99, 99, 0, 1, 1, 0, 0],
            "Population_Loss_2025": [0, 0, 99, 99, 0, 0, 1],
            "Housing_Stress_2025": [99, 99, 1, 1, 1, 0, 0],
            "Retirement_Destination_2025": [0, 0, 99, 99, 0, 1, 0],
            "Persistent_Poverty_1721": [0, 0, 99, 99, 1, 99, 1],
        }
    )
    ersct_path = tmp_path / "ersct_ct_split.xlsx"
    with pd.ExcelWriter(ersct_path, engine="openpyxl") as writer:
        ersct_df.to_excel(writer, sheet_name=ERSCT_2025_SHEET, index=False)
    ersct = clean_ersct_2025(ersct_path)

    eavs = pd.DataFrame(
        {
            "Year": [2024, 2024, 2006, 2004, 2008],
            "State_Abbr": ["CT", "CT", "CT", "SD", "VA"],
            "FIPSCode": ["0900108070", "0900337070", None, None, None],
            "Jurisdiction_Name": [
                "BRIDGEPORT TOWN",
                "HARTFORD TOWN",
                "FAIRFIELD COUNTY",
                "SHANNON COUNTY",
                "BEDFORD CITY",
            ],
            "turnout_tot": [40_000, 35_000, 300_000, 3_000, 2_500],
        }
    )
    bridge = build_geo_bridge(eavs, out_path=None)

    # Slice test (non-RangeIndex input) to guard index alignment during secondary coalescing.
    merged = merge_ERS_to_EAVS(ersct, eavs.iloc[::-1], geo_bridge_df=bridge).set_index(
        "Jurisdiction_Name"
    )

    all_14_ersct_cols = ("metro_2023", *ERSCT_2025_TYPOLOGY_COLS)
    for town, expected_2020, expected_2022 in (
        ("BRIDGEPORT TOWN", "09001", "09120"),
        ("HARTFORD TOWN", "09003", "09110"),
    ):
        assert merged.loc[town, "county_fips_2020"] == expected_2020
        assert merged.loc[town, "county_fips_2022"] == expected_2022
        assert bool(merged.loc[town, "ers_vintage_applicable"]) is True
        for col in all_14_ersct_cols:
            assert pd.notna(merged.loc[town, col]), f"{town} missing coalesced ERSCT col {col}"

    # Bridgeport gets Planning Region (09120) ACS indicators AND legacy Fairfield (09001) cols.
    assert merged.loc["BRIDGEPORT TOWN", "low_postsecondary_ed_2025"] == 1
    assert merged.loc["BRIDGEPORT TOWN", "low_employment_2025"] == 1
    assert merged.loc["BRIDGEPORT TOWN", "housing_stress_2025"] == 1
    assert merged.loc["BRIDGEPORT TOWN", "nonspecialized_2025"] == 1
    assert merged.loc["BRIDGEPORT TOWN", "persistent_poverty_1721"] == 0

    # 2006 CT county row (county_fips_2022 = NA, county_fips_2020 = 09001) coalesces legacy cols.
    assert pd.isna(merged.loc["FAIRFIELD COUNTY", "county_fips_2022"])
    assert merged.loc["FAIRFIELD COUNTY", "county_fips_2020"] == "09001"
    assert merged.loc["FAIRFIELD COUNTY", "nonspecialized_2025"] == 1
    assert bool(merged.loc["FAIRFIELD COUNTY", "ers_vintage_applicable"]) is False

    # 2004 SD Shannon (46113 -> 46102) matches modern Oglala Lakota via county_fips_2022.
    assert merged.loc["SHANNON COUNTY", "county_fips_2022"] == "46102"
    assert merged.loc["SHANNON COUNTY", "industry_dependence_2025"] == 4
    assert bool(merged.loc["SHANNON COUNTY", "ers_vintage_applicable"]) is False

    # 2008 VA Bedford City (51515 -> 51019): keeps primary 51019, coalesces <NA> from 51515.
    assert merged.loc["BEDFORD CITY", "metro_2023"] == 1  # from primary 51019 (NOT 0 from 51515)
    assert merged.loc["BEDFORD CITY", "retirement_destination_2025"] == 1  # from primary 51019
    assert merged.loc["BEDFORD CITY", "persistent_poverty_1721"] == 1  # coalesced from 51515

    # Verify main() auto-discovers sibling eavs_geo_bridge.parquet next to eavs_path.
    raw_dir = tmp_path / "main_raw"
    _write_rucc_xlsx(raw_dir / "RUCC" / "2023" / "2024-01-22" / "rucc2023.xlsx")
    _write_uic_xlsx(raw_dir / "UIC" / "2024" / "2024-12-13" / "uic2024.xlsx")
    ersct_main_path = raw_dir / "ERSCT" / "2025" / "2025-04-11" / "ersct2025.xlsx"
    ersct_main_path.parent.mkdir(parents=True, exist_ok=True)
    with pd.ExcelWriter(ersct_main_path, engine="openpyxl") as writer:
        ersct_df.to_excel(writer, sheet_name=ERSCT_2025_SHEET, index=False)

    cleaned_dir = tmp_path / "cleaned_auto"
    cleaned_dir.mkdir(parents=True)
    eavs_pq = cleaned_dir / "timeseries.parquet"
    eavs.to_parquet(eavs_pq, index=False)
    bridge.to_parquet(cleaned_dir / "eavs_geo_bridge.parquet", index=False)

    main_enr = run_ers_main(
        raw_data_dir=raw_dir,
        proc_data_dir=tmp_path / "proc_auto",
        eavs_path=eavs_pq,
        out_dir=tmp_path / "enr_auto",
    ).set_index("Jurisdiction_Name")
    assert "turnout_tot" not in main_enr.columns
    assert main_enr.loc["HARTFORD TOWN", "county_fips_2020"] == "09003"
    assert main_enr.loc["HARTFORD TOWN", "county_fips_2022"] == "09110"
    for col in all_14_ersct_cols:
        assert pd.notna(main_enr.loc["HARTFORD TOWN", col])


def test_merge_ers_passes_jurisdiction_name_for_wi_mcd_and_legacy_5digit_boards() -> None:
    """R1-3 WARNING #3: pass Jurisdiction_Name to derive_county_fips without county_fips."""
    eavs = pd.DataFrame(
        {
            "FIPSCode": ["48000", "00100", "17185", "17185"],
            "State_Abbr": ["WI", "WI", "IL", "IL"],
            "Jurisdiction_Name": [
                "CITY OF MADISON - DANE COUNTY",
                "CITY OF ABBOTSFORD - MULTIPLE COUNTIES",
                "DANVILLE CITY",
                "WABASH COUNTY",
            ],
            "Year": [2024, 2024, 2012, 2012],
        }
    )
    ers = pd.DataFrame(
        {
            "county_fips": ["55025", "17183", "17185"],
            "rural_urban_continuum_code_2023": [2, 4, 7],
        }
    )
    merged = merge_ERS_to_EAVS(ers, eavs).set_index("Jurisdiction_Name")
    assert merged.loc["CITY OF MADISON - DANE COUNTY", "county_fips"] == "55025"
    assert merged.loc["CITY OF MADISON - DANE COUNTY", "rural_urban_continuum_code_2023"] == 2
    assert pd.isna(merged.loc["CITY OF ABBOTSFORD - MULTIPLE COUNTIES", "county_fips"])
    assert pd.isna(
        merged.loc["CITY OF ABBOTSFORD - MULTIPLE COUNTIES", "rural_urban_continuum_code_2023"]
    )
    assert merged.loc["DANVILLE CITY", "county_fips"] == "17183"
    assert merged.loc["DANVILLE CITY", "rural_urban_continuum_code_2023"] == 4
    assert merged.loc["WABASH COUNTY", "county_fips"] == "17185"
    assert merged.loc["WABASH COUNTY", "rural_urban_continuum_code_2023"] == 7

    # Also verify lowercase column names (fips_code / state_abbr / jurisdiction_name / year).
    eavs_lower = eavs.rename(
        columns={
            "FIPSCode": "fips_code",
            "State_Abbr": "state_abbr",
            "Jurisdiction_Name": "jurisdiction_name",
            "Year": "year",
        }
    )
    merged_lower = merge_ERS_to_EAVS(ers, eavs_lower).set_index("jurisdiction_name")
    assert merged_lower.loc["CITY OF MADISON - DANE COUNTY", "county_fips"] == "55025"
    assert merged_lower.loc["DANVILLE CITY", "county_fips"] == "17183"


def test_slim_default_vs_full_width_and_ers_vintage_applicable() -> None:
    eavs = pd.DataFrame(
        {
            "eavs_row_id": ["r2016", "r2018", "r2020", "r2024", "r_na"],
            "Year": [2016, 2018, 2020, 2024, None],
            "State_Abbr": ["AL", "AL", "AL", "AL", "AL"],
            "FIPSCode": ["0100100000"] * 5,
            "Jurisdiction_Name": ["AUTAUGA"] * 5,
            "turnout_tot": [10_000, 11_000, 25_000, 28_000, 5_000],
            "extra_eavs_col": ["a", "b", "c", "d", "e"],
        }
    )
    ers = pd.DataFrame({"county_fips": ["01001"], "rural_urban_continuum_code_2023": [2]})

    slim = merge_ERS_to_EAVS(ers, eavs)
    assert "turnout_tot" not in slim.columns
    assert "extra_eavs_col" not in slim.columns
    assert list(slim.columns) == [
        "eavs_row_id",
        "Year",
        "State_Abbr",
        "FIPSCode",
        "Jurisdiction_Name",
        "county_fips",
        "ers_vintage_applicable",
        "rural_urban_continuum_code_2023",
    ]
    assert slim["ers_vintage_applicable"].iloc[:4].tolist() == [False, False, True, True]
    assert pd.isna(slim["ers_vintage_applicable"].iloc[4])

    full = merge_ERS_to_EAVS(ers, eavs, include_all_eavs_cols=True)
    assert "turnout_tot" in full.columns
    assert "extra_eavs_col" in full.columns
    assert "ers_vintage_applicable" in full.columns
    assert full["rural_urban_continuum_code_2023"].tolist() == [2] * 5


def test_find_file_raises_value_error_on_missing_or_ambiguous_raw_files(tmp_path: Path) -> None:
    # Missing directory/file raises ValueError (not AssertionError).
    with pytest.raises(ValueError, match="Expected exactly 1 file"):
        find_file("RUCC", 2023, "2024-01-22", "*.xls*", raw_data_dir=tmp_path)

    target_dir = tmp_path / "RUCC" / "2023" / "2024-01-22"
    target_dir.mkdir(parents=True)
    (target_dir / "a.xlsx").write_bytes(b"a")
    (target_dir / "b.xlsx").write_bytes(b"b")
    with pytest.raises(ValueError, match="found 2"):
        find_file("RUCC", 2023, "2024-01-22", "*.xls*", raw_data_dir=tmp_path)


def test_usda_ers_config_reuses_canonical_eavs_paths() -> None:
    assert ers_config.PROJ_ROOT == PROJ_ROOT
    assert ers_config.DATA_DIR == DATA_DIR
    assert ers_config.CLEANED_DATA_DIR == CLEANED_DATA_DIR
    assert ers_config.PROJ_CLEANED_DATA_DIR == CLEANED_DATA_DIR
    assert ers_config.EXTERNAL_DATA_DIR == EXTERNAL_DATA_DIR
    assert ers_config.ENRICHED_DATA_DIR == ENRICHED_DATA_DIR
    assert ers_config.PROJ_ENRICHED_DATA_DIR == ENRICHED_DATA_DIR
    assert ers_config.USDA_ERS_DIR == EXTERNAL_DATA_DIR / "usda_ers"
    assert ers_config.MOD_DATA_DIR == ers_config.USDA_ERS_DIR
    assert ers_config.RAW_DATA_DIR == ers_config.USDA_ERS_DIR / "raw"
    assert ers_config.PROC_DATA_DIR == ers_config.USDA_ERS_DIR / "processed"
