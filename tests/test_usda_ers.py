"""Offline unit tests for USDA ERS RUCC/UIC/ERSCT cleaning and EAVS timeseries joins."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
from usda_ers.clean import (
    ERSCT_2025_SHEET,
    clean_ersct_2025,
    clean_rucc_2023,
    clean_uic_2024,
    combine_ers_datasets,
    merge_ERS_to_EAVS,
)
from usda_ers.clean import (
    main as run_ers_main,
)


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

    by_j = pd.read_parquet(out_pq).set_index("Jurisdiction_Name")
    assert by_j.loc["AUTAUGA", "rural_urban_continuum_code_2023"] == 2
    assert by_j.loc["AUTAUGA", "urban_influence_code_2024"] == 4
    assert by_j.loc["AUTAUGA", "metro_2023"] == 1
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
