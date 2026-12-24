"""Offline tests for the USDA county tables."""

import pandas as pd
import pytest
from usda_ers import clean


def ers_file(tmp_path, measure: str, year: int, version: str, df: pd.DataFrame, sheet="Sheet1"):
    folder = tmp_path / measure / str(year) / version
    folder.mkdir(parents=True)
    df.to_excel(folder / "file.xlsx", sheet_name=sheet, index=False)


@pytest.fixture
def cleaned(tmp_path, monkeypatch):
    monkeypatch.setattr(clean, "RAW_DATA_DIR", tmp_path)
    county = {
        "FIPS": ["01001", "02063", "09110"],
        "State": ["AL", "AK", "CT"],
        "County_Name": ["Autauga County", "Chugach Census Area", "Capitol Planning Region"],
        "Population_2020": [58805, 7102, 976248],
    }
    rucc = {"RUCC_2023": [2, 9, 1], "Description": ["Metro - a", "Nonmetro - b", "Metro - c"]}
    uic = {"UIC_2024": [4, 9, 1], "Description": ["d", "e", "f"]}
    ers_file(tmp_path, "RUCC", 2023, "2024-01-22", pd.DataFrame(county | rucc))
    ers_file(tmp_path, "UIC", 2024, "2024-12-13", pd.DataFrame(county | uic))

    mapping = clean.load_column_mapping("ERSCT", 2025, "2025-04-11")
    types = pd.DataFrame({c["raw_name"]: [0, 0, 0, 99] for c in mapping})
    types["FIPStxt"] = ["01001", "02063", "09001", "09110"]
    types["State"] = ["AL", "AK", "CT", "CT"]
    types["County_Name"] = ["Autauga", "Chugach", "Fairfield", "Capitol"]
    types["Metro2023"] = [1, 0, 1, 1]
    types["Housing_Stress_2025"] = [0, 0, 99, 1]
    types["Industry_Dependence_2025"] = [3, 4, 0, 99]
    types["Persistent_Poverty_1721"] = [1, -1, 0, 99]
    ers_file(tmp_path, "ERSCT", 2025, "2025-04-11", types, sheet="2025 ERS County Typology Codes")
    return {key: fn() for key, fn in clean.PROCESSING_FNS.items()}


def test_county_types_blank_out_the_missing_codes(cleaned):
    types = cleaned["ERSCT", 2025].set_index("ers_fips_code")
    assert types.index.tolist() == ["01001", "02063", "09001", "09110"]
    assert types["industry_dependence_2025"].fillna(-9).tolist() == [3, 4, 0, -9]
    assert types["persistent_poverty_1721"].fillna(-9).tolist() == [1, -9, 0, -9]
    assert types["housing_stress_2025"].fillna(-9).tolist() == [0, 0, -9, 1]


def test_missing_county_types_do_not_drop_a_county(cleaned):
    ers = clean.combine_ers(cleaned).set_index("ers_fips_code")
    assert ers.index.tolist() == ["01001", "02063", "09110"]
    assert ers.loc["09110", "housing_stress_2025"] == 1
    assert pd.isna(ers.loc["09110", "industry_dependence_2025"])


def test_connecticut_towns_get_their_planning_region(cleaned):
    eavs = pd.DataFrame(
        {
            "FIPSCode": ["0100100000", "0900302060"],
            "State_Abbr": ["AL", "CT"],
            "Year": [2024, 2024],
        }
    )
    merged = clean.merge_ERS_to_EAVS(clean.combine_ers(cleaned), eavs)
    assert merged["county_fips"].tolist() == ["01001", "09110"]
    assert merged["housing_stress_2025"].tolist() == [0, 1]
