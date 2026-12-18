"""Offline unit tests for USDA ERS RUCC/UIC/ERSCT cleaning and EAVS timeseries joins."""

from __future__ import annotations

from hashlib import sha256
import json
from pathlib import Path
import subprocess
import sys

import httpx
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from eavs.config import (
    CLEANED_DATA_DIR,
    ENRICHED_DATA_DIR,
    EXTERNAL_DATA_DIR,
)
from eavs.geo_bridge import build_geo_bridge
from usda_ers import clean as ers_clean_mod
from usda_ers import config as ers_config
from usda_ers.clean import (
    ERSCT_2025_SHEET,
    ERSCT_2025_TYPOLOGY_COLS,
    clean_ersct_2025,
    clean_rucc_2023,
    clean_uic_2024,
    combine_ers_datasets,
    find_file,
    get_manifest_version,
    merge_ERS_to_EAVS,
    run_ers_clean,
)
from usda_ers.clean import (
    main as ers_cli_main,
)
from usda_ers.download import (
    download_data as download_ers_data,
)
from usda_ers.download import (
    main as ers_download_main,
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
            # Includes Metro2023 = 99 sentinel row to verify R2-3 Finding 2 masking.
            "FIPStxt": [1001, 2063, 9001, 9110, 17183, 60030],
            "State": ["AL", "AK", "CT", "CT", "IL", "AS"],
            "County_Name": [
                "Autauga County",
                "Chugach Census Area",
                "Fairfield County",
                "Capitol Planning Region",
                "Vermilion County",
                "Rose Island",
            ],
            "Metro2023": [1, 0, 1, 1, 0, 99],
            "High_Farming_2025": [0, 0, 0, 99, 1, 99],
            "High_Mining_2025": [0, 0, 0, 99, 0, 99],
            "High_Manufacturing_2025": [0, 0, 0, 99, 1, 99],
            "High_Government_2025": [0, 1, 0, 99, 0, 99],
            "High_Recreation_2025": [0, 0, 0, 99, 0, 99],
            "Nonspecialized_2025": [1, 0, 1, 99, 0, 99],
            "Industry_Dependence_2025": [0, 4, 0, 99, 3, 99],
            "Low_PostSecondary_Ed_2025": [0, 0, 99, 0, 1, 99],
            "Low_Employment_2025": [0, 0, 99, 0, 0, 99],
            "Population_Loss_2025": [0, 99, 0, 99, 1, 99],
            "Housing_Stress_2025": [0, 0, 99, 1, 0, 99],
            "Retirement_Destination_2025": [0, 0, 0, 99, 0, 99],
            "Persistent_Poverty_1721": [0, -1, 0, 99, 0, 99],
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
    assert len(ersct) == 6
    assert ersct["county_fips"].tolist() == ["01001", "02063", "09001", "09110", "17183", "60030"]
    assert ersct["ers_fips_code"].tolist() == ["01001", "02063", "09001", "09110", "17183", "60030"]

    by_fips = ersct.set_index("county_fips")
    # Both CT legacy county (09001) and Planning Region (09110) are preserved cleanly.
    assert by_fips.loc["09001", "metro_2023"] == 1
    assert pd.isna(by_fips.loc["09001", "housing_stress_2025"])
    assert by_fips.loc["09110", "metro_2023"] == 1
    assert by_fips.loc["09110", "housing_stress_2025"] == 1
    # Documented ERSCT sentinels (99 = not available incl. Metro2023, -1 = not determined) -> NA.
    assert pd.isna(by_fips.loc["60030", "metro_2023"])
    assert pd.isna(by_fips.loc["09110", "industry_dependence_2025"])
    assert pd.isna(by_fips.loc["09110", "persistent_poverty_1721"])
    assert pd.isna(by_fips.loc["02063", "population_loss_2025"])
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
    assert pd.isna(combined.loc["60030", "metro_2023"])
    assert bool(combined.loc["01001", "is_in_metro_2023"]) is True
    assert bool(combined.loc["17183", "is_in_metro_2023"]) is False
    assert combined.loc["09110", "rural_urban_continuum_code_2023"] == 1
    assert combined.loc["09110", "metro_2023"] == 1
    assert combined.loc["09001", "state_abbr"] == "CT"
    assert combined.loc["09001", "jurisdiction_name"] == "FAIRFIELD COUNTY"


def test_usda_ers_clean_joins_timeseries_parquet_preserving_all_rows(tmp_path: Path) -> None:
    raw_dir = tmp_path / "ers_raw"
    _write_rucc_xlsx(
        raw_dir / "RUCC" / "2023" / get_manifest_version("RUCC", 2023) / "rucc2023.xlsx"
    )
    _write_uic_xlsx(raw_dir / "UIC" / "2024" / get_manifest_version("UIC", 2024) / "uic2024.xlsx")
    _write_ersct_xlsx(
        raw_dir / "ERSCT" / "2025" / get_manifest_version("ERSCT", 2025) / "ersct2025.xlsx"
    )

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

    out_pq = tmp_path / "enriched" / "enr_eavs.parquet"
    enriched = run_ers_clean(
        raw_data_dir=raw_dir,
        proc_data_dir=tmp_path / "ers_proc",
        timeseries_path=eavs_path,
        out_path=out_pq,
    )

    assert len(enriched) == 4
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
    ers_by_county = pd.DataFrame({"county_fips": [9110, 1001], "metro_2023": [1, 1]})
    ers_by_raw = pd.DataFrame({"ers_fips_code": [9110, 1001], "metro_2023": [1, 1]})
    for ers in (ers_by_county, ers_by_raw):
        merged = merge_ERS_to_EAVS(ers, eavs).set_index("Jurisdiction_Name")
        assert merged.loc["HARTFORD TOWN", "county_fips"] == "09110"
        assert merged.loc["HARTFORD TOWN", "metro_2023"] == 1
        assert merged.loc["AUTAUGA", "county_fips"] == "01001"
        assert merged.loc["AUTAUGA", "metro_2023"] == 1
        assert pd.isna(merged.loc["ABBOTSFORD", "county_fips"])
        assert pd.isna(merged.loc["ABBOTSFORD", "metro_2023"])


def test_combine_and_merge_ers_fail_closed_on_null_blank_and_duplicate_keys() -> None:
    good = pd.DataFrame({"county_fips": ["01001", "09110"], "rucc": [2, 1]})
    with_null = pd.DataFrame({"county_fips": ["01001", None], "uic": [4, 1]})
    with_blank = pd.DataFrame({"county_fips": ["01001", "   "], "uic": [4, 1]})
    with_dup = pd.DataFrame({"county_fips": [1001, "01001"], "uic": [4, 5]})

    for bad in (with_null, with_blank):
        with pytest.raises(ValueError, match="null or blank county_fips"):
            combine_ers_datasets([bad])
        with pytest.raises(ValueError, match="null or blank county_fips"):
            combine_ers_datasets([good, bad])

    with pytest.raises(ValueError, match="duplicate county_fips"):
        combine_ers_datasets([with_dup])
    with pytest.raises(ValueError, match="duplicate county_fips"):
        combine_ers_datasets([good, with_dup])

    eavs = pd.DataFrame(
        {
            "FIPSCode": ["0100100000"],
            "Jurisdiction_Name": ["AUTAUGA"],
            "State_Abbr": ["AL"],
            "Year": [2024],
        }
    )
    for bad in (with_null, with_blank):
        with pytest.raises(ValueError, match="null or blank county_fips"):
            merge_ERS_to_EAVS(bad, eavs)
    with pytest.raises(ValueError, match="duplicate county_fips"):
        merge_ERS_to_EAVS(with_dup, eavs)


def test_merge_ers_emits_fips_shift_erratum_flag_for_vt_and_respects_scope() -> None:
    eavs = pd.DataFrame(
        {
            "Year": [2014, 2016, 2018, 2020, 2022, 2024, 2024, None],
            "State_Abbr": ["VT", "VT", "VT", "VT", "VT", "VT", "AL", "VT"],
            "FIPSCode": [
                "5000362875",
                "5000362875",
                "5000362875",
                "5000362875",
                "5000362875",
                "5000362875",
                "0100100000",
                "5000362875",
            ],
            "Jurisdiction_Name": [
                "SANDGATE",
                "SANDGATE",
                "SANDGATE",
                "SANDGATE",
                "SANDGATE",
                "SANDGATE",
                "AUTAUGA",
                "SANDGATE",
            ],
        }
    )
    ers = pd.DataFrame(
        {
            "county_fips": ["50003", "01001"],
            "rural_urban_continuum_code_2023": [8, 2],
        }
    )

    merged = merge_ERS_to_EAVS(ers, eavs)
    assert merged["ers_fips_shift_erratum_flag"].dtype == pd.ArrowDtype(pa.bool_())
    # VT_S_TOWN_FIPS_SHIFT affects VT in 2014, 2016, 2020, 2024 (not 2018, 2022, AL, or null Year).
    assert merged["ers_fips_shift_erratum_flag"].tolist() == [
        True,
        True,
        False,
        True,
        False,
        True,
        False,
        False,
    ]
    # Flag is also emitted cleanly with lowercase column names and include_all_eavs_cols=True.
    eavs_lower = eavs.rename(
        columns={
            "Year": "year",
            "State_Abbr": "state_abbr",
            "FIPSCode": "fips_code",
            "Jurisdiction_Name": "jurisdiction_name",
        }
    )
    merged_lower = merge_ERS_to_EAVS(ers, eavs_lower, include_all_eavs_cols=True)
    assert merged_lower["ers_fips_shift_erratum_flag"].tolist() == [
        True,
        True,
        False,
        True,
        False,
        True,
        False,
        False,
    ]

    # Single-jurisdiction and unknown scopes are excluded via canonical extract_fips_shift_errata.
    assert not hasattr(ers_clean_mod, "_extract_fips_shift_state_years")
    custom_errata = pd.DataFrame(
        [
            {
                "erratum_id": "AL_SINGLE_1",
                "state_abbr": "AL",
                "years": "2024",
                "scope": "single_jurisdiction",
                "affected_columns": "FIPSCode",
            },
            {
                "erratum_id": "VT_SINGLE_2",
                "state_abbr": "VT",
                "years": "2022",
                "scope": "jurisdiction",
                "affected_columns": "FIPSCode",
            },
            {
                "erratum_id": "VT_UNKNOWN_SCOPE",
                "state_abbr": "VT",
                "years": "2018",
                "scope": "custom_unknown",
                "affected_columns": "FIPSCode",
            },
            {
                "erratum_id": "AL_STATEWIDE_FIPS",
                "state_abbr": "AL",
                "years": "2024",
                "scope": "statewide",
                "affected_columns": "FIPSCode;turnout_tot",
            },
        ]
    )
    merged_custom = merge_ERS_to_EAVS(ers, eavs, errata_df=custom_errata)
    assert merged_custom["ers_fips_shift_erratum_flag"].tolist() == [
        False,
        False,
        False,
        False,
        False,
        False,
        True,
        False,
    ]


def test_ct_ersct_2025_dual_vintage_coalescing_auto_bridge_and_pre_2020_masking(
    tmp_path: Path,
) -> None:
    """CT towns coalesce Planning-Region (2022) + legacy (2020) even without a bridge file."""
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
    all_14_ersct_cols = ("metro_2023", *ERSCT_2025_TYPOLOGY_COLS)

    # 1. Default mask_pre_2020=True + geo_bridge_df=None auto-builds the bridge in memory!
    #    CT 2024 towns coalesce all 14 ERSCT columns; pre-2020 rows stay preserved with NA ERS cols.
    merged_default = merge_ERS_to_EAVS(ersct, eavs.iloc[::-1], geo_bridge_df=None).set_index(
        "Jurisdiction_Name"
    )
    assert len(merged_default) == 5
    for town, expected_2020, expected_2022 in (
        ("BRIDGEPORT TOWN", "09001", "09120"),
        ("HARTFORD TOWN", "09003", "09110"),
    ):
        assert merged_default.loc[town, "county_fips_2020"] == expected_2020
        assert merged_default.loc[town, "county_fips_2022"] == expected_2022
        assert bool(merged_default.loc[town, "ers_vintage_applicable"]) is True
        for col in all_14_ersct_cols:
            assert pd.notna(merged_default.loc[town, col]), f"{town} missing coalesced col {col}"

    assert merged_default.loc["BRIDGEPORT TOWN", "low_postsecondary_ed_2025"] == 1
    assert merged_default.loc["BRIDGEPORT TOWN", "low_employment_2025"] == 1
    assert merged_default.loc["BRIDGEPORT TOWN", "housing_stress_2025"] == 1
    assert merged_default.loc["BRIDGEPORT TOWN", "nonspecialized_2025"] == 1
    assert merged_default.loc["BRIDGEPORT TOWN", "persistent_poverty_1721"] == 0

    for pre2020_name in ("FAIRFIELD COUNTY", "SHANNON COUNTY", "BEDFORD CITY"):
        assert bool(merged_default.loc[pre2020_name, "ers_vintage_applicable"]) is False
        for col in all_14_ersct_cols:
            assert pd.isna(merged_default.loc[pre2020_name, col]), (
                f"Expected pre-2020 row {pre2020_name} col {col} masked to NA by default"
            )

    # 2. Opt-in mask_pre_2020=False retains historical dual-vintage coalesced values.
    merged_unmasked = merge_ERS_to_EAVS(
        ersct, eavs.iloc[::-1], geo_bridge_df=bridge, mask_pre_2020=False
    ).set_index("Jurisdiction_Name")
    assert pd.isna(merged_unmasked.loc["FAIRFIELD COUNTY", "county_fips_2022"])
    assert merged_unmasked.loc["FAIRFIELD COUNTY", "county_fips_2020"] == "09001"
    assert merged_unmasked.loc["FAIRFIELD COUNTY", "nonspecialized_2025"] == 1
    assert bool(merged_unmasked.loc["FAIRFIELD COUNTY", "ers_vintage_applicable"]) is False

    assert merged_unmasked.loc["SHANNON COUNTY", "county_fips_2022"] == "46102"
    assert merged_unmasked.loc["SHANNON COUNTY", "industry_dependence_2025"] == 4
    assert bool(merged_unmasked.loc["SHANNON COUNTY", "ers_vintage_applicable"]) is False

    # 2008 VA Bedford City (51515 -> 51019): keeps primary 51019, coalesces <NA> from 51515.
    assert merged_unmasked.loc["BEDFORD CITY", "metro_2023"] == 1
    assert merged_unmasked.loc["BEDFORD CITY", "retirement_destination_2025"] == 1
    assert merged_unmasked.loc["BEDFORD CITY", "persistent_poverty_1721"] == 1

    # 3. run_ers_clean auto-builds geo bridge when NO sibling eavs_geo_bridge.parquet exists!
    raw_dir = tmp_path / "main_raw"
    _write_rucc_xlsx(
        raw_dir / "RUCC" / "2023" / get_manifest_version("RUCC", 2023) / "rucc2023.xlsx"
    )
    _write_uic_xlsx(raw_dir / "UIC" / "2024" / get_manifest_version("UIC", 2024) / "uic2024.xlsx")
    ersct_main_path = (
        raw_dir / "ERSCT" / "2025" / get_manifest_version("ERSCT", 2025) / "ersct2025.xlsx"
    )
    ersct_main_path.parent.mkdir(parents=True, exist_ok=True)
    with pd.ExcelWriter(ersct_main_path, engine="openpyxl") as writer:
        ersct_df.to_excel(writer, sheet_name=ERSCT_2025_SHEET, index=False)

    cleaned_dir = tmp_path / "cleaned_no_bridge"
    cleaned_dir.mkdir(parents=True)
    eavs_pq = cleaned_dir / "timeseries.parquet"
    eavs.to_parquet(eavs_pq, index=False)
    assert not (cleaned_dir / "eavs_geo_bridge.parquet").exists()

    main_out = tmp_path / "enr_auto" / "enr_eavs.parquet"
    main_enr = run_ers_clean(
        raw_data_dir=raw_dir,
        proc_data_dir=tmp_path / "proc_auto",
        timeseries_path=eavs_pq,
        out_path=main_out,
    ).set_index("Jurisdiction_Name")
    assert "turnout_tot" not in main_enr.columns
    assert main_enr.loc["HARTFORD TOWN", "county_fips_2020"] == "09003"
    assert main_enr.loc["HARTFORD TOWN", "county_fips_2022"] == "09110"
    for col in all_14_ersct_cols:
        assert pd.notna(main_enr.loc["HARTFORD TOWN", col])
    assert pd.isna(main_enr.loc["SHANNON COUNTY", "industry_dependence_2025"])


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
    # Default masks 2012 ERS codes to NA while preserving derived county_fips.
    merged_masked = merge_ERS_to_EAVS(ers, eavs).set_index("Jurisdiction_Name")
    assert merged_masked.loc["CITY OF MADISON - DANE COUNTY", "county_fips"] == "55025"
    assert (
        merged_masked.loc["CITY OF MADISON - DANE COUNTY", "rural_urban_continuum_code_2023"] == 2
    )
    assert pd.isna(merged_masked.loc["CITY OF ABBOTSFORD - MULTIPLE COUNTIES", "county_fips"])
    assert merged_masked.loc["DANVILLE CITY", "county_fips"] == "17183"
    assert pd.isna(merged_masked.loc["DANVILLE CITY", "rural_urban_continuum_code_2023"])
    assert merged_masked.loc["WABASH COUNTY", "county_fips"] == "17185"
    assert pd.isna(merged_masked.loc["WABASH COUNTY", "rural_urban_continuum_code_2023"])

    # Opt-in mask_pre_2020=False retains 2012 ERS codes.
    merged = merge_ERS_to_EAVS(ers, eavs, mask_pre_2020=False).set_index("Jurisdiction_Name")
    assert merged.loc["DANVILLE CITY", "rural_urban_continuum_code_2023"] == 4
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
    merged_lower = merge_ERS_to_EAVS(ers, eavs_lower, mask_pre_2020=False).set_index(
        "jurisdiction_name"
    )
    assert merged_lower.loc["CITY OF MADISON - DANE COUNTY", "county_fips"] == "55025"
    assert merged_lower.loc["DANVILLE CITY", "county_fips"] == "17183"
    assert merged_lower.loc["DANVILLE CITY", "rural_urban_continuum_code_2023"] == 4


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
        "canonical_geo_id",
        "county_fips_2020",
        "county_fips_2022",
        "geo_resolution",
        "ers_vintage_applicable",
        "ers_fips_shift_erratum_flag",
        "rural_urban_continuum_code_2023",
    ]
    assert slim["ers_vintage_applicable"].iloc[:4].tolist() == [False, False, True, True]
    assert pd.isna(slim["ers_vintage_applicable"].iloc[4])
    assert slim["ers_fips_shift_erratum_flag"].dtype == pd.ArrowDtype(pa.bool_())
    assert slim["ers_fips_shift_erratum_flag"].tolist() == [False] * 5
    # Default mask_pre_2020=True masks Year < 2020 rows to NA while preserving Year >= 2020.
    assert pd.isna(slim["rural_urban_continuum_code_2023"].iloc[0])
    assert pd.isna(slim["rural_urban_continuum_code_2023"].iloc[1])
    assert slim["rural_urban_continuum_code_2023"].iloc[2] == 2
    assert slim["rural_urban_continuum_code_2023"].iloc[3] == 2
    assert slim["rural_urban_continuum_code_2023"].iloc[4] == 2

    full = merge_ERS_to_EAVS(ers, eavs, include_all_eavs_cols=True, mask_pre_2020=False)
    assert "turnout_tot" in full.columns
    assert "extra_eavs_col" in full.columns
    assert "ers_vintage_applicable" in full.columns
    assert full["rural_urban_continuum_code_2023"].tolist() == [2] * 5


def test_find_file_and_manifest_version_fail_closed(tmp_path: Path) -> None:
    assert get_manifest_version("RUCC", 2023) == "2024-01-22"
    assert get_manifest_version("UIC", 2024) == "2024-12-13"
    assert get_manifest_version("ERSCT", 2025) == "2025-04-11"
    with pytest.raises(ValueError, match="No manifest version"):
        get_manifest_version("RUCC", 1999)

    # Missing directory/file raises ValueError (not AssertionError).
    with pytest.raises(ValueError, match="Expected exactly 1 file"):
        find_file("RUCC", 2023, "2024-01-22", "*.xls*", raw_data_dir=tmp_path)

    target_dir = tmp_path / "RUCC" / "2023" / "2024-01-22"
    target_dir.mkdir(parents=True)
    (target_dir / "a.xlsx").write_bytes(b"a")
    (target_dir / "b.xlsx").write_bytes(b"b")
    with pytest.raises(ValueError, match="found 2"):
        find_file("RUCC", 2023, "2024-01-22", "*.xls*", raw_data_dir=tmp_path)


def test_usda_ers_cli_and_config_paths(tmp_path: Path) -> None:
    assert ers_config.CLEANED_DATA_DIR == CLEANED_DATA_DIR
    assert ers_config.EXTERNAL_DATA_DIR == EXTERNAL_DATA_DIR
    assert ers_config.ENRICHED_DATA_DIR == ENRICHED_DATA_DIR
    assert ers_config.USDA_ERS_DIR == EXTERNAL_DATA_DIR / "usda_ers"
    assert ers_config.RAW_DATA_DIR == ers_config.USDA_ERS_DIR / "raw"
    assert ers_config.PROC_DATA_DIR == ers_config.USDA_ERS_DIR / "processed"
    custom_paths = ers_config.paths_for(tmp_path / "custom_root")
    resolved_custom = (tmp_path / "custom_root").resolve()
    assert custom_paths.ers_dir == resolved_custom / "external" / "usda_ers"
    assert custom_paths.raw_dir == resolved_custom / "external" / "usda_ers" / "raw"
    assert custom_paths.proc_dir == resolved_custom / "external" / "usda_ers" / "processed"
    assert custom_paths.enriched_parquet == resolved_custom / "enriched" / "enr_eavs.parquet"
    for removed in (
        "PROJ_RAW_DATA_DIR",
        "PROJ_CLEANED_DATA_DIR",
        "PROJ_ENRICHED_DATA_DIR",
        "MOD_DATA_DIR",
    ):
        assert not hasattr(ers_config, removed)

    res = subprocess.run(
        [sys.executable, "-W", "error", "-m", "usda_ers.clean", "--help"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, f"usda_ers.clean --help failed: {res.stderr}"
    assert res.stderr == ""
    assert "--timeseries-path" in res.stdout

    raw_dir = tmp_path / "cli_raw"
    _write_rucc_xlsx(
        raw_dir / "RUCC" / "2023" / get_manifest_version("RUCC", 2023) / "rucc2023.xlsx"
    )
    _write_uic_xlsx(raw_dir / "UIC" / "2024" / get_manifest_version("UIC", 2024) / "uic2024.xlsx")
    _write_ersct_xlsx(
        raw_dir / "ERSCT" / "2025" / get_manifest_version("ERSCT", 2025) / "ersct2025.xlsx"
    )
    ts_pq = tmp_path / "ts.parquet"
    pd.DataFrame(
        {
            "FIPSCode": ["0100100000"],
            "Jurisdiction_Name": ["AUTAUGA"],
            "State_Abbr": ["AL"],
            "Year": [2024],
        }
    ).to_parquet(ts_pq, index=False)
    out_pq = tmp_path / "cli_out.parquet"
    ers_cli_main(
        [
            "--timeseries-path",
            str(ts_pq),
            "--out-path",
            str(out_pq),
            "--raw-dir",
            str(raw_dir),
            "--proc-dir",
            str(tmp_path / "cli_proc"),
        ]
    )
    assert out_pq.exists()
    assert pd.read_parquet(out_pq)["rural_urban_continuum_code_2023"].iloc[0] == 2


def test_usda_ers_download_offline_mode_url_guard_and_cli_flag(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    payload = b"ers-offline-xlsx-bytes"
    manifest = tmp_path / "ers_manifest.json"
    manifest.write_text(
        json.dumps(
            [
                {
                    "measure": "RUCC",
                    "year": 2023,
                    "version": "2024-01-22",
                    "format": "excel",
                    "url": "https://www.ers.usda.gov/media/5767/ruralurbancodes2023.xlsx?v=1",
                    "sha256sum": sha256(payload).hexdigest(),
                }
            ]
        ),
        encoding="utf-8",
    )

    raw_root = tmp_path / "ers_raw"
    # Missing cached file in offline mode fails closed with FileNotFoundError and zero HTTP.
    with pytest.raises(
        FileNotFoundError,
        match=r"Offline mode \(--skip-downloads\): missing cached raw file",
    ):
        download_ers_data(raw_data_dir=raw_root, manifest_path=manifest, offline=True)
    assert not raw_root.exists()

    # Cached valid file passes SHA-256 verification offline with zero HTTP traffic.
    cached = raw_root / "RUCC" / "2023" / "2024-01-22" / "ruralurbancodes2023.xlsx"
    cached.parent.mkdir(parents=True)
    cached.write_bytes(payload)
    verified = download_ers_data(
        raw_data_dir=raw_root,
        manifest_path=manifest,
        offline=True,
        transport=httpx.MockTransport(lambda _: httpx.Response(500)),
    )
    assert verified == [cached]

    # Corrupted cached file fails closed offline.
    cached.write_bytes(b"corrupted-ers")
    with pytest.raises(ValueError, match="Existing file checksum mismatch"):
        download_ers_data(raw_data_dir=raw_root, manifest_path=manifest, offline=True)

    # Trailing-slash URL fails closed via eavs.download.url_filename.
    bad_manifest = tmp_path / "bad_url_manifest.json"
    bad_manifest.write_text(
        json.dumps(
            [
                {
                    "measure": "RUCC",
                    "year": 2023,
                    "version": "2024-01-22",
                    "format": "excel",
                    "url": "https://www.ers.usda.gov/media/5767/",
                    "sha256sum": sha256(payload).hexdigest(),
                }
            ]
        ),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="Unable to derive filename"):
        download_ers_data(raw_data_dir=tmp_path / "bad_raw", manifest_path=bad_manifest)

    # CLI --skip-downloads and --raw-dir flags delegate cleanly and pass -W error --help.
    calls: list[tuple[str | None, Path | None, bool]] = []

    def fake_download(
        *,
        measure: str | None = None,
        raw_data_dir: Path | None = None,
        offline: bool = False,
    ) -> list[Path]:
        calls.append((measure, raw_data_dir, offline))
        return []

    monkeypatch.setattr("usda_ers.download.download_data", fake_download)
    custom_raw = tmp_path / "custom_ers_raw"
    ers_download_main([])
    ers_download_main(["--measure", "RUCC", "--raw-dir", str(custom_raw), "--skip-downloads"])
    assert calls == [(None, None, False), ("RUCC", custom_raw, True)]

    res = subprocess.run(
        [sys.executable, "-W", "error", "-m", "usda_ers.download", "--help"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, f"usda_ers.download --help failed: {res.stderr}"
    assert res.stderr == ""
    assert "--skip-downloads" in res.stdout
    assert "--raw-dir" in res.stdout
