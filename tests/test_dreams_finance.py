"""Offline unit and synthetic contract tests for Dream #2 finance connectors (Stream W1-D2)."""

from __future__ import annotations

import io
from pathlib import Path
import zipfile

import httpx
import openpyxl
import pandas as pd
import pytest

from companions.common import (
    assert_entity_grain_pii_clean,
    project_allowlist_columns,
    verify_parquet_receipt,
)
from companions.finance import (
    alfin_state_api,
    alfin_units,
    state_comptrollers,
    vendor_checkbooks,
)
from companions.odcs import assert_odcs_arrow_parity, build_odcs_contract_from_parquet


def _make_gid_2012_line(
    *,
    gid14: str,
    unit_name: str,
    county_name: str,
    fips5: str,
    fips_place5: str,
    population: int,
    fy_end: str = "093012",
) -> str:
    """Build a synthetic 153-char Census Fin_GID_2012..2016 line matching exact offsets."""
    assert len(gid14) == 14
    assert len(fips5) == 5
    assert len(fips_place5) == 5
    return (
        f"{gid14}"
        f"{unit_name:<64}"
        f"{county_name:<35}"
        f"{fips5}"
        f"{fips_place5}"
        f"{population:>9d}"
        f"12"
        f"{'':<13}"
        f"{fy_end}"
    )


def _make_pid_2022_line(
    *,
    pid12: str,
    unit_name: str,
    county_name: str,
    fips_place5: str,
    population: int,
    yr2: str = "22",
    fy_end: str = "093022",
) -> str:
    """Build a synthetic 146-char Census Fin_PID_2017+ line matching exact offsets."""
    assert len(pid12) == 12
    assert len(fips_place5) == 5
    return (
        f"{pid12}{unit_name:<64}{county_name:<35}{fips_place5}{population:>9d}{yr2}{'':<13}{fy_end}"
    )


def _make_dat_line(unit_id: str, item_code: str, amount_thousands: int, year: int) -> str:
    return f"{unit_id}{item_code:<3}{amount_thousands:>12d}{year:04d}R"


def _build_zip_bytes(members: dict[str, str]) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for name, content in members.items():
            zf.writestr(name, content.encode("latin-1"))
    return buf.getvalue()


def test_alfin_units_singular_plural_and_historical_gid_parsing(tmp_path: Path) -> None:
    """Parse 2012 Fin_GID (14-char), 2022 singular File, and 2023 plural Files ZIPs."""
    assert alfin_units.alfin_zip_url_for_year(2022).endswith("2022_Individual_Unit_File.zip")
    assert alfin_units.alfin_zip_url_for_year(2023).endswith("2023_Individual_Unit_Files.zip")
    assert alfin_units.classify_alfin_survey_kind(2012) == "census_5yr"
    assert alfin_units.classify_alfin_survey_kind(2017) == "census_5yr"
    assert alfin_units.classify_alfin_survey_kind(2022) == "census_5yr"
    assert alfin_units.classify_alfin_survey_kind(2023) == "annual_sample"

    # 2012 Fin_GID: Census state 01=AL, 07=CT (FIPS 09001 Bridgeport), 09=DC (FIPS 11001),
    # plus VA Bedford City (51515 -> 51019 rename) and AK Valdez-Cordova (02261 split).
    gid_2012 = "\n".join(
        [
            _make_gid_2012_line(
                gid14="01100100100000",
                unit_name="AUTAUGA COUNTY",
                county_name="Autauga",
                fips5="01001",
                fips_place5="99001",
                population=55000,
            ),
            _make_gid_2012_line(
                gid14="01200100200000",
                unit_name="PRATTVILLE CITY",
                county_name="Autauga",
                fips5="01001",
                fips_place5="62328",
                population=35000,
            ),
            _make_gid_2012_line(
                gid14="07200100100000",
                unit_name="BRIDGEPORT CITY",
                county_name="Fairfield",
                fips5="09001",
                fips_place5="08000",
                population=147000,
            ),
            _make_gid_2012_line(
                gid14="09200100100000",
                unit_name="WASHINGTON DC CITY",
                county_name="Washington DC",
                fips5="11001",
                fips_place5="50000",
                population=635000,
            ),
            _make_gid_2012_line(
                gid14="47209900100000",
                unit_name="BEDFORD CITY",
                county_name="Bedford City",
                fips5="51515",
                fips_place5="05544",
                population=6200,
            ),
            _make_gid_2012_line(
                gid14="02202600100000",
                unit_name="VALDEZ CITY",
                county_name="Valdez-Cordova",
                fips5="02261",
                fips_place5="82200",
                population=3900,
            ),
        ]
    )
    dat_2012 = "\n".join(
        [
            _make_dat_line("01100100100000", "T01", 20000, 2012),
            _make_dat_line("01100100100000", "E89", 500, 2012),
            _make_dat_line("01100100100000", "F89", 100, 2012),
            _make_dat_line("01100100100000", "G89", 50, 2012),
            _make_dat_line("01100100100000", "E62", 4000, 2012),
            _make_dat_line("01100100100000", "E91", 9999, 2012),  # Utility excluded from general
            _make_dat_line("01200100200000", "E89", 200, 2012),
            _make_dat_line("07200100100000", "E89", 1200, 2012),
            _make_dat_line("09200100100000", "E89", 8000, 2012),
            _make_dat_line("47209900100000", "E89", 90, 2012),
            _make_dat_line("02202600100000", "E89", 75, 2012),
        ]
    )

    # 2022 nested folder (singular File ZIP) + 2023 nested folder (plural Files ZIP)
    pid_2022 = "\n".join(
        [
            _make_pid_2022_line(
                pid12="011001100001",
                unit_name="AUTAUGA COUNTY",
                county_name="Autauga",
                fips_place5="99001",
                population=56145,
                yr2="22",
            ),
            _make_pid_2022_line(
                pid12="092120124038",
                unit_name="BRIDGEPORT CITY",
                county_name="Greater Bridgeport",
                fips_place5="08000",
                population=143525,
                yr2="22",
            ),
        ]
    )
    dat_2022 = "\n".join(
        [
            _make_dat_line("011001100001", "E89", 700, 2022),
            _make_dat_line("011001100001", "F89", 200, 2022),
            _make_dat_line("092120124038", "E89", 1500, 2022),
        ]
    )

    pid_2023 = _make_pid_2022_line(
        pid12="011001100001",
        unit_name="AUTAUGA COUNTY",
        county_name="Autauga",
        fips_place5="99001",
        population=56500,
        yr2="23",
        fy_end="093023",
    )
    dat_2023 = _make_dat_line("011001100001", "E89", 750, 2023)

    zip_map = {
        alfin_units.alfin_zip_url_for_year(2012): _build_zip_bytes(
            {
                "Fin_GID_2012.txt": gid_2012,
                "2012FinEstDAT_10162019modp_pu.txt": dat_2012,
            }
        ),
        alfin_units.alfin_zip_url_for_year(2022): _build_zip_bytes(
            {
                "2022_Individual_Unit_files/Fin_PID_2022.txt": pid_2022,
                "2022_Individual_Unit_files/2022FinEstDAT_07152026modp.txt": dat_2022,
            }
        ),
        alfin_units.alfin_zip_url_for_year(2023): _build_zip_bytes(
            {
                "2023_Individual_Unit_Files/Fin_PID_2023.txt": pid_2023,
                "2023_Individual_Unit_Files/2023FinEstDAT_07152026modp.txt": dat_2023,
            }
        ),
    }

    def handler(request: httpx.Request) -> httpx.Response:
        body = zip_map.get(str(request.url))
        assert body is not None, f"Unexpected URL: {request.url}"
        return httpx.Response(200, content=body)

    res = alfin_units.build_alfin_units(
        tmp_path,
        years=(2012, 2022, 2023),
        transport=httpx.MockTransport(handler),
        shred_raw_zips=True,
    )
    assert res.row_count == 8
    assert len(res.shredded_files) == 3
    verify_parquet_receipt(res.parquet_path)

    df = pd.read_parquet(res.parquet_path)
    assert_entity_grain_pii_clean(df, entity_grain="voter_aggregate")
    assert set(df["coa_scope_grade"].unique()) == {"general_admin_proxy"}
    assert set(df["alfin_survey_kind"].unique()) == {"census_5yr", "annual_sample"}

    # Verify Autauga 2012: population is county gov 55,000 (NOT double-counted 55,000 + 35,000),
    # utility E91 excluded from general exp, Code 89 operating/capital split exact (* 1000 USD).
    aut_2012 = df[(df["Year"] == 2012) & (df["geo_key"] == "01001")].iloc[0]
    assert int(aut_2012["population_est"]) == 55000
    assert aut_2012["code_89_operating_usd"] == pytest.approx(700_000.0)
    assert aut_2012["code_89_capital_usd"] == pytest.approx(150_000.0)
    assert aut_2012["code_89_total_usd"] == pytest.approx(850_000.0)
    assert aut_2012["county_gov_code_89_operating_usd"] == pytest.approx(500_000.0)
    assert aut_2012["county_gov_code_89_capital_usd"] == pytest.approx(150_000.0)
    assert aut_2012["total_general_expenditure_usd"] == pytest.approx(4_850_000.0)

    # Verify CT Bridgeport 2012 bridged from legacy 09001 -> Planning Region 09120 with null
    # county_fips_2020 (many-to-many with legacy counties) and canonical PR name.
    ct_2012 = df[(df["Year"] == 2012) & (df["State_Abbr"] == "CT")].iloc[0]
    assert ct_2012["county_fips_2022"] == "09120"
    assert pd.isna(ct_2012["county_fips_2020"])
    assert ct_2012["county_name"] == "Greater Bridgeport"
    assert "planning_region" in str(ct_2012["ct_vintage_note"])

    # Verify DC 2012 resolved FIPS 11001 (not Census state code 09!)
    dc_2012 = df[(df["Year"] == 2012) & (df["State_Abbr"] == "DC")].iloc[0]
    assert dc_2012["county_fips_2022"] == "11001"

    # Verify VA Bedford City renamed to 51019 and AK Valdez-Cordova stays 2020-only
    va_2012 = df[(df["Year"] == 2012) & (df["State_Abbr"] == "VA")].iloc[0]
    assert va_2012["county_fips_2022"] == "51019"
    assert va_2012["county_fips_2020"] == "51515"
    ak_2012 = df[(df["Year"] == 2012) & (df["State_Abbr"] == "AK")].iloc[0]
    assert pd.isna(ak_2012["county_fips_2022"])
    assert ak_2012["county_fips_2020"] == "02261"

    # Verify ODCS Arrow parity
    contract = build_odcs_contract_from_parquet(
        res.parquet_path, alfin_units.DATASET_SPECS["alfin_county_units"]
    )
    assert_odcs_arrow_parity(res.parquet_path, contract)


def test_alfin_units_population_dedup_ct_boroughs_and_nonresponse_nan(tmp_path: Path) -> None:
    """Verify M2 pop dedup, M3 CT subordinate boroughs + PR names, and M4 non-response NaN."""
    # 2012 Fin_GID: CT subordinate boroughs (Bantam, Danielson, Groton Long Point) bridge to PRs
    # with zero legacy CT orphan rows and subordinate boroughs excluded from CT population sums.
    gid_2012 = "\n".join(
        [
            _make_gid_2012_line(
                gid14="07200500100000",
                unit_name="TORRINGTON CITY",
                county_name="Litchfield",
                fips5="09005",
                fips_place5="76500",
                population=35000,
            ),
            _make_gid_2012_line(
                gid14="07300500200000",
                unit_name="LITCHFIELD TOWN",
                county_name="Litchfield",
                fips5="09005",
                fips_place5="43370",
                population=8200,
            ),
            _make_gid_2012_line(
                gid14="07200500300000",
                unit_name="BANTAM BOROUGH",
                county_name="Litchfield",
                fips5="09005",
                fips_place5="02690",
                population=750,
            ),
            _make_gid_2012_line(
                gid14="07200500400000",
                unit_name="LITCHFIELD BOROUGH",
                county_name="Litchfield",
                fips5="09005",
                fips_place5="43300",
                population=1238,
            ),
            _make_gid_2012_line(
                gid14="07201500100000",
                unit_name="DANIELSON BOROUGH",
                county_name="Windham",
                fips5="09015",
                fips_place5="18780",
                population=4026,
            ),
            _make_gid_2012_line(
                gid14="07201100900000",
                unit_name="GROTON LONG POINT ASSOCIATION BOROUGH",
                county_name="New London",
                fips5="09011",
                fips_place5="34460",
                population=519,
            ),
        ]
    )
    dat_2012 = "\n".join(
        [
            _make_dat_line("07200500100000", "E89", 1000, 2012),
            _make_dat_line("07200500300000", "E89", 50, 2012),
            _make_dat_line("07201500100000", "E89", 120, 2012),
            _make_dat_line("07201100900000", "E89", 80, 2012),
        ]
    )
    z2012 = tmp_path / "2012_Individual_Unit_File.zip"
    z2012.write_bytes(
        _build_zip_bytes(
            {
                "Fin_GID_2012.txt": gid_2012,
                "2012FinEstDAT_10162019modp_pu.txt": dat_2012,
            }
        )
    )
    df12 = alfin_units.parse_alfin_zip(z2012, year=2012)
    # Zero legacy CT county geo_keys (09001..09015); all bridged to Planning Regions
    assert all(k.startswith("091") for k in df12["geo_key"].tolist())
    assert df12["county_fips_2020"].isna().all()
    nw = df12[df12["geo_key"] == "09160"].iloc[0]
    assert nw["county_name"] == "Northwest Hills"
    # Bantam (750) and Litchfield Borough (1,238) excluded from pop sum: 35,000 + 8,200 = 43,200
    assert int(nw["population_est"]) == 43200
    # Expenditures still include Bantam Borough (1000 + 50 thousands = $1,050,000)
    assert nw["code_89_total_usd"] == pytest.approx(1_050_000.0)
    assert df12[df12["geo_key"] == "09150"].iloc[0]["county_name"] == "Northeastern Connecticut"
    assert df12[df12["geo_key"] == "09180"].iloc[0]["county_name"] == "Southeastern Connecticut"

    # 2022 Fin_PID: Marion IN (overlapping munis + townships), Louisville KY (consolidated metro
    # + nested suburban cities), county gov non-response (emits NaN not 0.0), and full non-response.
    pid_2022 = "\n".join(
        [
            # 18097 Marion IN: 2 cities (877,903 + 49,545) + 2 townships (500,000 + 466,183)
            _make_pid_2022_line(
                pid12="182097100001",
                unit_name="INDIANAPOLIS CITY",
                county_name="Marion",
                fips_place5="36003",
                population=877903,
            ),
            _make_pid_2022_line(
                pid12="182097100002",
                unit_name="LAWRENCE CITY",
                county_name="Marion",
                fips_place5="42426",
                population=49545,
            ),
            _make_pid_2022_line(
                pid12="183097200001",
                unit_name="CENTER TOWNSHIP",
                county_name="Marion",
                fips_place5="11494",
                population=500000,
            ),
            _make_pid_2022_line(
                pid12="183097200002",
                unit_name="WAYNE TOWNSHIP",
                county_name="Marion",
                fips_place5="81692",
                population=466183,
            ),
            # 21111 Jefferson KY: consolidated metro (767,452) + nested cities (27,562 + 15,000)
            _make_pid_2022_line(
                pid12="212111100001",
                unit_name="LOUISVILLE-JEFFERSON COUNTY METRO GOVERNMENT",
                county_name="Jefferson",
                fips_place5="48006",
                population=767452,
            ),
            _make_pid_2022_line(
                pid12="212111100002",
                unit_name="JEFFERSONTOWN CITY",
                county_name="Jefferson",
                fips_place5="40222",
                population=27562,
            ),
            _make_pid_2022_line(
                pid12="212111100003",
                unit_name="SHIVELY CITY",
                county_name="Jefferson",
                fips_place5="70284",
                population=15000,
            ),
            # 01003 Baldwin AL: county gov present in Fin_PID with ZERO FinEstDAT lines,
            # while a city inside 01003 DOES report E89=300.
            _make_pid_2022_line(
                pid12="011003100001",
                unit_name="BALDWIN COUNTY",
                county_name="Baldwin",
                fips_place5="99003",
                population=239294,
            ),
            _make_pid_2022_line(
                pid12="012003100002",
                unit_name="DAPHNE CITY",
                county_name="Baldwin",
                fips_place5="19648",
                population=28000,
            ),
            # 01005 Barbour AL: county gov present in Fin_PID with ZERO FinEstDAT lines at all.
            _make_pid_2022_line(
                pid12="011005100001",
                unit_name="BARBOUR COUNTY",
                county_name="Barbour",
                fips_place5="99005",
                population=24589,
            ),
        ]
    )
    dat_2022 = "\n".join(
        [
            _make_dat_line("182097100001", "E89", 5000, 2022),
            _make_dat_line("212111100001", "E89", 4000, 2022),
            _make_dat_line("012003100002", "E89", 300, 2022),
        ]
    )
    z2022 = tmp_path / "2022_Individual_Unit_File.zip"
    z2022.write_bytes(
        _build_zip_bytes(
            {
                "2022_Individual_Unit_files/Fin_PID_2022.txt": pid_2022,
                "2022_Individual_Unit_files/2022FinEstDAT_07152026modp.txt": dat_2022,
            }
        )
    )
    df22 = alfin_units.parse_alfin_zip(z2022, year=2022)

    marion = df22[df22["geo_key"] == "18097"].iloc[0]
    assert int(marion["population_est"]) == 966183

    louisville = df22[df22["geo_key"] == "21111"].iloc[0]
    assert int(louisville["population_est"]) == 767452

    # Baldwin 01003: city reported $300k exp, no revenue lines -> rev is NaN, county_gov_* is NaN
    baldwin = df22[df22["geo_key"] == "01003"].iloc[0]
    assert bool(baldwin["has_county_gov"]) is True
    assert baldwin["code_89_total_usd"] == pytest.approx(300_000.0)
    assert pd.isna(baldwin["total_general_revenue_usd"])
    assert pd.isna(baldwin["county_gov_general_expenditure_usd"])
    assert pd.isna(baldwin["county_gov_code_89_total_usd"])

    # Barbour 01005: complete unit non-response -> ALL financial columns NaN (never 0.0!)
    barbour = df22[df22["geo_key"] == "01005"].iloc[0]
    assert bool(barbour["has_county_gov"]) is True
    for col in (
        "total_general_revenue_usd",
        "total_general_expenditure_usd",
        "general_operating_expenditure_usd",
        "general_capital_expenditure_usd",
        "code_89_total_usd",
        "code_89_operating_usd",
        "code_89_capital_usd",
        "code_89_share_of_general_exp",
        "county_gov_general_expenditure_usd",
        "county_gov_code_89_total_usd",
    ):
        assert pd.isna(barbour[col]), f"Expected NaN for non-responding county column {col}"


def test_alfin_state_api_handles_duplicate_headers_sentinels_and_redacts_key(
    tmp_path: Path,
) -> None:
    """Tier B Census API parser converts $1,000 -> USD, handles duplicate headers, redacts keys."""
    secret = "SUPER_SECRET_TEST_KEY_999"

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.params.get("key") == secret
        for_clause = request.url.params.get("for")
        if for_clause == "us:*":
            # Duplicate GOVTYPE header mimics real Census API responses
            payload = [
                [
                    "GEO_ID",
                    "STATE",
                    "AGG_DESC",
                    "AGG_DESC_LABEL",
                    "GOVTYPE",
                    "GOVTYPE_LABEL",
                    "AMOUNT",
                    "AMOUNT_CV",
                    "YEAR",
                    "GOVTYPE",
                    "us",
                ],
                [
                    "0100000US",
                    None,
                    "LF0196",
                    "Expenditure - Direct Expenditure - General Expenditure - "
                    "Other and Unallocable - Total Expenditures",
                    "001",
                    "State and Local",
                    "222846179",
                    "0.00",
                    "2022",
                    "001",
                    "1",
                ],
            ]
        else:
            payload = [
                [
                    "GEO_ID",
                    "STATE",
                    "AGG_DESC",
                    "AGG_DESC_LABEL",
                    "GOVTYPE",
                    "GOVTYPE_LABEL",
                    "AMOUNT",
                    "AMOUNT_CV",
                    "YEAR",
                    "state",
                ],
                [
                    "0400000US06",
                    "06",
                    "LF0103",
                    "Expenditure - Direct Expenditure - Total General Expenditure",
                    "003",
                    "Local",
                    "417136853",
                    "0.00",
                    "2022",
                    "06",
                ],
                [
                    "0400000US06",
                    "06",
                    "LF0197",
                    "Expenditure - Other and Unallocable - Current Operations",
                    "003",
                    "Local",
                    "(X)",
                    "-666666666",
                    "2022",
                    "06",
                ],
            ]
        return httpx.Response(200, json=payload)

    res = alfin_state_api.build_alfin_state_benchmarks(
        tmp_path,
        years=(2022,),
        api_key=secret,
        transport=httpx.MockTransport(handler),
    )
    assert res.row_count == 3
    verify_parquet_receipt(res.parquet_path)

    # Receipt and ODCS must never contain API key
    assert secret not in res.receipt_path.read_text(encoding="utf-8")
    assert secret not in res.odcs_path.read_text(encoding="utf-8")

    df = pd.read_parquet(res.parquet_path)
    assert_entity_grain_pii_clean(df, entity_grain="voter_aggregate")
    us_row = df[df["geo_level"] == "us"].iloc[0]
    assert us_row["State_Abbr"] == "US"
    assert us_row["sumlevel"] == "010"
    assert us_row["amount_usd"] == pytest.approx(222_846_179_000.0)
    assert bool(us_row["is_code_89_general_gov_nec"]) is True

    suppressed = df[df["agg_desc_code"] == "LF0197"].iloc[0]
    assert pd.isna(suppressed["amount_usd"])
    assert pd.isna(suppressed["amount_cv_pct"])
    assert bool(suppressed["is_code_89_general_gov_nec"]) is True

    # HTTP error redacts key
    def fail_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, text="upstream error")

    with pytest.raises(RuntimeError) as exc_info:
        alfin_state_api.fetch_alfin_state_year_payload(
            years=(2022,),
            api_key=secret,
            transport=httpx.MockTransport(fail_handler),
        )
    assert secret not in str(exc_info.value)

    contract = build_odcs_contract_from_parquet(
        res.parquet_path, alfin_state_api.DATASET_SPECS["alfin_state_benchmarks"]
    )
    assert_odcs_arrow_parity(res.parquet_path, contract)


def _create_synthetic_wi_cmreb_xlsx(path: Path) -> None:
    wb = openpyxl.Workbook()
    headers = [
        "CountyCode",
        "MuniCode",
        "MuniTypeCode",
        "CountyName",
        "Municipality",
        "Population",
        "General Government",
        "Total Debt Service",
        "Sub-total Expenditure",
        "Total Expenditures and Other Financing Uses",
    ]
    ws_co = wb.active
    assert ws_co is not None
    ws_co.title = "Counties"
    ws_co.append(headers)
    ws_co.append(
        [
            "13",
            999.0,
            "Y",
            "DANE",
            "DANE",
            599930,
            110406787.0,
            45000000.0,
            782417277.0,
            894406270.0,
        ]
    )
    ws_co.append(
        [
            "55",
            999.0,
            "Y",
            "ST CROIX",
            "ST CROIX",
            96000,
            14500000.0,
            3200000.0,
            95000000.0,
            99000000.0,
        ]
    )

    ws_ci = wb.create_sheet("Cities")
    ws_ci.append(headers)
    ws_ci.append(
        [
            "13",
            251.0,
            "C",
            "DANE",
            "MADISON",
            280000,
            42000000.0,
            50000000.0,
            410000000.0,
            460000000.0,
        ]
    )
    # Exact upstream duplicate row (mirrors live WI cmreb2023.xlsx quirk) should deduplicate cleanly
    ws_ci.append(
        [
            "13",
            251.0,
            "C",
            "DANE",
            "MADISON",
            280000,
            42000000.0,
            50000000.0,
            410000000.0,
            460000000.0,
        ]
    )

    wb.save(path)


def test_wi_cmreb_conflicting_duplicate_fails_closed(tmp_path: Path) -> None:
    """Conflicting dollar figures for the same WI jurisdiction_id fail closed."""
    bad_xlsx = tmp_path / "bad_cmreb.xlsx"
    wb = openpyxl.Workbook()
    ws = wb.active
    assert ws is not None
    ws.title = "Cities"
    ws.append(
        [
            "CountyCode",
            "MuniCode",
            "MuniTypeCode",
            "CountyName",
            "Municipality",
            "Population",
            "General Government",
            "Total Debt Service",
            "Sub-total Expenditure",
        ]
    )
    ws.append(["13", 251.0, "C", "DANE", "MADISON", 280000, 42000000.0, 50000000.0, 410000000.0])
    ws.append(["13", 251.0, "C", "DANE", "MADISON", 280000, 99999999.0, 50000000.0, 410000000.0])
    wb.save(bad_xlsx)
    with pytest.raises(ValueError, match="conflicting duplicate jurisdiction_id"):
        state_comptrollers.parse_wi_cmreb_workbook(bad_xlsx, year=2023)


def test_state_comptrollers_wi_calamine_ct_ucoa_and_ny_osc_st3(tmp_path: Path) -> None:
    """Parse WI CMREB via python-calamine, CT UCOA+MFI Socrata, and NY OSC ST-3 ZIP."""
    wi_xlsx = tmp_path / "CMREB2024.xlsx"
    _create_synthetic_wi_cmreb_xlsx(wi_xlsx)

    ny_zip_bytes = _build_zip_bytes(
        {
            "2024_County.csv": "\n".join(
                [
                    "CALENDAR_YEAR,MUNICIPAL_CODE,ENTITY_NAME,CLASS_DESCRIPTION,COUNTY,"
                    "PERIOD_START,PERIOD_END,ACCOUNT_CODE,ACCOUNT_CODE_NARRATIVE,"
                    "ACCOUNT_CODE_SECTION,LEVEL_1_CATEGORY,LEVEL_2_CATEGORY,"
                    "OBJECT_OF_EXPENDITURE,AMOUNT,SNAPSHOT_DATE",
                    "2024,010100000000,County of Albany,County,Albany,2024-01-01,2024-12-31,"
                    'A14501,"Elections",EXPENDITURE,General Government,Administration,'
                    '"Personal Services",2484705,2026-11-30',
                    "2024,010100000000,County of Albany,County,Albany,2024-01-01,2024-12-31,"
                    'A14502,"Elections",EXPENDITURE,General Government,Administration,'
                    '"Equipment and Capital Outlay",1888414,2026-11-30',
                    "2024,010100000000,County of Albany,County,Albany,2024-01-01,2024-12-31,"
                    'A14504,"Elections",EXPENDITURE,General Government,Administration,'
                    '"Contractual",1015521,2026-11-30',
                    "2024,010100000000,County of Albany,County,Albany,2024-01-01,2024-12-31,"
                    'A14508,"Elections",EXPENDITURE,General Government,Administration,'
                    '"Employee Benefits",500000,2026-11-30',
                    "2024,010100000000,County of Albany,County,Albany,2024-01-01,2024-12-31,"
                    'A2215,"Election Service Charges",REVENUE,Charges to Other Governments,'
                    'General Government Charges,"",594289.01,2026-11-30',
                    "2024,400100000000,County of St. Lawrence,County,St. Lawrence,2024-01-01,"
                    '2024-12-31,A14501,"Elections",EXPENDITURE,General Government,Administration,'
                    '"Personal Services",310000,2026-11-30',
                ]
            ),
            "2014_County.csv": "\n".join(
                [
                    "CALENDAR_YEAR,MUNICIPAL_CODE,ENTITY_NAME,CLASS_DESCRIPTION,COUNTY,"
                    "FISCAL_YEAR_END,ACCOUNT_CODE,ACCOUNT_CODE_NARRATIVE,FINANCIAL_STATEMENT,"
                    "FINANCIAL_STATEMENT_SEGMENT,LEVEL_1_CATEGORY,LEVEL_2_CATEGORY,"
                    "OBJECT_OF_EXPENDITURE,AMOUNT,SNAPSHOT_DATE",
                    "2014,010100000000,County of Albany,County,Albany,12/31,A14501,"
                    '"Elections, Pers Serv",STATEMENT OF EXPENDITURES,EXPENDITURES,'
                    "GENERAL GOVERNMENT,ADMINISTRATION,Personal Services,1200000,2020-01-01",
                ]
            ),
        }
    )

    ct_ucoa_payload = [
        {
            "year": "2023",
            "entity_name": "ANSONIA",
            "municipality_fips_geoid": "914001220",
            "function_code": "41",
            "department_code": "4100",
            "total": "4500000",
        },
        {
            "year": "2023",
            "entity_name": "ANSONIA",
            "municipality_fips_geoid": "914001220",
            "function_code": "48",
            "department_code": "4899",
            "total": "2100000",
        },
        {
            "year": "2023",
            "entity_name": "ANSONIA",
            "municipality_fips_geoid": "914001220",
            "function_code": "51",
            "department_code": "51",
            "total": "64000000",
        },
    ]
    ct_mfi_payload = [
        {
            "town": "ANSONIA",
            "fiscal_year_end": "2023",
            "population_state_dept_of_public_health": "18850",
        }
    ]

    wi_bytes = wi_xlsx.read_bytes()
    wi_url = state_comptrollers.WI_DOR_CMREB_URLS[2024]

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url).split("?", 1)[0]
        if url == wi_url:
            return httpx.Response(200, content=wi_bytes)
        if url == state_comptrollers.CT_UCOA_ENDPOINT_URL:
            return httpx.Response(200, json=ct_ucoa_payload)
        if url == state_comptrollers.CT_MFI_TOWNS_ENDPOINT_URL:
            return httpx.Response(200, json=ct_mfi_payload)
        if url == state_comptrollers.NY_OSC_DETAILED_ZIP_URL:
            return httpx.Response(200, content=ny_zip_bytes)
        raise AssertionError(f"Unexpected URL: {request.url}")

    res = state_comptrollers.build_state_comptrollers(
        tmp_path,
        wi_urls={2024: wi_url},
        transport=httpx.MockTransport(handler),
        shred_raw_files=True,
    )
    assert res.portal_row_counts == {
        "wi_dor_cmreb": 3,
        "ct_opm_ucoa": 1,
        "ny_osc_st3": 4,
    }
    verify_parquet_receipt(res.parquet_path)

    df = pd.read_parquet(res.parquet_path)
    assert_entity_grain_pii_clean(df, entity_grain="voter_aggregate")

    # Verify WI rows are general_admin_proxy with null election_spend_*_usd
    wi_rows = df[df["source_portal"] == "wi_dor_cmreb"]
    assert set(wi_rows["coa_scope_grade"]) == {"general_admin_proxy"}
    assert set(wi_rows["county_fips_2022"]) == {"55025", "55109"}
    assert wi_rows["election_spend_operating_usd"].isna().all()
    assert wi_rows["election_spend_capital_usd"].isna().all()

    # Verify CT Ansonia bridges both 2022 Planning Region 09140 and legacy 09009
    ct_row = df[df["source_portal"] == "ct_opm_ucoa"].iloc[0]
    assert ct_row["county_fips_2022"] == "09140"
    assert ct_row["county_fips_2020"] == "09009"
    assert ct_row["ct_town_fips"] == "0900901220"
    assert int(ct_row["population_est"]) == 18850
    assert ct_row["coa_scope_grade"] == "general_admin_proxy"
    assert ct_row["cost_class"] == "operating"

    # Verify NY Albany 2024 has separate election_only operating and capital rows
    ny_alb_op = df[
        (df["source_portal"] == "ny_osc_st3")
        & (df["Year"] == 2024)
        & (df["county_fips_2022"] == "36001")
        & (df["cost_class"] == "operating")
    ].iloc[0]
    assert ny_alb_op["coa_scope_grade"] == "election_only"
    assert ny_alb_op["election_spend_operating_usd"] == pytest.approx(
        2_484_705 + 1_015_521 + 500_000
    )
    assert ny_alb_op["election_service_revenue_usd"] == pytest.approx(594_289.01)

    ny_alb_cap = df[
        (df["source_portal"] == "ny_osc_st3")
        & (df["Year"] == 2024)
        & (df["county_fips_2022"] == "36001")
        & (df["cost_class"] == "capital")
    ].iloc[0]
    assert ny_alb_cap["coa_scope_grade"] == "election_only"
    assert ny_alb_cap["election_spend_capital_usd"] == pytest.approx(1_888_414.0)

    contract = build_odcs_contract_from_parquet(
        res.parquet_path, state_comptrollers.DATASET_SPECS["state_comptroller_elections"]
    )
    assert_odcs_arrow_parity(res.parquet_path, contract)


def test_vendor_checkbooks_strips_pii_blocks_legistar_and_separates_bases(tmp_path: Path) -> None:
    """Vendor checkbooks strip NYC/King PII, separate cash vs ceiling, and block Legistar."""
    with pytest.raises(ValueError, match="Blocked Akamai WAF host"):
        vendor_checkbooks.assert_not_legistar_url("https://webapi.legistar.com/v1/nyc/bodies")
    with pytest.raises(ValueError, match="Blocked Akamai WAF host"):
        vendor_checkbooks.assert_not_legistar_url("https://legistar.com/v1/nyc/bodies")

    # Canonical vendor matcher handles double spaces, 2025 Liberty Vote rebrand, & lookalikes
    assert "%LIBERTY%VOTE%" in vendor_checkbooks.build_vendor_soql_where("vendor")
    assert vendor_checkbooks.match_canonical_election_vendor("DOMINION  VOTING SYSTEMS INC.") == (
        "DOMINION"
    )
    assert vendor_checkbooks.match_canonical_election_vendor("LIBERTY VOTE USA INC.") == (
        "DOMINION"
    )
    assert vendor_checkbooks.match_canonical_election_vendor("Election Systems  and  Software") == (
        "ES&S"
    )
    assert vendor_checkbooks.match_canonical_election_vendor("CLEAR BALLOT GROUP, INC.") == (
        "CLEAR_BALLOT"
    )
    assert vendor_checkbooks.match_canonical_election_vendor("KNOWINK LLC") == "KNOWINK"
    assert vendor_checkbooks.match_canonical_election_vendor("Dominion Temps Inc.") is None
    assert vendor_checkbooks.match_canonical_election_vendor("CribProcure Inc") is None
    assert vendor_checkbooks.match_canonical_election_vendor("EAI SECURITY SYSTEMS INC") is None

    # Direct test of project_allowlist_columns + sanitize_vendor_frame stripping PII columns
    dirty = pd.DataFrame(
        {
            "record_uid": ["abc123"],
            "Year": [2024],
            "fiscal_year": [2024],
            "State_Abbr": ["NY"],
            "jurisdiction_fips": ["3651000"],
            "county_fips_2022": [None],
            "jurisdiction_name": ["New York City"],
            "source_portal": ["nyc_socrata_qyyg_4tf5"],
            "department": ["Board of Elections"],
            "fund_category": ["Goods"],
            "vendor_canonical": ["DOMINION"],
            "vendor_raw": ["DOMINION  VOTING SYSTEMS INC."],
            "contract_id": ["22011775"],
            "voucher_or_notice_id": ["20111102017"],
            "award_or_paid_basis": ["contract_ceiling_award"],
            "award_or_paid_usd": [2035695.0],
            "start_date": ["2024-01-15"],
            "end_date": ["2026-01-15"],
            "contract_description": ["VOTING SYSTEMS SPARE PARTS"],
            "source_url": ["https://data.cityofnewyork.us/resource/qyyg-4tf5.json"],
            # Upstream PII fields that MUST NOT enter Parquet
            "contact_name": ["Jane Procurement"],
            "contact_phone": ["212-555-0199"],
            "email": ["procurement@boe.nyc.gov"],
            "vendor_address": ["123 Main St, New York, NY"],
            "contact": ["John Smith"],
        }
    )
    with pytest.raises(ValueError, match="PII"):
        assert_entity_grain_pii_clean(dirty, entity_grain="voter_aggregate")
    cleaned = project_allowlist_columns(
        dirty, vendor_checkbooks.VENDOR_CHECKBOOKS_ALLOWLIST, strict=True
    )
    assert "contact_name" not in cleaned.columns
    assert "contact_phone" not in cleaned.columns
    assert "email" not in cleaned.columns
    assert "vendor_address" not in cleaned.columns
    assert "contact" not in cleaned.columns
    assert_entity_grain_pii_clean(cleaned, entity_grain="voter_aggregate")

    # End-to-end mock Socrata harvest across SF (cash) + NYC (ceiling + PII) + King (ceiling + PII)
    sf_portal = vendor_checkbooks.PORTALS_BY_ID["sf_socrata_n9pm_xkyq"]
    nyc_portal = vendor_checkbooks.PORTALS_BY_ID["nyc_socrata_qyyg_4tf5"]
    king_portal = vendor_checkbooks.PORTALS_BY_ID["king_socrata_dqit_zt74"]

    mock_payloads = {
        sf_portal.endpoint_url: [
            {
                "fiscal_year": "2024",
                "department": "REG Elections",
                "program": "Elections",
                "fund_category": "Operating",
                "purchase_order": "DPRG240001",
                "voucher": "VCRG240001",
                "vendor": "DOMINION VOTING SYSTEMS INC",
                "vouchers_paid": "175000.00",
                "data_as_of": "2024-06-30 00:00:00-07:00",
            },
            {
                "fiscal_year": "2026",
                "department": "REG Elections",
                "program": "Elections",
                "fund_category": "Operating",
                "purchase_order": "DPRG260002",
                "voucher": "VCRG260002",
                "vendor": "LIBERTY VOTE USA INC.",
                "vouchers_paid": "1923563.42",
                "data_as_of": "2026-12-14 00:00:00-08:00",
            },
        ],
        nyc_portal.endpoint_url: [
            {
                "request_id": "20240101001",
                "pin": "00324B0001",
                "agency_name": "Board of Elections",
                "type_of_notice_description": "Award",
                "category_description": "Goods and Services",
                "short_title": "VOTING SYSTEMS SPARE PARTS",
                "vendor_name": "DOMINION  VOTING SYSTEMS INC.",
                "contract_amount": "2035695",
                "start_date": "2024-02-01T00:00:00.000",
                "end_date": "2025-01-31T00:00:00.000",
                "contact_name": "Staff Officer",
                "contact_phone": "212-555-0100",
                "email": "staff@nyc.gov",
                "vendor_address": "100 Broadway",
            },
            {
                "request_id": "20240101002",
                "pin": "810198512Q",
                "agency_name": "Buildings",
                "vendor_name": "Dominion Temps Inc.",
                "contract_amount": "100000",
                "start_date": "2024-03-01T00:00:00.000",
            },
            {
                "request_id": "20240101003",
                "pin": "810198513Q",
                "agency_name": "Citywide Admin",
                "vendor_name": "CribProcure Inc",
                "contract_amount": "50000",
                "start_date": "2024-04-01T00:00:00.000",
            },
        ],
        king_portal.endpoint_url: [
            {
                "vendor_supplier_name": "CLEAR BALLOT GROUP, INC.",
                "contract": "CPA 5924173",
                "procnum": "1105-16;;ELECTIONS",
                "agency": "DOE",
                "type": "Goods and/or Services",
                "description": "ELECTIONS TABULATION SYSTEM",
                "not_to_exceed": "3355312.00",
                "start_date": "2017-04-25T00:00:00.000",
                "expires": "2022-04-24T00:00:00.000",
                "contact": "County Buyer",
            }
        ],
    }

    def handler(request: httpx.Request) -> httpx.Response:
        base = str(request.url).split("?", 1)[0]
        assert base in mock_payloads, f"Unexpected URL: {base}"
        return httpx.Response(200, json=mock_payloads[base])

    res = vendor_checkbooks.build_vendor_checkbooks(
        tmp_path,
        portals=(sf_portal, nyc_portal, king_portal),
        transport=httpx.MockTransport(handler),
        min_free_gib=0.0,
    )
    assert res.row_count == 4
    assert res.basis_row_counts == {"cash_disbursement": 2, "contract_ceiling_award": 2}
    assert res.vendor_row_counts == {"CLEAR_BALLOT": 1, "DOMINION": 3}
    verify_parquet_receipt(res.parquet_path)

    df = pd.read_parquet(res.parquet_path)
    assert_entity_grain_pii_clean(df, entity_grain="voter_aggregate")
    for pii_col in ("contact_name", "contact_phone", "email", "vendor_address", "contact"):
        assert pii_col not in df.columns

    # Verify SF start_date is null (never populated from ETL data_as_of snapshot) and Liberty Vote
    # retains vendor_raw while mapping to DOMINION.
    sf_rows = df[df["source_portal"] == "sf_socrata_n9pm_xkyq"]
    assert sf_rows["start_date"].isna().all()
    assert set(sf_rows["vendor_raw"]) == {"DOMINION VOTING SYSTEMS INC", "LIBERTY VOTE USA INC."}
    assert set(sf_rows["vendor_canonical"]) == {"DOMINION"}

    # Verify raw staging JSON also stripped contact/email/phone keys
    nyc_raw_text = (res.paths.raw_dir / f"{nyc_portal.portal_id}.json").read_text(encoding="utf-8")
    assert "Staff Officer" not in nyc_raw_text
    assert "staff@nyc.gov" not in nyc_raw_text

    # Verify ODCS Arrow parity and vendor-contract-usd concept tag
    contract = build_odcs_contract_from_parquet(
        res.parquet_path, vendor_checkbooks.RAW_V1_VENDOR_CHECKBOOKS_SPEC
    )
    assert_odcs_arrow_parity(res.parquet_path, contract)
    props = {p["name"]: p for p in contract["schema"][0]["properties"]}
    concept_urns = [
        cp["value"]
        for cp in props["award_or_paid_usd"].get("customProperties", [])
        if cp.get("vendor") == "ddk" and cp.get("property") == "concept"
    ]
    assert concept_urns == ["urn:ddk:eavs:concept:vendor-contract-usd"]


def test_w1_d2_repo_files_have_no_dashes_or_host_paths() -> None:
    """All Dream #2 owned files contain zero em/en dashes and zero personal host paths."""
    root = Path(__file__).resolve().parents[1]
    owned = [
        root / "companions/finance/alfin_units.py",
        root / "companions/finance/alfin_state_api.py",
        root / "companions/finance/state_comptrollers.py",
        root / "companions/finance/vendor_checkbooks.py",
        root / "scripts/dreams/finance/harvest_w1_d2.py",
        root / "tests/test_dreams_finance.py",
    ]
    users_prefix = "/" + "Users" + "/"
    home_prefix = "/" + "home" + "/"
    for path in owned:
        text = path.read_text(encoding="utf-8")
        assert "\u2014" not in text, f"Em-dash found in {path.name}"
        assert "\u2013" not in text, f"En-dash found in {path.name}"
        assert users_prefix not in text, f"Host user path found in {path.name}"
        assert home_prefix not in text, f"Host home path found in {path.name}"
