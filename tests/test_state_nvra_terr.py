"""Offline unit & ODCS parity tests for Wave 3-C (CO, GU, KY, MN, PR, RI, WI) state connectors.

Uses ``httpx.MockTransport`` and synthetic openpyxl fixtures (read strictly via
``python-calamine`` in packaged code) so every test runs 100% offline with zero network leaks.
Optional real-harvest verification uses ``os.environ.get("EAVS_HARVEST_DIR")`` under
``@pytest.mark.real_data``.
"""

from __future__ import annotations

import io
import os
from pathlib import Path
from typing import Any

import httpx
import openpyxl
import pandas as pd
import pytest

from companions.common import assert_entity_grain_pii_clean, verify_parquet_receipt
from companions.odcs import assert_odcs_arrow_parity, build_odcs_contract_from_parquet
from companions.state_admin import (
    admin_co,
    admin_gu,
    admin_ky,
    admin_mn,
    admin_pr,
    admin_ri,
    admin_wi,
)


def _xlsx_bytes(sheets: dict[str, list[list[Any]]]) -> bytes:
    wb = openpyxl.Workbook()
    first = True
    for name, rows in sheets.items():
        ws = wb.active if first else wb.create_sheet(title=name)
        ws.title = name
        first = False
        for row in rows:
            ws.append(row)
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def _assert_all_odcs_parity(parquets: dict[str, Path], specs: dict[str, Any]) -> None:
    for key, pq_path in parquets.items():
        assert key in specs, f"Missing DatasetSpec for table {key!r}"
        verify_parquet_receipt(pq_path)
        contract = build_odcs_contract_from_parquet(pq_path, specs[key])
        assert_odcs_arrow_parity(pq_path, contract)


# ---------------------------------------------------------------------------
# 1. Colorado (admin_co)
# ---------------------------------------------------------------------------


def test_admin_co_end_to_end_calamine_odcs_and_offline(tmp_path: Path) -> None:
    assert len(admin_co.CO_COUNTY_NAME_TO_FIPS) == 64
    assert admin_co.resolve_co_county_fips("Broomfield") == "08014"
    assert admin_co.resolve_co_county_fips("Colorado") is None
    assert (
        admin_co.build_nealmcb_mirror_url("2024/general/batchCountComparison.csv")
        == "https://raw.githubusercontent.com/nealmcb/auditcenter/main/2024/general/batchCountComparison.csv"
    )

    nov_bytes = _xlsx_bytes(
        {
            "Status": [
                ["Total Registered Voters by Status", None, None, None, None],
                ["County", "Active", "Inactive", "Prereg", "Total"],
                ["Adams", 327352, 39074, 9878, 376304],
                ["Broomfield", 56988, 7633, 1852, 66473],
                ["Grand Total", 384340, 46707, 11730, 442777],
            ],
            "Party & Status": [
                ["Total Registered Voters by Party & Status", None, None, None, None, None],
                ["Active registered voters", None, None, "Inactive registered voters", None, None],
                ["County", "DEM", "REP", "County", "DEM", "REP"],
                ["Adams", 90167, 57408, "Adams", 8100, 6200],
                ["Broomfield", 15322, 9782, "Broomfield", 1400, 1100],
            ],
            "Voter Counts by Precinct": [
                ["Total Registered Voters by Precinct", None, None, None, None],
                ["COUNTY", "PRECINCT", "Active", "Inactive", "Grand Total"],
                ["Adams", 4215601243.0, 1067, 79, 1146],
                ["Broomfield", 801400001.0, 520, 40, 560],
            ],
        }
    )

    avr_bytes = _xlsx_bytes(
        {
            "January 2026": [
                [
                    "Voters Registered by Date",
                    None,
                    "Voters Pre-Registered by Date",
                    None,
                    "Totals by Date",
                    None,
                ],
                [
                    "County",
                    "Friday 01/02/2026",
                    "County",
                    "Friday 01/02/2026",
                    "County",
                    "Friday 01/02/2026",
                ],
                ["Adams", 25, "Adams", 5, "Adams", 30],
                ["Broomfield", 7, "Broomfield", 2, "Broomfield", 9],
                ["Grand Total", 32, "Grand Total", 7, "Grand Total", 39],
                ["end of document", None, None, None, None, None],
            ]
        }
    )

    trans_bytes = _xlsx_bytes(
        {
            "January_2026": [
                ["County/Transaction Type", "CDOR", "Online", "NVRA Agencies"],
                ["Adams", 6130, 1028, 20],
                ["PREREG NEW", 530, 6, 0],
                ["PREREG UPDATE", 43, 0, 0],
                ["VOTER ELIGIBLE NEW", 979, 109, 5],
                ["VOTER ELIGIBLE UPDATE", 4578, 913, 15],
                ["Broomfield", 900, 150, 3],
                ["VOTER ELIGIBLE NEW", 200, 50, 1],
            ]
        }
    )

    rla_batch_csv = (
        "county_name,scanner_id,batch_id,count_per_manifest,count_per_cvr_file,difference\n"
        "Adams,101,1,50,50,0\n"
        "Broomfield,201,2,42,41,-1\n"
    )

    rla_contest_bytes = _xlsx_bytes(
        {
            "Sheet1": [
                [
                    "County",
                    "Contest",
                    "Vote For",
                    "Lowest Winner",
                    "Highest Loser",
                    "Contest Margin",
                    "Diluted Margin",
                    "Risk Limit",
                    "Estimated # of CVRs to audit",
                    "# of CVRs",
                    "Remarks",
                ],
                [
                    "Colorado",
                    "United States Senator",
                    1,
                    1425116,
                    853660,
                    571456,
                    0.1426,
                    0.03,
                    51,
                    4006516,
                    "Contact clerk@example.gov for audit details",
                ],
                [
                    "Boulder",
                    "Boulder County Ballot Issue",
                    1,
                    77272,
                    55358,
                    21914,
                    0.0789,
                    0.03,
                    92,
                    277756,
                    "2 ballot cards per ballot*",
                ],
            ]
        }
    )

    def _handler(request: httpx.Request) -> httpx.Response:
        u = str(request.url)
        if "NovemberStatistics" in u:
            return httpx.Response(200, content=nov_bytes)
        if "AVRCounts" in u:
            return httpx.Response(200, content=avr_bytes)
        if "MonthlyTransSourceCounts" in u:
            return httpx.Response(200, content=trans_bytes)
        if "batchCountComparison" in u:
            # Blank Content-Type matches live CO SOS behavior
            return httpx.Response(
                200, content=rla_batch_csv.encode("utf-8"), headers={"Content-Type": ""}
            )
        if "RLAContestList" in u:
            return httpx.Response(200, content=rla_contest_bytes)
        return httpx.Response(404)

    res = admin_co.run_admin_co(data_dir=tmp_path, transport=httpx.MockTransport(_handler))
    assert (
        res.paths.external_dir
        == tmp_path.resolve() / "external" / "companions" / "state_admin" / "admin_co"
    )
    _assert_all_odcs_parity(res.parquets, admin_co.DATASET_SPECS)

    # Verify float 10-digit precinct normalization
    pct_df = pd.read_parquet(res.parquets["co_vr_november_precinct"])
    assert pct_df["precinct_code"].tolist() == ["4215601243", "0801400001"]

    # Verify 3 horizontal AVR blocks + stopped at 'end of document'
    avr_df = pd.read_parquet(res.parquets["co_avr_daily"])
    assert sorted(avr_df["avr_metric"].unique().tolist()) == [
        "Totals by Date",
        "Voters Pre-Registered by Date",
        "Voters Registered by Date",
    ]
    assert not any("end of document" in str(v).lower() for v in avr_df["county_name"].tolist())

    # Verify PivotTable hierarchy in TransSource
    ts_df = pd.read_parquet(res.parquets["co_trans_source"])
    adams_children = ts_df[(ts_df["county_fips_2022"] == "08001") & (~ts_df["is_county_subtotal"])]
    assert (
        adams_children[adams_children["source_channel"] == "CDOR"]["transaction_count"].sum()
        == 6130
    )

    # Verify statewide Colorado row & email scrubbed from remarks
    rlac_df = pd.read_parquet(res.parquets["co_rla_contest_list"])
    sw_row = rlac_df[rlac_df["county_name"] == "Colorado"].iloc[0]
    assert bool(sw_row["is_statewide"]) is True
    assert pd.isna(sw_row["county_fips_2022"])
    assert "[REDACTED_EMAIL]" in str(sw_row["remarks"])

    # Fail-closed offline test on fresh directory (zero HTTP leaks)
    def _fail_handler(request: httpx.Request) -> httpx.Response:
        raise AssertionError(f"Offline mode attempted network request: {request.url}")

    with pytest.raises(FileNotFoundError, match="Offline mode"):
        admin_co.run_admin_co(
            data_dir=tmp_path / "empty_offline",
            transport=httpx.MockTransport(_fail_handler),
            offline=True,
        )


# ---------------------------------------------------------------------------
# 2. Guam (admin_gu)
# ---------------------------------------------------------------------------


def test_admin_gu_2024_and_2026_ess_two_row_drift_and_chamorro_utf8(tmp_path: Path) -> None:
    # 2024G: 6 leading columns (with PRECINCT CODE + Chamorro UTF-8 diacritics)
    csv_2024 = (
        "COUNTY NUMBER,PRECINCT CODE,PRECINCT NAME,REGISTERED VOTERS TOTAL,BALLOTS CAST TOTAL,"
        "BALLOTS CAST BLANK,Delegate to U.S. House,Delegate to U.S. House,Delegate to U.S. House,"
        "Delegate to U.S. House\n"
        ",,,,,,REP MOYLAN,DEM GINGER CRUZ,OVER VOTES,UNDER VOTES\n"
        "01,01,Hågatña Precinct 1,420,280,2,140,130,1,9\n"
        "01,02,Inalåhan / Malessoʼ,310,205,0,98,100,0,7\n"
    ).encode("utf-8")

    # 2026G: 5 leading columns (dropped PRECINCT CODE + blank COUNTY NUMBER)
    csv_2026 = (
        "COUNTY NUMBER,PRECINCT NAME,REGISTERED VOTERS TOTAL,BALLOTS CAST TOTAL,BALLOTS CAST BLANK,"
        "Governor & Lieutenant Governor of Guam,Governor & Lieutenant Governor of Guam,"
        "Governor & Lieutenant Governor of Guam,Governor & Lieutenant Governor of Guam\n"
        ",,,,,REP ADA/CALVO,DEM TERLAJE/PEREZ,Write-in,UNDER VOTES\n"
        ",PRECINCT 1,393,243,0,115,125,0,2\n"
    ).encode("utf-8")

    urls = {
        2024: "https://drive.google.com/uc?export=download&id=gu2024",
        2026: "https://drive.google.com/uc?export=download&id=gu2026",
    }

    def _handler(request: httpx.Request) -> httpx.Response:
        if "gu2024" in str(request.url):
            return httpx.Response(200, content=csv_2024)
        if "gu2026" in str(request.url):
            return httpx.Response(200, content=csv_2026)
        return httpx.Response(404)

    res = admin_gu.run_admin_gu(
        data_dir=tmp_path,
        year_urls=urls,
        transport=httpx.MockTransport(_handler),
    )
    _assert_all_odcs_parity(
        {
            "gu_precinct_turnout": res.turnout_parquet,
            "gu_precinct_results": res.results_parquet,
        },
        admin_gu.DATASET_SPECS,
    )

    t_df = pd.read_parquet(res.turnout_parquet)
    assert set(t_df["State_Abbr"].unique()) == {"GU"}
    assert set(t_df["FIPSCode"].unique()) == {"6601000000"}
    assert set(t_df["county_fips_2022"].unique()) == {"66010"}
    assert "Hågatña Precinct 1" in t_df["precinct_name"].tolist()
    row_2026 = t_df[t_df["election_year"] == 2026].iloc[0]
    assert pd.isna(row_2026["precinct_code"]) and pd.isna(row_2026["county_number"])

    r_df = pd.read_parquet(res.results_parquet)
    assert int(r_df["is_overvote"].sum()) == 2
    assert int(r_df["is_undervote"].sum()) == 3
    assert int(r_df["is_write_in"].sum()) == 1

    # Fail-closed offline check
    with pytest.raises(FileNotFoundError, match="Offline mode"):
        admin_gu.run_admin_gu(data_dir=tmp_path / "empty_gu", year_urls=urls, offline=True)


# ---------------------------------------------------------------------------
# 3. Kentucky (admin_ky)
# ---------------------------------------------------------------------------


def test_admin_ky_removals_xls_calamine_and_gis_pii_strip(tmp_path: Path) -> None:
    assert len(admin_ky.KY_COUNTY_NAME_TO_FIPS) == 120
    assert admin_ky.resolve_ky_county_fips("Adair") == "21001"
    assert admin_ky.resolve_ky_county_fips("Woodford") == "21239"

    rem_bytes = _xlsx_bytes(
        {
            "Sheet1": [
                ["NOTE: Statewide monthly removals", None],
                ["Descriptions follow", None],
                [None],
                [
                    "Date",
                    "Deceased",
                    "Felon",
                    "Incompetent",
                    "Moved Out of State",
                    "At Voter Request",
                    "Duplicates",
                    "Non Citizen",
                    "Other",
                    "Inactive Purge",
                ],
                [None],
                ["2026-11-01 00:00:00", 6321, 34, 94, 631, 42, 166, 21, 0, 500],
            ]
        }
    )

    vs_bytes = _xlsx_bytes(
        {
            "By County": [
                [
                    "County",
                    "Precinct count",
                    "Dem",
                    "Rep",
                    "Other",
                    "Ind",
                    "Libert",
                    "Green",
                    "Const",
                    "Reform",
                    "Soc Wk",
                    "KY Prty",
                    "Male",
                    "Female",
                    "Registered",
                ],
                [None],
                ["001  ADAIR", 16, 2620, 10077, 495, 600, 40, 9, 11, 1, 0, 0, 6700, 7153, 13853],
                [
                    "120  WOODFORD",
                    8,
                    9692,
                    9786,
                    937,
                    1389,
                    132,
                    15,
                    5,
                    2,
                    0,
                    0,
                    10500,
                    11458,
                    21958,
                ],
                [None],
                [
                    "Statewide totals",
                    3190,
                    1377633,
                    1628167,
                    184459,
                    185646,
                    15917,
                    2603,
                    1688,
                    252,
                    0,
                    0,
                    1650000,
                    1746365,
                    3396365,
                ],
            ]
        }
    )

    index_html = (
        '<html><a href="/Resources/Documents/voterstats-November%202026.xls">Nov 2026</a></html>'
    )
    assert admin_ky.discover_ky_voterstats_urls(index_html) == [
        "https://elect.ky.gov/Resources/Documents/voterstats-November%202026.xls"
    ]

    seen_gis_outfields: list[str] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        u = str(request.url)
        if "Removals_Public.xlsx" in u:
            return httpx.Response(200, content=rem_bytes)
        if "voterstats-" in u:
            return httpx.Response(200, content=vs_bytes)
        if "Ky_SBE_VTD_Boundaries_WM" in u:
            seen_gis_outfields.append(request.url.params.get("outFields", ""))
            # Deliberately inject editor fields to prove defensive stripping works too
            return httpx.Response(
                200,
                json={
                    "features": [
                        {
                            "attributes": {
                                "OBJECTID": 1,
                                "StCoFIPS_str": "21001",
                                "CountyName": "ADAIR",
                                "PrecinctID": "A102",
                                "PrecinctCode": "A102",
                                "PrecinctName": "WHITE OAK",
                                "GlobalID": "{abc}",
                                "Shape__Area": 1234.5,
                                "Shape__Length": 99.1,
                                "created_user": "staff_alice",
                                "last_edited_user": "staff_bob",
                                "Creator": "alice@ky.gov",
                                "Editor": "bob@ky.gov",
                            }
                        }
                    ],
                    "exceededTransferLimit": False,
                },
            )
        return httpx.Response(404)

    res = admin_ky.run_admin_ky(
        data_dir=tmp_path,
        voterstats_urls=["https://elect.ky.gov/Resources/Documents/voterstats-November%202026.xls"],
        transport=httpx.MockTransport(_handler),
    )
    _assert_all_odcs_parity(res.parquets, admin_ky.DATASET_SPECS)

    # Confirm outFields excluded editor columns and output Parquet is PII-clean
    assert seen_gis_outfields
    for bad in ("created_user", "last_edited_user", "Creator", "Editor"):
        assert bad not in seen_gis_outfields[0]
    gis_df = pd.read_parquet(res.parquets["ky_sbe_precincts_gis"])
    assert_entity_grain_pii_clean(gis_df, entity_grain="voter_aggregate")
    assert gis_df["county_fips_2022"].tolist() == ["21001"]

    vs_df = pd.read_parquet(res.parquets["ky_voterstats_county"])
    assert set(vs_df["county_fips_2022"].dropna().tolist()) == {"21001", "21239"}
    assert int(vs_df["is_statewide_total"].sum()) == 1

    # Fail-closed offline check on fresh dir
    with pytest.raises(FileNotFoundError, match="Offline mode"):
        admin_ky.run_admin_ky(data_dir=tmp_path / "empty_ky", offline=True)


# ---------------------------------------------------------------------------
# 4. Minnesota (admin_mn: Tier A GIS + Tier C local MN SOS)
# ---------------------------------------------------------------------------


def test_admin_mn_strict_tier_a_gis_and_tier_c_local_sos(tmp_path: Path) -> None:
    assert len(admin_mn.MN_COUNTIES_ORDERED) == 87
    assert admin_mn.resolve_mn_county_fips("Aitkin") == "27001"
    assert admin_mn.resolve_mn_county_fips("St. Louis") == "27137"
    assert admin_mn.resolve_mn_county_fips("Yellow Medicine") == "27173"

    seen_out_fields: dict[int, str] = {}

    def _gis_handler(request: httpx.Request) -> httpx.Response:
        u = str(request.url)
        of = request.url.params.get("outFields", "")
        if "FeatureServer/0" in u and "election2026_results" in u:
            seen_out_fields[2026] = of
            return httpx.Response(
                200,
                json={
                    "features": [
                        {
                            "attributes": {
                                "vtdid": "270010005",
                                "pctname": "Aitkin",
                                "pctcode": "0005",
                                "mcdname": "Aitkin",
                                "mcdfips": "2700100460",
                                "countyname": "Aitkin",
                                "countycode": 1,
                                "countyfips": "27001",
                                "congdist": "8",
                                "mnsendist": "10",
                                "mnlegdist": "10A",
                                "MNGOVTOT": 920,
                                "USSENTOT": 915,
                            }
                        }
                    ],
                    "exceededTransferLimit": False,
                },
            )
        yr_key = 2022 if "FeatureServer/1" in u else 2024
        seen_out_fields[yr_key] = of
        return httpx.Response(
            200,
            json={
                "features": [
                    {
                        "attributes": {
                            "vtdid": "270010005",
                            "pctname": "Aitkin",
                            "pctcode": "0005",
                            "mcdname": "Aitkin",
                            "mcdfips": "2700100460",
                            "countyname": "Aitkin",
                            "countycode": 1,
                            "countyfips": "27001",
                            "congdist": "8",
                            "mnsendist": "10",
                            "mnlegdist": "10A",
                            "tabmodel": "ImageCast Evolution",
                            "mailballot": "NO",
                            "reg7am": 1300,
                            "edr": 85,
                            "signatures": 980,
                            "ab_mb": 210,
                            "fedonlyab": 2,
                            "presonlyab": 1,
                            "totvoting": 1190,
                            "usprstotal": 1185,
                        }
                    }
                ],
                "exceededTransferLimit": False,
            },
        )

    gis_res = admin_mn.run_admin_mn_gis(
        data_dir=tmp_path,
        years=(2022, 2024, 2026),
        transport=httpx.MockTransport(_gis_handler),
    )
    assert gis_res.paths.tier == "A"
    assert "/companions/" in gis_res.parquet_path.as_posix()
    _assert_all_odcs_parity(
        {"mn_gis_precinct_results": gis_res.parquet_path}, admin_mn.DATASET_SPECS
    )

    gis_df = pd.read_parquet(gis_res.parquet_path)
    assert "mngovtotal" not in seen_out_fields[2024]
    assert "usprstotal" not in seen_out_fields[2022] and "presonlyab" not in seen_out_fields[2022]
    assert "MNGOVTOT" in seen_out_fields[2026]
    assert gis_df[gis_df["election_year"] == 2024]["has_admin_fields"].tolist() == [True]
    assert gis_df[gis_df["election_year"] == 2026]["has_admin_fields"].tolist() == [False]
    assert gis_df[gis_df["election_year"] == 2026]["top_contest_total"].tolist() == [920]

    # Fail-closed offline check for Tier A GIS
    with pytest.raises(FileNotFoundError, match="Offline mode"):
        admin_mn.run_admin_mn_gis(data_dir=tmp_path / "empty_mn", offline=True)

    # Tier C local harvested MN SOS workbooks
    harvest_dir = tmp_path / "local_mn_harvest"
    harvest_dir.mkdir()
    (harvest_dir / "statewide-absentee-voting-statistics-2014-to-2026.xlsx").write_bytes(
        _xlsx_bytes(
            {
                "MN_Absentee_Voting_Statistics": [
                    ["Absentee Voting Statistics", None, None],
                    ["Statistical Categories", "2026 Primary", "2024 General"],
                    ["Total Transmitted", 450777, 1452508],
                    ["Accepted", 254786, 1310773],
                    ["End of worksheet", None, None],
                ]
            }
        )
    )
    (harvest_dir / "minnesota-voter-registration-by-county-since-2000.xlsx").write_bytes(
        _xlsx_bytes(
            {
                "Voter Registration by County": [
                    ["Minnesota Voter Registration Count", None, None],
                    ["County", "2000-11-06 00:00:00", "11/1/2004"],
                    ["Aitkin", 9974, 9937],
                    ["St. Louis", 125000, 131000],
                    ["End of worksheet", None, None],
                ]
            }
        )
    )
    (harvest_dir / "june-1-2026-registered-voter-counts-by-precinct.xlsx").write_bytes(
        _xlsx_bytes(
            {
                "RegisteredVotersByPrecinct": [
                    ["Counts of registered voters by precinct", None, None, None, None],
                    [
                        "County Id",
                        "County Name",
                        "Precinct Code",
                        "Precinct Name",
                        "Number of Registered Voters",
                    ],
                    [1, "Aitkin", 5, "AITKIN", 1376],
                    ["End of worksheet", None, None, None, None],
                ]
            }
        )
    )
    (harvest_dir / "minnesota-election-statistics-1950-to-2024.xlsx").write_bytes(
        _xlsx_bytes(
            {
                "Primary Statistics": [
                    ["MN Primary Stats", None, None, None, None, None],
                    ["Year", "Eligible", "Voters", "Turnout", "EDR", "EDR Pct"],
                    [1950, 1879000, 583617, 0.3106, "No data", "No data"],
                ],
                "General Election Statistics": [
                    ["MN General Stats", None, None, None, None, None],
                    ["Year", "Eligible", "Voters", "Turnout", "EDR", "EDR Pct"],
                    [2024, 4300000, 3290000, 0.765, 310000, 0.094],
                ],
            }
        )
    )
    (harvest_dir / "2024-general-federal-state-results-by-precinct-official.xlsx").write_bytes(
        _xlsx_bytes(
            {
                "Voting-Equipment-by-County": [
                    [
                        "County Code",
                        "County Name",
                        "Absentee and Mail Ballot Tabulation Equipment",
                        "Assistive Voting Equipment",
                    ],
                    [1, "Aitkin", "ImageCast Central", "ImageCast Evolution"],
                    ["End of worksheet", None, None, None],
                ]
            }
        )
    )

    local_res = admin_mn.run_admin_mn_local_sos(data_dir=tmp_path, harvest_dir=harvest_dir)
    assert local_res.paths.tier == "C"
    assert "/companions_local/" in local_res.paths.external_dir.as_posix()
    assert len(local_res.parquets) == 5
    _assert_all_odcs_parity(local_res.parquets, admin_mn.DATASET_SPECS)

    cvr_df = pd.read_parquet(local_res.parquets["mn_sos_county_vr_history"])
    assert set(cvr_df["county_fips_2022"].tolist()) == {"27001", "27137"}
    assert set(cvr_df["snapshot_date"].tolist()) == {"2000-11-06", "2004-11-01"}


# ---------------------------------------------------------------------------
# 5. Puerto Rico (admin_pr)
# ---------------------------------------------------------------------------


def test_admin_pr_sumarias_leyenda_and_iso8859_1_xml(tmp_path: Path) -> None:
    assert len(admin_pr.PR_MUNICIPIO_NAME_TO_FIPS) == 78
    assert admin_pr.resolve_pr_municipio_fips("Añasco") == "72011"
    assert admin_pr.resolve_pr_municipio_fips("Florida") == "72054"
    assert admin_pr.resolve_pr_municipio_fips("Mayagüez") == "72097"
    assert admin_pr.resolve_pr_municipio_fips("SAN JUAN") == "72127"

    sumarias_bytes = _xlsx_bytes(
        {
            "PRECINTO": [
                [
                    "PRE",
                    "A1",
                    "A2",
                    "Total Activos",
                    "I1",
                    "IB",
                    "Total Inactivos",
                    "EM",
                    "Total Excluidos",
                    "Total Precinto",
                    "nombre",
                ],
                ["000", 11, 4, 15, 0, 0, 0, 0, 0, 15, "PENDIENTE POR DESIGNACIÓN"],
                ["001", 26350, 7796, 34146, 17927, 412, 18339, 98, 98, 52583, "SAN JUAN"],
                ["045", 5000, 1200, 6200, 900, 120, 1020, 45, 45, 7265, "AÑASCO"],
            ],
            "LEYENDA": [
                [None, None, None],
                ["CÓDIGO DE ESTATUS:", None, None],
                [None, None, None],
                [None, "A (ACTIVOS)", None],
                [None, "CATEGORÍA", None],
                [None, "1", "VOTÓ EN LAS ELECCIONES GENERALES DE 2020"],
                [None, "2", "NO VOTÓ EN LAS ELECCIONES GENERALES DE 2020"],
                [None, "I (INACTIVOS)", None],
                [None, "CATEGORÍA", None],
                [
                    None,
                    "1",
                    "INACTIVO EN LA DEPURACIÓN POSTERIOR A LAS ELECCIONES GENERALES DE 1980",
                ],
                [
                    None,
                    "B",
                    "INACTIVO EN LA DEPURACIÓN POSTERIOR A LAS ELECCIONES GENERALES DE 2024",
                ],
                [None, "E (EXCLUIDO)", None],
                [None, "CATEGORÍA", None],
                [None, "M", "MUERTO"],
            ],
        }
    )

    # ISO-8859-1 XML with Latin-1 diacritics, JAVAA/añadido a mano, and table1/table5 residuals
    xml_str = (
        '<?xml version="1.0" encoding="ISO-8859-1"?>'
        '<?xml-stylesheet type="text/xsl" href="default.xsl"?>'
        "<default>"
        "<title><es>GOBERNADOR</es><en>GOVERNOR</en></title>"
        "<subtitle><es>RESULTADOS ISLA</es><en>ISLAND WIDE RESULTS</en></subtitle>"
        "<date>Feb 11 2025 11:52AM</date>"
        "<option><name><es>Jenniffer González</es><en>Jenniffer González</en></name>"
        "<pe><es>PARTIDO NUEVO PROGRESISTA</es></pe><votes>526020</votes></option>"
        "<option><name><es>Añadido a mano (JAVAA)</es><en>Write-In JAVAA</en></name>"
        "<pe><es>NOMINACIÓN DIRECTA</es></pe><votes>4120</votes></option>"
        "<table1><row><desc><es>EN BLANCO</es><en>BLANK BALLOTS</en></desc>"
        "<qty>3305</qty></row></table1>"
        "<table3><row><desc><es>TOTAL DE INSCRITOS</es><en>TOTAL ENROLLED</en></desc>"
        "<qty>1987317</qty></row></table3>"
        "<table5><row><desc><es>MAL VOTADO</es><en>OVERVOTES</en></desc><qty>862</qty></row>"
        "<row><desc><es>NO VOTADO</es><en>UNDERVOTES</en></desc><qty>12450</qty></row></table5>"
        "<report><qty>7845</qty><total>7845</total><totalRegular>4490</totalRegular><totalSpecial>3355</totalSpecial></report>"
        "</default>"
    )
    xml_iso_bytes = xml_str.encode("iso-8859-1")

    # Confirm DOCTYPE XML is rejected safely without defusedxml
    with pytest.raises(ValueError, match="DOCTYPE or ENTITY"):
        admin_pr.parse_pr_cee_xml_bytes(b'<?xml version="1.0"?><!DOCTYPE foo><root/>')

    def _handler(request: httpx.Request) -> httpx.Response:
        u = str(request.url)
        if "sumarias-" in u:
            return httpx.Response(200, content=sumarias_bytes)
        if "GOBERNADOR_Resumen.xml" in u:
            return httpx.Response(200, content=xml_iso_bytes)
        return httpx.Response(404)

    res = admin_pr.run_admin_pr(data_dir=tmp_path, transport=httpx.MockTransport(_handler))
    _assert_all_odcs_parity(res.parquets, admin_pr.DATASET_SPECS)

    ley_df = pd.read_parquet(res.parquets["pr_sumarias_leyenda"])
    ib_row = ley_df[ley_df["status_code"] == "IB"].iloc[0]
    assert int(ib_row["purge_cycle_year"]) == 2024
    assert "DEPURACIÓN" in str(ib_row["spanish_description"])

    prec_df = pd.read_parquet(res.parquets["pr_sumarias_precinct"])
    assert set(prec_df["State_Abbr"].unique()) == {"PR"}
    assert set(prec_df["county_fips_2022"].dropna().tolist()) == {"72011", "72127"}

    xml_df = pd.read_parquet(res.parquets["pr_cee_xml_results"])
    assert "Jenniffer González" in xml_df["option_name_es"].tolist()
    assert bool(xml_df["is_javaa_or_write_in"].any()) is True
    assert "MAL VOTADO" in xml_df["option_name_es"].tolist()

    # Fail-closed offline check
    with pytest.raises(FileNotFoundError, match="Offline mode"):
        admin_pr.run_admin_pr(data_dir=tmp_path / "empty_pr", offline=True)


# ---------------------------------------------------------------------------
# 6. Rhode Island (admin_ri)
# ---------------------------------------------------------------------------


def test_admin_ri_strips_staff_emails_before_raw_and_parses_gen26_ev(tmp_path: Path) -> None:
    assert len(admin_ri.RI_TOWN_TO_COUNTY_FIPS) == 39
    assert set(admin_ri.RI_TOWN_TO_COUNTY_FIPS.values()) == {
        "44001",
        "44003",
        "44005",
        "44007",
        "44009",
    }

    rla_2024_csv = (
        "######## ELECTION INFO ########\n"
        "Organization,Election Name,State\n"
        "Rhode Island,RI General Election 2024,RI\n\n"
        "######## AUDIT SETTINGS ########\n"
        "Audit Name,Audit Type,Audit Math Type,Risk Limit,Random Seed,Online Data Entry?\n"
        '"November 5, 2024 General Election Presidential Audit",'
        "BATCH_COMPARISON,MACRO,9%,12345,No\n\n"
        "######## ROUNDS ########\n"
        "Round Number,Contest Name,Targeted?,Sample Size,Risk Limit Met?,P-Value\n"
        "1,Presidential Contest,Targeted,21,Yes,0.0727\n\n"
        "######## SAMPLED BATCHES ########\n"
        "Jurisdiction Name,Batch Name,Ballots in Batch,Audited?,"
        "Reported Results: Presidential Contest,"
        "Audit Results: Presidential Contest,Change in Results: Presidential Contest,"
        "Change in Margin: Presidential Contest,Last Edited By,Combined Batch\n"
        "RIBOE,MB East Providence 1,800,Yes,A: 500; B: 300,A: 501; B: 299,"
        "A: -1,+2,alice.staff@elections.ri.gov,\n"
        "RIBOE,Cranston EV 0700 - 1,2673,Yes,A: 1559; B: 1006,A: 1560; B: 1004,"
        "Note bob.clerk@elections.ri.gov,-3,carol.auditor@elections.ri.gov,\n"
    ).encode("utf-8")

    rla_2026_csv = (
        "######## SAMPLED BATCHES ########\n"
        "Jurisdiction Name,Batch Name,Ballots in Batch,Audited?,Reported Results: State Question 1,"
        "Audit Results: State Question 1,Change in Results: State Question 1,"
        "Change in Margin: State Question 1,Last Edited By,Combined Batch\n"
        "RIBOE,Bristol 0208 - 1,577,Yes,Approve: 316; Reject: 244,"
        "Approve: 315; Reject: 246,Approve: +1,3,dave.staff@elections.ri.gov,\n"
    ).encode("utf-8")

    manifest_csv = (
        "Batch Name,Number of Ballots,Container,Tabulator\n"
        "Barrington EV 0100 - 1,1377,0100,0315412444\n"
        "Westerly 3601 - 1,840,3601,0315412596\n"
    ).encode("utf-8")

    # Wide >8 KB ES&S 2-row header matching Gen26_EXPORT.CSV
    wide_contests = [f"Local Race {i:03d} " + ("X" * 30) for i in range(180)]
    gen26_row0 = [
        "COUNTY NUMBER",
        "PRECINCT CODE",
        "PRECINCT NAME",
        "REGISTERED VOTERS TOTAL",
        "BALLOTS CAST TOTAL",
        "BALLOTS CAST BLANK",
        "Senator in Congress",
        "Senator in Congress",
        *wide_contests,
    ]
    gen26_row1 = [
        "",
        "",
        "",
        "",
        "",
        "",
        "John F. Reed (DEM)",
        "UNDER VOTES",
        *["Cand A"] * len(wide_contests),
    ]
    gen26_row2 = [
        "",
        "0101",
        "Barrington 0101",
        "1500",
        "1050",
        "4",
        "700",
        "12",
        *["0"] * len(wide_contests),
    ]
    assert len(",".join(gen26_row0)) > 8_192
    gen26_csv = (
        "\n".join([",".join(gen26_row0), ",".join(gen26_row1), ",".join(gen26_row2)]) + "\n"
    ).encode("utf-8")

    ev_json = {
        "data": [
            {
                "id": "item-1",
                "publishPublicElectionId": "2026StatewideGeneralElection",
                "name": [{"languageId": "en", "text": "Senator in Congress"}],
                "contestType": "Candidate",
                "voteTotal": 360424,
                "underVoteCount": 1200,
                "overVoteCount": 45,
                "reportingStatus": {"reportingUnits": 40, "totalUnits": 40},
                "summaryResults": {
                    "ballotOptions": [
                        {
                            "name": [{"languageId": "en", "text": "John F. Reed (DEM)"}],
                            "party": {"abbreviation": "DEM"},
                            "isWriteIn": False,
                            "voteCount": 240707,
                            "groupResults": [
                                {
                                    "groupName": [{"languageId": "en", "text": "Election Day"}],
                                    "voteCount": 136911,
                                },
                                {
                                    "groupName": [{"languageId": "en", "text": "Early Voting"}],
                                    "voteCount": 78839,
                                },
                                {
                                    "groupName": [{"languageId": "en", "text": "Mail Ballots"}],
                                    "voteCount": 24957,
                                },
                            ],
                        }
                    ]
                },
            }
        ]
    }

    def _handler(request: httpx.Request) -> httpx.Response:
        u = str(request.url)
        if "Presidential-Audit" in u:
            return httpx.Response(200, content=rla_2024_csv)
        if "Statewide-Question-1" in u:
            return httpx.Response(200, content=rla_2026_csv)
        if "manifest" in u:
            return httpx.Response(200, content=manifest_csv)
        if "Gen26_EXPORT" in u:
            return httpx.Response(200, content=gen26_csv)
        if "ballot-items" in u:
            return httpx.Response(200, json=ev_json)
        return httpx.Response(404)

    res = admin_ri.run_admin_ri(data_dir=tmp_path, transport=httpx.MockTransport(_handler))
    _assert_all_odcs_parity(res.parquets, admin_ri.DATASET_SPECS)

    # CRITICAL P0 CHECK: ZERO staff emails anywhere in raw/ files OR Parquet outputs!
    assert res.scrubbed_emails_count >= 4
    for raw_file in res.paths.raw_dir.glob("*rla*.csv"):
        raw_txt = raw_file.read_text(encoding="utf-8")
        assert "@elections.ri.gov" not in raw_txt
        assert "Last Edited By" not in raw_txt

    rla_df = pd.read_parquet(res.parquets["ri_rla_sampled_batches"])
    assert_entity_grain_pii_clean(rla_df, entity_grain="voter_aggregate")
    serialized = rla_df.to_json()
    assert "@elections.ri.gov" not in serialized
    assert set(rla_df["county_fips_2022"].tolist()) == {"44001", "44007"}
    assert set(rla_df["voting_mode"].tolist()) == {"election_day", "early_voting", "mail_ballot"}

    gen_df = pd.read_parquet(res.parquets["ri_gen26_precinct_results"])
    assert gen_df["county_fips_2022"].unique().tolist() == ["44001"]
    assert gen_df["municipality_name"].unique().tolist() == ["BARRINGTON"]

    ev_df = pd.read_parquet(res.parquets["ri_ev_api_results"])
    assert ev_df.iloc[0]["mail_ballot_votes"] == 24957
    assert ev_df.iloc[0]["under_vote_count"] == 1200

    # Fail-closed offline check
    with pytest.raises(FileNotFoundError, match="Offline mode"):
        admin_ri.run_admin_ri(data_dir=tmp_path / "empty_ri", offline=True)


# ---------------------------------------------------------------------------
# 7. Wisconsin (admin_wi)
# ---------------------------------------------------------------------------


def test_admin_wi_hindi_zfill_three_absentee_csvs_ward_and_ltsb_contact_drop(
    tmp_path: Path,
) -> None:
    assert len(admin_wi.WI_HINDI_COUNTY_TO_FIPS) == 72
    assert admin_wi.WI_HINDI_COUNTY_TO_FIPS["40"] == "55078"  # Menominee
    assert admin_wi.normalize_wi_hindi(1002.0) == "01002"
    assert admin_wi.normalize_wi_hindi("01002") == "01002"

    maint_bytes = _xlsx_bytes(
        {
            "State": [["Jurisdiction", "Total Notices Mailed"], ["State", 116051]],
            "Muni": [
                [
                    "Municipality Name",
                    "HINDI",
                    "Total Notices Mailed",
                    "Requested Continuation",
                    "Undeliverable",
                    "Requested Deactivation",
                    "Deceased",
                    "Deactivated for Other Reason",
                    "Duplicates Merged",
                    "No Response",
                    "Total Deactivated",
                ],
                ["TOWN OF ADAMS - ADAMS COUNTY", "01002", 35, 1, 1, 0, 0, 0, 0, 33, 34],
                ["TOWN OF MENOMINEE - MENOMINEE COUNTY", "40002", 20, 2, 1, 0, 0, 0, 0, 17, 18],
            ],
        }
    )

    vr_bytes = _xlsx_bytes(
        {
            "VoterCountsByMuni": [
                ["County", "HINDI", "Muni", "VoterCount"],
                ["ADAMS COUNTY", 1002.0, "TOWN OF ADAMS ", 880],
                ["MENOMINEE COUNTY", 40002.0, "TOWN OF MENOMINEE ", 1900],
            ]
        }
    )

    abs_county_csv = (
        '"Election","HINDI","Jurisdiction","AbsenteeApplications","BallotsSent","BallotsReturned","InPersonAbsentee"\n'
        '"2026 General Election","01","ADAMS COUNTY","2078","2075","1929","895"\n'
        '"2026 General Election","40","MENOMINEE COUNTY","310","305","290","120"\n'
        '"2026 General Election","99999","TOTAL","2388","2380","2219","1015"\n'
    ).encode("utf-8")

    abs_muni_csv = (
        '"Election","HINDI","Jurisdiction","AbsenteeApplications","BallotsSent","BallotsReturned","InPersonAbsentee"\n'
        '"2026 General Election","01002","TOWN OF ADAMS - ADAMS COUNTY","75","75","69","10"\n'
    ).encode("utf-8")

    # Cumulative long CSV: UTF-8 BOM + unpadded integer HINDI `1002` + M/D/YYYY Date
    abs_cum_csv = (
        "\ufeffElection,HINDI,Jurisdiction,AbsenteeApplications,BallotsSent,BallotsReturned,InPersonAbsentee,Date\r\n"
        "2026 General Election,1002,TOWN OF ADAMS - ADAMS COUNTY,48,47,0,0,9/18/2026\r\n"
        "2026 General Election,1002,TOWN OF ADAMS - ADAMS COUNTY,75,75,69,10,11/4/2026\r\n"
    ).encode("utf-8")

    # Ward-by-Ward XLSX: banner r0-8, party r9 (spacer col 7), candidate r10 (\r\n), data r11+
    ward_rows: list[list[Any]] = [
        ["WEC Canvass Reporting System"],
        [None],
        ["Ward by Ward Report"],
        [None],
        ["2026 General Election"],
        [None],
        [None],
        ["GOVERNOR / LIEUTENANT GOVERNOR"],
        [None],
        [None, None, "Total Votes Cast", "REP", "DEM", "CON", "NP", None, "NP"],
        [
            None,
            None,
            None,
            "Tom Tiffany \r\n David Varn",
            "David Crowley \r\n Sarah Godlewski",
            "Ieshuh Griffin (write-in)",
            "Cand Four",
            None,
            "Cand Five",
        ],
        ["ADAMS ", "Town of ADAMS Wards 1-3", 637, 399, 238, 0, 0, None, 0],
        [None, "Town of BIG FLATS Wards 1-2", 557, 380, 174, 0, 0, None, 3],
        [None, "County Totals:", 1194, 779, 412, 0, 0, None, 3],
    ]
    ward_bytes = _xlsx_bytes({"Document map": [["Ward by Ward Report"]], "Sheet2": ward_rows})

    seen_ltsb_outfields: list[str] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        u = str(request.url)
        if "Maintenance" in u:
            return httpx.Response(200, content=maint_bytes)
        if "VoterCountsByMuni" in u:
            return httpx.Response(200, content=vr_bytes)
        if "AbsenteeCounts_County" in u:
            return httpx.Response(200, content=abs_county_csv)
        if "cumulative_long" in u:
            return httpx.Response(200, content=abs_cum_csv)
        if "AbsenteeCounts_Muni" in u:
            return httpx.Response(200, content=abs_muni_csv)
        if "Ward%20by%20Ward" in u:
            return httpx.Response(200, content=ward_bytes)
        if "WI_Municipal_Wards_July" in u:
            seen_ltsb_outfields.append(request.url.params.get("outFields", ""))
            return httpx.Response(
                200,
                json={
                    "features": [
                        {
                            "attributes": {
                                "OBJECTID": 1,
                                "GEOID": "55001002750001",
                                "WARD_FIPS": "55001002750001",
                                "WARDID": "0001",
                                "CNTY_FIPS": "55001",
                                "CNTY_NAME": "Adams",
                                "MCD_FIPS": "5500100275",
                                "COUSUBFP": "00275",
                                "MCD_NAME": "Adams",
                                "CTV": "T",
                                "LABEL": "Town of Adams Ward 1",
                                "CONTACT": "gis_clerk@adamscountywi.gov",
                                "Shape__Area": 1000.0,
                                "Shape__Length": 200.0,
                            }
                        }
                    ],
                    "exceededTransferLimit": False,
                },
            )
        return httpx.Response(404)

    res = admin_wi.run_admin_wi(data_dir=tmp_path, transport=httpx.MockTransport(_handler))
    _assert_all_odcs_parity(res.parquets, admin_wi.DATASET_SPECS)
    assert len(res.parquets) == 7

    # Verify State='55' + zfill(5) on HINDI across float VR, text 4-Yr Maint, and cumulative CSV
    vr_df = pd.read_parquet(res.parquets["wi_vr_by_muni"])
    assert vr_df["state_fips"].unique().tolist() == ["55"]
    assert vr_df["hindi_code"].tolist() == ["01002", "40002"]
    assert vr_df["wi_mcd_key"].tolist() == ["55:01002", "55:40002"]
    assert vr_df["county_fips_2022"].tolist() == ["55001", "55078"]

    cum_df = pd.read_parquet(res.parquets["wi_absentee_2026g_muni_cumulative"])
    assert cum_df["hindi_code"].unique().tolist() == ["01002"]
    assert cum_df["wi_mcd_key"].unique().tolist() == ["55:01002"]
    assert cum_df["as_of_date"].tolist() == ["2026-09-18", "2026-11-04"]

    cty_abs_df = pd.read_parquet(res.parquets["wi_absentee_2026g_county"])
    assert int(cty_abs_df["is_statewide_total"].sum()) == 1
    assert set(cty_abs_df["county_fips_2022"].dropna().tolist()) == {"55001", "55078"}

    # Verify Ward-by-Ward forward-fill, trailing space trim, spacer skip, & multi-ward labels
    ward_df = pd.read_parquet(res.parquets["wi_ward_results_2026g"])
    assert ward_df["county_name"].unique().tolist() == ["ADAMS"]
    assert ward_df["county_fips_2022"].unique().tolist() == ["55001"]
    assert set(ward_df["ward_label"].unique().tolist()) == {
        "Town of ADAMS Wards 1-3",
        "Town of BIG FLATS Wards 1-2",
    }
    assert "Tom Tiffany David Varn" in ward_df["candidate_name"].tolist()

    # CRITICAL P0 CHECK: LTSB GIS excluded CONTACT from outFields, raw JSON, AND Parquet!
    assert seen_ltsb_outfields and "CONTACT" not in seen_ltsb_outfields[0].upper()
    raw_ltsb_txt = (res.paths.raw_dir / "wi_ltsb_wards_gis.json").read_text(encoding="utf-8")
    assert "gis_clerk@adamscountywi.gov" not in raw_ltsb_txt
    assert '"CONTACT"' not in raw_ltsb_txt
    ltsb_df = pd.read_parquet(res.parquets["wi_ltsb_wards_gis"])
    assert_entity_grain_pii_clean(ltsb_df, entity_grain="voter_aggregate")
    assert "contact" not in {c.lower() for c in ltsb_df.columns}

    # Fail-closed offline check
    with pytest.raises(FileNotFoundError, match="Offline mode"):
        admin_wi.run_admin_wi(data_dir=tmp_path / "empty_wi", offline=True)


# ---------------------------------------------------------------------------
# Optional real-harvest integration checks (env-var gated, zero hardcoded paths)
# ---------------------------------------------------------------------------


@pytest.mark.real_data
def test_real_harvest_mn_sos_and_ri_rla_if_configured(tmp_path: Path) -> None:
    """Validate real harvested MN SOS workbooks and RI RLA CSVs when EAVS_HARVEST_DIR is set."""
    harvest_env = os.environ.get("EAVS_HARVEST_DIR", "").strip()
    if not harvest_env:
        pytest.skip("EAVS_HARVEST_DIR not set; skipping optional real-harvest check.")

    harvest_root = Path(harvest_env)
    mn_dir = harvest_root / "mn_sos"
    if mn_dir.is_dir():
        mn_res = admin_mn.run_admin_mn_local_sos(data_dir=tmp_path / "mn", harvest_dir=mn_dir)
        assert len(mn_res.parquets) >= 4
        _assert_all_odcs_parity(mn_res.parquets, admin_mn.DATASET_SPECS)

    ri_dir = harvest_root / "ri_rla"
    if ri_dir.is_dir():
        for csv_p in sorted(ri_dir.glob("*audit*.csv")):
            clean_b, _ = admin_ri.scrub_arlo_csv_bytes(csv_p.read_bytes())
            assert b"@" not in clean_b
            assert b"Last Edited By" not in clean_b
