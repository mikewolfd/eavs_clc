"""Offline MockTransport unit tests & ODCS Arrow parity checks for Wave 3 W3-D2 modules."""

from __future__ import annotations

import gzip
import json
import os
from pathlib import Path
from typing import Any

import httpx
import pandas as pd
import pytest

from companions.common import verify_parquet_receipt
from companions.odcs import assert_odcs_arrow_parity
from companions.state_admin import (
    direct_em_ct,
    direct_em_dc,
    direct_em_de,
    direct_em_il,
    direct_em_in,
    direct_em_ma,
    direct_em_md,
    direct_em_me,
    direct_em_mi,
    direct_em_nh,
    direct_em_ny_oh,
    direct_em_tn,
    direct_em_vt_va,
)


def _assert_parquet_odcs_and_receipt(pq_path: Path, expected_tier_dir: str) -> pd.DataFrame:
    assert pq_path.is_file(), f"Missing Parquet: {pq_path}"
    assert expected_tier_dir in pq_path.parts, f"Expected {expected_tier_dir} in {pq_path}"
    verify_parquet_receipt(pq_path)
    odcs_path = pq_path.with_suffix(".odcs.json")
    assert odcs_path.is_file(), f"Missing ODCS contract: {odcs_path}"
    contract = json.loads(odcs_path.read_text(encoding="utf-8"))
    assert_odcs_arrow_parity(pq_path, contract)
    return pd.read_parquet(pq_path)


def _write_xlsx_bytes(sheets: dict[str, list[list[Any]]], tmp_path: Path, name: str) -> bytes:
    path = tmp_path / name
    with pd.ExcelWriter(path, engine="openpyxl") as writer:
        for sname, rows in sheets.items():
            pd.DataFrame(rows).to_excel(writer, sheet_name=sname, index=False, header=False)
    return path.read_bytes()


def test_ct_ems_dynamic_version_filters_170_and_strips_ad(tmp_path: Path) -> None:
    elections_json = [
        {"ID": "108", "Name": "11/03/2026 -- November 2026 State Election", "DefaultElection": "Y"}
    ]
    version_json = {"Version": 61335}
    election_data = {
        "voterTurnout": {
            "1": {
                "NM": "Andover",
                "PR": "1 of 1 (100%)",
                "EV": "2370",
                "VV": "1621",
                "ABR": "26",
                "ABC": "26",
                "EBR": "570",
                "EBC": "570",
                "EDR": "23",
                "EDC": "23",
                "TO": "68.40%",
            },
            "2": {
                "NM": "Greenwich",
                "PR": "12 of 12 (100%)",
                "EV": "40000",
                "VV": "28000",
                "ABR": "1000",
                "ABC": "990",
                "EBR": "5000",
                "EBC": "5000",
                "EDR": "100",
                "EDC": "95",
                "TO": "70.00%",
            },
            "170": {
                "NM": "Total",
                "PR": "",
                "EV": "42370",
                "VV": "29621",
                "ABR": "1026",
                "ABC": "1016",
                "EBR": "5570",
                "EBC": "5570",
                "EDR": "123",
                "EDC": "118",
                "TO": "69.91%",
            },
        }
    }
    lookup_data = {
        "partyIds": {"1": {"NM": "Democratic"}, "6": {"NM": "Republican"}},
        "candidateIds": {
            "44156": {
                "NM": "Jane Doe",
                "P": "6",
                "AD": "114 Secret Home Street, New Haven, CT-06512",
            }
        },
    }
    xwalk_csv = (
        "\ufeffblock_fips_2020,block_fips_2022,town_name,town_fips_2020,town_fips_2022,"
        "county_name,county_fips_2020,ce_name_2022,ce_fips_2022\n"
        "090010101011000,091900101011000,Greenwich,0900133620,0919033620,"
        "Fairfield,09001,Western Connecticut Planning Region,09190\n"
    )

    def handler(req: httpx.Request) -> httpx.Response:
        url = str(req.url)
        if url.endswith("Elections.json") and "pcctg.net" in url:
            return httpx.Response(
                302,
                headers={"Location": "https://ctemspublic.tgstg.net/ng-app/data/Elections.json"},
            )
        if url.endswith("Elections.json"):
            return httpx.Response(200, json=elections_json)
        if url.endswith("/108/Version.json"):
            return httpx.Response(200, json=version_json)
        if url.endswith("/108/61335/Electiondata.json"):
            return httpx.Response(200, json=election_data)
        if url.endswith("/108/61335/Lookupdata.json"):
            return httpx.Response(200, json=lookup_data)
        if url.endswith("2022blockcrosswalk.csv"):
            return httpx.Response(200, text=xwalk_csv)
        raise AssertionError(f"Unexpected URL: {url}")

    with pytest.raises(FileNotFoundError):
        direct_em_ct.build_ct_ems(tmp_path / "empty_offline", offline=True)

    res = direct_em_ct.build_ct_ems(tmp_path / "data", transport=httpx.MockTransport(handler))
    turnout_df = _assert_parquet_odcs_and_receipt(res.turnout_parquet, "companions")
    cands_df = _assert_parquet_odcs_and_receipt(res.candidates_parquet, "companions")
    xwalk_df = _assert_parquet_odcs_and_receipt(res.crosswalk_parquet, "companions")

    # Key 170 ("Total") MUST be excluded to prevent 2x double-count.
    assert len(turnout_df) == 2
    assert "170" not in turnout_df["town_id"].tolist()
    assert int(turnout_df["voters_voted"].sum()) == 29621
    assert (
        turnout_df.loc[turnout_df["town_name"] == "Greenwich", "county_fips_2022"].iloc[0]
        == "09190"
    )

    # Candidate AD residential address MUST be stripped in Parquet AND cached raw JSON on disk.
    assert "AD" not in cands_df.columns
    assert "114 Secret Home Street" not in cands_df.to_json()
    raw_lookup_text = (res.paths.raw_dir / "ct_lookupdata_108.json").read_text(encoding="utf-8")
    assert "114 Secret Home Street" not in raw_lookup_text
    assert '"AD"' not in raw_lookup_text
    assert len(xwalk_df) == 1

    # Offline rebuild from cache must make ZERO HTTP requests.
    res_off = direct_em_ct.build_ct_ems(tmp_path / "data", offline=True)
    assert res_off.row_counts == res.row_counts


def test_dc_certified_csv_and_xml_offline_guard(tmp_path: Path) -> None:
    csv_body = (
        "ElectionDate,ElectionName,ContestNumber,ContestName,PrecinctNumber,WardNumber,Candidate,Party,Votes\n"
        "11/3/2026 12:00:00 AM,General Election,-2,REGISTERED VOTERS - TOTAL,1,6,,CITYWIDE,7087\n"
        "11/3/2026 12:00:00 AM,General Election,-1,BALLOTS CAST - TOTAL,1,6,,CITYWIDE,3375\n"
        "11/3/2026 12:00:00 AM,General Election,4,DELEGATE TO THE HOUSE,1,6,Jane Smith,DEM,2900\n"
    )
    xml_body = """<?xml version="1.0" encoding="utf-8"?>
<XmlExportViewModel>
  <ElectionName>General Election</ElectionName>
  <ElectionDate>2026-11-03T00:00:00</ElectionDate>
  <ContestList>
    <ContestDataExportViewModel>
      <ContestNumber>4</ContestNumber>
      <ContestName>DELEGATE TO THE HOUSE</ContestName>
      <ElectionData>
        <Item>
          <WardNumber>6</WardNumber>
          <PrecinctNumber>1</PrecinctNumber>
          <Candidate>Jane Smith</Candidate>
          <Party>DEM</Party>
          <Votes>2900</Votes>
        </Item>
      </ElectionData>
    </ContestDataExportViewModel>
  </ContestList>
</XmlExportViewModel>"""

    def handler(req: httpx.Request) -> httpx.Response:
        if str(req.url).endswith(".csv"):
            return httpx.Response(200, text=csv_body)
        if str(req.url).endswith(".xml"):
            return httpx.Response(200, text=xml_body)
        raise AssertionError(f"Unexpected URL: {req.url}")

    with pytest.raises(FileNotFoundError):
        direct_em_dc.build_dc_results(tmp_path / "empty", years=(2026,), offline=True)

    res = direct_em_dc.build_dc_results(
        tmp_path / "data",
        years=(2026,),
        include_xml=True,
        transport=httpx.MockTransport(handler),
    )
    df = _assert_parquet_odcs_and_receipt(res.results_parquet, "companions")
    assert set(df["county_fips_2022"].tolist()) == {"11001"}
    assert set(df["row_kind"].tolist()) == {"registered_voters", "ballots_cast", "contest_result"}
    assert set(df["source_format"].tolist()) == {"csv", "xml"}


def test_de_vr_sd_typo_ed_json_and_soda(tmp_path: Path) -> None:
    index_html = (
        '<a href="/voter/registrationtotals/pdfs/vrt_RD20260101.csv">RD</a>'
        '<a href="/voter/registrationtotals/pdfs/vrt_SD20260101.csv">SD</a>'
        '<a href="/voter/registrationtotals/pdfs/vrt_PP20260101.csv">PP</a>'
    )
    rd_csv = (
        '"State","County","RepresentativeDistrict","ElectionDistrict",'
        '"DEMOCRATIC","OTHERS","REPUBLICAN"\n'
        '"DE","KENT","RD11","ED05",666,907,965\n'
    )
    # Upstream misspelling: RespresentativeDistrict
    sd_csv = (
        '"State","County","SenateDistrict","RespresentativeDistrict","ElectionDistrict",'
        '"DEMOCRATIC","OTHERS","REPUBLICAN"\n'
        '"DE","SUSSEX","SS18","RD35","ED01",100,200,300\n'
    )
    pp_csv = (
        '"State","PoliticalPartyName","KENT","NEW CASTLE","SUSSEX"\n"DE","DEMOCRATIC",100,500,200\n'
    )
    ed_json = [
        {
            "Election Id": "GE2026",
            "Election Name": "2026 General Election",
            "Results Type": "OFFICIAL RESULTS",
            "Election District": "Election District 11-05",
            "Party Name": "Democratic Party",
            "Contest Title": "U.S. Senator",
            "Candidate Name": "CHRIS COONS",
            "Machine Votes": "377",
            "Absentee Votes": "41",
            "Early Voting Votes": "177",
            "Total Votes": "595",
            "Percentage": 94.29,
        }
    ]
    soda_json = [
        {
            "office": "U.S. Senator",
            "candidatename": "CHRIS COONS",
            "partyname": "Democratic Party",
            "electiondate": "2026-11-03T00:00:00.000",
            "electionname": "2026 General Election",
            "machinevotessum": "140838",
            "absenteevotessum": "15885",
            "earlyvotessum": "83864",
            "totalvotessum": "240587",
            "totalvotespercentage": "63.576",
            "xmlreporttime": "2026-11-10T13:49:42.000",
        }
    ]

    def handler(req: httpx.Request) -> httpx.Response:
        u = str(req.url)
        if u.endswith("regtotals.html"):
            return httpx.Response(200, text=index_html)
        if "vrt_RD" in u:
            return httpx.Response(200, text=rd_csv)
        if "vrt_SD" in u:
            return httpx.Response(200, text=sd_csv)
        if "vrt_PP" in u:
            return httpx.Response(200, text=pp_csv)
        if "ByElectionDistrict" in u:
            return httpx.Response(200, json=ed_json)
        if "4hbv-7brf" in u:
            return httpx.Response(200, json=soda_json)
        raise AssertionError(f"Unexpected URL: {u}")

    with pytest.raises(FileNotFoundError):
        direct_em_de.build_de_admin(tmp_path / "empty", offline=True)

    res = direct_em_de.build_de_admin(tmp_path / "data", transport=httpx.MockTransport(handler))
    vr_df = _assert_parquet_odcs_and_receipt(res.vr_parquet, "companions")
    ed_df = _assert_parquet_odcs_and_receipt(res.ed_parquet, "companions")
    soda_df = _assert_parquet_odcs_and_receipt(res.soda_parquet, "companions")

    assert set(vr_df["county_fips_2022"].tolist()) == {"10001", "10003", "10005"}
    sd_row = vr_df.loc[vr_df["report_kind"] == "SD"].iloc[0]
    assert sd_row["representative_district"] == "RD35"
    assert ed_df.iloc[0]["county_fips_2022"] == "10001"
    assert int(ed_df.iloc[0]["total_votes"]) == 595
    assert "county_fips_2022" not in soda_df.columns
    assert int(soda_df.iloc[0]["total_votes"]) == 240587


def test_il_chicago_cook_soda_and_linode_gzip_csv(tmp_path: Path) -> None:
    chi_soda = [
        {
            "ward_precinct": "01001",
            "ward": "1",
            "precinct": "1",
            "the_geom": {
                "type": "MultiPolygon",
                "coordinates": [[[[-87.7, 41.9], [-87.6, 41.95]]]],
            },
        }
    ]
    cook_soda = [
        {
            "name": "BARRINGTON 11",
            "precinctid": "7000011",
            "township_name": "BARRINGTON",
            "precinct_number": "11",
            "township_number": "70",
            "statefp": "17",
            "countyfp": "031",
        }
    ]
    archive_html = (
        '<script>{"elections":{"0":{"year":2022,"date":"11/8/2022","label":"2022 General",'
        '"races":{"0":"Registered Voters/Ballots/Turnout","10":"Governor"}}}}</script>'
    )
    gz_turnout = gzip.compress(
        b"id,ward,precinct,registered,ballots,turnout\n01001,1,1,808,248,30.69\n"
    )
    gz_race = gzip.compress(b"id,ward,precinct,Alice,Bob\n01001,1,1,150,90\n")

    def handler(req: httpx.Request) -> httpx.Response:
        u = str(req.url)
        if "i8fv-xe4b" in u:
            return httpx.Response(200, json=chi_soda)
        if "k7sw-w3b8" in u:
            return httpx.Response(200, json=cook_soda)
        if u.endswith("/download/"):
            return httpx.Response(200, text=archive_html)
        if u.endswith("/0/0.csv"):
            return httpx.Response(200, content=gz_turnout)
        if u.endswith("/0/10.csv"):
            return httpx.Response(200, content=gz_race)
        raise AssertionError(f"Unexpected URL: {u}")

    with pytest.raises(FileNotFoundError):
        direct_em_il.build_il_chicago_cook(tmp_path / "empty", offline=True)

    res = direct_em_il.build_il_chicago_cook(
        tmp_path / "data",
        archive_targets=[("0", "0"), ("0", "10")],
        transport=httpx.MockTransport(handler),
    )
    prec_df = _assert_parquet_odcs_and_receipt(res.precincts_parquet, "companions")
    arch_df = _assert_parquet_odcs_and_receipt(res.archive_parquet, "companions")

    assert len(prec_df) == 2
    assert set(prec_df["county_fips_2022"].tolist()) == {"17031"}
    assert len(arch_df) == 3
    assert set(arch_df["candidate_or_metric"].tolist()) == {"TURNOUT", "Alice", "Bob"}


def test_in_indianamap_and_ssrs_candidate_xlsx_strips_addresses(tmp_path: Path) -> None:
    gis_payload = {
        "features": [
            {
                "attributes": {
                    "p26county": "00010",
                    "p26": "BLUFFTON 2",
                    "p26_stfid": "1817900010",
                    "county": "179",
                    "c": "003",
                    "s": "019",
                    "h": "079",
                    "SHAPE__Area": 5836130.8,
                    "SHAPE__Length": 12652.1,
                }
            }
        ],
        "exceededTransferLimit": False,
    }
    ssrs_xlsx = _write_xlsx_bytes(
        {
            "rpt_CandidateList_Short": [
                ["Candidate List - Abbreviated", None, None, None, None],
                ["2026 GENERAL ELECTION - 11/3/2026", None, None, None, None],
                ["OFFICE CATEGORY:", "SECRETARY OF STATE", None, None, None],
                ["BALLOT NAME", "PARTY", "OFFICE TITLE", "FILED DATE", "HOME ADDRESS"],
                ["Beau Bayh", "Democratic", "Secretary of State", "6/29/2026", "999 Private Ln"],
                ["OFFICE CATEGORY:", "STATE REPRESENTATIVE", None, None, None],
                ["BALLOT NAME", "PARTY", "OFFICE TITLE", "FILED DATE", "HOME ADDRESS"],
                ["Jane Public", "Republican", "State Rep District 1", "7/1/2026", "123 Secret St"],
            ]
        },
        tmp_path,
        "in_cand_fixture.xlsx",
    )

    def handler(req: httpx.Request) -> httpx.Response:
        if "FeatureServer" in str(req.url):
            return httpx.Response(200, json=gis_payload)
        if str(req.url).endswith(".xlsx"):
            return httpx.Response(200, content=ssrs_xlsx)
        raise AssertionError(f"Unexpected URL: {req.url}")

    with pytest.raises(FileNotFoundError):
        direct_em_in.build_in_admin(tmp_path / "empty", offline=True)

    res = direct_em_in.build_in_admin(tmp_path / "data", transport=httpx.MockTransport(handler))
    prec_df = _assert_parquet_odcs_and_receipt(res.precincts_parquet, "companions")
    cand_df = _assert_parquet_odcs_and_receipt(res.candidates_parquet, "companions")

    assert prec_df.iloc[0]["county_fips_2022"] == "18179"
    assert len(cand_df) == 2
    assert cand_df["office_category"].tolist() == ["SECRETARY OF STATE", "STATE REPRESENTATIVE"]
    assert "999 Private Ln" not in cand_df.to_json()
    assert "123 Secret St" not in cand_df.to_json()


def test_ma_pd43_strips_address1_address2_and_sec_tier_c_isolation(tmp_path: Path) -> None:
    pd43_json = {
        "output": [
            {
                "Election": {
                    "id": "173531",
                    "year": "2026",
                    "date": "2026-11-03",
                    "n_total_votes": "2749609",
                    "n_blank_votes": "51371",
                },
                "Office": {"name": "U.S. Senate"},
                "District": {"display_name": "Statewide"},
                "Candidate": [
                    {
                        "id": "501",
                        "display_name": "Edward J. Markey",
                        "address1": "7 Townsend St",
                        "address2": "Apt 2",
                        "date_of_birth": "1946-07-11",
                    }
                ],
                "CandidateToElection": [
                    {
                        "id": "10",
                        "party": "Democratic",
                        "n_votes": "1600000",
                        "Candidate": {
                            "id": "501",
                            "display_name": "Edward J. Markey",
                            "address1": "7 Townsend St",
                            "address2": "Apt 2",
                            "date_of_birth": "1946-07-11",
                        },
                    }
                ],
            }
        ]
    }
    # Row 1 party subheader is 3 columns shorter than Row 0
    pd43_csv = (
        'City/Town,Ward,Precinct,"Edward J. Markey","John Deaton",'
        '"All Others",Blanks,"Total Votes Cast"\n'
        ",,,Democratic,Republican\n"
        'Abington,-,-,"3,858","3,140",3,161,"7,455"\n'
        'TOTALS,,,"3,858","3,140",3,161,"7,455"\n'
    )

    def handler(req: httpx.Request) -> httpx.Response:
        if str(req.url).endswith(".json"):
            return httpx.Response(200, json=pd43_json)
        if "precinct_include:1" in str(req.url):
            return httpx.Response(200, text=pd43_csv)
        raise AssertionError(f"Unexpected URL: {req.url}")

    with pytest.raises(FileNotFoundError):
        direct_em_ma.build_ma_pd43(tmp_path / "empty", offline=True)

    res_a = direct_em_ma.build_ma_pd43(tmp_path / "data", transport=httpx.MockTransport(handler))
    elec_df = _assert_parquet_odcs_and_receipt(res_a.elections_parquet, "companions")
    prec_df = _assert_parquet_odcs_and_receipt(res_a.precincts_parquet, "companions")

    assert "address1" not in elec_df.columns and "address2" not in elec_df.columns
    assert "7 Townsend St" not in elec_df.to_json()
    assert "1946-07-11" not in elec_df.to_json()
    raw_pd43_text = (res_a.paths.raw_dir / "ma_pd43_search.json").read_text(encoding="utf-8")
    assert "7 Townsend St" not in raw_pd43_text
    assert "1946-07-11" not in raw_pd43_text
    assert '"address1"' not in raw_pd43_text and '"address2"' not in raw_pd43_text
    assert len(prec_df) == 2
    assert "TOTALS" not in prec_df["town_name"].tolist()
    assert (
        int(prec_df.loc[prec_df["candidate_name"] == "Edward J. Markey", "votes"].iloc[0]) == 3858
    )

    # Tier C local MA SEC harvest -> strictly companions_local/
    hdir = tmp_path / "ma_harvest"
    hdir.mkdir()
    _write_xlsx_bytes(
        {
            "By County": [
                ["County", "Registered Voters", "Democratic", "Republican", "Unenrolled", "Other"],
                ["SUFFOLK", 500000, 250000, 30000, 215000, 5000],
            ],
            "By Municipality": [
                [
                    "City/Town",
                    "Registered Voters",
                    "Democratic",
                    "Republican",
                    "Unenrolled",
                    "Other",
                ],
                ["ABINGTON", 13180, 2406, 1210, 9479, 85],
            ],
        },
        hdir,
        "2026-state-reg.xlsx",
    )
    _write_xlsx_bytes(
        {
            "Overall Turnout": [
                [None, "Total Ballots Cast", None, None, "Ballots Cast by Method", None, None],
                [
                    None,
                    "Registered Voters",
                    "Total Ballots Cast",
                    "% Turnout",
                    "Mail",
                    "Early",
                    "Election Day",
                ],
                ["STATEWIDE TOTAL:", 5230765, 2749609, 0.52, 894483, 347346, 1507780],
                [
                    "CITY/TOWN",
                    "Registered Voters",
                    "Total Ballots Cast",
                    "% Turnout",
                    "Mail",
                    "Early",
                    "Election Day",
                ],
                ["ABINGTON", 13180, 7455, 0.56, 2121, 1238, 4096],
            ],
            "Mail-in Ballot Returns": [
                [
                    "CITY/TOWN",
                    "Registered Voters",
                    "Ballots Mailed",
                    "Ballots Returned",
                    "Ballots Accepted",
                    "Ballots Rejected",
                ],
                ["STATEWIDE TOTAL:", 5230765, 1063369, 905512, 894483, 11029],
                ["ABINGTON", 13180, 2479, 2131, 2121, 10],
            ],
        },
        hdir,
        "2026-state-election-turnout-statistics.xlsx",
    )
    res_c = direct_em_ma.build_ma_sec_local(hdir, tmp_path / "data")
    reg_df = _assert_parquet_odcs_and_receipt(res_c.registration_parquet, "companions_local")
    to_df = _assert_parquet_odcs_and_receipt(res_c.turnout_mail_parquet, "companions_local")
    assert reg_df.loc[reg_df["geo_level"] == "county", "county_fips_2022"].iloc[0] == "25025"
    assert len(to_df) == 1 and int(to_df.iloc[0]["mail_ballots_rejected"]) == 10

    # Offline receipt reuse when harvest dir is absent/empty + fail-closed on missing/tampered.
    res_c_off = direct_em_ma.build_ma_sec_local(
        tmp_path / "missing_dir", tmp_path / "data", offline=True
    )
    assert res_c_off.row_counts == res_c.row_counts
    with pytest.raises(FileNotFoundError):
        direct_em_ma.build_ma_sec_local(None, tmp_path / "empty_data", offline=True)
    res_c.registration_parquet.write_bytes(b"TAMPERED")
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        direct_em_ma.build_ma_sec_local(None, tmp_path / "data", offline=True)


def test_md_pg24_vr_spacers_baltimore_city_24510_and_relocated_imap(tmp_path: Path) -> None:
    stats_html = (
        '<a href="../press_room/2024_stats/PG24/'
        'Eligible Active Voters by County - PG24.xlsx">VR</a>'
    )
    vr_xlsx = _write_xlsx_bytes(
        {
            "Eligible Active Voters": [
                [None, None, None, None],
                [None, "Eligible Active Voters", None, None],
                [None, None, "Election: 2024 Presidential General Election", None],
                [None, None, None, None],
                [
                    "County",
                    None,
                    "DEM",
                    None,
                    "REP",
                    "LIB",
                    "OTH",
                    "UNA",
                    "NLM",
                    None,
                    "GRN",
                    "TOTAL",
                ],
                [
                    "Baltimore County",
                    None,
                    250000,
                    None,
                    120000,
                    2000,
                    3000,
                    100000,
                    500,
                    None,
                    400,
                    475900,
                ],
                [
                    "Baltimore City",
                    None,
                    298865,
                    None,
                    29211,
                    1254,
                    5020,
                    63722,
                    698,
                    None,
                    736,
                    399506,
                ],
                ["Total", None, 548865, None, 149211, 3254, 8020, 163722, 1198, None, 1136, 875406],
            ]
        },
        tmp_path,
        "md_pg24_fixture.xlsx",
    )
    imap_json = {
        "features": [
            {
                "attributes": {
                    "JURSCODE": "BACI",
                    "COUNTY": "24510",
                    "COUNTYNAME": "Baltimore City",
                    "VTD": "2451001-001",
                    "LABEL": "01-001",
                    "NAME": "Baltimore City Precinct 01-001",
                    "DATE_AGGREGATED": "20260112",
                }
            }
        ],
        "exceededTransferLimit": False,
    }
    soda_json = [
        {
            "jurscode": "BACO",
            "county": "24005",
            "countyname": "Baltimore",
            "vtd": "2400508-019",
            "label": "08-019",
            "name": "Baltimore Precinct 08-019",
            "date_aggregated": "20260112",
        }
    ]

    def handler(req: httpx.Request) -> httpx.Response:
        u = str(req.url)
        if u.endswith("stats.html"):
            return httpx.Response(200, text=stats_html)
        if ".xlsx" in u:
            return httpx.Response(200, content=vr_xlsx)
        if "mdgeodata.md.gov" in u:
            assert req.url.params.get("returnGeometry") == "false"
            return httpx.Response(200, json=imap_json)
        if "mcyz-p6xd" in u:
            return httpx.Response(200, json=soda_json)
        raise AssertionError(f"Unexpected URL: {u}")

    with pytest.raises(FileNotFoundError):
        direct_em_md.build_md_admin(tmp_path / "empty", offline=True)

    res = direct_em_md.build_md_admin(tmp_path / "data", transport=httpx.MockTransport(handler))
    vr_df = _assert_parquet_odcs_and_receipt(res.vr_parquet, "companions")
    prec_df = _assert_parquet_odcs_and_receipt(res.precincts_parquet, "companions")

    assert set(vr_df["county_fips_2022"].tolist()) == {"24005", "24510"}
    assert set(prec_df["county_fips_2022"].tolist()) == {"24005", "24510"}
    assert set(prec_df["source_feed"].tolist()) == {"md_imap_fs2", "md_soda_mcyz"}


def test_me_results_tier_a_and_pii_stream_shred_tier_c(tmp_path: Path) -> None:
    results_html = (
        '<a href="/sos/sites/maine.gov.sos/files/inline-files/US%20Senate%20-%20FINAL.xlsx">Sen</a>'
    )
    me_xlsx = _write_xlsx_bytes(
        {
            "US Senate": [
                [None, None, "Collins, Susan M.", "Jackson, Troy D.", "BLANK", "TBC"],
                [None, None, "Bangor", "Allagash", None, None],
                [None, None, "Republican", "Democratic", None, None],
                ["COUNTY", "Municipality", None, None, None, None],
                ["AND", "Auburn", 4959, 5457, 151, 10571],
                ["CUM", "Portland", 10000, 25000, 300, 35300],
                ["STATE TOTAL", "", 14959, 30457, 451, 45871],
            ]
        },
        tmp_path,
        "me_senate_fixture.xlsx",
    )
    # Synthetic pipe-delimited Maine AB Voter File WITH voter PII that must be dropped & shredded.
    ab_txt = (
        "RES MUNICIPALITY|DES|Voter Record #|Last Name|Res Address|P|IB|W-P|CG|SS|SR|DA|CC|"
        "Ballot Type|Req Type|Req Date|Issued Type|Issued Date|Rec Type|Rec Date|Rec Time|"
        "DUP|Status|CH|REJ\n"
        "AUBURN||VOTER999001|SECRETNAME|12 MAIN ST|D|||||||AND|REG|MAIL|10/01/2026|MAIL|"
        "10/05/2026|MAIL|10/15/2026|12:00|N|ACC|N|\n"
        "AUBURN||VOTER999002|OTHERNAME|34 OAK ST|R|||||||AND|REG|MAIL|10/01/2026|MAIL|"
        "10/05/2026|MAIL|10/18/2026|14:00|N|REJ|N|NO SIG\n"
    )

    def handler(req: httpx.Request) -> httpx.Response:
        u = str(req.url)
        if "election-results-data" in u:
            return httpx.Response(200, text=results_html)
        if "FINAL.xlsx" in u:
            return httpx.Response(200, content=me_xlsx)
        if "AB%20Voter%20File" in u:
            return httpx.Response(200, text=ab_txt)
        raise AssertionError(f"Unexpected URL: {u}")

    with pytest.raises(FileNotFoundError):
        direct_em_me.build_me_results(tmp_path / "empty", offline=True)
    with pytest.raises(FileNotFoundError):
        direct_em_me.build_me_absentee_stream(tmp_path / "empty", offline=True)

    res_a = direct_em_me.build_me_results(tmp_path / "data", transport=httpx.MockTransport(handler))
    res_df = _assert_parquet_odcs_and_receipt(res_a.results_parquet, "companions")
    assert set(res_df["county_fips_2022"].tolist()) == {"23001", "23005"}
    assert len(res_df) == 4

    # Multi-district repeating header block (State Senate layout)
    multi_path = tmp_path / "State_Senate_-_FINAL.xlsx"
    multi_path.write_bytes(
        _write_xlsx_bytes(
            {
                "State Senate": [
                    ["DIST", "CTY", "MUNICIPALITY", "Cand A", "Cand B", "BLANK", "TBC"],
                    [None, None, None, "TownA", "TownB", None, None],
                    [None, None, None, "Republican", "Democratic", None, None],
                    ["1", "ARO", "Allagash", 92, 40, 4, 136],
                    ["DIST", "CTY", "MUNICIPALITY", "Cand C", "Cand D", "BLANK", "TBC"],
                    [None, None, None, "TownC", "TownD", None, None],
                    [None, None, None, "Republican", "Democratic", None, None],
                    ["2", "PEN", "Bangor", 500, 600, 10, 1110],
                ]
            },
            tmp_path,
            "me_multi_tmp.xlsx",
        )
    )
    multi_df = direct_em_me.parse_me_final_xlsx(multi_path, contest_name="State Senate")
    assert len(multi_df) == 4
    assert set(multi_df["contest_name"].tolist()) == {
        "State Senate - District 1",
        "State Senate - District 2",
    }
    assert set(multi_df["county_fips_2022"].tolist()) == {"23003", "23019"}

    seen_ids: list[str] = []
    res_c = direct_em_me.build_me_absentee_stream(
        tmp_path / "data",
        voter_record_callback=lambda r: seen_ids.append(r["voter_id"]),
        transport=httpx.MockTransport(handler),
    )
    ab_df = _assert_parquet_odcs_and_receipt(res_c.absentee_parquet, "companions_local")
    assert res_c.raw_row_count == 2
    assert res_c.raw_shredded is True
    assert seen_ids == ["VOTER999001", "VOTER999002"]
    # Zero raw PII text files remain on disk and zero PII strings in Parquet.
    assert list(res_c.paths.raw_dir.glob("*.txt")) == []
    serialized = ab_df.to_json()
    assert "VOTER999001" not in serialized and "SECRETNAME" not in serialized
    assert set(ab_df["rejection_reason"].tolist()) == {"", "NO SIG"}

    # Offline verification of receipt-backed Tier C Parquet succeeds with zero HTTP.
    res_c_off = direct_em_me.build_me_absentee_stream(tmp_path / "data", offline=True)
    assert res_c_off.row_counts == res_c.row_counts

    # Adversarial: caller-supplied local_raw_path outside raw_dir is preserved by default
    # and refused with ValueError when shred_local_raw=True.
    outside_ab = tmp_path / "caller_me_ab.txt"
    outside_ab.write_text(ab_txt, encoding="utf-8")
    res_keep = direct_em_me.build_me_absentee_stream(
        tmp_path / "data_keep", local_raw_path=outside_ab
    )
    assert res_keep.raw_shredded is False
    assert outside_ab.exists()
    with pytest.raises(ValueError, match="outside allowed_root"):
        direct_em_me.build_me_absentee_stream(
            tmp_path / "data_refuse", local_raw_path=outside_ab, shred_local_raw=True
        )
    assert outside_ab.exists()

    # Local file strictly inside raw_dir IS shredded when shred_local_raw=True.
    from companions.common import paths_for

    raw_in_root = paths_for(
        tmp_path / "data_inroot", tier="C", subdir=direct_em_me.SUBDIR_TIER_C
    ).raw_dir
    raw_in_root.mkdir(parents=True, exist_ok=True)
    inside_ab = raw_in_root / "transient_me_ab.txt"
    inside_ab.write_text(ab_txt, encoding="utf-8")
    res_shred = direct_em_me.build_me_absentee_stream(
        tmp_path / "data_inroot", local_raw_path=inside_ab, shred_local_raw=True
    )
    assert res_shred.raw_shredded is True
    assert not inside_ab.exists()


def test_mi_votercount_rsplit_multiword_and_precinct_equipment(tmp_path: Path) -> None:
    vc_txt = (
        "Alcona                   10443\r\n"
        "Grand Traverse           82000\r\n"
        "St. Clair               130000\r\n"
        "St. Joseph               48000\r\n"
        "Van Buren                61000\r\n"
        "Wayne                  1463498\r\n"
    )
    gis_json = {
        "features": [
            {
                "attributes": {
                    "PrecinctID": "WP-001-01040-00001",
                    "CountyFIPS": "001",
                    "MCDFIPS": "01040",
                    "Ward": "00",
                    "Precinct": "001",
                    "PrecinctCode": "0010104000001",
                    "VTD": "001001",
                    "PrecinctLongName": "Alcona Township, Precinct 1",
                    "JurisdictionName": "Alcona Township",
                    "TabulatorVoterAssist": "Dominion Democracy Suite ICP/ICX",
                    "ElectionYear": 2026,
                    "RegisteredVoters": 1040,
                    "ActiveVoters": 977,
                }
            }
        ],
        "exceededTransferLimit": False,
    }

    def handler(req: httpx.Request) -> httpx.Response:
        if "VoterCount" in str(req.url):
            return httpx.Response(200, text=vc_txt)
        if "VotingPrecinct" in str(req.url):
            return httpx.Response(200, json=gis_json)
        raise AssertionError(f"Unexpected URL: {req.url}")

    with pytest.raises(FileNotFoundError):
        direct_em_mi.build_mi_admin(tmp_path / "empty", offline=True)

    res = direct_em_mi.build_mi_admin(tmp_path / "data", transport=httpx.MockTransport(handler))
    vc_df = _assert_parquet_odcs_and_receipt(res.voter_count_parquet, "companions")
    prec_df = _assert_parquet_odcs_and_receipt(res.precincts_parquet, "companions")

    assert set(vc_df["county_fips_2022"].tolist()) == {
        "26001",
        "26055",
        "26147",
        "26149",
        "26159",
        "26163",
    }
    assert prec_df.iloc[0]["county_fips_2022"] == "26001"
    assert prec_df.iloc[0]["tabulator_voter_assist"] == "Dominion Democracy Suite ICP/ICX"


def test_nh_granit_tier_a_and_sos_local_tier_c(tmp_path: Path) -> None:
    granit_json = {
        "features": [
            {
                "attributes": {
                    "cousub": 5460,
                    "name": "Bethlehem",
                    "county": "Grafton",
                    "fips": 9025,
                    "ward": "Bethlehem - Entire",
                    "SHAPE__Area": 2535453205.7,
                }
            }
        ],
        "exceededTransferLimit": False,
    }

    def handler(req: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=granit_json)

    with pytest.raises(FileNotFoundError):
        direct_em_nh.build_nh_granit(tmp_path / "empty", offline=True)

    res_a = direct_em_nh.build_nh_granit(tmp_path / "data", transport=httpx.MockTransport(handler))
    gdf = _assert_parquet_odcs_and_receipt(res_a.districts_parquet, "companions")
    assert gdf.iloc[0]["county_fips_2022"] == "33009"
    assert gdf.iloc[0]["cousub_5"] == "05460"
    assert gdf.iloc[0]["mcd_fips_10"] == "3300905460"
    assert gdf.iloc[0]["granit_fips_raw"] == "9025"

    # Tier C harvested NH SOS fixtures
    hdir = tmp_path / "nh_harvest"
    hdir.mkdir()
    _write_xlsx_bytes(
        {
            "Table 1": [
                ["2026-11-02 00:00:00", None, None, None, None, None],
                ["Ward/District", "County", "DEM", "REP", "UND", "Total"],
                ["ACWORTH", None, None, None, None, None],
                ["0", "SULLIVAN", 154, 224, 277, 655],
                ["TOTAL ACWORTH", None, 154, 224, 277, 655],
                ["GRAND STATEWIDE TOTAL", None, 154, 224, 277, 655],
            ]
        },
        hdir,
        "2026-11-november-party-registration-history-1970-2026.xlsx",
    )
    _write_xlsx_bytes(
        {
            "ballotssum-bel-carr": [
                ["GENERAL ELECTION", "SUMMARY OF BALLOTS CAST", None, None],
                ["Belknap County", 28398, 3390, 31788],
                ["TOTALS", 28398, 3390, 31788],
                ["BELKNAP COUNTY/BALLOTS CAST", None, None, None],
                ["November 03, 2026", "Regular", "Absentee", "Total"],
                ["Alton", 2864, 433, 3297],
                ["TOTALS", 2864, 433, 3297],
            ]
        },
        hdir,
        "2026-ge-ballots-cast.xlsx",
    )
    _write_xlsx_bytes(
        {
            "Summary": [["COUNTY SUMMARY", None], ["Belknap County", 100]],
            "Belknap - Carroll": [
                [
                    "BELKNAP COUNTY/NAMES ON CHECKLIST-2026",
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                ],
                [None, "Democratic", "Republican", "Undeclared", "Total", None, 1.0, 2.0, 3.0, 4.0],
                ["Alton", 794, 2173, 1567, 4534, None, 20, 37, 57, 114],
                ["Totals", 794, 2173, 1567, 4534, None, 20, 37, 57, 114],
                [
                    "4. Total number of persons who registered at the polling place",
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                ],
            ],
        },
        hdir,
        "2026-ge-names-on-checklist.xlsx",
    )
    _write_xlsx_bytes(
        {
            "summary gov": [
                [None, "State of New Hampshire - General Election", None, None],
                ["November 03, 2026", "Governor", None, None],
                ["Summary By Counties", "Cinde Warmington, d", "Kelly Ayotte, r", "Write-Ins"],
                ["Belknap", 11152, 18836, 46],
                ["TOTALS", 11152, 18836, 46],
            ]
        },
        hdir,
        "2026-ge-governor-summary.xlsx",
    )
    res_c = direct_em_nh.build_nh_sos_local(hdir, tmp_path / "data")
    reg_df = _assert_parquet_odcs_and_receipt(res_c.party_reg_parquet, "companions_local")
    bc_df = _assert_parquet_odcs_and_receipt(res_c.ballots_checklist_parquet, "companions_local")
    con_df = _assert_parquet_odcs_and_receipt(res_c.contests_parquet, "companions_local")

    assert len(reg_df) == 1 and reg_df.iloc[0]["county_fips_2022"] == "33019"
    assert (
        len(bc_df) == 1
        and int(bc_df.iloc[0]["sdr_total"]) == 114
        and int(bc_df.iloc[0]["absentee_ballots"]) == 433
    )
    assert len(con_df) == 3 and con_df["county_fips_2022"].iloc[0] == "33001"


def test_ny_flateau_zero_waf_and_ny_oh_local_tier_c(tmp_path: Path) -> None:
    poll_csv = (
        "Election Name,Ward,Precinct,Poll Site Name,Address 1,"
        "Address 2,City,State,ZIP,Designation\n"
        "New Rochelle SD - 05/19/2026,,,570 Fifth Ave,"
        "570 5th Ave,,New Rochelle,NY,10801,Election Day\n"
    )
    aff_csv = (
        "Election Name,Election District Combined Into,Not Registered,Moved Within State,"
        "Wrong Polling Place,Signature Issue,Already Voted,Previous Absent/Early Mail Ballot,"
        "Incomplete Affidavit,Party Enrollment Issue,Other,Total Invalid\n"
        "Lawrence UFSD - 05/19/2026,,2,1,0,3,0,0,1,0,0,7\n"
    )
    res_csv = (
        "Election Name,Contest Jurisdiction,Contest Type,Office,District Type,District,"
        "Candidate,Party,Election Day Votes,Early Votes,Votes by Mail,Affidavit Votes,Vote Total\n"
        "Massapequa UFSD - 05/19/2026,School,Budget,,School,,Yes,,4773,0,134,0,4907\n"
    )

    def handler(req: httpx.Request) -> httpx.Response:
        u = str(req.url)
        if "category=poll-sites" in u:
            return httpx.Response(200, text=poll_csv)
        if "category=invalid-affidavits" in u:
            return httpx.Response(200, text=aff_csv)
        if "category=results" in u:
            return httpx.Response(200, text=res_csv)
        raise AssertionError(f"Unexpected URL: {u}")

    with pytest.raises(FileNotFoundError):
        direct_em_ny_oh.build_ny_flateau(tmp_path / "empty", offline=True)

    res_a = direct_em_ny_oh.build_ny_flateau(
        tmp_path / "data", transport=httpx.MockTransport(handler)
    )
    ps_df = _assert_parquet_odcs_and_receipt(res_a.poll_sites_parquet, "companions")
    ia_df = _assert_parquet_odcs_and_receipt(res_a.invalid_affidavits_parquet, "companions")
    rs_df = _assert_parquet_odcs_and_receipt(res_a.results_parquet, "companions")
    assert (
        len(ps_df) == 1
        and int(ia_df.iloc[0]["total_invalid"]) == 7
        and int(rs_df.iloc[0]["vote_total"]) == 4907
    )

    # Local harvested directory fallback for NY Flateau VEDA (zero HTTP)
    flateau_local = tmp_path / "flateau_local"
    flateau_local.mkdir()
    (flateau_local / "poll-site-data-en.csv").write_text(poll_csv, encoding="utf-8")
    (flateau_local / "flateau_invalid-affidavits.csv").write_text(aff_csv, encoding="utf-8")
    (flateau_local / "flateau_results.csv").write_text(res_csv, encoding="utf-8")
    res_fl_local = direct_em_ny_oh.build_ny_flateau(
        tmp_path / "data_fl_local", local_harvest_dir=flateau_local
    )
    assert res_fl_local.row_counts == res_a.row_counts

    # Tier C: ny_nysboe + oh_absentee (nested literal quotes)
    ny_dir = tmp_path / "ny_nysboe"
    oh_dir = tmp_path / "oh_absentee"
    ny_dir.mkdir()
    oh_dir.mkdir()
    _write_xlsx_bytes(
        {
            "County Enrollment November 2026": [
                [
                    "NYSVoter Enrollment by County",
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                ],
                [
                    "Voters Registered as of November 01, 2026",
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                ],
                ["REGION", "COUNTY", "STATUS", "DEM", "REP", "CON", "WOR", "OTH", "BLANK", "TOTAL"],
                [
                    "Outside NYC",
                    "Albany ",
                    "Active",
                    101013,
                    36944,
                    3937,
                    1392,
                    6290,
                    61690,
                    211266,
                ],
                ["Within NYC", "Richmond ", "InActive", 9460, 7393, 312, 94, 730, 5540, 23529],
                [
                    "Statewide Total",
                    None,
                    "Active",
                    6026858,
                    2843006,
                    164597,
                    65843,
                    263526,
                    3301856,
                    12665686,
                ],
            ]
        },
        ny_dir,
        "voters-registered-county-11012026.xlsx",
    )
    (oh_dir / "oh_absentee_2026g_county_cd_summary.csv").write_text(
        "ELECTION_DATE,COUNTY,CONGRESSIONAL_DISTRICT,VOTER_PARTY,BALLOT_PARTY,"
        "ballot_sent,ballot_returned,record_count\n"
        '"""2026-11-03""","""ADAMS""","""02""","""D""",,1,1,600\n',
        encoding="utf-8",
    )
    res_c = direct_em_ny_oh.build_ny_oh_local(
        tmp_path / "data", ny_nysboe_dir=ny_dir, oh_absentee_dir=oh_dir
    )
    assert res_c.ny_enrollment_parquet is not None and res_c.oh_absentee_parquet is not None
    ny_df = _assert_parquet_odcs_and_receipt(res_c.ny_enrollment_parquet, "companions_local")
    oh_df = _assert_parquet_odcs_and_receipt(res_c.oh_absentee_parquet, "companions_local")

    assert set(ny_df["county_fips_2022"].tolist()) == {"36001", "36085"}
    assert set(ny_df["status"].tolist()) == {"Active", "Inactive"}
    assert oh_df.iloc[0]["county_fips_2022"] == "39001"
    assert oh_df.iloc[0]["county_name"] == "ADAMS"
    assert oh_df.iloc[0]["election_date"] == "2026-11-03"


def test_tn_s3_wide_precinct_xlsx_and_95_county_fips(tmp_path: Path) -> None:
    tn_xlsx = _write_xlsx_bytes(
        {
            "qryGet_Excel_file_for_Website": [
                [
                    "COUNTY",
                    "PRCTSEQ",
                    "PRECINCT",
                    "BALSEQID",
                    "JURISID",
                    "SECJURISID",
                    "CANDGROUP",
                    "OFFICENAME",
                    "ELECTDATE",
                    "ELECTTYPE",
                    "COL1HDG",
                    "RNAME1",
                    "PARTY1",
                    "PVTALLY1",
                    "COL2HDG",
                    "RNAME2",
                    "PARTY2",
                    "PVTALLY2",
                ],
                [
                    "DeKalb",
                    "0001",
                    "Smithville",
                    "0007",
                    "0",
                    "0",
                    "1",
                    "United States Senate",
                    "2026-11-03",
                    "State General",
                    "1",
                    "Bill Hagerty",
                    "Republican",
                    986,
                    "2",
                    "Marquita Bradshaw",
                    "Democratic",
                    238,
                ],
                [
                    "McMinn",
                    "0002",
                    "Athens",
                    "0007",
                    "0",
                    "0",
                    "1",
                    "United States Senate",
                    "2026-11-03",
                    "State General",
                    "1",
                    "Bill Hagerty",
                    "Republican",
                    1200,
                    "2",
                    "Marquita Bradshaw",
                    "Democratic",
                    310,
                ],
            ]
        },
        tmp_path,
        "tn_fixture.xlsx",
    )

    def handler(req: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=tn_xlsx)

    with pytest.raises(FileNotFoundError):
        direct_em_tn.build_tn_results(tmp_path / "empty", offline=True)

    res = direct_em_tn.build_tn_results(tmp_path / "data", transport=httpx.MockTransport(handler))
    prec_df = _assert_parquet_odcs_and_receipt(res.precinct_parquet, "companions")
    cnty_df = _assert_parquet_odcs_and_receipt(res.county_parquet, "companions")

    assert set(prec_df["county_fips_2022"].tolist()) == {"47041", "47107"}
    assert len(prec_df) == 4 and len(cnty_df) == 4
    links = direct_em_tn.discover_tn_s3_links(
        '<a href="https://sos-prod.tnsosgovfiles.com/s3fs-public/document/20261103ResultsbyPrecinct.xlsx">X</a>'
    )
    assert len(links) == 1


def test_vt_word_html_strip_and_va_133_localities_uocava_csv(tmp_path: Path) -> None:
    vt_vr_xlsx = _write_xlsx_bytes(
        {
            "NEW": [
                [
                    "Year",
                    "Voter Registration",
                    "General Election Voter Turnout",
                    "Early/Absentee Voters",
                    "Early/Absentee Share",
                    "Voting Age Population*",
                    "Turnout VAP Share",
                    "Total Population",
                ],
                [2024, 510000, 370000, 290000, 0.783, 520000, 0.711, 647000],
            ]
        },
        tmp_path,
        "vt_vr_fixture.xlsx",
    )
    vt_town_xlsx = _write_xlsx_bytes(
        {
            "2026 Unofficial Results": [
                [
                    "CANDIDATE_ID",
                    "COUNTY",
                    "ELECTION_DATE",
                    "ELECTION_ID",
                    "ELECTION_NAME",
                    "NAME_ON_BALLOT",
                    "OFFICE",
                    "OFFICE_TYPE",
                    "OFFICIAL_VOTE_CAST",
                    "PARTY",
                    "TOWN",
                ],
                [
                    None,
                    "ADDISON",
                    "11-03-2026",
                    7100,
                    "2026 GENERAL ELECTION",
                    "YES",
                    '<p class="MsoNormal">PROP&nbsp;3 - Adding Article 23<o:p></o:p></p>',
                    "BALLOT QUESTION",
                    412,
                    None,
                    "ORWELL",
                ],
            ]
        },
        tmp_path,
        "vt_town_fixture.xlsx",
    )
    va_index_html = (
        '<a href="/media/registration-statistics/2026/11/csv/'
        'Daily_Registrant_Count_By_Locality_2026_12_01_054510.csv?v=20261201">Locality CSV</a>'
    )
    va_csv = (
        "\ufeffLocality,PrecinctCode,PrecinctName,ActiveVoters,InactiveVoters,AllVoters,"
        "MilitaryVoters,OverseasVoters,TempVoters\n"
        'Locality: 001 ACCOMACK COUNTY,0101,101 - CHINCOTEAGUE,"2,902",155,"3,057",68,12,8\n'
        'Locality: 510 ALEXANDRIA CITY,0101,101 - LADREY,"4,100",200,"4,300",110,45,15\n'
    )

    def handler(req: httpx.Request) -> httpx.Response:
        u = str(req.url)
        if "voter_registration_totals" in u:
            return httpx.Response(200, content=vt_vr_xlsx)
        if "constitutional_amendment" in u:
            return httpx.Response(200, content=vt_town_xlsx)
        if u.endswith("2026-registration-statistics/"):
            return httpx.Response(200, text=va_index_html)
        if "Daily_Registrant_Count_By_Locality" in u:
            return httpx.Response(200, text=va_csv)
        raise AssertionError(f"Unexpected URL: {u}")

    with pytest.raises(FileNotFoundError):
        direct_em_vt_va.build_vt_va_admin(tmp_path / "empty", offline=True)

    res = direct_em_vt_va.build_vt_va_admin(
        tmp_path / "data", transport=httpx.MockTransport(handler)
    )
    vt_vr_df = _assert_parquet_odcs_and_receipt(res.vt_vr_parquet, "companions")
    vt_town_df = _assert_parquet_odcs_and_receipt(res.vt_town_parquet, "companions")
    va_prec_df = _assert_parquet_odcs_and_receipt(res.va_precinct_parquet, "companions")
    va_loc_df = _assert_parquet_odcs_and_receipt(res.va_locality_parquet, "companions")

    assert len(vt_vr_df) == 1 and int(vt_vr_df.iloc[0]["registered_voters"]) == 510000
    assert vt_town_df.iloc[0]["county_fips_2022"] == "50001"
    assert vt_town_df.iloc[0]["office_clean"] == "PROP 3 - Adding Article 23"
    assert set(va_prec_df["county_fips_2022"].tolist()) == {"51001", "51510"}
    assert int(va_loc_df["military_voters"].sum()) == 178
    assert int(va_loc_df["overseas_voters"].sum()) == 57
    # Query string stripped from cached VA CSV filename
    assert (
        res.paths.raw_dir / "va_vr" / "Daily_Registrant_Count_By_Locality_2026_12_01_054510.csv"
    ).is_file()


def test_r3_security_waf_dtd_and_tier_c_offline_receipt_guards(tmp_path: Path) -> None:
    """Verify R3 hardening: NH/NY-OH offline receipt reuse & tamper, ME/IL HTML WAF, DC DTD."""
    # 1. DC XML rejects <!DOCTYPE / <!ENTITY before ElementTree parse
    bad_xml = tmp_path / "xxe.xml"
    bad_xml.write_text(
        '<?xml version="1.0"?><!DOCTYPE foo [<!ENTITY xxe "bad">]><XmlExportViewModel/>',
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="DOCTYPE"):
        direct_em_dc.parse_dc_certified_xml(bad_xml)

    # 2. ME absentee stream rejects soft-200 HTML/WAF challenge and shreds temp file
    def html_handler(req: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            text="<!doctype html><html><title>Just a moment...</title></html>",
            headers={"content-type": "text/html"},
        )

    with pytest.raises(ValueError, match="Rejected"):
        direct_em_me.build_me_absentee_stream(
            tmp_path / "me_waf", transport=httpx.MockTransport(html_handler)
        )
    assert list((tmp_path / "me_waf").rglob("*.txt")) == []

    # 3. IL archive CSV rejects soft-200 HTML/WAF challenge before caching
    def il_waf_handler(req: httpx.Request) -> httpx.Response:
        u = str(req.url)
        if "i8fv-xe4b" in u or "k7sw-w3b8" in u:
            return httpx.Response(200, json=[])
        if u.endswith("/download/"):
            return httpx.Response(
                200,
                text='<script>{"elections":{"0":{"year":2022,"races":{"0":"Turnout"}}}}</script>',
            )
        return httpx.Response(200, text="<html><body>Access Denied</body></html>")

    with pytest.raises(ValueError, match="HTML/WAF"):
        direct_em_il.build_il_chicago_cook(
            tmp_path / "il_waf",
            archive_targets=[("0", "0")],
            transport=httpx.MockTransport(il_waf_handler),
        )
    assert list((tmp_path / "il_waf").rglob("e0_r0.csv")) == []

    # 4. NH SOS Tier C offline receipt reuse + tamper rejection
    nh_hdir = tmp_path / "nh_h"
    nh_hdir.mkdir()
    _write_xlsx_bytes(
        {
            "Table 1": [
                ["2026-11-02 00:00:00", None, None, None, None, None],
                ["Ward/District", "County", "DEM", "REP", "UND", "Total"],
                ["ACWORTH", None, None, None, None, None],
                ["0", "SULLIVAN", 10, 20, 30, 60],
            ]
        },
        nh_hdir,
        "2026-party-registration.xlsx",
    )
    nh_data = tmp_path / "nh_data"
    res_nh = direct_em_nh.build_nh_sos_local(nh_hdir, nh_data)
    res_nh_off = direct_em_nh.build_nh_sos_local(tmp_path / "missing_nh", nh_data, offline=True)
    assert res_nh_off.row_counts == res_nh.row_counts
    with pytest.raises(FileNotFoundError):
        direct_em_nh.build_nh_sos_local(None, tmp_path / "nh_empty", offline=True)
    res_nh.party_reg_parquet.write_bytes(b"TAMPERED")
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        direct_em_nh.build_nh_sos_local(None, nh_data, offline=True)

    # 5. NY/OH Tier C offline receipt reuse + tamper rejection
    ny_hdir = tmp_path / "ny_h"
    oh_hdir = tmp_path / "oh_h"
    ny_hdir.mkdir()
    oh_hdir.mkdir()
    _write_xlsx_bytes(
        {
            "Enrollment": [
                ["REGION", "COUNTY", "STATUS", "DEM", "REP", "CON", "WOR", "OTH", "BLANK", "TOTAL"],
                ["Outside NYC", "Albany", "Active", 10, 20, 1, 1, 1, 5, 38],
            ]
        },
        ny_hdir,
        "voters-registered-county-11012026.xlsx",
    )
    (oh_hdir / "oh_absentee_2026g.csv").write_text(
        "ELECTION_DATE,COUNTY,CONGRESSIONAL_DISTRICT,VOTER_PARTY,BALLOT_PARTY,"
        "ballot_sent,ballot_returned,record_count\n"
        '"""2026-11-03""","""ADAMS""","""02""","""D""",,1,1,10\n',
        encoding="utf-8",
    )
    nyoh_data = tmp_path / "nyoh_data"
    res_nyoh = direct_em_ny_oh.build_ny_oh_local(
        nyoh_data, ny_nysboe_dir=ny_hdir, oh_absentee_dir=oh_hdir
    )
    res_nyoh_off = direct_em_ny_oh.build_ny_oh_local(nyoh_data, offline=True)
    assert res_nyoh_off.row_counts == res_nyoh.row_counts
    with pytest.raises(FileNotFoundError):
        direct_em_ny_oh.build_ny_oh_local(tmp_path / "nyoh_empty", offline=True)
    assert res_nyoh.oh_absentee_parquet is not None
    res_nyoh.oh_absentee_parquet.write_bytes(b"TAMPERED")
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        direct_em_ny_oh.build_ny_oh_local(nyoh_data, offline=True)


@pytest.mark.real_data
def test_optional_real_harvest_dir_tier_c_builders(tmp_path: Path) -> None:
    """Optional real-harvest verification driven strictly by `EAVS_HARVEST_DIR` env var."""
    harvest_root_env = os.environ.get("EAVS_HARVEST_DIR", "").strip()
    if not harvest_root_env:
        pytest.skip("Set EAVS_HARVEST_DIR to run real local harvest verification.")
    root = Path(harvest_root_env)
    if (root / "ma_sec").is_dir():
        res_ma = direct_em_ma.build_ma_sec_local(root / "ma_sec", tmp_path)
        _assert_parquet_odcs_and_receipt(res_ma.registration_parquet, "companions_local")
        _assert_parquet_odcs_and_receipt(res_ma.turnout_mail_parquet, "companions_local")
    if (root / "nh_sos").is_dir():
        res_nh = direct_em_nh.build_nh_sos_local(root / "nh_sos", tmp_path)
        _assert_parquet_odcs_and_receipt(res_nh.party_reg_parquet, "companions_local")
        _assert_parquet_odcs_and_receipt(res_nh.ballots_checklist_parquet, "companions_local")
        _assert_parquet_odcs_and_receipt(res_nh.contests_parquet, "companions_local")
    if (root / "ny_nysboe").is_dir() or (root / "oh_absentee").is_dir():
        res_nyoh = direct_em_ny_oh.build_ny_oh_local(
            tmp_path,
            ny_nysboe_dir=root / "ny_nysboe" if (root / "ny_nysboe").is_dir() else None,
            oh_absentee_dir=root / "oh_absentee" if (root / "oh_absentee").is_dir() else None,
        )
        if res_nyoh.ny_enrollment_parquet is not None:
            _assert_parquet_odcs_and_receipt(res_nyoh.ny_enrollment_parquet, "companions_local")
        if res_nyoh.oh_absentee_parquet is not None:
            _assert_parquet_odcs_and_receipt(res_nyoh.oh_absentee_parquet, "companions_local")


def test_me_absentee_strips_total_footers_maps_towns_and_ignores_district_codes(
    tmp_path: Path,
) -> None:
    """ME absentee cleaner drops Total footers, maps towns, and never maps district '1'..'7'."""
    # Numeric commissioner district codes ('1'..'7') MUST NEVER map to counties.
    for dist_code in ("", "1", "2", "3", "4", "5", "6", "7"):
        assert direct_em_me.map_me_county_fips(dist_code) is None

    town_to_county = {
        "AUBURN": "23001",
        "PORTLAND": "23005",
        "ALBANY TWP": "23017",
        "BARING PLT": "23029",
        "CROSS LAKE TWP": "23003",
        "ST. AGATHA": "23003",
    }

    # 1. Direct read-time cleaning on a pre-existing summary DataFrame (like archived Tier-C).
    raw_summary = pd.DataFrame(
        [
            {
                "Year": 2026,
                "State_Abbr": "ME",
                "municipality": "Auburn",
                "county_code": "1",
                "county_fips_2022": None,
                "party": "D",
                "ballot_status": "ACC",
                "ballot_count": 1200,
            },
            {
                "Year": 2026,
                "State_Abbr": "ME",
                "municipality": "Portland",
                "county_code": "3",
                "county_fips_2022": None,
                "party": "D",
                "ballot_status": "ACC",
                "ballot_count": 4500,
            },
            {
                "Year": 2026,
                "State_Abbr": "ME",
                "municipality": "Cross Lake Twp (T17 R5)",
                "county_code": "2",
                "county_fips_2022": None,
                "party": "U",
                "ballot_status": "ACC",
                "ballot_count": 40,
            },
            {
                "Year": 2026,
                "State_Abbr": "ME",
                "municipality": "Saint Agatha",
                "county_code": "2",
                "county_fips_2022": None,
                "party": "D",
                "ballot_status": "ACC",
                "ballot_count": 110,
            },
            {
                "Year": 2026,
                "State_Abbr": "ME",
                "municipality": "UOCAVA",
                "county_code": "7",
                "county_fips_2022": None,
                "party": "U",
                "ballot_status": "ACC",
                "ballot_count": 25,
            },
            # Statewide summary footer rows with county_code == '' MUST be stripped!
            {
                "Year": 2026,
                "State_Abbr": "ME",
                "municipality": "Total Issued: 325586",
                "county_code": "",
                "county_fips_2022": None,
                "party": "",
                "ballot_status": "",
                "ballot_count": 1,
            },
            {
                "Year": 2026,
                "State_Abbr": "ME",
                "municipality": "Total Returned & Accepted: 316580",
                "county_code": "",
                "county_fips_2022": None,
                "party": "",
                "ballot_status": "",
                "ballot_count": 1,
            },
            {
                "Year": 2026,
                "State_Abbr": "ME",
                "municipality": "total number of records: 325586",
                "county_code": "",
                "county_fips_2022": None,
                "party": "",
                "ballot_status": "",
                "ballot_count": 1,
            },
        ]
    )
    cleaned = direct_em_me.clean_me_absentee_summary_frame(
        raw_summary, town_to_county=town_to_county
    )
    assert len(cleaned) == 5
    assert not cleaned["municipality"].str.lower().str.startswith("total").any()
    by_muni = cleaned.set_index("municipality")
    assert by_muni.loc["Auburn", "county_fips_2022"] == "23001"
    assert by_muni.loc["Portland", "county_fips_2022"] == "23005"
    assert by_muni.loc["Cross Lake Twp (T17 R5)", "county_fips_2022"] == "23003"
    assert by_muni.loc["Saint Agatha", "county_fips_2022"] == "23003"
    assert pd.isna(by_muni.loc["UOCAVA", "county_fips_2022"])

    # Without town_to_county, district codes '1'..'7' MUST remain null (never mapped to counties).
    cleaned_no_map = direct_em_me.clean_me_absentee_summary_frame(raw_summary)
    assert len(cleaned_no_map) == 5
    assert cleaned_no_map["county_fips_2022"].isna().all()

    # 2. Stream builder drops Total footers at ingest time and maps towns via town_to_county.
    ab_txt = (
        "RES MUNICIPALITY|DES|Voter Record #|Last Name|Res Address|P|IB|W-P|CG|SS|SR|DA|CC|"
        "Ballot Type|Req Type|Req Date|Issued Type|Issued Date|Rec Type|Rec Date|Rec Time|"
        "DUP|Status|CH|REJ\n"
        "Auburn||V1|DOE|1 MAIN|D|||||||1|REG|MAIL|10/01/2026|MAIL|"
        "10/05/2026|MAIL|10/15/2026|12:00|N|ACC|N|\n"
        "Portland||V2|ROE|2 ELM|R|||||||3|REG|MAIL|10/01/2026|MAIL|"
        "10/05/2026|MAIL|10/16/2026|12:00|N|REJ|N|NO SIG\n"
        "Total Issued: 325586||||||||||||||||||||||||\n"
        "Total Returned & Accepted: 316580||||||||||||||||||||||||\n"
    )
    ab_file = tmp_path / "me_ab_with_footers.txt"
    ab_file.write_text(ab_txt, encoding="utf-8")
    agg_df, raw_rows = direct_em_me.stream_aggregate_me_absentee_file(
        ab_file, year=2026, town_to_county=town_to_county
    )
    assert raw_rows == 2
    assert len(agg_df) == 2
    assert set(agg_df["municipality"].tolist()) == {"Auburn", "Portland"}
    assert set(agg_df["county_fips_2022"].tolist()) == {"23001", "23005"}
