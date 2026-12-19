"""Offline unit tests for Wave 3 South & West state_admin connectors (11 modules, 13 states)."""

from __future__ import annotations

import io
import json
import os
from pathlib import Path
import struct
from typing import Any
import zipfile

import httpx
import pandas as pd
import pytest

from companions.common import verify_parquet_receipt
from companions.odcs import assert_odcs_arrow_parity, build_odcs_contract_from_parquet
from companions.state_admin import (
    direct_sw_ak,
    direct_sw_ar,
    direct_sw_az,
    direct_sw_ga_local,
    direct_sw_hi,
    direct_sw_ia,
    direct_sw_id,
    direct_sw_ks,
    direct_sw_ms,
    direct_sw_mt_nm,
    direct_sw_ne_wy,
)

ALL_MODULES = (
    direct_sw_ak,
    direct_sw_ar,
    direct_sw_az,
    direct_sw_ga_local,
    direct_sw_hi,
    direct_sw_ia,
    direct_sw_id,
    direct_sw_ks,
    direct_sw_ms,
    direct_sw_mt_nm,
    direct_sw_ne_wy,
)


def _assert_artifact_valid(
    pq_path: Path,
    odcs_path: Path,
    spec: Any,
    *,
    expected_tier: str,
) -> pd.DataFrame:
    """Verify Parquet receipt, Tier directory isolation, and 100% ODCS Arrow parity."""
    assert pq_path.is_file()
    assert odcs_path.is_file()
    expected_bucket = "companions_local" if expected_tier == "C" else "companions"
    assert f"/{expected_bucket}/" in pq_path.as_posix()
    receipt = verify_parquet_receipt(pq_path)
    assert receipt["tier"] == expected_tier
    loaded_odcs = json.loads(odcs_path.read_text(encoding="utf-8"))
    assert_odcs_arrow_parity(pq_path, loaded_odcs)
    fresh_odcs = build_odcs_contract_from_parquet(pq_path, spec)
    assert_odcs_arrow_parity(pq_path, fresh_odcs)
    return pd.read_parquet(pq_path)


def _make_xlsx_bytes(sheets: dict[str, pd.DataFrame], *, header: bool = True) -> bytes:
    buf = io.BytesIO()
    with pd.ExcelWriter(buf, engine="openpyxl") as writer:
        for name, df in sheets.items():
            df.to_excel(writer, sheet_name=name, index=False, header=header)
    return buf.getvalue()


def _make_zip_bytes(members: dict[str, bytes]) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for name, payload in members.items():
            zf.writestr(name, payload)
    return buf.getvalue()


def _make_dbf_bytes(fields: list[tuple[str, str, int]], rows: list[dict[str, str]]) -> bytes:
    """Construct a valid minimal dBASE III binary table for stdlib DBF parser testing."""
    num_rec = len(rows)
    hdr_len = 32 + 32 * len(fields) + 1
    rec_len = 1 + sum(flen for _, _, flen in fields)
    header = bytearray(32)
    header[0] = 0x03
    struct.pack_into("<IHH", header, 4, num_rec, hdr_len, rec_len)
    body = bytearray(header)
    for fname, ftype, flen in fields:
        fdesc = bytearray(32)
        raw_name = fname.encode("ascii")[:11]
        fdesc[: len(raw_name)] = raw_name
        fdesc[11] = ord(ftype)
        fdesc[16] = flen
        body.extend(fdesc)
    body.append(0x0D)
    for row in rows:
        body.append(0x20)  # active record marker
        for fname, _, flen in fields:
            val = str(row.get(fname, "")).encode("latin-1")[:flen].ljust(flen, b" ")
            body.extend(val)
    body.append(0x1A)
    return bytes(body)


def test_all_11_modules_expose_dataset_specs() -> None:
    """Every Wave 3 direct_sw module exports non-empty `DATASET_SPECS`."""
    for mod in ALL_MODULES:
        assert isinstance(mod.DATASET_SPECS, dict) and mod.DATASET_SPECS
        for key, spec in mod.DATASET_SPECS.items():
            assert spec.table_name == key
            assert spec.tier in {"A", "C"}


def test_ak_direct_trailing_comma_and_gis_offline(tmp_path: Path) -> None:
    """AK parses 2024G/2026G trailing-comma CSVs + GIS MapServer/4 + fail-closed offline."""
    csv_header = (
        "Precinct_name,Reporting_flag,Pct_Id,Pct_seq_nbr,Reg_voters,Aggregation_ID,"
        "Contest_Id,Contest_seq_nbr,Contest_title,Contest_party_name,Selectable_Options,"
        "Candidate_State_ID,candidate_id,candidate_name,Candidate_Type,cand_seq_nbr,Party_Code,"
        "total_ballots,total_votes,total_under_votes,total_over_votes,"
        "Election Day_ballots,Election Day_votes,Election Day_under_votes,Election Day_over_votes,"
        "Absentee_ballots,Absentee_votes,Absentee_under_votes,Absentee_over_votes,"
        "Early Voting_ballots,Early Voting_votes,Early Voting_under_votes,Early Voting_over_votes,"
        "Question_ballots,Question_votes,Question_under_votes,Question_over_votes,"
        "Remote_ballots,Remote_votes,Remote_under_votes,Remote_over_votes,\r\n"
    )
    row_24 = (
        '"01-600 Ketchikan No. 1",0,"01-600",1,2301,"",4,4,"U.S. President","",1,"",'
        '542,"Harris/Walz",C,1,"DEM",561,269,7,0,500,240,6,0,40,20,1,0,15,6,0,0,4,2,0,0,2,1,0,0,\r\n'
    )
    row_26 = (
        '"08-035 Bear Creek",0,"08-035",2,1100,"",6,5,"U.S. Senator","",1,"",'
        '525,"Peltola, Mary",C,2,"DEM",491,263,7,1,400,200,5,1,50,40,1,0,'
        "30,20,1,0,11,3,0,0,0,0,0,0,\r\n"
    )
    gis_payload = {
        "features": [
            {
                "attributes": {
                    "OBJECTID": 1,
                    "Precinct_Name": "08-035 Bear Creek",
                    "HouseDistrict": 8,
                    "SenateDistrict": "D",
                    "ElectionRegion": 5,
                    "AsOfDate": 1653379200000,
                }
            }
        ],
        "exceededTransferLimit": False,
    }

    def handler(req: httpx.Request) -> httpx.Response:
        url = str(req.url)
        if "24GENR" in url:
            return httpx.Response(200, text=csv_header + row_24)
        if "26GENR" in url:
            return httpx.Response(200, text=csv_header + row_26)
        if "MapServer/4/query" in url:
            return httpx.Response(200, json=gis_payload)
        return httpx.Response(404)

    with pytest.raises(FileNotFoundError):
        direct_sw_ak.build_ak_direct(tmp_path / "empty", offline=True)

    res = direct_sw_ak.build_ak_direct(tmp_path, transport=httpx.MockTransport(handler))
    df_res = _assert_artifact_valid(
        res.results_parquet,
        res.results_odcs,
        direct_sw_ak.DATASET_SPECS["ak_precinct_results"],
        expected_tier="A",
    )
    assert len(df_res) == 2
    assert set(df_res["State_Abbr"].tolist()) == {"AK"}
    assert df_res.loc[df_res["Year"] == 2026, "house_district"].iloc[0] == 8
    assert df_res.loc[df_res["Year"] == 2024, "remote_votes"].iloc[0] == 1

    assert res.gis_parquet and res.gis_odcs
    df_gis = _assert_artifact_valid(
        res.gis_parquet,
        res.gis_odcs,
        direct_sw_ak.DATASET_SPECS["ak_gis_precincts"],
        expected_tier="A",
    )
    assert df_gis["pct_id"].iloc[0] == "08-035"

    # Re-run strictly offline from cached raw files (zero HTTP)
    res_off = direct_sw_ak.build_ak_direct(tmp_path, offline=True)
    assert res_off.row_counts == res.row_counts


def test_ar_direct_maxrec_200_and_archive_catalog(tmp_path: Path) -> None:
    """AR paginates GIS at page_size=200, parses 2024G XLSX + summary.csv + 34+ link index."""
    xlsx_bytes = _make_xlsx_bytes(
        {
            "Sheet1": pd.DataFrame(
                {
                    "county": ["ARKANSAS", "ST. FRANCIS"],
                    "precinct": ["MCFALL", "FORREST CITY 1"],
                    "contest": ["U.S. President", "U.S. President"],
                    "choice": ["Candidate A", "Candidate B"],
                    "party": ["DEM", "REP"],
                    "Election Day": [10, 20],
                    "Early Vote": [30, 40],
                    "Absentee": [5, 6],
                    "Provisional": [1, 0],
                    "total votes": [46, 66],
                }
            )
        }
    )
    summary_csv = (
        '"line number","contest name","choice name","party name","total votes",'
        '"percent of votes","registered voters","ballots cast","num County total",'
        '"num County rptg","over votes","under votes"\r\n'
        '1,"State Rep Dist 88","Isaac Foley","REP",505,42.19,49394,1309,1,1,"0","5"\r\n'
    )
    index_html = (
        "<html><body>"
        '<a href="/uploads/elections/2024_General_Election.xlsx">CSV</a>'
        '<a href="http://www.sos.arkansas.gov/uploads/elections/summary.csv">Summary</a>'
        '<a href="/uploads/elections/1992_general.zip">1992</a>'
        "</body></html>"
    )
    seen_page_sizes: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        url = str(req.url)
        if url.endswith(".xlsx"):
            return httpx.Response(200, content=xlsx_bytes)
        if url.endswith("summary.csv"):
            return httpx.Response(200, text=summary_csv)
        if "election-results" in url:
            return httpx.Response(200, text=index_html)
        if "FeatureServer/11/query" in url:
            seen_page_sizes.append(req.url.params.get("resultRecordCount", ""))
            offset = int(req.url.params.get("resultOffset", "0"))
            if offset == 0:
                return httpx.Response(
                    200,
                    json={
                        "features": [
                            {
                                "attributes": {
                                    "objectid": 1,
                                    "state_fips": "05",
                                    "county_fips": "067",
                                    "county_name": "Jackson",
                                    "precinct": "Precinct 03",
                                    "precinct_code_1": "Precinct 03",
                                    "vtdst10": "GRDCIT",
                                    "vtdst20": "000015",
                                    "vtdst30": "000003",
                                    "edit_date": "20250707",
                                    "acres": 100.5,
                                }
                            }
                        ],
                        "exceededTransferLimit": True,
                    },
                )
            return httpx.Response(
                200,
                json={
                    "features": [
                        {
                            "attributes": {
                                "objectid": 2,
                                "state_fips": "05",
                                "county_fips": "027",
                                "county_name": "Columbia",
                                "precinct": "Emerson City",
                                "precinct_code_1": "Emerson City",
                                "vtdst10": "EMRSCY",
                                "vtdst20": "000012",
                                "vtdst30": None,
                                "edit_date": None,
                                "acres": 634.9,
                            }
                        }
                    ],
                    "exceededTransferLimit": False,
                },
            )
        return httpx.Response(404)

    with pytest.raises(FileNotFoundError):
        direct_sw_ar.build_ar_direct(tmp_path / "empty", offline=True)

    res = direct_sw_ar.build_ar_direct(tmp_path, transport=httpx.MockTransport(handler))
    assert seen_page_sizes == ["200", "200"]

    df_res = _assert_artifact_valid(
        res.results_parquet,
        res.results_odcs,
        direct_sw_ar.DATASET_SPECS["ar_precinct_results"],
        expected_tier="A",
    )
    assert df_res["county_fips_2022"].tolist() == ["05001", "05123"]
    assert res.summary_parquet and res.summary_odcs
    df_sum = _assert_artifact_valid(
        res.summary_parquet,
        res.summary_odcs,
        direct_sw_ar.DATASET_SPECS["ar_summary_results"],
        expected_tier="A",
    )
    assert df_sum["under_votes"].iloc[0] == 5

    assert res.catalog_parquet and res.catalog_odcs
    df_cat = _assert_artifact_valid(
        res.catalog_parquet,
        res.catalog_odcs,
        direct_sw_ar.DATASET_SPECS["ar_archive_catalog"],
        expected_tier="A",
    )
    assert len(df_cat) == 3

    assert res.gis_parquet and res.gis_odcs
    df_gis = _assert_artifact_valid(
        res.gis_parquet,
        res.gis_odcs,
        direct_sw_ar.DATASET_SPECS["ar_gis_precincts"],
        expected_tier="A",
    )
    assert df_gis["county_fips_2022"].tolist() == ["05067", "05027"]
    assert pd.isna(df_gis["vtdst30"].iloc[1])


def test_az_vr_local_tier_c_15_counties(tmp_path: Path) -> None:
    """AZ Tier C parses sparse multi-section Active/Inactive VR CSVs with 15-county FIPS."""
    harvest_dir = tmp_path / "az_harvest"
    harvest_dir.mkdir()
    sample_csv = "\n".join(
        [
            "STATE OF ARIZONA REGISTRATION REPORT,,,,,,,,,,,,,,,,,,,,,,",
            '"2026 General Election - November 03, 2026",,,,,,,,,,,,,,,,,,,,,,',
            "Active,,,,,,,,,,,,,,,,,,,,,,",
            "County,Precincts,,Date/Period,,,Democratic,,,Green,Libertarian,"
            "No Labels,,Republican,,Other,,Total,,,,,",
            'Apache,44,,APR 2026,,,"27,125",,,51,245,409,,"12,425",,"14,659",,"54,914",,,,,',
            ',44,,GE 2026,,,"26,498",,,56,247,456,,"12,073",,"13,965",,"53,295",,,,,',
            'La Paz,11,,GE 2026,,,"1,854",,,15,69,187,,"5,435",,"3,778",,"11,338",,,,,',
            'Totals:,"1,762",,GE 2026,,,"28,352",,,71,316,643,,"17,508",,"17,743",,"64,633",,,,,',
            "Active,,,,,,,,,,,,,,,,,,,,,,",
            "District,,,,Precincts,Democratic,,,Green,,Libertarian,,"
            "No Labels,,Republican,,Other,,Total,,,,",
            "Congressional District 1,,,,,,,,,,,,,,,,,,,,,,",
            'Total:,,,,210,"139,103",,,531,,"3,494",,"4,866",,"194,351",,"174,687",,"517,032",,,,',
            "Inactive,,,,,,,,,,,,,,,,,,,,,,",
            "County,Precincts,,Date/Period,,,Democratic,,,Green,Libertarian,"
            "No Labels,,Republican,,Other,,Total,,,,,",
            'Yuma,47,,GE 2026,,,"2,908",,,8,93,115,,"3,461",,"6,887",,"13,472",,,,,',
        ]
    )
    (harvest_dir / "State-Voter-Registration-November-2026.csv").write_text(
        sample_csv, encoding="utf-8"
    )

    with pytest.raises(FileNotFoundError):
        direct_sw_az.build_az_vr_local(tmp_path / "missing_data")

    res = direct_sw_az.build_az_vr_local(tmp_path / "data", local_dir=harvest_dir)
    df_c = _assert_artifact_valid(
        res.county_parquet,
        res.county_odcs,
        direct_sw_az.DATASET_SPECS["az_vr_county"],
        expected_tier="C",
    )
    assert len(df_c) == 4
    assert set(df_c["county_fips_2022"].tolist()) == {"04001", "04012", "04027"}
    assert set(df_c["status"].tolist()) == {"Active", "Inactive"}

    df_d = _assert_artifact_valid(
        res.district_parquet,
        res.district_odcs,
        direct_sw_az.DATASET_SPECS["az_vr_district"],
        expected_tier="C",
    )
    assert len(df_d) == 1
    assert df_d["district_type"].iloc[0] == "Congressional"
    assert df_d["total"].iloc[0] == 517032

    # P1: offline=True verifies & reuses existing receipt-backed Parquets when raw harvest absent
    res_reuse = direct_sw_az.build_az_vr_local(
        tmp_path / "data", local_dir=tmp_path / "deleted_raw", offline=True
    )
    assert res_reuse.row_counts == res.row_counts

    # Tampered receipt fails closed in offline=True mode
    tampered = json.loads(res.county_receipt.read_text(encoding="utf-8"))
    tampered["parquet_sha256"] = "0" * 64
    res.county_receipt.write_text(json.dumps(tampered), encoding="utf-8")
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        direct_sw_az.build_az_vr_local(
            tmp_path / "data", local_dir=tmp_path / "deleted_raw", offline=True
        )


def test_ga_discrepancy_tier_a_and_local_harvests_tier_c(tmp_path: Path) -> None:
    """GA strictly isolates Tier A 0.5% discrepancy ZIP vs Tier C absentee & RLA audit ZIPs."""
    disc_xlsx = _make_xlsx_bytes(
        {
            "Report": pd.DataFrame(
                {
                    "Contest ID": ["SHD98"],
                    "Contest Name": ["State House District 98"],
                    "Party": [None],
                    "ENR Ballots": [9489],
                    "Original CVR Ballots": [9489],
                    "Audit CVR Ballots": [9489],
                    "Mismatches": [1],
                    "Missing Audit CVR": [0],
                    "Missing Original CVR": [0],
                    "Total Discrepancies": [1],
                    "Discrepancy %": [0.000105],
                    "Over 0.5%": ["No"],
                }
            )
        }
    )
    disc_zip = _make_zip_bytes(
        {"Georgia 2026 General Election 0.5% Discrepancy Report.xlsx": disc_xlsx}
    )

    def handler(req: httpx.Request) -> httpx.Response:
        if "0.5_discrepancy_report.zip" in str(req.url):
            return httpx.Response(200, content=disc_zip)
        return httpx.Response(404)

    with pytest.raises(FileNotFoundError):
        direct_sw_ga_local.build_ga_discrepancy_report(tmp_path / "empty", offline=True)

    res_a = direct_sw_ga_local.build_ga_discrepancy_report(
        tmp_path / "data", transport=httpx.MockTransport(handler)
    )
    df_disc = _assert_artifact_valid(
        res_a.parquet_path,
        res_a.odcs_path,
        direct_sw_ga_local.DATASET_SPECS["ga_05_discrepancy_report"],
        expected_tier="A",
    )
    assert len(df_disc) == 1
    assert (
        df_disc["over_0_5_pct"].iloc[0] is False or bool(df_disc["over_0_5_pct"].iloc[0]) is False
    )

    # Tier C local harvests: absentee summary + RLA audit ZIPs
    abs_csv = tmp_path / "ga_absentee_2026g_county_summary.csv"
    abs_csv.write_text(
        "county,application_status,ballot_status,status_reason,ballot_style,"
        "ballot_assisted,challenged_provisional,id_required,party,voter_count\n"
        ",A,A,APPLICATION ACCEPTED,EARLY IN-PERSON,NO,NO,NO,,1\n"
        "APPLING,A,A,APPLICATION ACCEPTED,EARLY IN-PERSON,NO,NO,NO,,3576\n"
        "BENHILL,A,A,APPLICATION ACCEPTED,EARLY IN-PERSON,NO,NO,NO,,10\n"
        "JEFFDAVIS,A,A,APPLICATION ACCEPTED,EARLY IN-PERSON,NO,NO,NO,,5\n"
        "DEKALB,A,R,REJECTED - LATE,ABSENTEE BY MAIL,NO,NO,NO,,42\n",
        encoding="utf-8",
    )
    aud_dir = tmp_path / "ga_audits"
    aud_dir.mkdir()
    comp_xlsx = _make_xlsx_bytes(
        {
            "Report": pd.DataFrame(
                {
                    "County": ["Appling County", "DeKalb County"],
                    "ContestId": ["1", "1"],
                    "ContestName": ["US Senate", "US Senate"],
                    "DetailId": ["2:NP", "3:NP"],
                    "DetailName": ["\xa0Mike Collins", "\xa0Jon Ossoff"],
                    "OriginalCount": [4628, 1000],
                    "AuditCount": [4629, 1000],
                    "Difference": [1, 0],
                }
            )
        }
    )
    (
        aud_dir
        / "georgia_2026_general_election_contest_results_comparison_with_county_breakout.zip"
    ).write_bytes(_make_zip_bytes({"comp.xlsx": comp_xlsx}))
    (aud_dir / "georgia_2026_general_election_0.5_discrepancy_report.zip").write_bytes(disc_zip)

    res_c = direct_sw_ga_local.build_ga_local_harvests(
        tmp_path / "data", absentee_csv=abs_csv, audits_dir=aud_dir
    )
    assert res_c.absentee_parquet and res_c.absentee_odcs
    df_abs = _assert_artifact_valid(
        res_c.absentee_parquet,
        res_c.absentee_odcs,
        direct_sw_ga_local.DATASET_SPECS["ga_absentee_2026g_county_summary"],
        expected_tier="C",
    )
    assert int(df_abs["voter_count"].sum()) == 3634
    assert set(df_abs["county_fips_2022"].dropna().tolist()) == {"13001", "13017", "13089", "13161"}

    assert res_c.audits_parquet and res_c.audits_odcs
    df_aud = _assert_artifact_valid(
        res_c.audits_parquet,
        res_c.audits_odcs,
        direct_sw_ga_local.DATASET_SPECS["ga_rla_audit_comparisons"],
        expected_tier="C",
    )
    assert len(df_aud) == 2
    assert df_aud["detail_name"].iloc[0] == "Mike Collins"
    assert df_aud["county_fips_2022"].tolist() == ["13001", "13089"]

    # P1: offline=True verifies & reuses existing Tier C Parquets when raw harvest files absent
    res_c_reuse = direct_sw_ga_local.build_ga_local_harvests(
        tmp_path / "data",
        absentee_csv=tmp_path / "missing_abs.csv",
        audits_dir=tmp_path / "missing_audits",
        offline=True,
    )
    assert res_c_reuse.row_counts == res_c.row_counts

    # Tampered receipt fails closed
    assert res_c.absentee_receipt is not None
    tampered_ga = json.loads(res_c.absentee_receipt.read_text(encoding="utf-8"))
    tampered_ga["parquet_sha256"] = "f" * 64
    res_c.absentee_receipt.write_text(json.dumps(tampered_ga), encoding="utf-8")
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        direct_sw_ga_local.build_ga_local_harvests(
            tmp_path / "data",
            absentee_csv=tmp_path / "missing_abs.csv",
            audits_dir=tmp_path / "missing_audits",
            offline=True,
        )


def test_hi_2024g_utf16_comma_and_2026g_utf8_tab_multiline(tmp_path: Path) -> None:
    """HI handles BOTH 2024G UTF-16 LE comma AND 2026G UTF-8 tab multiline + PowerQuery banner."""
    # Stray tab in banner must NOT fool comma-delimited 2024G header detection
    sum_24 = (
        "Format#1\tNOTE\r\n"
        "#Contest ID,Contest Title,Contest Seq Nbr,Contest Type,Contest Party,"
        "Mail Blank Votes,In-Person Blank Votes,Mail Over Votes,In-Person Over Votes,"
        "Mail Invalid Votes,In-Person Invalid Votes,Registered Voters,Total Precincts,"
        "Counted Precincts,Candidate ID,Candidate Name,Candidate Seq Nbr,Candidate Party,"
        "Mail Votes,In-Person Votes,Total Votes\r\n"
        '"283","President and Vice President","1","OF",,"4882","128","498","27","0","0",'
        '"860868","497","497","1","(D) HARRIS, Kamala D. \r\nFor PRESIDENT\r\nWALZ, Tim \r\n'
        'For VICE PRESIDENT","2",,"300312","12732","313044",\r\n'
    ).encode("utf-16")
    med_24 = (
        "Format#1\r\n"
        '#"Precinct_Name","Split_Name","precinct_splitId","Reg_voters","Ballots","Reporting",'
        '"Contest_id","Contest_title","Contest_party","Choice_id","Candidate_name",'
        '"Choice_party","Candidate_Type","Mail votes","In-Person votes"\r\n'
        '"01-01",,"1","6628","4074","1","283","President and Vice President",,"1",'
        '"(D) HARRIS, Kamala D.\r\nFor PRESIDENT\r\nWALZ, Tim\r\n'
        'For VICE PRESIDENT",,"C","2748","0",\r\n'
    ).encode("utf-16")

    sum_26 = (
        "#FormatVersion 1\t\t\t\t\t\t\t\t\t\t\t\t\t\t\t\t\t\t\t\t\r\n"
        "#Contest ID\tContest Title\tContest Seq Nbr\tContest Type\tContest Party\t"
        "Mail Blank Votes\tIn-Person Blank Votes\tMail Over Votes\tIn-Person Over Votes\t"
        "Mail Invalid Votes\tIn-Person Invalid Votes\tRegistered Voters\tTotal Precincts\t"
        "Counted Precincts\tCandidate ID\tCandidate Name\tCandidate Seq Nbr\tCandidate Party\t"
        "Mail Votes\tIn-Person Votes\tTotal Votes\r\n"
        "43\tGovernor and Lieutenant Governor\t3\tOF\t\t6941\t263\t494\t27\t0\t0\t"
        '853399\t494\t247\t2\t"(D) GREEN, Josh\r\nFor GOVERNOR\r\nLUKE, Sylvia\r\n'
        'For LIEUTENANT GOVERNOR"\t2\t\t250000\t5000\t255000\r\n'
    ).encode("utf-8")
    med_26 = (
        "Column1\tColumn2\tColumn3\tColumn4\tColumn5\tColumn6\tColumn7\tColumn8\t"
        "Column9\tColumn10\tColumn11\tColumn12\tColumn13\tColumn14\tColumn15\tColumn16\r\n"
        "#FormatVersion 1\t\t\t\t\t\t\t\t\t\t\t\t\t\t\t\r\n"
        '"#""Precinct_Name"""\tSplit_Name\tprecinct_splitId\tReg_voters\tBallots\tReporting\t'
        "Contest_id\tContest_title\tContest_party\tChoice_id\tCandidate_name\tChoice_party\t"
        "Candidate_Type\tMail votes\tIn-Person votes\t\r\n"
        "01-01\t\t1\t6555\t3046\t1\t43\tGovernor and Lieutenant Governor\t\t2\t"
        '"(D) GREEN, Josh\r\nFor GOVERNOR\r\nLUKE, Sylvia\r\n'
        'For LIEUTENANT GOVERNOR"\t\tC\t2185\t0\t\r\n'
    ).encode("utf-8")

    gis_payload = {
        "features": [
            {
                "attributes": {
                    "objectid": 1,
                    "dp": "01-01",
                    "dpnum": "101",
                    "dptype": "Regular",
                    "county": "OAHU",
                    "us_house": "2",
                    "state_house": "1",
                    "state_senate": "1",
                    "county_council": "1",
                }
            }
        ],
        "exceededTransferLimit": False,
    }

    def handler(req: httpx.Request) -> httpx.Response:
        url = str(req.url)
        if "2024/General/summary.txt" in url:
            return httpx.Response(200, content=sum_24)
        if "2024/General/media.txt" in url:
            return httpx.Response(200, content=med_24)
        if "2026%20General/summary.txt" in url or "2026 General/summary.txt" in url:
            return httpx.Response(200, content=sum_26)
        if "2026%20General/media.txt" in url or "2026 General/media.txt" in url:
            return httpx.Response(200, content=med_26)
        if "AdminBnd/MapServer/13/query" in url:
            return httpx.Response(200, json=gis_payload)
        return httpx.Response(404)

    with pytest.raises(FileNotFoundError):
        direct_sw_hi.build_hi_direct(tmp_path / "empty", offline=True)

    res = direct_sw_hi.build_hi_direct(tmp_path, transport=httpx.MockTransport(handler))
    df_sum = _assert_artifact_valid(
        res.summary_parquet,
        res.summary_odcs,
        direct_sw_hi.DATASET_SPECS["hi_summary_residual_votes"],
        expected_tier="A",
    )
    assert sorted(df_sum["Year"].tolist()) == [2024, 2026]
    assert (
        "HARRIS, Kamala D. For PRESIDENT WALZ, Tim For VICE PRESIDENT"
        in df_sum.loc[df_sum["Year"] == 2024, "candidate_name"].iloc[0]
    )
    assert df_sum.loc[df_sum["Year"] == 2026, "residual_votes"].iloc[0] == (6941 + 263 + 494 + 27)
    assert df_sum["residual_vote_rate"].notna().all()

    assert res.media_parquet and res.media_odcs
    df_med = _assert_artifact_valid(
        res.media_parquet,
        res.media_odcs,
        direct_sw_hi.DATASET_SPECS["hi_precinct_media_results"],
        expected_tier="A",
    )
    assert len(df_med) == 2
    assert set(df_med["county_fips_2022"].tolist()) == {"15003"}


def test_ia_idh_tier_a_and_nvra_4_agencies_tier_c(tmp_path: Path) -> None:
    """IA harmonizes 1013/1014 ZIP-CSVs in Tier A and parses all 4 NVRA agency XLSXs in Tier C."""
    zip_1013 = _make_zip_bytes(
        {
            "1013.csv": (
                "record_id,report_date,county_fips_code,county,dem_active,rep_active,lib_active,"
                "other_active,no_party_active,total_active,dem_inactive,rep_inactive,lib_inactive,"
                "other_inactive,no_party_inactive,total_inactive,grand_total\n"
                "19001-202612,2026-12-01,19001,Adair,1412,2190,10,5,1874,5491,59,65,1,0,127,252,5743\n"
            ).encode("utf-8")
        }
    )
    zip_1014 = _make_zip_bytes(
        {
            "1014.csv": (
                "record_id,report_date,state_house_district,democratic_active,republican_active,"
                "lib_active,no_party_active,other_active,total_active,democratic_inactive,"
                "republican_inactive,lib_inactive,no_party_inactive,other_inactive,"
                "total_inactive,grand_total\n"
                "SHD001-202612,2026-12-01,State Representative District 001,4054,3294,,3650,101,"
                "11099,1163,668,,1823,49,3703,14802\n"
            ).encode("utf-8")
        }
    )

    def handler(req: httpx.Request) -> httpx.Response:
        if "/1013/" in str(req.url):
            return httpx.Response(200, content=zip_1013)
        if "/1014/" in str(req.url):
            return httpx.Response(200, content=zip_1014)
        return httpx.Response(404)

    with pytest.raises(FileNotFoundError):
        direct_sw_ia.build_ia_idh_vr(tmp_path / "empty", offline=True)

    res_a = direct_sw_ia.build_ia_idh_vr(tmp_path / "data", transport=httpx.MockTransport(handler))
    df_c = _assert_artifact_valid(
        res_a.county_parquet,
        res_a.county_odcs,
        direct_sw_ia.DATASET_SPECS["ia_idh_county_vr"],
        expected_tier="A",
    )
    assert df_c["county_fips_2022"].iloc[0] == "19001"
    assert df_c["dem_active"].iloc[0] == 1412

    assert res_a.house_parquet and res_a.house_odcs
    df_h = _assert_artifact_valid(
        res_a.house_parquet,
        res_a.house_odcs,
        direct_sw_ia.DATASET_SPECS["ia_idh_house_vr"],
        expected_tier="A",
    )
    assert df_h["dem_active"].iloc[0] == 4054
    assert df_h["rep_active"].iloc[0] == 3294

    # Tier C NVRA 4 agency workbooks (testing layout shifts + NBSP + sheet typos!)
    nvra_dir = tmp_path / "ia_nvra"
    nvra_dir.mkdir()
    (nvra_dir / "dhs_nvra.xlsx").write_bytes(
        _make_xlsx_bytes(
            {
                "Feburary 2018": pd.DataFrame(
                    [
                        [
                            None,
                            "County Name",
                            "Total Yes",
                            "Total No",
                            "Total Blank",
                            "Sent to Auditor",
                        ],
                        [None, "Adair", 2, 14, 1, None],
                        [None, "O'Brien", 5, 20, 0, None],
                    ]
                ),
                "November 2026": pd.DataFrame(
                    [
                        ["County Name", "Total Yes", "Total No", "Total Blank", "Sent to Auditor"],
                        ["Polk", 40, 100, 10, 40],
                    ]
                ),
            },
            header=False,
        )
    )
    (nvra_dir / "vocrehab_nvra.xlsx").write_bytes(
        _make_xlsx_bytes(
            {
                "Sumary March 2023": pd.DataFrame(
                    [
                        [None, "AreaOffice", None, "No", "Yes", "Grand Total"],
                        [None, "BUR", 1, 18, 2, 21],
                        [None, "Grand Total", 1, 18, 2, 21],
                    ]
                )
            },
            header=False,
        )
    )
    (nvra_dir / "blind_nvra.xlsx").write_bytes(
        _make_xlsx_bytes(
            {
                "January 2016": pd.DataFrame(
                    [
                        ["Dept of the Blind", None],
                        ["Completed", 2],
                        ["Declined", 40],
                        ["No info", 2],
                    ]
                ),
                "November 2026": pd.DataFrame(
                    [
                        ["2026-11-01"],
                        ["Declined\xa0\xa038"],
                        ["Completed\xa0 2"],
                        ["No information:\xa0 none"],
                    ]
                ),
            },
            header=False,
        )
    )
    (nvra_dir / "wic_nvra.xlsx").write_bytes(
        _make_xlsx_bytes(
            {
                "November 2026": pd.DataFrame(
                    [
                        [
                            "TIMEFRAME",
                            "Agency",
                            "Registered_yes",
                            "Registered_no",
                            "Form_yes",
                            "Form_no",
                        ],
                        ["11/01/2026 - 11/30/2026", "Broadlawns", 441, 573, 26, 988],
                    ]
                )
            },
            header=False,
        )
    )

    res_c = direct_sw_ia.build_ia_nvra_local(tmp_path / "data", local_dir=nvra_dir)
    df_nvra = _assert_artifact_valid(
        res_c.parquet_path,
        res_c.odcs_path,
        direct_sw_ia.DATASET_SPECS["ia_nvra_agency_reports"],
        expected_tier="C",
    )
    assert set(df_nvra["agency"].tolist()) == {"DHS", "VOCREHAB", "BLIND", "WIC"}
    dhs_fips = set(df_nvra.loc[df_nvra["agency"] == "DHS", "county_fips_2022"].tolist())
    assert dhs_fips == {"19001", "19141", "19153"}
    blind_26 = df_nvra[(df_nvra["agency"] == "BLIND") & (df_nvra["Year"] == 2026)]
    assert blind_26["form_yes"].iloc[0] == 2 and blind_26["form_no"].iloc[0] == 38

    # P1: offline=True verifies & reuses existing Tier C Parquet when raw NVRA dir absent
    res_ia_reuse = direct_sw_ia.build_ia_nvra_local(
        tmp_path / "data", local_dir=tmp_path / "missing_nvra", offline=True
    )
    assert res_ia_reuse.row_count == res_c.row_count

    # Tampered receipt fails closed
    tampered_ia = json.loads(res_c.receipt_path.read_text(encoding="utf-8"))
    tampered_ia["parquet_sha256"] = "a" * 64
    res_c.receipt_path.write_text(json.dumps(tampered_ia), encoding="utf-8")
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        direct_sw_ia.build_ia_nvra_local(
            tmp_path / "data", local_dir=tmp_path / "missing_nvra", offline=True
        )


def test_id_direct_padded_commas_and_offline(tmp_path: Path) -> None:
    """ID strips quoted comma- and space-padded integers and resolves 44-county FIPS."""
    csv_txt = (
        "County,CON,DEM,LIB,REP,UNA,Total\r\n"
        'ADA, 854 ," 57,616 "," 3,719 "," 163,019 "," 94,024 "," 319,232 "\r\n'
        'NEZ PERCE, 40 ," 4,100 ", 120 ," 12,000 "," 6,000 "," 22,260 "\r\n'
        'Total, 894 ," 61,716 "," 3,839 "," 175,019 "," 100,024 "," 341,492 "\r\n'
    )

    def handler(req: httpx.Request) -> httpx.Response:
        if "202612_CountyTotals.csv" in str(req.url):
            return httpx.Response(200, text=csv_txt)
        return httpx.Response(404)

    with pytest.raises(FileNotFoundError):
        direct_sw_id.build_id_direct(tmp_path / "empty", offline=True)

    res = direct_sw_id.build_id_direct(tmp_path, transport=httpx.MockTransport(handler))
    df = _assert_artifact_valid(
        res.parquet_path,
        res.odcs_path,
        direct_sw_id.DATASET_SPECS["id_county_vr_totals"],
        expected_tier="A",
    )
    assert len(df) == 2
    assert df["county_fips_2022"].tolist() == ["16001", "16069"]
    assert df["dem_voters"].iloc[0] == 57616
    assert df["total_voters"].iloc[0] == 319232


def test_ks_direct_4_wide_county_tabs_redacted_and_inactive(tmp_path: Path) -> None:
    """KS parses Sheet 0 + JOHNSON/SEDGWICK/SHAWNEE/WYANDOTTE tabs, REDACTED cells, & inactive %."""
    sheet0 = pd.DataFrame(
        [
            ["County", "Precinct", "Race", "Candidate", "Party", "Votes", "VTD"],
            [
                "Allen",
                "Carlyle Township",
                "United States Senate",
                "Hamilton, Adam",
                "Democratic",
                38,
                "000010",
            ],
            [
                "Allen",
                "Carlyle Township",
                "United States Senate",
                "Marshall, Roger",
                "Republican",
                97,
                "000010",
            ],
        ]
    )
    johnson = pd.DataFrame(
        [
            ["PRECINCT CODE", "PRECINCT NAME", "US Senate", "US Senate"],
            [None, None, "Adam Hamilton", "Roger Marshall"],
            ["1", "Aubry Township Precinct 01", 100, 67],
            ["5", "Aubry Township Precinct 05", "REDACTED", "REDACTED"],
            ["ZZZ", "COUNTY TOTALS", 190770, 105697],
        ]
    )
    sedgwick = pd.DataFrame(
        [
            ["PRECINCT CODE", "PRECINCT NAME", "United States Senate", "United States Senate"],
            [None, None, "DEM Adam Hamilton", "REP Roger Marshall"],
            ["1", "101", 12, 3],
            ["ZZZ", "COUNTY TOTALS", 98698, 83650],
        ]
    )
    shawnee = pd.DataFrame(
        [
            ["PRECINCT CODE", "PRECINCT NAME", "For United States Senator"],
            [None, None, "DEM Adam Hamilton"],
            ["1", "1 East Rossville", 170],
            ["2", "2 West Rossville", "redacted per KSA 25-2701(a)(2)"],
            [None, "COUNTY TOTALS", 40997],
        ]
    )
    wyandotte = pd.DataFrame(
        [
            ["PRECINCT CODE", "PRECINCT NAME", "For United States Senate"],
            [None, None, "Adam Hamilton"],
            ["1", "BS01-01", 323],
            ["ZZZ", "COUNTY TOTALS", 32264],
        ]
    )
    res_xlsx = _make_xlsx_bytes(
        {
            "OfficialPrecinctLevelResults": sheet0,
            "JOHNSON": johnson,
            "SEDGWICK": sedgwick,
            "SHAWNEE": shawnee,
            "WYANDOTTE": wyandotte,
        },
        header=False,
    )
    inact_xlsx = _make_xlsx_bytes(
        {
            "Sheet1": pd.DataFrame(
                [
                    [
                        None,
                        "ALL REGISTERED VOTERS",
                        "INACTIVE VOTERS",
                        "PERCENTAGE OF INACTIVE VOTERS",
                    ],
                    [None, None, None, None],
                    ["Allen", 8757, 551, 0.062921],
                    ["Wyandotte", 91604, 7844, 0.085629],
                    [None, None, None, None],
                    [None, 1975627, 142418, 0.072087],
                ]
            )
        },
        header=False,
    )

    def handler(req: httpx.Request) -> httpx.Response:
        url = str(req.url)
        if "United-States-Senate" in url:
            return httpx.Response(200, content=res_xlsx)
        if "Percentage-of-Inactive" in url:
            return httpx.Response(200, content=inact_xlsx)
        return httpx.Response(404)

    with pytest.raises(FileNotFoundError):
        direct_sw_ks.build_ks_direct(tmp_path / "empty", offline=True)

    res = direct_sw_ks.build_ks_direct(tmp_path, transport=httpx.MockTransport(handler))
    df_res = _assert_artifact_valid(
        res.results_parquet,
        res.results_odcs,
        direct_sw_ks.DATASET_SPECS["ks_precinct_results"],
        expected_tier="A",
    )
    # All 5 counties (Allen + 4 wide metro counties) present; ZERO COUNTY TOTALS rows!
    assert set(df_res["county_fips_2022"].tolist()) == {
        "20001",
        "20091",
        "20173",
        "20177",
        "20209",
    }
    assert not df_res["precinct_name"].fillna("").str.contains("COUNTY TOTALS").any()
    assert res.redacted_cell_count == 3
    red_rows = df_res[df_res["votes_redacted"]]
    assert red_rows["votes"].isna().all()
    sedg_dem = df_res[(df_res["source_tab"] == "SEDGWICK") & (df_res["party"] == "Democratic")]
    assert sedg_dem["candidate_name"].iloc[0] == "Adam Hamilton"

    assert res.inactive_parquet and res.inactive_odcs
    df_in = _assert_artifact_valid(
        res.inactive_parquet,
        res.inactive_odcs,
        direct_sw_ks.DATASET_SPECS["ks_county_inactive_pct"],
        expected_tier="A",
    )
    assert len(df_in) == 2
    assert df_in["county_fips_2022"].tolist() == ["20001", "20209"]


def test_ms_direct_recap_and_maris_objectid_batching(tmp_path: Path) -> None:
    """MS parses 2024 recap CSV and batches MARIS objectIds past supportsPagination=False."""
    recap_csv = (
        '"County","Office","Candidate","Party","County Total","State Total"\r\n'
        '"Adams","United States-President","Harris / Walz ","Democrat","6743","465357"\r\n'
        '"DeSoto","United States-President","Trump / Vance","Republican","50000","700000"\r\n'
        '"Jeff Davis","United States-President","Harris / Walz","Democrat","3000","465357"\r\n'
    )
    post_batches: list[int] = []

    def handler(req: httpx.Request) -> httpx.Response:
        url = str(req.url)
        if "2024ElectionRecapSheets.csv" in url:
            return httpx.Response(200, text=recap_csv)
        if "MS_VotingPrecincts_2020/MapServer/0/query" in url:
            if req.method == "GET" and req.url.params.get("returnIdsOnly") == "true":
                # 502 IDs forces 2 chunked POST batches (500 + 2)
                return httpx.Response(
                    200, json={"objectIdFieldName": "FID", "objectIds": list(range(502))}
                )
            if req.method == "POST":
                body = req.content.decode("utf-8")
                oid_count = body.count("%2C") + 1
                post_batches.append(oid_count)
                fid = 0 if len(post_batches) == 1 else 500
                return httpx.Response(
                    200,
                    json={
                        "features": [
                            {
                                "attributes": {
                                    "FID": fid,
                                    "STATEFP20": "28",
                                    "COUNTYFP20": "017",
                                    "VTDST20": f"000{fid:03d}",
                                    "GEOID20": f"28017000{fid:03d}",
                                    "NAME20": f"Precinct {fid}",
                                    "NAMELSAD20": f"Precinct {fid} VTD",
                                    "ALAND20": 1000,
                                    "AWATER20": 50,
                                    "INTPTLAT20": "+33.89",
                                    "INTPTLON20": "-088.84",
                                }
                            }
                        ]
                    },
                )
        return httpx.Response(404)

    with pytest.raises(FileNotFoundError):
        direct_sw_ms.build_ms_direct(tmp_path / "empty", offline=True)

    res = direct_sw_ms.build_ms_direct(tmp_path, transport=httpx.MockTransport(handler))
    assert post_batches == [500, 2]
    df_rec = _assert_artifact_valid(
        res.recap_parquet,
        res.recap_odcs,
        direct_sw_ms.DATASET_SPECS["ms_2024_recap_results"],
        expected_tier="A",
    )
    assert df_rec["county_fips_2022"].tolist() == ["28001", "28033", "28065"]
    assert res.maris_parquet and res.maris_odcs
    df_m = _assert_artifact_valid(
        res.maris_parquet,
        res.maris_odcs,
        direct_sw_ms.DATASET_SPECS["ms_maris_precincts"],
        expected_tier="A",
    )
    assert len(df_m) == 2
    assert set(df_m["county_fips_2022"].tolist()) == {"28017"}

    # P2: empty/null COUNTYFP20 must map to None, never bogus '28000'
    blank_df = direct_sw_ms.parse_ms_maris_features(
        [
            {"attributes": {"FID": 99, "STATEFP20": "28", "COUNTYFP20": ""}},
            {"attributes": {"FID": 100, "STATEFP20": "28", "COUNTYFP20": None}},
        ]
    )
    assert blank_df["county_fips_2022"].isna().all()


def test_mt_nm_direct_gis_blocklist_dbf_and_realfile(tmp_path: Path) -> None:
    """MT parses MSDI GIS + BlockList ZIP; NM parses RGIS DBF .original.zip + AWS RealFile JSON."""
    mt_blk_zip = _make_zip_bytes(
        {
            "final_house_plan_errata01.xlsx": _make_xlsx_bytes(
                {"Sheet1": pd.DataFrame({"Block": ["300050001001124"], "DistrictID:1": [28]})}
            ),
            "final_senate_plan_errata01.xlsx": _make_xlsx_bytes(
                {"Sheet1": pd.DataFrame({"Block": ["300050001001124"], "DistrictID:1": [14]})}
            ),
        }
    )
    nm_dbf = _make_dbf_bytes(
        [
            ("GEOCODE", "C", 11),
            ("STATE", "C", 2),
            ("COUNTY_FIP", "C", 3),
            ("COUNTY_NAM", "C", 20),
            ("VTD", "C", 6),
            ("VTD_NUM", "N", 6),
            ("POP", "N", 8),
            ("SHAPE_AREA", "F", 10),
            ("SHAPE_LENG", "F", 10),
        ],
        [
            {
                "GEOCODE": "35013000001",
                "STATE": "35",
                "COUNTY_FIP": "013",
                "COUNTY_NAM": "Dona Ana",
                "VTD": "000001",
                "VTD_NUM": "1",
                "POP": "728",
                "SHAPE_AREA": "0.364",
                "SHAPE_LENG": "3.331",
            }
        ],
    )
    nm_rgis_zip = _make_zip_bytes({"NM_Voting_Precinct_VTD_20260717.dbf": nm_dbf})
    seen_rf_params: list[dict[str, str]] = []

    def handler(req: httpx.Request) -> httpx.Response:
        url = str(req.url)
        if "MapServer/10/query" in url:
            return httpx.Response(
                200,
                json={
                    "features": [
                        {
                            "attributes": {
                                "OBJECTID": 1,
                                "COUNTY": "Fergus",
                                "STATEFP20": "30",
                                "COUNTYFP20": "027",
                                "PRECINCT_CODE": "PREC_2",
                                "PrecinctName": "PREC 2",
                                "HOUSE": "037",
                                "SENATE": "19",
                                "AreaSqMi": 255.3,
                            }
                        }
                    ],
                    "exceededTransferLimit": False,
                },
            )
        if "MapServer/36/query" in url:
            return httpx.Response(
                200,
                json={
                    "features": [
                        {
                            "attributes": {
                                "OBJECTID": 1,
                                "CountyName": "Fallon",
                                "DistrictCode": "CC-1",
                                "DistrictName": "Ward#1 Baker",
                                "AreaSqMi": 0.68,
                            }
                        }
                    ],
                    "exceededTransferLimit": False,
                },
            )
        if "BlockList.zip" in url:
            return httpx.Response(200, content=mt_blk_zip)
        if ".original.zip" in url:
            return httpx.Response(200, content=nm_rgis_zip)
        if "GetWidgetFiles" in url:
            seen_rf_params.append(dict(req.url.params))
            assert req.headers.get("origin") == "https://www.sos.nm.gov"
            return httpx.Response(
                200,
                json={
                    "status": "ok",
                    "message": "",
                    "data": {
                        "files": [
                            {
                                "name": "County Precinct 01-30-26.pdf",
                                "uploaded": 1770055805934,
                                "type": "pdf",
                                "fileId": "fe57da51-0631-4a3b-8e0b-2f2ffa33ec33",
                                "metadata": {
                                    "4": "County Precinct 01-30-26",
                                    "5": "Registration by New Mexico County Precincts",
                                },
                            }
                        ]
                    },
                },
            )
        return httpx.Response(404)

    with pytest.raises(FileNotFoundError):
        direct_sw_mt_nm.build_mt_nm_direct(tmp_path / "empty", offline=True)

    res = direct_sw_mt_nm.build_mt_nm_direct(
        tmp_path,
        nm_widgets=(
            direct_sw_mt_nm.NM_REALFILE_WIDGETS[0],
            direct_sw_mt_nm.NM_REALFILE_WIDGETS[-1],
        ),
        transport=httpx.MockTransport(handler),
    )
    assert len(seen_rf_params) == 2
    assert seen_rf_params[0]["accountGUID"] == direct_sw_mt_nm.NM_REALFILE_ACCOUNT_GUID
    assert seen_rf_params[0]["folderId"] == seen_rf_params[0]["rootFolderId"]

    assert res.mt_gis_parquet and res.mt_gis_odcs
    df_mt = _assert_artifact_valid(
        res.mt_gis_parquet,
        res.mt_gis_odcs,
        direct_sw_mt_nm.DATASET_SPECS["mt_msdi_precincts_wards"],
        expected_tier="A",
    )
    assert set(df_mt["county_fips_2022"].tolist()) == {"30025", "30027"}

    assert res.mt_blocks_parquet and res.mt_blocks_odcs
    df_blk = _assert_artifact_valid(
        res.mt_blocks_parquet,
        res.mt_blocks_odcs,
        direct_sw_mt_nm.DATASET_SPECS["mt_legislative_block_crosswalk"],
        expected_tier="A",
    )
    assert df_blk["county_fips_2022"].iloc[0] == "30005"
    assert df_blk["house_district"].iloc[0] == 28 and df_blk["senate_district"].iloc[0] == 14

    assert res.nm_rgis_parquet and res.nm_rgis_odcs
    df_nm = _assert_artifact_valid(
        res.nm_rgis_parquet,
        res.nm_rgis_odcs,
        direct_sw_mt_nm.DATASET_SPECS["nm_rgis_precincts"],
        expected_tier="A",
    )
    assert df_nm["county_fips_2022"].iloc[0] == "35013"
    assert df_nm["population"].iloc[0] == 728

    assert res.nm_realfile_parquet and res.nm_realfile_odcs
    df_rf = _assert_artifact_valid(
        res.nm_realfile_parquet,
        res.nm_realfile_odcs,
        direct_sw_mt_nm.DATASET_SPECS["nm_realfile_catalog"],
        expected_tier="A",
    )
    assert len(df_rf) == 2


def test_ne_media_csv_azure_json_and_wy_zip_pii_scrub(tmp_path: Path) -> None:
    """NE parses resultsCSV.aspx + Azure GetCandidates; WY parses multi-row PbP & strips PII."""
    ne_csv = (
        "RaceID,RaceName,PartyCode,AreaType,AreaNum,OfficeSeqNo,BallotOrder,CandidateID,"
        "CandidateName,CurrentDateTime,VoteFor,CandidateVotes,CandidatePercentage,PrecinctsReporting\r\n"
        '13224,"For United States Senator - 6  Year Term","REP","SW","",102,,3012,'
        '"Pete  Ricketts ",12/18/2026 10:10:55 PM,1,382401,0.498435874776135,="1322/1322",\r\n'
    )
    ne_json = {
        "d": [
            {
                "__type": "CandidateData:#NEResultsWebService",
                "ID": 3012,
                "Party": "REP",
                "desc": "For United States Senator",
                "label": "Pete Ricketts For United States Senator",
                "name": "Pete  Ricketts",
            }
        ]
    }
    wy_pbp = _make_xlsx_bytes(
        {
            "Albany": pd.DataFrame(
                [
                    [None, "Albany County Official Precinct-by-Precinct Summary", None, None],
                    [None, None, None, None],
                    [None, "United States Senator", None, None],
                    ["Precinct", "Harriet\r\nHageman (R)", "James\r\nByrd (D)", "Undervotes"],
                    ["13-1", 403, 820, 14],
                    ["13-2", "-", 214, 1],
                    ["Total", 403, 1034, 15],
                ]
            )
        },
        header=False,
    )
    wy_zip = _make_zip_bytes({"2026 County General PbP - OFFICIAL.xlsx": wy_pbp})
    wy_cands_csv = (
        '"Election","Office Sought","Party Affiliation","Candidate Last Name",'
        '"Candidate First Name","Mailing Address","Campaign Telephone","Email Address",'
        '"Date Filed","Name as it will appear on ballot"\r\n'
        '"2026 GENERAL ELECTION","UNITED STATES SENATOR","REP","HAGEMAN","HARRIET",'
        '"P.O. BOX 4157","307-228-4886","INFO@EXAMPLE.COM","05/15/2026","Harriet Hageman"\r\n'
    )

    def handler(req: httpx.Request) -> httpx.Response:
        url = str(req.url)
        if "resultsCSV.aspx" in url:
            return httpx.Response(200, text=ne_csv)
        if "GetCandidates" in url:
            return httpx.Response(200, json=ne_json)
        if "2026_Wyoming_General_Results.zip" in url:
            return httpx.Response(200, content=wy_zip)
        if "2026_WY_General_Election_Candidates.csv" in url:
            return httpx.Response(200, text=wy_cands_csv)
        return httpx.Response(404)

    with pytest.raises(FileNotFoundError):
        direct_sw_ne_wy.build_ne_wy_direct(tmp_path / "empty", offline=True)

    res = direct_sw_ne_wy.build_ne_wy_direct(tmp_path, transport=httpx.MockTransport(handler))

    assert res.ne_results_parquet and res.ne_results_odcs
    df_ne = _assert_artifact_valid(
        res.ne_results_parquet,
        res.ne_results_odcs,
        direct_sw_ne_wy.DATASET_SPECS["ne_2026g_media_results"],
        expected_tier="A",
    )
    assert df_ne["precincts_reporting"].iloc[0] == 1322
    assert df_ne["precincts_total"].iloc[0] == 1322
    assert df_ne["candidate_name"].iloc[0] == "Pete Ricketts"

    assert res.ne_candidates_parquet and res.ne_candidates_odcs
    df_nec = _assert_artifact_valid(
        res.ne_candidates_parquet,
        res.ne_candidates_odcs,
        direct_sw_ne_wy.DATASET_SPECS["ne_2026g_candidates"],
        expected_tier="A",
    )
    assert df_nec["candidate_name"].iloc[0] == "Pete Ricketts"

    assert res.wy_results_parquet and res.wy_results_odcs
    df_wy = _assert_artifact_valid(
        res.wy_results_parquet,
        res.wy_results_odcs,
        direct_sw_ne_wy.DATASET_SPECS["wy_precinct_results"],
        expected_tier="A",
    )
    assert set(df_wy["county_fips_2022"].tolist()) == {"56001"}
    assert not (df_wy["precinct"] == "Total").any()
    dash_row = df_wy[
        (df_wy["precinct"] == "13-2") & (df_wy["choice_label"] == "Harriet Hageman (R)")
    ]
    assert pd.isna(dash_row["votes"].iloc[0])

    assert res.wy_candidates_parquet and res.wy_candidates_odcs
    df_wyc = _assert_artifact_valid(
        res.wy_candidates_parquet,
        res.wy_candidates_odcs,
        direct_sw_ne_wy.DATASET_SPECS["wy_candidates"],
        expected_tier="A",
    )
    # Verify PII contact columns completely stripped in BOTH Parquet AND cached raw CSV
    for forbidden in ("Mailing Address", "Campaign Telephone", "Email Address"):
        assert forbidden not in df_wyc.columns
    assert df_wyc["candidate_name"].iloc[0] == "Harriet Hageman"
    scrubbed_cache = res.paths.raw_dir / "2026_WY_General_Election_Candidates.scrubbed.csv"
    assert scrubbed_cache.is_file()
    cached_text = scrubbed_cache.read_text(encoding="utf-8")
    for pii_val in ("P.O. BOX 4157", "307-228-4886", "INFO@EXAMPLE.COM"):
        assert pii_val not in cached_text
    assert not (res.paths.raw_dir / "2026_WY_General_Election_Candidates.csv").exists()

    # Re-run strictly offline from scrubbed cache
    res_off = direct_sw_ne_wy.build_ne_wy_direct(tmp_path, offline=True)
    assert res_off.row_counts == res.row_counts


@pytest.mark.real_data
def test_optional_real_harvest_local_tier_c_roundtrip(tmp_path: Path) -> None:
    """Optional verification against EAVS_HARVEST_DIR (auto-skips if env var unset)."""
    harvest_root_env = os.environ.get("EAVS_HARVEST_DIR", "").strip()
    if not harvest_root_env:
        pytest.skip("EAVS_HARVEST_DIR not set; skipping real-harvest local Tier C roundtrip.")
    root = Path(harvest_root_env)

    az_dir = root / "az_vr"
    if az_dir.is_dir():
        res_az = direct_sw_az.build_az_vr_local(tmp_path / "out", local_dir=az_dir)
        df_az = _assert_artifact_valid(
            res_az.county_parquet,
            res_az.county_odcs,
            direct_sw_az.DATASET_SPECS["az_vr_county"],
            expected_tier="C",
        )
        assert df_az["county_fips_2022"].nunique() == 15

    ga_abs = root / "ga_absentee" / "ga_absentee_2026g_county_summary.csv"
    ga_aud = root / "ga_audits"
    if ga_abs.is_file() and ga_aud.is_dir():
        res_ga = direct_sw_ga_local.build_ga_local_harvests(
            tmp_path / "out", absentee_csv=ga_abs, audits_dir=ga_aud
        )
        assert res_ga.absentee_parquet and res_ga.absentee_odcs
        df_ga = _assert_artifact_valid(
            res_ga.absentee_parquet,
            res_ga.absentee_odcs,
            direct_sw_ga_local.DATASET_SPECS["ga_absentee_2026g_county_summary"],
            expected_tier="C",
        )
        assert df_ga["county_fips_2022"].nunique() == 159

    ia_dir = root / "ia_nvra"
    if ia_dir.is_dir():
        res_ia = direct_sw_ia.build_ia_nvra_local(tmp_path / "out", local_dir=ia_dir)
        df_ia = _assert_artifact_valid(
            res_ia.parquet_path,
            res_ia.odcs_path,
            direct_sw_ia.DATASET_SPECS["ia_nvra_agency_reports"],
            expected_tier="C",
        )
        assert set(df_ia["agency"].unique().tolist()) == {"DHS", "VOCREHAB", "BLIND", "WIC"}
        assert df_ia.loc[df_ia["agency"] == "DHS", "county_fips_2022"].nunique() == 99
