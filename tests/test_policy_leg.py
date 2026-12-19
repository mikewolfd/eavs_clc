"""Unit and real-reference-file tests for Wave 1 policy & legislation companion connectors."""

from __future__ import annotations

import io
import json
import os
from pathlib import Path
import stat
import zipfile

import httpx
import openpyxl
import pandas as pd
import pytest

from companions.common import (
    assert_entity_grain_pii_clean,
    receipt_path_for,
    verify_parquet_receipt,
)
from companions.policy import covi, jloffredo, legiscan, map_scores, openstates, sdi

_HARVEST_ENV = os.environ.get("EAVS_HARVEST_DIR", "").strip()
HARVEST_ROOT: Path | None = Path(_HARVEST_ENV).expanduser() if _HARVEST_ENV else None


def _harvest_path(*parts: str) -> Path | None:
    return HARVEST_ROOT.joinpath(*parts) if HARVEST_ROOT is not None else None


COVI_HARVEST_DIR = _harvest_path("covi")
SDI_HARVEST_DIR = _harvest_path("sdi_grumbach")
MAP_HARVEST_CSV = _harvest_path("map_democracy_maps", "map_overall_policy_scores_2026.csv")
JLOFFREDO_HARVEST_DIR = _harvest_path("jloffredo_laws")
LEGISCAN_CATALOG_JSON = _harvest_path("api_schemas", "legiscan_dataset_catalog.json")
LEGISCAN_SAMPLE_ZIP = _harvest_path("legiscan_sample", "DC_2198_2025_2026_legiscan_csv.zip")
OPENSTATES_SAMPLE_ZIP = _harvest_path("openstates_sample", "DC_26_2025_2026_openstates.zip")


# ---------------------------------------------------------------------------
# Helpers for synthetic XLSX / ZIP fixtures
# ---------------------------------------------------------------------------


def _build_synthetic_covi_values_xlsx() -> bytes:
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Sheet1"
    ws.append(
        [
            "statenu",
            "state",
            "year",
            "InitialCOVI",
            "InitialRank",
            "FinalCOVI",
            "FinalRank",
            "COVIDCOVI",
            "COVIDRank",
            "COVI2022_IRT",
            "COVI2022_IRTrank",
        ]
    )
    ws.append([1.0, "al", 2020.0, 0.25, 30.0, 0.45, 35.0, 0.75, 39.0, None, None])
    ws.append([46.0, "VA", 2022.0, -0.50, 12.0, -0.55, 11.0, None, None, -0.42, 14.0])
    ws.append([46.0, "VA", 2024.0, -0.60, 10.0, -0.62, 9.0, None, None, None, None])
    # Empty trailing row should be dropped cleanly
    ws.append([None, None, None, None, None, None, None, None, None, None, None])
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def _build_synthetic_covi_master_xlsx() -> bytes:
    wb = openpyxl.Workbook()
    ws2022 = wb.active
    ws2022.title = "2022"
    # Includes duplicate reference `State` column as seen in real Master sheet `2022`
    ws2022.append(
        [
            "statenu",
            "State",
            "Year",
            "Issue Area #1-Registration Deadlines",
            "NoSameDayReg",
            "State",
            "Issue Area #10-Absentee Voting",
        ]
    )
    ws2022.append([1.0, "AL", 2022.0, 15.0, 1.0, "AL", 4.0])
    ws2022.append([46.0, "VA", 2022.0, 0.0, 0.0, "VA", 1.0])

    ws2020c = wb.create_sheet("2020CCOVI")
    ws2020c.append(["statenu", "State", "Year", "NoSameDayReg"])
    ws2020c.append([1.0, "AL", 2020.0, 1.0])

    ws2024 = wb.create_sheet("2024")
    ws2024.append(
        [
            "statenu",
            "State",
            "Year",
            "Issue Area #1-Registration Deadlines",
            "NoSameDayReg",
            "Issue Area #10-Absentee Voting",
        ]
    )
    ws2024.append([1.0, "AL", 2024.0, 15.0, 1.0, 4.0])
    ws2024.append([46.0, "VA", 2024.0, 0.0, 0.0, 1.0])
    # Empty + summary-formula trailing rows as observed in real Master sheet `2024`
    ws2024.append([None, None, None, None, None, None])
    ws2024.append([None, None, None, None, None, 3.09])
    ws2024.append([None, None, None, None, None, 3.0])

    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def _build_synthetic_legiscan_zip(state_abbr: str = "VA", session_id: int = 2190) -> bytes:
    prefix = f"{state_abbr}/2025-2026_Regular/csv"
    bills_csv = (
        "bill_id,session_id,bill_number,status,status_desc,status_date,title,description,"
        "committee_id,committee,last_action_date,last_action,url,state_link\n"
        f"101,{session_id},HB10,4,Passed,2025-03-10,Absentee Ballot Curing Act,"
        "Expands mail-in ballot signature verification curing window,10,Privileges and Elections,"
        "2025-03-10,Signed by Governor,https://legiscan.com/VA/bill/HB10/2025,https://lis.va.gov/10\n"
        f"102,{session_id},HB20,1,Introduced,2025-01-15,State Bridge Maintenance Act,"
        "Appropriates highway funds for bridge repairs,11,Transportation,"
        "2025-01-20,Referred to committee,https://legiscan.com/VA/bill/HB20/2025,https://lis.va.gov/20\n"
        f"103,{session_id},SB5,6,Failed,2025-02-20,Automatic Voter Registration Modernization,"
        "Updates DMV voter registration transfer rules,10,Privileges and Elections,"
        "2025-02-20,Left in committee,https://legiscan.com/VA/bill/SB5/2025,https://lis.va.gov/5\n"
    )
    history_csv = (
        "bill_id,date,chamber,sequence,action\n"
        "101,2025-01-10,H,1,Introduced\n"
        "101,2025-03-10,H,2,Signed by Governor\n"
        "102,2025-01-15,H,1,Introduced\n"
        "103,2025-01-12,S,1,Introduced\n"
    )
    sponsors_csv = "bill_id,people_id,position\n101,5001,1\n102,5002,1\n103,5001,1\n"
    people_csv = (
        "people_id,name,first_name,middle_name,last_name,suffix,nickname,party_id,party,"
        "role_id,role,district,followthemoney_eid,votesmart_id,opensecrets_id,ballotpedia,"
        "knowwho_pid,committee_id\n"
        "5001,Alex Carter,Alex,M,Carter,,,1,D,1,Rep,HD-045,10,20,,Alex_Carter,30,0\n"
        "5002,Jordan Lee,Jordan,,Lee,,,2,R,1,Rep,HD-012,11,21,,Jordan_Lee,31,0\n"
    )
    rollcalls_csv = (
        "bill_id,roll_call_id,date,chamber,description,yea,nay,nv,absent,total\n"
        "101,9001,2025-02-15,H,Passage,55,44,0,1,100\n"
        "102,9002,2025-02-16,H,Committee vote,12,0,0,0,12\n"
    )
    votes_csv = (
        "roll_call_id,people_id,vote,vote_desc\n9001,5001,1,Yea\n9001,5002,2,Nay\n9002,5002,1,Yea\n"
    )
    documents_csv = (
        "bill_id,document_id,document_type,document_size,document_mime,document_desc,url,state_link\n"
        "101,7001,text,12345,application/pdf,Introduced,https://legiscan.com/t/7001,https://lis.va.gov/t/7001\n"
        "102,7002,text,5432,application/pdf,Introduced,https://legiscan.com/t/7002,https://lis.va.gov/t/7002\n"
    )

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(f"{prefix}/bills.csv", bills_csv)
        zf.writestr(f"{prefix}/history.csv", history_csv)
        zf.writestr(f"{prefix}/sponsors.csv", sponsors_csv)
        zf.writestr(f"{prefix}/people.csv", people_csv)
        zf.writestr(f"{prefix}/rollcalls.csv", rollcalls_csv)
        zf.writestr(f"{prefix}/votes.csv", votes_csv)
        zf.writestr(f"{prefix}/documents.csv", documents_csv)
    return buf.getvalue()


# ---------------------------------------------------------------------------
# 1. COVI Tests
# ---------------------------------------------------------------------------


def test_covi_calamine_parse_and_mock_run(tmp_path: Path) -> None:
    values_bytes = _build_synthetic_covi_values_xlsx()
    master_bytes = _build_synthetic_covi_master_xlsx()

    def _handler(request: httpx.Request) -> httpx.Response:
        if "Values" in str(request.url):
            return httpx.Response(200, content=values_bytes)
        if "Master" in str(request.url):
            return httpx.Response(200, content=master_bytes)
        return httpx.Response(404)

    outputs = covi.run(tmp_path, transport=httpx.MockTransport(_handler))
    assert set(outputs) == {"covi_values", "covi_master"}

    vdf = pd.read_parquet(outputs["covi_values"])
    assert len(vdf) == 3
    assert vdf["State_Abbr"].tolist() == ["AL", "VA", "VA"]
    assert vdf["Year"].tolist() == [2020, 2022, 2024]
    assert float(vdf.loc[vdf["Year"] == 2020, "covid_covi"].iloc[0]) == pytest.approx(0.75)
    assert float(vdf.loc[vdf["Year"] == 2022, "covi_2022_irt"].iloc[0]) == pytest.approx(-0.42)

    mdf = pd.read_parquet(outputs["covi_master"])
    # 2 states x 2 cycles (2022, 2024); 2020CCOVI excluded by default; 3 trailing rows dropped
    assert len(mdf) == 4
    assert sorted(mdf["Year"].unique().tolist()) == [2022, 2024]
    assert not mdf["State_Abbr"].isna().any()

    # Receipt + 0o644 permission + offline reuse
    for p in outputs.values():
        receipt = verify_parquet_receipt(p)
        assert receipt["tier"] == "A"
        assert receipt["entity_grain"] == "voter_aggregate"
        if os.name == "posix":
            assert stat.S_IMODE(p.stat().st_mode) == 0o644

    # Master with COVID sheet included
    raw_master = tmp_path / "raw" / "companions" / "policy" / "covi" / covi.COVI_MASTER_FILENAME
    mdf_covid = covi.parse_covi_master(raw_master, include_covid_sheet=True)
    assert len(mdf_covid) == 5
    assert int(mdf_covid["is_covid_variant"].sum()) == 1

    # Offline rerun verifies cached raw / receipts without network
    outputs_off = covi.run(tmp_path, offline=True)
    assert outputs_off == outputs

    # Mismatched duplicate State reference column fails closed
    bad_wb = openpyxl.Workbook()
    bad_ws = bad_wb.active
    bad_ws.title = "2022"
    bad_ws.append(["statenu", "State", "Year", "NoSameDayReg", "State"])
    bad_ws.append([1.0, "AL", 2022.0, 1.0, "VA"])
    bad_xlsx = tmp_path / "bad_master.xlsx"
    bad_wb.save(bad_xlsx)
    with pytest.raises(ValueError, match="duplicate State column"):
        covi.parse_covi_master(bad_xlsx)


@pytest.mark.real_data
@pytest.mark.skipif(
    COVI_HARVEST_DIR is None or not (COVI_HARVEST_DIR / "COVI_Values_1996-2024.xlsx").is_file(),
    reason="Set EAVS_HARVEST_DIR to run real COVI reference workbook test",
)
def test_covi_real_harvested_workbooks(tmp_path: Path) -> None:
    assert COVI_HARVEST_DIR is not None
    outputs = covi.run(
        tmp_path,
        values_path=COVI_HARVEST_DIR / "COVI_Values_1996-2024.xlsx",
        master_path=COVI_HARVEST_DIR / "Master_1996_2024_Election_voting_requirements.xlsx",
    )
    vdf = pd.read_parquet(outputs["covi_values"])
    assert len(vdf) == 450
    assert vdf["State_Abbr"].nunique() == 50
    assert "DC" not in set(vdf["State_Abbr"])
    assert sorted(int(y) for y in vdf["Year"].unique()) == [
        1996,
        2000,
        2004,
        2008,
        2012,
        2016,
        2020,
        2022,
        2024,
    ]

    mdf = pd.read_parquet(outputs["covi_master"])
    assert len(mdf) == 450
    assert mdf["State_Abbr"].nunique() == 50
    assert not mdf["State_Abbr"].isna().any()
    verify_parquet_receipt(outputs["covi_values"])
    verify_parquet_receipt(outputs["covi_master"])


# ---------------------------------------------------------------------------
# 2. SDI 2.0 Tests
# ---------------------------------------------------------------------------


def test_sdi_mock_run_and_pii_safe_renaming(tmp_path: Path) -> None:
    scores_csv = (
        "st,state,year,democracy_mcmc,democracy_mcmc_sd,democracy_mcmc_se,democracy_additive\n"
        "AL,Alabama,2022,-0.80,0.12,0.01,-0.75\n"
        "VA,Virginia,2023,0.95,0.10,0.01,0.90\n"
    )
    items_csv = (
        "state,year,absvot,voterid_any_new,voterid_photo,eric_membership\n"
        "Alabama,2022,0,1,1,1\n"
        "Virginia,2023,1,1,0,0\n"
    )

    def _handler(request: httpx.Request) -> httpx.Response:
        if "item_data" in str(request.url):
            return httpx.Response(200, text=items_csv)
        return httpx.Response(200, text=scores_csv)

    outputs = sdi.run(tmp_path, transport=httpx.MockTransport(_handler))
    assert set(outputs) == {"sdi_scores", "sdi_items", "sdi_panel"}

    items_df = pd.read_parquet(outputs["sdi_items"])
    assert "voter_identification_law_any_new" in items_df.columns
    assert "voter_identification_law_photo" in items_df.columns
    assert "voterid_any_new" not in items_df.columns
    assert items_df["State_Abbr"].tolist() == ["AL", "VA"]

    panel_df = pd.read_parquet(outputs["sdi_panel"])
    assert len(panel_df) == 2
    assert float(panel_df.loc[panel_df["State_Abbr"] == "VA", "democracy_mcmc"].iloc[0]) == (
        pytest.approx(0.95)
    )
    assert_entity_grain_pii_clean(panel_df, entity_grain="voter_aggregate")
    for p in outputs.values():
        verify_parquet_receipt(p)


@pytest.mark.real_data
@pytest.mark.skipif(
    SDI_HARVEST_DIR is None or not (SDI_HARVEST_DIR / "SDI_2.0.csv").is_file(),
    reason="Set EAVS_HARVEST_DIR to run real SDI 2.0 reference CSV test",
)
def test_sdi_real_harvested_csvs(tmp_path: Path) -> None:
    assert SDI_HARVEST_DIR is not None
    outputs = sdi.run(
        tmp_path,
        scores_path=SDI_HARVEST_DIR / "SDI_2.0.csv",
        items_path=SDI_HARVEST_DIR / "SDI_2.0_item_data.csv",
    )
    scores_df = pd.read_parquet(outputs["sdi_scores"])
    items_df = pd.read_parquet(outputs["sdi_items"])
    panel_df = pd.read_parquet(outputs["sdi_panel"])

    assert len(scores_df) == 1200
    assert scores_df["State_Abbr"].nunique() == 50
    assert int(scores_df["Year"].min()) == 2000
    assert int(scores_df["Year"].max()) == 2023
    assert len(items_df) == 1200
    assert items_df.shape[1] == 57  # Year + State_Abbr + state_name + 54 indicators
    assert len(panel_df) == 1200
    verify_parquet_receipt(outputs["sdi_panel"])


# ---------------------------------------------------------------------------
# 3. MAP Democracy Maps Tests
# ---------------------------------------------------------------------------


def test_map_fraction_parser_and_tier_c_roundtrip(tmp_path: Path) -> None:
    num, den, pct = map_scores.parse_fraction_score("1.75/5")
    assert num == pytest.approx(1.75)
    assert den == pytest.approx(5.0)
    assert pct == pytest.approx(0.35)

    num_neg, den_neg, pct_neg = map_scores.parse_fraction_score("-3/6")
    assert num_neg == pytest.approx(-3.0)
    assert den_neg == pytest.approx(6.0)
    assert pct_neg == pytest.approx(-0.5)

    assert map_scores.parse_fraction_score("  ") == (None, None, None)

    with pytest.raises(ValueError, match="Malformed MAP fraction"):
        map_scores.parse_fraction_score("not-a-fraction")
    with pytest.raises(ValueError, match="Non-positive denominator"):
        map_scores.parse_fraction_score("2/0")

    csv_path = tmp_path / "map_2026.csv"
    csv_path.write_text(
        "State,Voter Registration,Representation & Participation,Voting in Person,"
        "Voting by Mail,Election Security,Independence & Integrity,OverallScore\n"
        "District of Columbia,5/5,2.5/6,4.5/6,4.5/6,5/7,5/6.5,26.5\n"
        "Alabama,1.75/5,0.25/6,-3/6,-1.25/6,4/7,-0.5/6.5,1.25\n",
        encoding="utf-8",
    )

    outputs = map_scores.run(tmp_path, source_csv=csv_path, year=2026)
    wide = pd.read_parquet(outputs["map_scores"])
    long_df = pd.read_parquet(outputs["map_scores_long"])

    assert wide["State_Abbr"].tolist() == ["AL", "DC"]
    assert float(wide.loc[wide["State_Abbr"] == "AL", "voter_registration_score_pct"].iloc[0]) == (
        pytest.approx(0.35)
    )
    assert float(wide.loc[wide["State_Abbr"] == "AL", "category_sum_check"].iloc[0]) == (
        pytest.approx(1.25)
    )
    assert len(long_df) == 12
    assert {"score_num", "score_den", "score_pct"}.issubset(long_df.columns)

    # Offline Tier C receipt verification succeeds without source_csv
    offline_out = map_scores.run(tmp_path, year=2026, offline=True)
    assert offline_out == outputs

    # ERIC membership timeline helper loads curated asset cleanly
    eric = map_scores.load_eric_membership_timeline()
    assert len(eric) >= 35
    assert "VA" in set(eric["State_Abbr"])
    assert "NY" in set(eric["State_Abbr"])


@pytest.mark.real_data
@pytest.mark.skipif(
    MAP_HARVEST_CSV is None or not MAP_HARVEST_CSV.is_file(),
    reason="Set EAVS_HARVEST_DIR to run real MAP Democracy Maps CSV test",
)
def test_map_scores_real_harvested_csv(tmp_path: Path) -> None:
    assert MAP_HARVEST_CSV is not None
    outputs = map_scores.run(tmp_path, source_csv=MAP_HARVEST_CSV, year=2026)
    wide = pd.read_parquet(outputs["map_scores"])
    long_df = pd.read_parquet(outputs["map_scores_long"])

    assert len(wide) == 51
    assert "DC" in set(wide["State_Abbr"])
    assert len(long_df) == 51 * 6
    # Verify sum of parsed category numerators equals reported OverallScore for all 51 states
    diff = (wide["category_sum_check"] - wide["overall_score"]).abs().max()
    assert float(diff) < 1e-9
    verify_parquet_receipt(outputs["map_scores"])
    verify_parquet_receipt(outputs["map_scores_long"])


# ---------------------------------------------------------------------------
# 4. jloffredo Tests
# ---------------------------------------------------------------------------


def test_jloffredo_dedup_federal_filter_and_orphan_vrl_uuids(tmp_path: Path) -> None:
    csv_payloads = {
        "ncsl_2001_2010_sleg.csv": (
            "NCSLID,UUID,STATE,BILLNUM,YEAR,BILLSTATUS\n"
            "100,VA2008H1,VA,HB1,2008,Enacted\n"
            "101,VA2008H1,VA,HB1,2008,Failed\n"  # dup UUID
            "102,,CA,AB99,,Failed\n"  # null UUID -> synthesized
        ),
        "ncsl_bill_database_2011_2024.csv": (
            "UUID,STATE,BILLNUM,YEAR,BILLSTATUS,LASTACTIONDATE\n"
            "S 2014728,S ,728,2014,Pending,2014-02-01\n"  # leaked federal Senate bill
            "H 2014144,H ,144,2014,Pending,2014-03-01\n"  # leaked federal House bill
            "HR2014S672,HR,S672,2014,Pending,2014-04-01\n"  # leaked federal HR bill
            "TX2017S5,TX,S5,2017,Failed,2017-07-01\n"
            "TX2017S5,TX,S5,2017,Enacted,2017-08-15\n"  # newer dup UUID wins
        ),
        "ncsl_bill_database.csv": (
            "UUID,STATE,BILLNUM,YEAR,BILLSTATUS,LASTACTIONDATE\n"
            "FL2025H1,FL,H1,2025,Pending,2025-01-28\n"
            "FL2025H1,FL,H1,2025,Enacted,2025-02-13\n"  # dup UUID
        ),
        "vrl_bill_database.csv": (
            "UUID,YEAR,STATE,BILLNUM,BILLSTATUS,PREFILEDATE,LASTACTIONDATE,VRLRATING,GENERAL_VoterID\n"
            "VA2024H10,2024,VA,H10,Enacted,2024-01-01,2024-03-01,E,1\n"
            "VA2024H10,2024,VA,H10,Pending,2024-01-01,2024-02-01,E,0\n"  # older dup UUID
            ", ,AZ,S1020,Pending,2024-12-01,2024-12-01,N,0\n"  # null UUID -> synthesized
        ),
        "vrl_provisions.csv": (
            "UUID,VRLRATING,VoterID,AVR\n"
            "VA2024H10,E,E,E\n"
            "VA2024H10,E,E,E\n"  # dup UUID
            "DC2024B686,M,N,E\n"  # orphan VRL UUID (absent from vrl_bill_database)
            ",N,N,N\n"  # unkeyed null UUID -> dropped to prevent Cartesian explosion
        ),
        "vrl_process_check.csv": (
            "UUID,EXPAND_VTRID,RESTRICT_VTRID\nVA2024H10,1,0\nVA2024H10,1,0\nDC2024B686,0,1\n,0,0\n"
        ),
    }

    def _handler(request: httpx.Request) -> httpx.Response:
        fname = Path(request.url.path).name
        if fname in csv_payloads:
            return httpx.Response(200, text=csv_payloads[fname])
        return httpx.Response(404)

    outputs = jloffredo.run(tmp_path, transport=httpx.MockTransport(_handler))
    ncsl_df = pd.read_parquet(outputs["ncsl_bills"])
    vrl_df = pd.read_parquet(outputs["vrl_bills"])
    summary_df = pd.read_parquet(outputs["state_year_summary"])

    # Federal bills filtered; duplicates deduplicated; synthetic UUID created for null
    assert not set(ncsl_df["State_Abbr"]).intersection({"S", "H", "HR"})
    assert jloffredo.FEDERAL_CHAMBER_CODES.isdisjoint({"SC", "NC", "VA", "DC"})
    assert ncsl_df["uuid"].is_unique
    assert len(ncsl_df) == 4  # VA2008H1, SYNTH_NCSL_102, TX2017S5, FL2025H1
    tx_row = ncsl_df.loc[ncsl_df["uuid"] == "TX2017S5"].iloc[0]
    assert tx_row["BILLSTATUS"] == "Enacted"  # latest LASTACTIONDATE won

    # VRL: VA2024H10 + synthesized AZ null-UUID bill + preserved orphan DC2024B686
    assert vrl_df["uuid"].is_unique
    assert len(vrl_df) == 3
    orphan = vrl_df.loc[vrl_df["uuid"] == "DC2024B686"].iloc[0]
    assert bool(orphan["has_orphan_vrl_uuid"]) is True
    assert orphan["State_Abbr"] == "DC"
    assert int(orphan["Year"]) == 2024
    assert "general_voter_identification_law" in vrl_df.columns
    assert "prov_voter_identification_law" in vrl_df.columns

    assert not summary_df.empty
    for p in outputs.values():
        verify_parquet_receipt(p)


@pytest.mark.real_data
@pytest.mark.skipif(
    JLOFFREDO_HARVEST_DIR is None
    or not (JLOFFREDO_HARVEST_DIR / "ncsl_bill_database_2011_2024.csv").is_file(),
    reason="Set EAVS_HARVEST_DIR to run real jloffredo 6-CSV test",
)
def test_jloffredo_real_harvested_six_csvs(tmp_path: Path) -> None:
    assert JLOFFREDO_HARVEST_DIR is not None
    outputs = jloffredo.run(tmp_path, local_dir=JLOFFREDO_HARVEST_DIR)
    ncsl_df = pd.read_parquet(outputs["ncsl_bills"])
    vrl_df = pd.read_parquet(outputs["vrl_bills"])

    ncsl_receipt = verify_parquet_receipt(outputs["ncsl_bills"])
    vrl_receipt = verify_parquet_receipt(outputs["vrl_bills"])
    verify_parquet_receipt(outputs["state_year_summary"])

    assert ncsl_receipt["extra_meta"]["federal_bills_dropped"] == 7
    assert not set(ncsl_df["State_Abbr"]).intersection(jloffredo.FEDERAL_CHAMBER_CODES)
    assert "SC" in set(ncsl_df["State_Abbr"])
    assert "SC" in set(vrl_df["State_Abbr"])
    assert ncsl_df["uuid"].is_unique

    assert vrl_receipt["extra_meta"]["orphan_vrl_uuids"] == 7
    assert int(vrl_df["has_orphan_vrl_uuid"].sum()) == 7
    assert vrl_df["uuid"].is_unique
    orphan_states = set(vrl_df.loc[vrl_df["has_orphan_vrl_uuid"], "State_Abbr"])
    assert orphan_states == {"DC"}


# ---------------------------------------------------------------------------
# 5. LegiScan Tests
# ---------------------------------------------------------------------------


def test_legiscan_session_filtering_and_magic_byte_rejection(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sample_catalog = [
        {"state_id": 30, "session_id": 2125, "year_start": 2024, "year_end": 2025, "prefile": 0},
        {"state_id": 46, "session_id": 2190, "year_start": 2025, "year_end": 2026, "prefile": 0},
        {"state_id": 51, "session_id": 2198, "year_start": 2026, "year_end": 2026, "prefile": 0},
        {"state_id": 52, "session_id": 2199, "year_start": 2025, "year_end": 2026, "prefile": 0},
        {"state_id": 43, "session_id": 2300, "year_start": 2027, "year_end": 2028, "prefile": 1},
        {"state_id": 5, "session_id": 2301, "year_start": 2027, "year_end": 2028, "prefile": 0},
        {"state_id": 1, "session_id": 1900, "year_start": 2023, "year_end": 2024, "prefile": 0},
    ]
    selected = legiscan.filter_sessions(sample_catalog, min_year=2025, max_year=2026)
    # Federal Congress (state_id=52) has State_Abbr=None, jurisdiction_scope="federal", sorted last.
    assert [s["session_id"] for s in selected] == [2198, 2125, 2190, 2199]
    assert [s["State_Abbr"] for s in selected] == ["DC", "NJ", "VA", None]
    assert [s["jurisdiction_scope"] for s in selected] == ["state", "state", "state", "federal"]
    assert all(int(s["year_start"]) < 2027 for s in selected)
    assert legiscan.resolve_state_abbr(52) is None
    assert legiscan.resolve_state_abbr(52, zip_prefix="US") is None
    assert legiscan.resolve_jurisdiction_scope(52) == "federal"
    assert legiscan.resolve_jurisdiction_scope(46) == "state"
    assert "US" not in legiscan.LEGISCAN_STATE_ID_TO_ABBR.values()

    # Reject HTTP-200 JSON error payload returned instead of ZIP magic bytes
    json_err = b'{"status":"ERROR","alert":{"message":"API key quota exceeded for key=SECRET999"}}'
    with pytest.raises(ValueError, match="JSON error instead of ZIP") as exc_info:
        legiscan.validate_legiscan_zip_bytes(json_err, context="test_session")
    assert "SECRET999" not in str(exc_info.value)

    with pytest.raises(ValueError, match="Expected ZIP magic"):
        legiscan.validate_legiscan_zip_bytes(b"<html>Cloudflare block</html>")

    # End-to-end MockTransport run with secret hygiene, federal state_id=52, & zero raw ZIPs on disk
    monkeypatch.setenv("LEGISCAN_API_KEY", "SUPER_SECRET_LEGISCAN_KEY_XYZ")
    va_zip = _build_synthetic_legiscan_zip("VA", 2190)
    us_zip = _build_synthetic_legiscan_zip("US", 2199)

    def _handler(request: httpx.Request) -> httpx.Response:
        op = request.url.params.get("op")
        assert request.url.params.get("key") == "SUPER_SECRET_LEGISCAN_KEY_XYZ"
        if op == "getDatasetList":
            return httpx.Response(
                200,
                json={
                    "status": "OK",
                    "datasetlist": [
                        {
                            "state_id": 46,
                            "session_id": 2190,
                            "year_start": 2025,
                            "year_end": 2026,
                            "prefile": 0,
                            "sine_die": 0,
                            "prior": 0,
                            "special": 0,
                            "session_tag": "Regular Session",
                            "session_title": "2025-2026 Regular Session",
                            "session_name": "VA 2025-2026",
                            "dataset_date": "2026-11-01",
                            "dataset_hash": "deadbeef",
                            "access_key": "pub_access_key",
                        },
                        {
                            "state_id": 52,
                            "session_id": 2199,
                            "year_start": 2025,
                            "year_end": 2026,
                            "prefile": 0,
                            "sine_die": 0,
                            "prior": 0,
                            "special": 0,
                            "session_tag": "Regular Session",
                            "session_title": "119th Congress",
                            "session_name": "US 119th Congress",
                            "dataset_date": "2026-11-01",
                            "dataset_hash": "cafebabe",
                            "access_key": "fed_access_key",
                        },
                        {
                            "state_id": 43,
                            "session_id": 2300,
                            "year_start": 2027,
                            "year_end": 2028,
                            "prefile": 1,
                            "access_key": "should_not_fetch",
                        },
                    ],
                },
            )
        if op == "getDatasetRaw":
            assert request.url.params.get("format") == "csv"
            req_id = request.url.params.get("id")
            if req_id == "2190":
                return httpx.Response(200, content=va_zip)
            if req_id == "2199":
                return httpx.Response(200, content=us_zip)
            return httpx.Response(404)
        return httpx.Response(404)

    outputs = legiscan.run(
        tmp_path,
        delay_seconds=0.0,
        transport=httpx.MockTransport(_handler),
    )

    # Zero raw ZIPs left anywhere under tmp_path
    assert list(tmp_path.rglob("*.zip")) == []

    summary = pd.read_parquet(outputs["session_summary"])
    bills = pd.read_parquet(outputs["election_bills"])
    sponsors = pd.read_parquet(outputs["election_sponsors"])
    votes = pd.read_parquet(outputs["election_votes"])

    # State row sorted before federal row (na_position="last"); State_Abbr never contains "US"
    assert len(summary) == 2
    assert summary.at[0, "State_Abbr"] == "VA"
    assert summary.at[0, "jurisdiction_scope"] == "state"
    assert pd.isna(summary.at[1, "State_Abbr"])
    assert summary.at[1, "jurisdiction_scope"] == "federal"
    assert int(summary.at[1, "state_id"]) == 52
    assert int(summary.at[0, "total_bills"]) == 3
    assert int(summary.at[0, "election_bills_count"]) == 2
    assert int(summary.at[0, "enacted_total_bills"]) == 1
    assert int(summary.at[0, "enacted_election_bills"]) == 1

    va_bills = bills.loc[bills["jurisdiction_scope"] == "state"]
    fed_bills = bills.loc[bills["jurisdiction_scope"] == "federal"]
    assert sorted(va_bills["bill_id"].tolist()) == [101, 103]
    assert sorted(fed_bills["bill_id"].tolist()) == [101, 103]
    assert fed_bills["State_Abbr"].isna().all()
    assert "legislator_first_name" in sponsors.columns
    assert "legislator_last_name" in sponsors.columns
    assert "legislator_name" in sponsors.columns
    assert "first_name" not in sponsors.columns
    assert "last_name" not in sponsors.columns
    assert len(votes) == 4
    # Verify State_Abbr never contains "US" in ANY LegiScan output table
    for pq_path in outputs.values():
        tbl = pd.read_parquet(pq_path)
        assert "jurisdiction_scope" in tbl.columns
        assert "US" not in set(tbl["State_Abbr"].dropna().tolist())

    # Verify receipts contain zero leaked API key & pass offline verification
    for p in outputs.values():
        receipt = verify_parquet_receipt(p)
        assert receipt["tier"] == "B"
        assert receipt["entity_grain"] == "public_official"
        raw_rec_text = receipt_path_for(p).read_text(encoding="utf-8")
        assert "SUPER_SECRET_LEGISCAN_KEY_XYZ" not in raw_rec_text

    offline_out = legiscan.run(tmp_path, offline=True)
    assert offline_out == outputs


@pytest.mark.real_data
@pytest.mark.skipif(
    LEGISCAN_CATALOG_JSON is None
    or LEGISCAN_SAMPLE_ZIP is None
    or not (LEGISCAN_CATALOG_JSON.is_file() and LEGISCAN_SAMPLE_ZIP.is_file()),
    reason="Set EAVS_HARVEST_DIR to run real LegiScan catalog/sample ZIP test",
)
def test_legiscan_real_catalog_and_dc_sample_zip() -> None:
    assert LEGISCAN_CATALOG_JSON is not None and LEGISCAN_SAMPLE_ZIP is not None
    catalog = json.loads(LEGISCAN_CATALOG_JSON.read_text(encoding="utf-8"))
    selected = legiscan.filter_sessions(catalog["datasetlist"], min_year=2025, max_year=2026)
    assert len(selected) == 109
    assert all(int(s["year_start"]) <= 2026 for s in selected)
    assert all(int(s["prefile"]) == 0 for s in selected)

    dc_meta = next(s for s in selected if int(s["session_id"]) == 2198)
    bundle = legiscan.extract_session_zip_bytes(
        LEGISCAN_SAMPLE_ZIP.read_bytes(),
        session_meta=dc_meta,
    )
    assert bundle.summary["State_Abbr"] == "DC"
    assert bundle.summary["total_bills"] == 2058
    assert bundle.summary["election_bills_count"] >= 15
    assert_entity_grain_pii_clean(bundle.election_bills, entity_grain="public_official")
    assert_entity_grain_pii_clean(bundle.election_sponsors, entity_grain="public_official")


# ---------------------------------------------------------------------------
# 6. OpenStates v3 Tests
# ---------------------------------------------------------------------------


def test_openstates_pagination_header_auth_and_offline(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("OPENSTATES_API_KEY", "SUPER_SECRET_OS_KEY_789")
    seen_pages: list[int] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        assert request.headers.get("x-api-key") == "SUPER_SECRET_OS_KEY_789"
        assert "apikey" not in request.url.params
        page = int(request.url.params["page"])
        seen_pages.append(page)
        if page == 1:
            return httpx.Response(
                200,
                json={
                    "results": [
                        {
                            "id": "ocd-bill/1",
                            "session": "2025",
                            "jurisdiction": {
                                "id": "ocd-jurisdiction/country:us/state:va/government",
                                "name": "Virginia",
                                "classification": "state",
                            },
                            "from_organization": {"classification": "lower", "name": "House"},
                            "identifier": "HB 101",
                            "title": "Early Voting Expansion Act",
                            "classification": ["bill"],
                            "subject": ["Elections", "Voting"],
                            "first_action_date": "2025-01-10",
                            "latest_action_date": "2025-03-01",
                            "latest_action_description": "Signed by Governor",
                            "latest_passage_date": "2025-02-20",
                            "created_at": "2025-01-10T12:00:00Z",
                            "updated_at": "2025-03-01T12:00:00Z",
                            "openstates_url": "https://openstates.org/va/bills/2025/HB101/",
                            "sponsorships": [
                                {
                                    "id": "sp1",
                                    "name": "Morgan Rivera",
                                    "entity_type": "person",
                                    "primary": True,
                                    "classification": "primary",
                                    "person": {"name": "Morgan Rivera", "party": "Democratic"},
                                }
                            ],
                        }
                    ],
                    "pagination": {"per_page": 1, "page": 1, "max_page": 2, "total_items": 2},
                },
            )
        return httpx.Response(
            200,
            json={
                "results": [
                    {
                        "id": "ocd-bill/2",
                        "session": "26",
                        "jurisdiction": {
                            "id": "ocd-jurisdiction/country:us/district:dc/government",
                            "name": "District of Columbia",
                            "classification": "state",
                        },
                        "from_organization": {"classification": "legislature", "name": "Council"},
                        "identifier": "B26-0497",
                        "title": "Ranked Choice Voting Needs Assessment Act",
                        "classification": ["bill"],
                        "subject": ["Elections"],
                        "latest_action_date": "2025-09-12",
                        "latest_action_description": "Passed Council",
                        "sponsorships": [
                            {
                                "id": "sp2",
                                "name": "Phil Mendelson",
                                "entity_type": "person",
                                "primary": True,
                                "classification": "primary",
                            }
                        ],
                    }
                ],
                "pagination": {"per_page": 1, "page": 2, "max_page": 2, "total_items": 2},
            },
        )

    outputs = openstates.run(
        tmp_path,
        q="voting",
        per_page=1,
        transport=httpx.MockTransport(_handler),
    )
    assert seen_pages == [1, 2]

    df = pd.read_parquet(outputs["openstates_bills"])
    assert len(df) == 2
    assert sorted(df["State_Abbr"].tolist()) == ["DC", "VA"]
    va = df.loc[df["State_Abbr"] == "VA"].iloc[0]
    assert va["identifier"] == "HB 101"
    assert va["subject"] == "Elections|Voting"
    assert va["sponsor_name"] == "Morgan Rivera"
    assert va["legislator_name"] == "Morgan Rivera"
    assert int(va["Year"]) == 2025

    receipt = verify_parquet_receipt(outputs["openstates_bills"])
    assert receipt["tier"] == "B"
    assert receipt["entity_grain"] == "public_official"
    assert "SUPER_SECRET_OS_KEY_789" not in receipt_path_for(outputs["openstates_bills"]).read_text(
        encoding="utf-8"
    )

    # Offline receipt verification succeeds without API key or network
    monkeypatch.delenv("OPENSTATES_API_KEY", raising=False)
    assert openstates.run(tmp_path, offline=True) == outputs

    # Bulk ZIP sponsorship parser handles string "false" and NaN without treating them as primary
    bulk_zip = tmp_path / "synthetic_openstates.zip"
    with zipfile.ZipFile(bulk_zip, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(
            "VA/2025/VA_2025_bills.csv",
            "id,identifier,title,classification,subject,session_identifier,jurisdiction,"
            "organization_classification\n"
            "ocd-bill/99,HB 99,Ballot Access Act,"
            "\"['bill']\",\"['Elections']\",2025,Virginia,lower\n",
        )
        zf.writestr(
            "VA/2025/VA_2025_bill_sponsorships.csv",
            "id,name,entity_type,organization_id,person_id,bill_id,primary,classification\n"
            "s1,Aaron Cosponsor,person,,p1,ocd-bill/99,false,cosponsor\n"
            "s2,Blake BlankFlag,person,,p2,ocd-bill/99,,cosponsor\n"
            "s3,Zara Primary,person,,p3,ocd-bill/99,true,primary\n",
        )
    bulk_df = openstates.parse_openstates_bulk_zip(bulk_zip)
    assert len(bulk_df) == 1
    assert bulk_df.at[0, "sponsor_name"] == "Zara Primary"


@pytest.mark.real_data
@pytest.mark.skipif(
    OPENSTATES_SAMPLE_ZIP is None or not OPENSTATES_SAMPLE_ZIP.is_file(),
    reason="Set EAVS_HARVEST_DIR to run real OpenStates DC bulk ZIP test",
)
def test_openstates_real_dc_bulk_zip(tmp_path: Path) -> None:
    assert OPENSTATES_SAMPLE_ZIP is not None
    outputs = openstates.run(tmp_path, bulk_zip_path=OPENSTATES_SAMPLE_ZIP)
    df = pd.read_parquet(outputs["openstates_bills"])
    assert len(df) == 2080
    assert set(df["State_Abbr"]) == {"DC"}
    assert_entity_grain_pii_clean(df, entity_grain="public_official")
    verify_parquet_receipt(outputs["openstates_bills"])
