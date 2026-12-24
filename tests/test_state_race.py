"""Offline MockTransport, calamine Excel, PII-stream/shred, and ODCS parity tests for W3-A."""

from __future__ import annotations

import io
import json
import os
from pathlib import Path
import socket
import zipfile

import httpx
import pandas as pd
import pytest

from companions.common import (
    assert_entity_grain_pii_clean,
    verify_parquet_receipt,
)
from companions.odcs import (
    DatasetSpec,
    assert_odcs_arrow_parity,
    build_odcs_contract,
    build_odcs_contract_from_parquet,
)
from companions.state_admin import race_al, race_fl, race_la, race_nc, race_sc, race_wa


@pytest.fixture(autouse=True)
def _block_real_sockets(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fail immediately if any unit test attempts a real TCP socket connection."""

    def _deny_socket(*args: object, **kwargs: object) -> None:
        raise AssertionError(f"Real socket connection leaked during offline test: {args!r}")

    monkeypatch.setattr(socket, "create_connection", _deny_socket)


def _xlsx_bytes(sheets: dict[str, pd.DataFrame], *, header: bool = True) -> bytes:
    buf = io.BytesIO()
    with pd.ExcelWriter(buf, engine="openpyxl") as writer:
        for name, df in sheets.items():
            df.to_excel(writer, sheet_name=name, index=False, header=header)
    return buf.getvalue()


def _zip_bytes(members: dict[str, bytes]) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for name, payload in members.items():
            zf.writestr(name, payload)
    return buf.getvalue()


def _assert_parquet_odcs_and_pii(
    pq_path: Path,
    spec: DatasetSpec,
    declared_schema: object | None = None,
) -> pd.DataFrame:
    assert pq_path.is_file()
    verify_parquet_receipt(pq_path)
    odcs_path = pq_path.with_suffix(".odcs.json")
    assert odcs_path.is_file()
    saved_contract = json.loads(odcs_path.read_text(encoding="utf-8"))
    assert_odcs_arrow_parity(pq_path, saved_contract)
    rebuilt = build_odcs_contract_from_parquet(pq_path, spec)
    assert_odcs_arrow_parity(pq_path, rebuilt)
    if declared_schema is not None:
        schema_contract = build_odcs_contract(declared_schema, spec)  # type: ignore[arg-type]
        assert_odcs_arrow_parity(pq_path, schema_contract)
    df = pd.read_parquet(pq_path)
    assert_entity_grain_pii_clean(df, entity_grain="voter_aggregate", context=pq_path.name)
    return df


# ---------------------------------------------------------------------------
# 1. Cross-module contract, tier, entity_grain, and county FIPS invariants
# ---------------------------------------------------------------------------


def test_all_six_race_modules_declare_metadata_odcs_and_exact_county_counts() -> None:
    expected = [
        (race_al, "state_admin_race_al", "A", 67, race_al.AL_COUNTY_NAME_TO_FIPS, "01"),
        (race_fl, "state_admin_race_fl", "A", 67, race_fl.FL_COUNTY_NAME_TO_FIPS, "12"),
        (race_la, "state_admin_race_la", "A", 64, race_la.LA_PARISH_NAME_TO_FIPS, "22"),
        (race_nc, "state_admin_race_nc", "C", 100, race_nc.NC_COUNTY_NAME_TO_FIPS, "37"),
        (race_sc, "state_admin_race_sc", "A", 46, race_sc.SC_COUNTY_NAME_TO_FIPS, "45"),
        (race_wa, "state_admin_race_wa", "A", 39, race_wa.WA_COUNTY_NAME_TO_FIPS, "53"),
    ]
    for mod, name, tier, count, fips_map, state_prefix in expected:
        assert mod.CONNECTOR_NAME == name
        assert mod.CONNECTOR_TIER == tier
        assert mod.ENTITY_GRAIN == "voter_aggregate"
        assert isinstance(mod.DATASET_SPECS, dict) and len(mod.DATASET_SPECS) >= 2
        for spec in mod.DATASET_SPECS.values():
            assert isinstance(spec, DatasetSpec)
            assert spec.entity_grain == "voter_aggregate"
        assert len(fips_map) == count
        assert len(set(fips_map.values())) == count
        assert all(fp.startswith(state_prefix) and len(fp) == 5 for fp in fips_map.values())

    # Spot-check famous FIPS exceptions
    assert race_fl.FL_COUNTY_NAME_TO_FIPS["MIAMI DADE"] == "12086"
    assert race_fl.FL_COUNTY_NAME_TO_FIPS["DESOTO"] == "12027"
    assert len(race_fl.FL_COUNTY_CODE_TO_FIPS) == 67
    assert len(race_wa.WA_COUNTY_CODE_TO_FIPS) == 39


# ---------------------------------------------------------------------------
# 2. Alabama (Tier A): ALVR monthly + 2018 race turnout + precinct ZIPs
# ---------------------------------------------------------------------------


def test_race_al_mock_end_to_end_and_offline_fail_closed(tmp_path: Path) -> None:
    # ALVR-2026.xlsx with blank col 0-1 headers, multi-row ACTIVE/INACTIVE headers, and R2=TOTAL
    jan_grid = pd.DataFrame(
        [
            ["ALABAMA VOTER REGISTRATION STATISTICS - JANUARY 2026", None, None, None, None, None],
            [None, None, "ACTIVE", None, "INACTIVE", None],
            [None, None, "WHITE", "BLACK", "WHITE", "BLACK"],
            ["TOTAL", None, 25000, 10000, 1500, 800],
            ["Autauga", None, 20000, 6000, 1000, 500],
            ["De Kalb", None, 3000, 1000, 300, 100],
            ["ST_CLAIR", None, 2000, 3000, 200, 200],
        ]
    )
    nov_grid = pd.DataFrame(
        [
            ["ALABAMA VOTER REGISTRATION STATISTICS - NOVEMBER 2026", None, None, None],
            [None, None, "ACTIVE", None],
            [None, None, "WHITE", "OTHER"],
            ["Autauga", None, 20500, 400],
        ]
    )
    alvr_bytes = _xlsx_bytes({"JAN": jan_grid, "NOV": nov_grid}, header=False)

    t18_grid = pd.DataFrame(
        [
            ["2018 General Election Participation by Race", None, None, None],
            ["County", "Race", "Registered", "Voted"],
            ["Autauga", "White", 30000, 18000],
            ["Autauga", "Black", 8000, 4000],
            ["State Total", "All", 38000, 22000],
        ]
    )
    t18_bytes = _xlsx_bytes({"2018Race": t18_grid}, header=False)

    # Wide-transposed per-county precinct workbook with REGISTERED VOTERS - TOTAL=0.0
    autauga_pct = pd.DataFrame(
        {
            "Contest Title": [
                "REGISTERED VOTERS - TOTAL",
                "BALLOTS CAST - BLANK",
                "U.S. PRESIDENT",
            ],
            "Party": ["", "", "REP"],
            "Candidate": ["TOTAL", "BLANK", "Candidate A"],
            "Pct 101": [0.0, 14, 520],
            "Pct 102": [0.0, 9, 410],
        }
    )
    pct_zip_bytes = _zip_bytes({"Autauga.xlsx": _xlsx_bytes({"Sheet1": autauga_pct})})

    def _handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url.endswith("ALVR-2026.xlsx"):
            return httpx.Response(200, content=alvr_bytes)
        if url.endswith("2018GeneralTotalsByRace.xlsx"):
            return httpx.Response(200, content=t18_bytes)
        if url.endswith("2026GeneralElectionPrecinctResults.zip"):
            return httpx.Response(200, content=pct_zip_bytes)
        return httpx.Response(404)

    res = race_al.run_race_al(
        data_dir=tmp_path,
        precinct_zip_urls=[race_al.AL_PRECINCT_2026G_ZIP_URL],
        transport=httpx.MockTransport(_handler),
    )

    # Strict Tier A path isolation
    assert res.paths.tier == "A"
    assert "companions/state_admin/race_al" in res.paths.external_dir.as_posix()
    assert "companions_local" not in res.paths.external_dir.as_posix()

    assert res.vr_parquet is not None
    df_vr = _assert_parquet_odcs_and_pii(
        res.vr_parquet,
        race_al.DATASET_SPECS["al_vr_race_monthly"],
        race_al.AL_VR_RACE_MONTHLY_SCHEMA,
    )
    # 3 counties x 4 cols in JAN (12) + 1 county x 2 cols in NOV (2) = 14 rows; TOTAL row excluded!
    assert len(df_vr) == 14
    assert set(df_vr["county_fips_2022"].tolist()) == {"01001", "01049", "01115"}
    assert "TOTAL" not in set(df_vr["county_name"].tolist())
    assert set(df_vr["registration_status"].tolist()) == {"active", "inactive"}

    assert res.turnout_2018_parquet is not None
    df_t18 = _assert_parquet_odcs_and_pii(
        res.turnout_2018_parquet,
        race_al.DATASET_SPECS["al_turnout_race_2018"],
        race_al.AL_TURNOUT_RACE_2018_SCHEMA,
    )
    assert len(df_t18) == 2
    assert (
        pytest.approx(float(df_t18.loc[df_t18["race_group"] == "white", "turnout_rate"].iloc[0]))
        == 0.6
    )

    assert res.precinct_parquet is not None
    df_pct = _assert_parquet_odcs_and_pii(
        res.precinct_parquet,
        race_al.DATASET_SPECS["al_precinct_results"],
        race_al.AL_PRECINCT_RESULTS_SCHEMA,
    )
    assert len(df_pct) == 6
    assert int(df_pct["is_zero_reg_sentinel"].sum()) == 2
    assert int(df_pct["is_blank_ballots_row"].sum()) == 2

    # HTML discovery helper
    links = race_al.discover_al_election_data_links(
        '<a href="/sites/default/files/ALVR-2025.xlsx">VR</a>'
        '<a href="/sites/default/files/2018GeneralTotalsByRace.xlsx">Race</a>'
        '<a href="/sites/default/files/2026GeneralElectionPrecinctResults.zip">Pct</a>'
    )
    assert (
        len(links["vr"]) == 1
        and len(links["race_turnout"]) == 1
        and len(links["precinct_zips"]) == 1
    )

    # Offline reuse works after removing raw cache; fresh dir fails closed
    for f in res.paths.raw_dir.glob("*"):
        f.unlink()
    res_off = race_al.run_race_al(
        data_dir=tmp_path,
        precinct_zip_urls=[race_al.AL_PRECINCT_2026G_ZIP_URL],
        offline=True,
    )
    assert res_off.vr_row_count == 14 and res_off.precinct_row_count == 6

    with pytest.raises(FileNotFoundError):
        race_al.run_race_al(data_dir=tmp_path / "empty_offline", offline=True)


# ---------------------------------------------------------------------------
# 3. Florida (Tier A): Bookclosing race x party + Over/Undervote + Daily VBM
# ---------------------------------------------------------------------------


def test_race_fl_reads_white_not_hispanic_as_white() -> None:
    labels = ("White, Not Hispanic", "White Non-Hispanic", "Black, Not Hispanic", "Hispanic")
    groups = [race_fl.normalize_fl_race(label) for label in labels]
    assert groups == ["white", "white", "black", "hispanic"]


def test_race_fl_mock_end_to_end_and_precinct_recount_dedup(tmp_path: Path) -> None:
    # Bookclosing XLSX with 7 banner/blank rows (r0..r6), header at r7, right-padded names, Total
    bc_rows = [
        ["Florida Department of State - Division of Elections", None, None, None, None, None],
        ["Voter Registration - By County and Party and Race", None, None, None, None, None],
        [None, None, None, None, None, None],
        ["Book Closing: October 15, 2026", None, None, None, None, None],
        [None, None, None, None, None, None],
        [None, None, None, None, None, None],
        [None, None, None, None, None, None],
        ["County", "Party", "Black, Not Hispanic", "Hispanic", "White, Not Hispanic", "Total"],
        ["Alachua                  ", "Republican", 1200, 3400, 45000, 49600],
        ["Alachua                  ", "Democrat", 28000, 8100, 42000, 78100],
        ["Miami-Dade               ", "No Party Affiliation", 15000, 290000, 60000, 365000],
        ["DeSoto                   ", "Republican", 400, 1200, 7500, 9100],
        ["Total", "", 44600, 302700, 154500, 501800],
    ]
    bc_bytes = _xlsx_bytes({"PartyByRace": pd.DataFrame(bc_rows)}, header=False)

    # Multi-block Summary Over/Undervote XLSX with redacted '*' and padded ' NA '
    ou_rows = [
        ["2024 General Election Overvote / Undervote Summary", None, None, None, None],
        ["President of the United States", None, None, None, None],
        ["County", "Votes Cast", "Overvotes", "Undervotes", "Total Ballots"],
        ["Alachua       ", "130,000", "45", "655", "130,700"],
        ["DeSoto        ", "11,000", "*", " NA ", "11,005"],
        ["Statewide Total", "141,000", "45", "655", "141,705"],
    ]
    ou_bytes = _xlsx_bytes({"Summary": pd.DataFrame(ou_rows)}, header=False)

    # Daily VBM TXT TSV with commas, trailing space in ElectionName, and 'State Totals' trap
    vbm_tsv = (
        "ElectionNumber\tElectionDate\tElectionName\tCountyName\tStatType\t"
        "TotalRep\tTotalDem\tTotalOth\tTotalNpa\tGrandTotal\tCompileDate\n"
        "50901\t2026-11-03\t2026 General Election   \tAlachua\tVbmVoted\t"
        "12,345\t23,456\t500\t4,000\t40,301\t2026-12-18\n"
        "50901\t2026-11-03\t2026 General Election   \tMiami-Dade\tVbmVoted\t"
        "50,000\t60,000\t1,000\t40,000\t151,000\t2026-12-18\n"
        "50901\t2026-11-03\t2026 General Election   \tState Totals\tVbmVoted\t"
        "62,345\t83,456\t1,500\t44,000\t191,301\t2026-12-18\n"
    ).encode("utf-8")

    def _handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "party-by-county-by-race" in url:
            return httpx.Response(200, content=bc_bytes)
        if "overunderreport" in url:
            return httpx.Response(200, content=ou_bytes)
        if "Stats_50901" in url:
            return httpx.Response(200, content=vbm_tsv)
        return httpx.Response(404)

    res = race_fl.run_race_fl(
        data_dir=tmp_path,
        daily_vbm_urls=[race_fl.FL_DAILY_VBM_VOTED_URL],
        transport=httpx.MockTransport(_handler),
    )

    assert res.bookclosing_parquet is not None
    df_bc = _assert_parquet_odcs_and_pii(
        res.bookclosing_parquet,
        race_fl.DATASET_SPECS["fl_bookclosing_race_party"],
        race_fl.FL_BOOKCLOSING_RACE_SCHEMA,
    )
    assert set(df_bc["county_fips_2022"].tolist()) == {"12001", "12027", "12086"}
    assert (
        int(df_bc["registered_voters"].sum()) == 501800
    )  # Exact match; Total footer not double-counted!

    assert res.over_under_parquet is not None
    df_ou = _assert_parquet_odcs_and_pii(
        res.over_under_parquet,
        race_fl.DATASET_SPECS["fl_over_undervote_residual"],
        race_fl.FL_OVER_UNDERVOTE_SCHEMA,
    )
    assert len(df_ou) == 2
    ala = df_ou[df_ou["county_fips_2022"] == "12001"].iloc[0]
    assert int(ala["residual_votes"]) == 700
    assert pytest.approx(float(ala["residual_vote_rate"])) == 700 / 130700
    des = df_ou[df_ou["county_fips_2022"] == "12027"].iloc[0]
    assert bool(des["overvotes_redacted"]) is True and pd.isna(des["overvotes"])

    assert res.daily_vbm_parquet is not None
    df_vbm = _assert_parquet_odcs_and_pii(
        res.daily_vbm_parquet,
        race_fl.DATASET_SPECS["fl_daily_vbm_ev"],
        race_fl.FL_DAILY_VBM_EV_SCHEMA,
    )
    # State Totals filtered out -> 2 counties, sum = 191,301 (not 382,602!)
    assert len(df_vbm) == 2
    assert int(df_vbm["grand_total"].sum()) == 191301
    assert df_vbm["election_name"].iloc[0] == "2026 General Election"

    # Precinct recount deduplication (70 files for 67 counties -> dedup LAK/ORA/SUM)
    dup_members = [
        "LAK_PctResults20260818.txt",
        "LAK_PctResults20260818_Recount.txt",
        "ORA_PctResults20260818.txt",
        "ORA_PctResults20260818_Recount.txt",
        "WAS_PctResults20260818.txt",
    ]
    dedup_base = race_fl.deduplicate_fl_precinct_zip_members(dup_members, prefer_recount=False)
    assert dedup_base == [
        "LAK_PctResults20260818.txt",
        "ORA_PctResults20260818.txt",
        "WAS_PctResults20260818.txt",
    ]
    dedup_rec = race_fl.deduplicate_fl_precinct_zip_members(dup_members, prefer_recount=True)
    assert "LAK_PctResults20260818_Recount.txt" in dedup_rec and len(dedup_rec) == 3

    # Headerless 19-column TSV ZIP parsing
    row19 = "\t".join(
        [
            "WAS",
            "Washington",
            "50901",
            "2026-08-18",
            "2026 Primary",
            "P01",
            "0",
            "0",
            "0",
            "0",
            "0",
            "Governor",
            "GOV",
            "0",
            "Alice",
            "DEM",
            "0",
            "0",
            "1,250",
        ]
    ).encode("latin-1")
    zpath = tmp_path / "fl_pct.zip"
    zpath.write_bytes(
        _zip_bytes(
            {
                "WAS_PctResults20260818.txt": row19 + b"\n",
                "WAS_PctResults20260818_Recount.txt": row19 + b"\n",
            }
        )
    )
    df_pct = race_fl.parse_fl_precinct_results_zip(zpath)
    assert len(df_pct) == 1 and int(df_pct["votes"].iloc[0]) == 1250
    assert df_pct["county_fips_2022"].iloc[0] == "12133"

    with pytest.raises(FileNotFoundError):
        race_fl.run_race_fl(data_dir=tmp_path / "empty_fl", offline=True)


# ---------------------------------------------------------------------------
# 4. Louisiana (Tier A): 64-parish Race/Party + Age/Gender XLSX
# ---------------------------------------------------------------------------


def test_race_la_mock_end_to_end_and_parish_normalization(tmp_path: Path) -> None:
    sheet1 = pd.DataFrame(
        [
            [
                "LOUISIANA STATEWIDE VOTER REGISTRATION - DECEMBER 1, 2026",
                None,
                None,
                None,
                None,
                None,
            ],
            ["PARISH", "WHITE", None, "BLACK", None, "TOTAL"],
            [None, "DEM", "REP", "DEM", "REP", "TOTAL"],
            ["ACADIA - 01", 8000, 14000, 4500, 300, 26800],
            ["East Baton Rouge Parish", 42000, 75000, 95000, 4000, 216000],
            ["ST. JOHN THE BAPTIST PAR\xa048", 3000, 4000, 12000, 500, 19500],
            ["DeSoto Parish", 2500, 6000, 4800, 250, 13550],
            ["LaSalle - 30", 800, 5200, 300, 50, 6350],
            ["STATEWIDE TOTAL", 56300, 104200, 116600, 5100, 282200],
        ]
    )
    sheet2 = pd.DataFrame(
        [
            ["LOUISIANA VOTER REGISTRATION BY AGE AND SEX", None, None, None, None],
            ["PARISH", "MALE", "FEMALE", "18-24", "65+"],
            ["ACADIA - 01", 12500, 14300, 2800, 6100],
            ["East Baton Rouge Parish", 101000, 115000, 24000, 48000],
            ["TOTAL", 113500, 129300, 26800, 54100],
        ]
    )
    la_bytes = _xlsx_bytes({"RaceParty": sheet1, "AgeSex": sheet2}, header=False)

    def _handler(request: httpx.Request) -> httpx.Response:
        if str(request.url).endswith("2026_1201_sta_comb.xlsx"):
            return httpx.Response(200, content=la_bytes)
        return httpx.Response(404)

    res = race_la.run_race_la(data_dir=tmp_path, transport=httpx.MockTransport(_handler))
    assert res.paths.tier == "A"
    assert res.race_party_parquet is not None and res.gender_age_parquet is not None

    df_rp = _assert_parquet_odcs_and_pii(
        res.race_party_parquet,
        race_la.DATASET_SPECS["la_vr_race_party"],
        race_la.LA_VR_RACE_PARTY_SCHEMA,
    )
    assert set(df_rp["county_fips_2022"].tolist()) == {"22001", "22031", "22033", "22059", "22095"}
    assert set(df_rp["snapshot_date"].tolist()) == {"2026-12-01"}
    # Exclude STATEWIDE TOTAL -> sum of 'all'/'all' totals == 282,200
    tot_sum = int(
        df_rp[(df_rp["race_group"] == "all") & (df_rp["party_group"] == "all")]["voter_count"].sum()
    )
    assert tot_sum == 282200

    df_ga = _assert_parquet_odcs_and_pii(
        res.gender_age_parquet,
        race_la.DATASET_SPECS["la_vr_gender_age"],
        race_la.LA_VR_GENDER_AGE_SCHEMA,
    )
    assert set(df_ga["dimension"].tolist()) == {"gender", "age_band"}
    assert set(df_ga["category"].tolist()) == {"male", "female", "18_24", "65_plus"}

    # Discovery helper
    urls = race_la.discover_la_statewide_urls(
        '<a href="/Data/Registration_Statistics/statewide/2026_1201_sta_comb.xlsx">Dec</a>'
        '<a href="/Data/Registration_Statistics/statewide/2026_1001_sta_comb.xls">Oct</a>'
    )
    assert len(urls) == 2

    with pytest.raises(FileNotFoundError):
        race_la.run_race_la(data_dir=tmp_path / "empty_la", offline=True)


# ---------------------------------------------------------------------------
# 5. North Carolina (Tier C PII-stream/shred + Tier A audit/deceased/pct)
# ---------------------------------------------------------------------------


def test_race_nc_pii_stream_shred_tier_isolation_and_fail_closed_offline(tmp_path: Path) -> None:
    # 1. Mock Tier C absentee ZIP packed with voter PII + relative_request_name/address + birth_year
    abs_csv = (
        "county_desc,election_dt,ncid,voter_reg_num,voter_first_name,voter_last_name,"
        "voter_street_address,ballot_mail_street_address,other_mail_addr1,"
        "relative_request_name,relative_request_address,voter_party_code,race,ethnicity,"
        "gender,birth_year,ballot_req_type,ballot_rtn_status,ballot_rtn_reason\n"
        "WAKE,11/05/2024,AA123456,0000111,Jane,Doe,123 Main St,PO Box 1,456 Elm,"
        "John Doe,123 Main St,DEM,BLACK or AFRICAN AMERICAN,NOT HISPANIC or NOT LATINO,"
        "F,1988,MAIL,ACCEPTED,\n"
        "WAKE,11/05/2024,AA123457,0000112,Bob,Smith,789 Oak St,PO Box 2,,"
        ",,DEM,BLACK or AFRICAN AMERICAN,NOT HISPANIC or NOT LATINO,"
        "F,1986,MAIL,ACCEPTED,\n"
        "DURHAM,11/05/2024,BB999999,0000222,Alice,Lee,10 Pine Rd,,,"
        ",,REP,WHITE,NOT HISPANIC or NOT LATINO,M,1935,MAIL,SPOILED,WITNESS INFO INCOMPLETE\n"
    ).encode("utf-8")
    abs_zip_bytes = _zip_bytes({"absentee_20241105.csv": abs_csv})

    # 2. Mock Tier C UTF-16 LE BOM + TAB-delimited provisional TXT with phone_num & 'voted_dt  '
    prov_txt = (
        "county_name\tvoted_dt  \tvoter_reg_num\tfull_name\tres_addr_line1\tphone_num\t"
        "race\tethnicity\tgender\tparty\tage\tvoting_method\tpv_status\tpv_reason\n"
        "WAKE\t11/05/2024\t009988\tJane Doe\t123 Main\t919-555-1234\t"
        "BLACK\tNL\tF\tDEM\t29\tPROVISIONAL\tAPPROVED\t\x00\n"
        "MCDOWELL\t11/05/2024\t009989\tJohn Roe\t55 Hill\t828-555-9999\t"
        "WHITE\tNL\tM\tREP\t19\tPROVISIONAL\tNOT COUNTED\tNOT REGISTERED\n"
    ).encode("utf-16")

    # 3. Mock Tier C CR-only RegistrationRepair.csv with full PII
    repair_bytes = (
        "County,Full Name,Residential Address,Voter Reg #,NCID #\r"
        "WAKE,Jane Doe,123 Main St,00111,AA111\r"
        "WAKE,John Doe,124 Main St,00112,AA112\r"
        "NEW HANOVER,Sam Roe,9 Coast Rd,00222,BB222\r"
    ).encode("utf-8")

    # 4. Mock Tier A UTF-16 LE BOM DeceasedVoterAudit with Excel 'sep=,' on Line 0
    deceased_bytes = (
        "sep=,\r\n"
        "County_Name,MonthName,CurrentYRRemovals,PreviousYRRemovals,PercentDiff\r\n"
        "WAKE,November,410,390,5.13%\r\n"
        "DURHAM,November,150,160,-6.25%\r\n"
    ).encode("utf-16")

    # 5. Mock Tier A 2024G Sample Audit XLSX (sheet 'Export')
    audit_df = pd.DataFrame(
        {
            "County": ["WAKE", "DURHAM"],
            "Precinct": ["01-01", "02-05"],
            "Contest": ["US PRESIDENT", "US PRESIDENT"],
            "Choice": ["Candidate A", "Candidate A"],
            "Machine Count": [1200, 950],
            "Hand Count": [1200, 951],
            "Difference": [0, 1],
        }
    )
    audit_bytes = _xlsx_bytes({"Export": audit_df})

    # 6. Mock Tier A Mode-Split Precinct Results ZIP
    pct_tsv = (
        "County\tElection Date\tPrecinct\tContest Name\tChoice\tChoice Party\t"
        "Election Day\tEarly Voting\tAbsentee by Mail\tProvisional\tTotal Votes\n"
        "WAKE\t11/05/2024\t01-01\tUS PRESIDENT\tCandidate A\tDEM\t400\t700\t90\t10\t1200\n"
    ).encode("utf-8")
    pct_zip_bytes = _zip_bytes({"results_pct_20241105.txt": pct_tsv})

    def _handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "absentee_20241105.zip" in url:
            return httpx.Response(200, content=abs_zip_bytes)
        if "provisional_20241105.txt" in url:
            return httpx.Response(200, content=prov_txt)
        if "RegistrationRepair.csv" in url:
            return httpx.Response(200, content=repair_bytes)
        if "DeceasedVoterAudit" in url:
            return httpx.Response(200, content=deceased_bytes)
        if "Sample%20Audit" in url or "Sample Audit" in url:
            return httpx.Response(200, content=audit_bytes)
        if "results_pct_20241105.zip" in url:
            return httpx.Response(200, content=pct_zip_bytes)
        return httpx.Response(404)

    res = race_nc.run_race_nc(
        data_dir=tmp_path,
        repair_url=race_nc.NC_REGISTRATION_REPAIR_URL,
        pct_results_urls=[race_nc.NC_PCT_RESULTS_2024G_URL],
        min_free_gib=0.01,
        transport=httpx.MockTransport(_handler),
    )

    # Tier isolation check: Tier C in companions_local/, Tier A in companions/
    assert "companions_local/state_admin/race_nc" in res.tier_c_paths.external_dir.as_posix()
    assert "companions/state_admin/race_nc" in res.tier_a_paths.external_dir.as_posix()
    assert "companions_local" not in res.tier_a_paths.external_dir.as_posix()

    # Immediate raw PII shredding proof!
    assert sorted(res.shredded_raw_files) == [
        "RegistrationRepair.csv",
        "absentee_20241105.zip",
        "provisional_20241105.txt",
    ]
    assert list(res.tier_c_paths.raw_dir.glob("*")) == []

    # Verify all 6 Parquets pass ODCS parity + zero PII columns!
    assert res.absentee_parquet is not None
    df_abs = _assert_parquet_odcs_and_pii(
        res.absentee_parquet,
        race_nc.DATASET_SPECS["nc_absentee_agg"],
        race_nc.NC_ABSENTEE_AGG_SCHEMA,
    )
    assert int(df_abs["ballot_count"].sum()) == 3
    assert set(df_abs["age_band_5yr"].tolist()) == {"35-39", "85+"}
    assert not (set(c.lower() for c in df_abs.columns) & race_nc.NC_DROPPED_PII_COLUMNS)

    assert res.provisional_parquet is not None
    df_prov = _assert_parquet_odcs_and_pii(
        res.provisional_parquet,
        race_nc.DATASET_SPECS["nc_provisional_agg"],
        race_nc.NC_PROVISIONAL_AGG_SCHEMA,
    )
    assert set(df_prov["county_fips_2022"].tolist()) == {"37111", "37183"}
    assert set(df_prov["age_band_5yr"].tolist()) == {"18-19", "25-29"}
    assert "\x00" not in set(df_prov["reason"].tolist())
    assert "NONE" in set(df_prov["reason"].tolist())

    assert res.repair_parquet is not None
    df_rep = _assert_parquet_odcs_and_pii(
        res.repair_parquet,
        race_nc.DATASET_SPECS["nc_registration_repair_agg"],
        race_nc.NC_REPAIR_AGG_SCHEMA,
    )
    assert int(df_rep["voter_count"].sum()) == 3
    assert set(df_rep["county_fips_2022"].tolist()) == {"37129", "37183"}

    assert res.deceased_parquet is not None
    df_dec = _assert_parquet_odcs_and_pii(
        res.deceased_parquet,
        race_nc.DATASET_SPECS["nc_deceased_audit"],
        race_nc.NC_DECEASED_AUDIT_SCHEMA,
    )
    assert len(df_dec) == 2 and int(df_dec["current_yr_removals"].sum()) == 560

    assert res.sample_audit_parquet is not None
    df_aud = _assert_parquet_odcs_and_pii(
        res.sample_audit_parquet,
        race_nc.DATASET_SPECS["nc_sample_audit_2024g"],
        race_nc.NC_SAMPLE_AUDIT_SCHEMA,
    )
    assert len(df_aud) == 2 and int(df_aud["difference"].sum()) == 1

    assert res.pct_results_parquet is not None
    df_pct = _assert_parquet_odcs_and_pii(
        res.pct_results_parquet,
        race_nc.DATASET_SPECS["nc_pct_results_mode"],
        race_nc.NC_PCT_RESULTS_MODE_SCHEMA,
    )
    assert int(df_pct["early_voting_votes"].iloc[0]) == 700

    # Aggregate-safe absentee counts CSV quirk (col literally named '0' & typo 'ethncity_desc')
    counts_csv = tmp_path / "absentee_counts.csv"
    counts_csv.write_text(
        "county_name,election_dt    ,ethncity_desc,0\nWAKE,11/03/2026,NOT HISPANIC,42\n",
        encoding="utf-8",
    )
    df_cnt = race_nc.parse_nc_absentee_counts_county_csv(counts_csv)
    assert "ballot_count" in df_cnt.columns and int(df_cnt["ballot_count"].iloc[0]) == 42
    assert "ethnicity_desc" in df_cnt.columns and df_cnt["county_fips_2022"].iloc[0] == "37183"

    # PII-column-block proof: voter_aggregate guard rejects ncid/names/birth_year/phone
    for bad_col in ("ncid", "voter_first_name", "birth_year", "phone_num"):
        with pytest.raises(ValueError, match="PII guard blocked"):
            assert_entity_grain_pii_clean(
                pd.DataFrame({"State_Abbr": ["NC"], bad_col: ["x"]}),
                entity_grain="voter_aggregate",
            )

    # Offline receipt verification succeeds AFTER raw PII blobs were shredded!
    res_off = race_nc.run_race_nc(
        data_dir=tmp_path,
        repair_url=race_nc.NC_REGISTRATION_REPAIR_URL,
        pct_results_urls=[race_nc.NC_PCT_RESULTS_2024G_URL],
        offline=True,
    )
    assert res_off.row_counts["nc_absentee_agg"] == len(df_abs)

    # Fail-closed on tampered Tier C Parquet (SHA-256 mismatch)
    tampered = res.absentee_parquet
    tampered.write_bytes(tampered.read_bytes() + b"\x00")
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        race_nc.run_race_nc(data_dir=tmp_path, offline=True)

    # Fail-closed on missing receipt/parquet in empty offline directory
    with pytest.raises(FileNotFoundError):
        race_nc.run_race_nc(data_dir=tmp_path / "empty_nc", offline=True)

    # Fail-closed on disk headroom breach BEFORE downloading
    with pytest.raises(RuntimeError, match="Disk headroom floor breached"):
        race_nc.run_race_nc(
            data_dir=tmp_path / "low_disk",
            min_free_gib=1e9,
            transport=httpx.MockTransport(_handler),
        )

    # Safe shredding: caller-supplied local file outside raw_dir survives even with shred_raw=True;
    # regular file inside raw_dir is shredded; symlink inside raw_dir pointing out is refused.
    outside_rep = tmp_path / "outside_repair.csv"
    outside_rep.write_bytes(repair_bytes)
    res_keep = race_nc.run_race_nc(
        data_dir=tmp_path / "nc_keep",
        absentee_urls=[],
        provisional_urls=[],
        deceased_url=None,
        sample_audit_url=None,
        raw_repair_path=outside_rep,
        shred_raw=True,
    )
    assert outside_rep.exists() and res_keep.shredded_raw_files == ()

    from companions.common import paths_for

    nc_raw = paths_for(tmp_path / "nc_inroot", tier="C", subdir=race_nc.CONNECTOR_SUBDIR).raw_dir
    nc_raw.mkdir(parents=True, exist_ok=True)
    inside_rep = nc_raw / "inside_repair.csv"
    inside_rep.write_bytes(repair_bytes)
    res_in = race_nc.run_race_nc(
        data_dir=tmp_path / "nc_inroot",
        absentee_urls=[],
        provisional_urls=[],
        deceased_url=None,
        sample_audit_url=None,
        raw_repair_path=inside_rep,
        shred_raw=True,
    )
    assert not inside_rep.exists() and res_in.shredded_raw_files == ("inside_repair.csv",)

    link_rep = nc_raw / "escape_repair.csv"
    link_rep.symlink_to(outside_rep)
    with pytest.raises(ValueError, match="symlink"):
        race_nc.run_race_nc(
            data_dir=tmp_path / "nc_inroot",
            absentee_urls=[],
            provisional_urls=[],
            deceased_url=None,
            sample_audit_url=None,
            raw_repair_path=link_rep,
            shred_raw=True,
        )
    assert outside_rep.exists() and link_rep.is_symlink()


# ---------------------------------------------------------------------------
# 6. South Carolina (Tier A): SSRS calamine Excel + stripped headers + EV CSV
# ---------------------------------------------------------------------------


def test_race_sc_mock_end_to_end_ssrs_ffill_and_ev_csv(tmp_path: Path) -> None:
    # Multi-sheet SSRS absentee-by-race XLSX with merged blank counties & padded whitespace headers
    s1 = pd.DataFrame(
        [
            ["SC Absentee Statistics by Race", None, None, None, None, None],
            [
                " County ",
                " Race ",
                " Ballots Issued ",
                " Ballots Returned ",
                " Ballots Counted ",
                " Rejected ",
            ],
            ["Charleston ", "White", "10,000", "9,500", "9,450", "50"],
            [None, "Black", "4,000", "3,800", "3,760", "40"],
            ["Mc Cormick", "Non-White", "500", "480", "475", "5"],
            ["State Total", "Total", "14,500", "13,780", "13,685", "95"],
        ]
    )
    abs_bytes = _xlsx_bytes({"MailIn": s1}, header=False)

    vr_df = pd.DataFrame(
        [
            [" County ", " Race ", " Gender ", " Age Group ", " Voter Count "],
            ["Richland", "Black", "Female", "25-34", "18,200"],
            [None, None, "Male", "25-34", "14,100"],
            ["Total", "Total", "Total", "Total", "32,300"],
        ]
    )
    vr_bytes = _xlsx_bytes({"VR": vr_df}, header=False)

    # EV CSV with UTF-8 BOM, whitespace headers, trailing empty comma columns, and Total footer
    ev_csv_bytes = (
        "\ufeff County , Day 1 , Total Early Votes ,,,\n"
        'Charleston, "1,200", "45,678",,,\n'
        'Richland, 900, "38,100",,,\n'
        'State Total, "2,100", "83,778",,,\n'
    ).encode("utf-8")

    def _handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "Absentee-Statistics-by-Race" in url:
            return httpx.Response(200, content=abs_bytes)
        if "VR-Totals-Race" in url:
            return httpx.Response(200, content=vr_bytes)
        if "EV-Totals" in url:
            return httpx.Response(200, content=ev_csv_bytes)
        return httpx.Response(404)

    res = race_sc.run_race_sc(data_dir=tmp_path, transport=httpx.MockTransport(_handler))

    assert res.absentee_parquet is not None
    df_abs = _assert_parquet_odcs_and_pii(
        res.absentee_parquet,
        race_sc.DATASET_SPECS["sc_absentee_race"],
        race_sc.SC_ABSENTEE_RACE_SCHEMA,
    )
    assert len(df_abs) == 3
    assert set(df_abs["county_fips_2022"].tolist()) == {"45019", "45065"}
    assert int(df_abs["ballots_counted"].sum()) == 9450 + 3760 + 475

    assert res.vr_parquet is not None
    df_vr = _assert_parquet_odcs_and_pii(
        res.vr_parquet,
        race_sc.DATASET_SPECS["sc_vr_race_demographics"],
        race_sc.SC_VR_RACE_DEMOGRAPHICS_SCHEMA,
    )
    assert len(df_vr) == 2 and int(df_vr["registered_voters"].sum()) == 32300

    assert res.ev_parquet is not None
    df_ev = _assert_parquet_odcs_and_pii(
        res.ev_parquet,
        race_sc.DATASET_SPECS["sc_early_voting_totals"],
        race_sc.SC_EARLY_VOTING_SCHEMA,
    )
    assert len(df_ev) == 2 and int(df_ev["early_votes_total"].sum()) == 45678 + 38100

    # SSRS CSV fallback with Textbox9 column + BOM
    ssrs_csv = tmp_path / "VR-Totals-Race-County-Gender-Age-2026-08-01.csv"
    ssrs_csv.write_bytes(
        "\ufeffTextbox9,County,Race,Gender,Age,Total\n"
        "Header,01-ABBEVILLE,White,F,45-54,12000\n".encode("utf-8")
    )
    df_ssrs = race_sc.parse_sc_vr_race_demographics(ssrs_csv)
    assert len(df_ssrs) == 1 and int(df_ssrs["registered_voters"].iloc[0]) == 12000
    assert df_ssrs["county_fips_2022"].iloc[0] == "45001"

    # Bannered SC EV CSV with per-polling-site detail subrows (must not double-count!)
    banner_ev = tmp_path / "EV-Totals-10-31-26-banner.csv"
    banner_ev.write_text(
        "Election Date,Report Date,,,,\n"
        "11/03/2026,11/2/2026,,,,\n"
        ",,,,,\n"
        "Jurisdiction,Election Name,Poll Place,10/19/2026,Total,,\n"
        'South Carolina,,,1000,"3,801",,\n'
        'Abbeville,Statewide General Election,,460,"3,801",,\n'
        ',,Abbeville Poll Site 1,460,"3,801",,\n',
        encoding="utf-8",
    )
    df_bev = race_sc.parse_sc_early_voting_csv(banner_ev)
    assert len(df_bev) == 1 and int(df_bev["early_votes_total"].iloc[0]) == 3801

    with pytest.raises(FileNotFoundError):
        race_sc.run_race_sc(data_dir=tmp_path / "empty_sc", offline=True)


# ---------------------------------------------------------------------------
# 7. Washington (Tier A): UWED SVRA + Reconciliation + Participation + SODA
# ---------------------------------------------------------------------------


def test_race_wa_mock_end_to_end_quarantine_and_soda_pagination(tmp_path: Path) -> None:
    # Real WA UWED Voter_County schema with 1 unassigned blank row (~3%)
    uwed_csv = (
        '"Year","CountyName","CountyCode","Election","Election_date",'
        '"Total_Pop","White_Pop","Black_Pop","Hispanic_Pop","Asian_Pop","OtherRace_Pop"\n'
        '2024,"King","KI","General_Nov__5_2024",2024-11-05,1100000,700000.5,70000.2,90000.1,190000.2,49999.0\n'
        '2024,"Adams","AD","General_Nov__5_2024",2024-11-05,6000,3200.0,10.0,2500.0,30.0,260.0\n'
        '2024,"","","General_Nov__5_2024",2024-11-05,30000,20000.0,1000.0,4000.0,3000.0,2000.0\n'
    ).encode("utf-8")

    # WA SOS Reconciliation with blank col 4 spacer and leading spaces on Email/Fax & dropbox
    recon_df = pd.DataFrame(
        {
            "Year": [2024, 2026, 2026],
            "Election Date": ["2024-11-05", "2026-11-03", "2026-11-03"],
            "Election Type": ["General", "General", "General"],
            "County": ["King", "King", "Statewide"],
            "": [None, None, None],
            "Registered Voters": [1400000, 1450000, 5000000],
            "Total Ballots Received": [1120000, "?", 3200000],
            "Received by Mail": [500000, 420000, 1500000],
            " Received by dropbox": [610000, 520000, 1680000],
            " Received by Email or Fax": [10000, 10000, 20000],
            "Total Ballots Counted": [1110000, 942000, 3170000],
            "Total Ballots Rejected": [10000, 8000, 30000],
            "Too Late": [4000, 3000, 11000],
            "No Signature": [1500, 1200, 4500],
            "Signature Mismatch": [4500, 3800, 14500],
            "Provisional Received": [500, 300, 1200],
            "Provisional Counted": [450, 270, 1050],
        }
    )
    recon_bytes = _xlsx_bytes({"Data": recon_df})

    # WA SOS VoterParticipation with embedded '0TOTAL' Age rows & '0.0%' strings in 2026
    part_df = pd.DataFrame(
        {
            "Year": [2026, 2026, 2026, 2026],
            "Election Date": ["2026-11-03"] * 4,
            "Election Type": ["General"] * 4,
            "County": ["King", "King", "King", "Statewide"],
            "Age": ["18-24", "25-34", "0TOTAL", "18-24"],
            "Gender": ["F", "F", "F", "F"],
            "Registered": [50000, 100000, 150000, 200000],
            "Ballots Cast": [0, 75000, 75000, 50000],
            "Turnout %": ["0.0%", "75.0%", "50.0%", "25.0%"],
        }
    )
    part_bytes = _xlsx_bytes({"Table": part_df})

    # SODA paginated response (2 pages with page_size=2)
    soda_page0 = [
        {
            "countycode": "KI",
            "precinctcode": "1001",
            "precinctname": "SEA 11-1001",
            "districttype": "Congressional",
            "districtcode": "07",
            "districtname": "Congressional District 7",
        },
        {
            "countycode": "AD",
            "precinctcode": "0100",
            "precinctname": "OTHELLO 1",
            "districttype": "Congressional",
            "districtcode": "04",
            "districtname": "Congressional District 4",
        },
    ]
    soda_page1 = [
        {
            "countycode": "YA",
            "precinctcode": "0200",
            "precinctname": "YAKIMA 2",
            "districttype": "Legislative",
            "districtcode": "15",
            "districtname": "Legislative District 15",
        }
    ]
    soda_offsets: list[str] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "Voter_Population_by_County" in url:
            return httpx.Response(200, content=uwed_csv)
        if "Reconciliation" in url:
            return httpx.Response(200, content=recon_bytes)
        if "VoterParticipation" in url:
            return httpx.Response(200, content=part_bytes)
        if "efcw-k4fa.json" in url:
            offset = request.url.params.get("$offset", "0")
            soda_offsets.append(offset)
            return httpx.Response(200, json=soda_page0 if offset == "0" else soda_page1)
        return httpx.Response(404)

    res = race_wa.run_race_wa(
        data_dir=tmp_path,
        soda_url=race_wa.WA_SODA_EFCW_URL,
        soda_page_size=2,
        transport=httpx.MockTransport(_handler),
    )

    assert res.uwed_parquet is not None
    df_u = _assert_parquet_odcs_and_pii(
        res.uwed_parquet,
        race_wa.DATASET_SPECS["wa_uwed_voter_county"],
        race_wa.WA_UWED_VOTER_COUNTY_SCHEMA,
    )
    assert len(df_u) == 3
    assert int(df_u["is_unassigned_county"].sum()) == 1
    assert set(df_u.loc[~df_u["is_unassigned_county"], "county_fips_2022"].tolist()) == {
        "53001",
        "53033",
    }

    assert res.reconciliation_parquet is not None
    df_r = _assert_parquet_odcs_and_pii(
        res.reconciliation_parquet,
        race_wa.DATASET_SPECS["wa_sos_reconciliation"],
        race_wa.WA_SOS_RECONCILIATION_SCHEMA,
    )
    assert len(df_r) == 2  # Statewide row excluded!
    assert int(df_r.loc[df_r["Year"] == 2026, "ballots_received_dropbox"].iloc[0]) == 520000
    assert int(df_r.loc[df_r["Year"] == 2026, "ballots_received_efax"].iloc[0]) == 10000

    assert res.participation_parquet is not None
    df_p = _assert_parquet_odcs_and_pii(
        res.participation_parquet,
        race_wa.DATASET_SPECS["wa_sos_voter_participation"],
        race_wa.WA_SOS_VOTER_PARTICIPATION_SCHEMA,
    )
    # 0TOTAL and Statewide excluded -> 2 rows, ballots sum = 75,000 (not 150,000!)
    assert len(df_p) == 2
    assert int(df_p["ballots_cast"].sum()) == 75000
    assert (
        pytest.approx(float(df_p.loc[df_p["age_group"] == "18-24", "turnout_rate"].iloc[0])) == 0.0
    )
    assert (
        pytest.approx(float(df_p.loc[df_p["age_group"] == "25-34", "turnout_rate"].iloc[0])) == 0.75
    )

    assert res.soda_parquet is not None
    df_s = _assert_parquet_odcs_and_pii(
        res.soda_parquet,
        race_wa.DATASET_SPECS["wa_soda_precinct_crosswalk"],
        race_wa.WA_SODA_CROSSWALK_SCHEMA,
    )
    assert soda_offsets == ["0", "2"] and len(df_s) == 3
    assert set(df_s["county_fips_2022"].tolist()) == {"53001", "53033", "53077"}

    # Corrupt WA UWED Registrant_County (99.65% blank county) quarantined & rejected!
    corrupt_csv = tmp_path / "Registrant_Population_by_County_Race_Year.csv"
    corrupt_csv.write_text(
        '"Year","CountyName","CountyCode","Total_Pop","White_Pop"\n'
        '2024,"Adams","AD",100,60\n'
        '2024,"","",29000000,19000000\n',
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="Quarantined corrupt WA UWED file"):
        race_wa.parse_wa_uwed_voter_county_csv(corrupt_csv)

    # All-NaN / non-numeric / zero-sum / negative / infinite Total_Pop cannot bypass quarantine!
    for label, pop_rows in (
        ("all_nan", '2024,"Adams","AD","",\n2024,"","",NA,\n'),
        ("zero_sum", '2024,"Adams","AD",0,0\n2024,"","",0,0\n'),
        ("negative", '2024,"Adams","AD",-5,0\n2024,"King","KI",100,60\n'),
        ("non_finite", '2024,"Adams","AD",inf,0\n'),
    ):
        bad_pop = tmp_path / f"wa_uwed_{label}.csv"
        bad_pop.write_text(
            f'"Year","CountyName","CountyCode","Total_Pop","White_Pop"\n{pop_rows}',
            encoding="utf-8",
        )
        with pytest.raises(ValueError, match="Quarantined corrupt WA UWED file"):
            race_wa.parse_wa_uwed_voter_county_csv(bad_pop)

    # Tier A refuses residential-address SODA 37cr-k5cr
    with pytest.raises(ValueError, match="37cr-k5cr"):
        race_wa.run_race_wa(
            data_dir=tmp_path / "bad_soda",
            uwed_url=None,
            reconciliation_url=None,
            participation_url=None,
            soda_url="https://data.wa.gov/resource/37cr-k5cr.json",
            transport=httpx.MockTransport(_handler),
        )

    with pytest.raises(FileNotFoundError):
        race_wa.run_race_wa(data_dir=tmp_path / "empty_wa", offline=True)


# ---------------------------------------------------------------------------
# 8. Optional real-harvest smoke test (env-gated, zero hardcoded paths!)
# ---------------------------------------------------------------------------


@pytest.mark.real_data
def test_real_wa_uwed_harvest_if_present() -> None:
    harvest_dir = os.environ.get("EAVS_HARVEST_DIR", "").strip()
    if not harvest_dir:
        pytest.skip("EAVS_HARVEST_DIR not set.")
    candidate = (
        Path(harvest_dir) / "wa_uwed" / "Voter_Population_by_County_Race_Year_2026-09-15.csv"
    )
    if not candidate.is_file():
        pytest.skip(f"WA UWED harvest CSV not present at {candidate}.")
    df = race_wa.parse_wa_uwed_voter_county_csv(candidate)
    assigned = df[~df["is_unassigned_county"]]
    assert assigned["county_fips_2022"].nunique() == 39
    assert_entity_grain_pii_clean(df, entity_grain="voter_aggregate")
    # Also verify corrupt Registrant_Population_by_County is rejected if present
    corrupt = (
        Path(harvest_dir) / "wa_uwed" / "Registrant_Population_by_County_Race_Year_2026-09-15.csv"
    )
    if corrupt.is_file():
        with pytest.raises(ValueError, match="Quarantined corrupt WA UWED file"):
            race_wa.parse_wa_uwed_voter_county_csv(corrupt)
