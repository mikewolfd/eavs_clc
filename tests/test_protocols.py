"""Offline unit tests for Wave 3 multi-state protocol engines and Tier B RDH API."""

from __future__ import annotations

import base64
import io
import json
from pathlib import Path
import struct
from typing import Any
from urllib import parse
import zipfile

import httpx
import pandas as pd
import pyarrow as pa
import pytest

from companions.common import verify_parquet_receipt
from companions.odcs import (
    assert_odcs_arrow_parity,
    build_odcs_contract,
    build_odcs_contract_from_parquet,
)
from companions.protocols import civera, clarity, enhanced_voting, rdh_api, tx_tlc_ckan

REPO_ROOT = Path(__file__).resolve().parents[1]

PROTOCOL_MODULES = (
    enhanced_voting,
    civera,
    clarity,
    tx_tlc_ckan,
    rdh_api,
)


def _assert_parquet_odcs_parity(
    pq_path: Path,
    declared_schema: pa.Schema,
    spec_key: str,
    module: Any,
) -> None:
    spec = module.DATASET_SPECS[spec_key]
    contract_from_pq = build_odcs_contract_from_parquet(pq_path, spec)
    assert_odcs_arrow_parity(pq_path, contract_from_pq)
    contract_from_schema = build_odcs_contract(declared_schema, spec)
    assert_odcs_arrow_parity(pq_path, contract_from_schema)


def _make_zip_bytes(members: dict[str, bytes]) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for name, content in members.items():
            zf.writestr(name, content)
    return buf.getvalue()


def _make_minimal_dbf(fields: list[tuple[str, str, int]], rows: list[dict[str, str]]) -> bytes:
    """Build a valid binary dBASE III `.dbf` table in memory for testing shapefile DBF fallback."""
    header_len = 32 + 32 * len(fields) + 1
    record_len = 1 + sum(flen for _, _, flen in fields)
    header = bytearray(32)
    header[0] = 0x03
    struct.pack_into("<IHH", header, 4, len(rows), header_len, record_len)

    desc_bytes = bytearray()
    for fname, ftype, flen in fields:
        desc = bytearray(32)
        raw_name = fname.encode("ascii")[:11]
        desc[: len(raw_name)] = raw_name
        desc[11] = ord(ftype)
        desc[16] = flen
        desc_bytes.extend(desc)

    body = bytearray()
    for row in rows:
        body.append(0x20)  # active record marker
        for fname, _ftype, flen in fields:
            val = str(row.get(fname, "")).encode("ascii")[:flen].ljust(flen, b" ")
            body.extend(val)
    body.append(0x1A)  # EOF marker
    return bytes(header) + bytes(desc_bytes) + b"\x0d" + bytes(body)


# ---------------------------------------------------------------------------
# 0. Module metadata, tier isolation, & hygiene guardrails
# ---------------------------------------------------------------------------


def test_protocol_module_metadata_tiers_and_zero_hardcoded_paths() -> None:
    expected_tiers = {
        enhanced_voting: "A",
        civera: "A",
        clarity: "A",
        tx_tlc_ckan: "A",
        rdh_api: "B",
    }
    for mod in PROTOCOL_MODULES:
        assert isinstance(mod.CONNECTOR_NAME, str) and mod.CONNECTOR_NAME
        assert mod.CONNECTOR_TIER == expected_tiers[mod]
        assert mod.ENTITY_GRAIN == "voter_aggregate"
        assert isinstance(mod.CONNECTOR_SUBDIR, str) and mod.CONNECTOR_SUBDIR.startswith(
            "protocols/"
        )
        assert isinstance(mod.DATASET_SPECS, dict) and len(mod.DATASET_SPECS) >= 1
        for spec in mod.DATASET_SPECS.values():
            assert spec.tier == expected_tiers[mod]
            assert spec.entity_grain == "voter_aggregate"

    owned_files = [
        REPO_ROOT / "companions" / "protocols" / "enhanced_voting.py",
        REPO_ROOT / "companions" / "protocols" / "civera.py",
        REPO_ROOT / "companions" / "protocols" / "clarity.py",
        REPO_ROOT / "companions" / "protocols" / "tx_tlc_ckan.py",
        REPO_ROOT / "companions" / "protocols" / "rdh_api.py",
        Path(__file__),
    ]
    forbidden_tokens = ("/Users" + "/", ".gem" + "ini")
    for fpath in owned_files:
        text = fpath.read_text(encoding="utf-8")
        for token in forbidden_tokens:
            assert token not in text, f"Forbidden hardcoded path token {token!r} in {fpath.name}"


# ---------------------------------------------------------------------------
# 1. Enhanced Voting (AZ 5-mode, RI, UT Canvass+CVR xlsx, VA/WA stats+vr, WA -1 filter)
# ---------------------------------------------------------------------------


def test_enhanced_voting_all_five_states_wa_sentinel_filter_ut_xlsx_and_odcs(
    tmp_path: Path,
) -> None:
    # Seed eavs_geo_bridge for VA independent city vs county resolution
    bridge_dir = tmp_path / "cleaned"
    bridge_dir.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(
        {
            "Year": [2024, 2024],
            "State_Abbr": ["VA", "VA"],
            "Jurisdiction_Name": ["FAIRFAX COUNTY", "FAIRFAX CITY"],
            "county_fips_2022": ["51059", "51600"],
        }
    ).to_parquet(bridge_dir / "eavs_geo_bridge.parquet", index=False)

    # Build real Utah Canvass Standardized Statistics + Public CVR .xlsx bytes in tmp_path
    ut_stat_file = tmp_path / "_fixture_ut_stat.xlsx"
    pd.DataFrame(
        [
            [
                "Sorting Number - For Internal Use",
                "Permanent Field Identifier",
                "Reported Value",
                "Statistic Name",
            ],
            [None, None, "Section 1: Active Voters and Turnout", None],
            [130, "1A", 0.66277, "Voter turnout"],
            [100, "1B", 1112, "Active voters"],
            [None, None, "Section 2: Counted Ballot Statistics", None],
            [150, "1C", 683, "Mail ballots counted"],
            [170, "1E", "REDACTED", "Disability ballots counted returned electronically"],
        ]
    ).to_excel(ut_stat_file, index=False, header=False, sheet_name="With Hidden Sorting")
    ut_stat_bytes = ut_stat_file.read_bytes()

    ut_cvr_file = tmp_path / "_fixture_ut_cvr.xlsx"
    pd.DataFrame(
        {
            "CVR Id": ["441", "442", "443", "444"],
            "U.S. House District 3": ["CELESTE MALOY", "CELESTE MALOY", "Undervote", "Overvote"],
            "County Sheriff": ["Write-in", "Undervote", None, "SHERIFF A"],
        }
    ).to_excel(ut_cvr_file, index=False, sheet_name="OriginalCVRs")
    ut_cvr_bytes = ut_cvr_file.read_bytes()

    az_export_json = {
        "electionDate": "2026-11-03",
        "electionName": "2026 General Election",
        "results": {
            "id": "state-az",
            "name": "Arizona",
            "ballotItems": [
                {
                    "id": "AZ-6",
                    "name": "U.S. Rep District 6",
                    "ballotOptions": [
                        {
                            "id": "15",
                            "name": "Juan Ciscomani",
                            "politicalParty": "Republican",
                            "voteCount": 100,
                        }
                    ],
                }
            ],
        },
        "localResults": [
            {
                "id": "06",
                "name": "Greenlee County",
                "ballotItems": [
                    {
                        "id": "AZ-6",
                        "name": "U.S. Rep District 6",
                        "ballotOptions": [
                            {
                                "id": "15",
                                "name": "Juan Ciscomani",
                                "politicalParty": "Republican",
                                "voteCount": 37,
                                "precinctResults": [
                                    {
                                        "id": "2800",
                                        "name": "001 Eagle",
                                        "isVirtual": False,
                                        "voteCount": 37,
                                        "groupResults": [
                                            {
                                                "groupName": "Election Day",
                                                "voteCount": 10,
                                                "isFromVirtualPrecinct": False,
                                            },
                                            {
                                                "groupName": "Early Voting",
                                                "voteCount": 15,
                                                "isFromVirtualPrecinct": False,
                                            },
                                            {
                                                "groupName": "Provisional",
                                                "voteCount": 2,
                                                "isFromVirtualPrecinct": False,
                                            },
                                            {
                                                "groupName": "Early A.R.S. 16-579",
                                                "voteCount": 4,
                                                "isFromVirtualPrecinct": False,
                                            },
                                            {
                                                "groupName": "Late Early*",
                                                "voteCount": 6,
                                                "isFromVirtualPrecinct": False,
                                            },
                                        ],
                                    }
                                ],
                            }
                        ],
                    }
                ],
            }
        ],
    }

    ri_summary = {
        "jurisdictionId": "ri-jid",
        "countGroups": [
            {"groupId": "grp-ed", "groupName": [{"languageId": "en", "text": "Election Day"}]},
            {"groupId": "grp-ev", "groupName": [{"languageId": "en", "text": "Early Voting"}]},
            {"groupId": "grp-mb", "groupName": [{"languageId": "en", "text": "Mail Ballots"}]},
        ],
    }
    ri_ballot_items = {
        "data": [
            {
                "id": "ri-sen",
                "parentJurisdictionName": "",
                "name": [{"languageId": "en", "text": "Senator in Congress"}],
                "voteTotal": 1000,
                "underVoteCount": 12,
                "overVoteCount": 3,
                "summaryResults": {
                    "ballotOptions": [
                        {
                            "name": [{"languageId": "en", "text": "Candidate A"}],
                            "party": {"abbreviation": "DEM"},
                            "groupResults": [
                                {"groupId": "grp-ed", "voteCount": 600},
                                {"groupId": "grp-ev", "voteCount": 250},
                                {"groupId": "grp-mb", "voteCount": 150},
                            ],
                        }
                    ]
                },
            }
        ]
    }

    ut_jid = "a7510980-utah"
    ut_stat_blob = "Standard Canvass G26.xlsx"
    ut_cvr_blob = "Public CVR G26.xlsx"
    ut_summary = {
        "jurisdictionId": ut_jid,
        "publicReportCategories": [
            {
                "categoryName": "Canvass - Standardized Statistics (.xlsx)",
                "reports": [
                    {
                        "reportName": "Piute County Standardized Statistics",
                        "county": "Piute County",
                        "blobName": ut_stat_blob,
                    },
                    {
                        "reportName": "Cache County Standardized Statistics",
                        "county": "Cache County",
                        "blobName": "Cache_403_Refused.xlsx",
                    },
                ],
            },
            {
                "categoryName": "Public Cast Vote Record",
                "reports": [
                    {
                        "reportName": "Piute County Public Cast Vote Record",
                        "county": "Piute County",
                        "blobName": ut_cvr_blob,
                    }
                ],
            },
        ],
    }
    ut_ballot_items = {"data": []}

    va_summary = {"jurisdictionId": "va-jid"}
    va_ballot_items = {
        "data": [
            {
                "id": "va-sen",
                "parentJurisdictionName": "",
                "name": [{"languageId": "en", "text": "U.S. Senator"}],
                "voteTotal": 500,
                "summaryResults": {
                    "ballotOptions": [
                        {
                            "name": [{"languageId": "en", "text": "VA Cand"}],
                            "party": {"abbreviation": "DEM"},
                            "groupResults": [
                                {
                                    "groupId": "va-ev",
                                    "groupName": [
                                        {"languageId": "en", "text": "Early Voting"},
                                        {"languageId": "1", "text": "Voto anticipado"},
                                    ],
                                    "voteCount": 500,
                                }
                            ],
                        }
                    ]
                },
            }
        ]
    }
    va_vr = {
        "data": [
            {
                "id": "va-ffx-co",
                "localityName": [{"languageId": "en", "text": "FAIRFAX COUNTY"}],
                "activeVoters": 700000,
                "inactiveVoters": 45000,
                "total": 745000,
            },
            {
                "id": "va-ffx-ci",
                "localityName": [{"languageId": "en", "text": "FAIRFAX CITY"}],
                "activeVoters": 16000,
                "inactiveVoters": 900,
                "total": 16900,
            },
        ]
    }
    va_stats = {
        "data": [
            {
                "id": "va-prov",
                "name": [{"languageId": "en", "text": "Provisional Turnout Totals"}],
                "viewBy": 1,
                "groups": [
                    {
                        "id": "g1",
                        "name": [{"languageId": "en", "text": "Early Voting SDR Turnout"}],
                        "children": [
                            {
                                "id": "c1",
                                "name": [{"languageId": "en", "text": "FAIRFAX COUNTY"}],
                                "value": 125.0,
                                "lastUpdated": "2026-11-10T12:00:00Z",
                                "children": None,
                            }
                        ],
                    }
                ],
            }
        ]
    }

    wa_summary = {"jurisdictionId": "wa-jid"}
    wa_ballot_items = {"data": []}
    wa_vr = {
        "data": [
            {
                "id": "wa-adams",
                "localityName": [{"languageId": "en", "text": "Adams County"}],
                "activeVoters": 0,
                "inactiveVoters": 0,
                "total": 8853,
            }
        ]
    }
    wa_stats = {
        "data": [
            {
                "id": "wa-left",
                "name": [{"languageId": "en", "text": "Estimated Ballots Left to Count"}],
                "viewBy": 1,
                "groups": [
                    {
                        "id": "g1",
                        "name": [{"languageId": "en", "text": "Estimated Ballots Left to Count"}],
                        "children": [
                            {
                                "id": "wa-adams",
                                "name": [{"languageId": "en", "text": "Adams County"}],
                                "value": 42.0,
                                "lastUpdated": "2026-11-10T20:00:00Z",
                                "children": None,
                            }
                        ],
                    }
                ],
            }
        ]
    }

    # WA 2024G precinct CSV with synthetic PrecinctCode='-1' county Total rows!
    wa_2024_csv = (
        '"Race","CountyCode","Candidate","PrecinctName","PrecinctCode","Votes"\n'
        '"President","AD","Cand X","Total","-1","250"\n'
        '"President","AD","Cand X","RITZVILLE 1","111","150"\n'
        '"President","AD","Cand X","RITZVILLE 2","112","100"\n'
        '"President","KI","Cand X","Total","-1","500"\n'
        '"President","KI","Cand X","SEATTLE 1","201","500"\n'
    )

    def handler(request: httpx.Request) -> httpx.Response:
        u = str(request.url)
        if "Arizona/export-110326GeneralElection.json" in u:
            return httpx.Response(200, json=az_export_json)
        if u.endswith("/2026StatewideGeneralElection"):
            return httpx.Response(200, json=ri_summary)
        if u.endswith("/2026StatewideGeneralElection/ballot-items"):
            return httpx.Response(200, json=ri_ballot_items)
        if u.endswith("/General11032026"):
            return httpx.Response(200, json=ut_summary)
        if u.endswith("/General11032026/ballot-items"):
            return httpx.Response(200, json=ut_ballot_items)
        if parse.quote(ut_stat_blob) in u:
            return httpx.Response(200, content=ut_stat_bytes)
        if "Cache_403_Refused.xlsx" in u:
            return httpx.Response(403, text="Access Denied", request=request)
        if parse.quote(ut_cvr_blob) in u:
            return httpx.Response(200, content=ut_cvr_bytes)
        if u.endswith("/2026-November-General"):
            return httpx.Response(200, json=va_summary)
        if u.endswith("/2026-November-General/ballot-items"):
            return httpx.Response(200, json=va_ballot_items)
        if u.endswith("/2026-November-General/vr"):
            return httpx.Response(200, json=va_vr)
        if u.endswith("/2026-November-General/stats"):
            return httpx.Response(200, json=va_stats)
        if u.endswith("/20261103"):
            return httpx.Response(200, json=wa_summary)
        if u.endswith("/20261103/ballot-items"):
            return httpx.Response(200, json=wa_ballot_items)
        if u.endswith("/20261103/vr"):
            return httpx.Response(200, json=wa_vr)
        if u.endswith("/20261103/stats"):
            return httpx.Response(200, json=wa_stats)
        if "20241105_allstateprecincts.csv" in u:
            return httpx.Response(200, text=wa_2024_csv)
        raise AssertionError(f"Unexpected URL: {u}")

    out = enhanced_voting.run_enhanced_voting(
        tmp_path,
        targets=("az_2026", "ri_2026", "ut_2026", "va_2026", "wa_2026", "wa_2024"),
        include_ut_canvass_xlsx=True,
        include_ut_cvr_xlsx=True,
        transport=httpx.MockTransport(handler),
    )

    # Strict Tier A path check
    assert "external/companions/protocols/enhanced_voting" in out["results_parquet"].as_posix()

    # Check AZ 5-mode splits, RI countGroups + residual counts, WA PrecinctCode != '-1'
    res_df = pd.read_parquet(out["results_parquet"])
    az_rows = res_df.loc[res_df["State_Abbr"] == "AZ"]
    assert len(az_rows) == 5
    assert set(az_rows["vote_mode"].tolist()) == {
        "election_day",
        "early_voting",
        "provisional",
        "early_ars_16_579",
        "late_early",
    }
    assert az_rows["county_fips_2022"].iloc[0] == "04011"
    assert int(az_rows["votes"].sum()) == 37

    ri_rows = res_df.loc[res_df["State_Abbr"] == "RI"]
    assert len(ri_rows) == 3
    assert set(ri_rows["vote_mode"].tolist()) == {"election_day", "early_voting", "mail_absentee"}
    assert int(ri_rows["undervotes"].iloc[0]) == 12
    assert int(ri_rows["overvotes"].iloc[0]) == 3

    wa_rows = res_df.loc[res_df["State_Abbr"] == "WA"]
    assert "-1" not in set(wa_rows["precinct_id"].tolist())
    assert len(wa_rows) == 3
    assert int(wa_rows["votes"].sum()) == 750  # NOT 1500 double-count!
    assert set(wa_rows["county_fips_2022"].tolist()) == {"53001", "53033"}

    res_rec = verify_parquet_receipt(out["results_parquet"])
    assert res_rec["extra_meta"]["wa_sentinels_dropped"] == 2

    # Check VA independent city vs county VR + WA VR
    vr_df = pd.read_parquet(out["vr_parquet"])
    va_fips = dict(zip(vr_df["jurisdiction_name"], vr_df["county_fips_2022"], strict=True))
    assert va_fips["FAIRFAX COUNTY"] == "51059"
    assert va_fips["FAIRFAX CITY"] == "51600"
    assert va_fips["Adams County"] == "53001"

    # Check VA & WA /stats
    st_df = pd.read_parquet(out["stats_parquet"])
    assert len(st_df) == 2
    assert set(st_df["county_fips_2022"].tolist()) == {"51059", "53001"}

    # Check UT Canvass Standardized Statistics (including redacted cell + graceful 403 refusal!)
    ut_canv = pd.read_parquet(out["ut_canvass_parquet"])
    assert set(ut_canv["county_fips_2022"].tolist()) == {"49031"}
    ut_canv_rec = verify_parquet_receipt(out["ut_canvass_parquet"])
    refused = ut_canv_rec["extra_meta"]["refused_reports"]
    assert len(refused) == 1 and refused[0]["county_name"] == "Cache County"
    assert refused[0]["status_code"] == 403

    # Check VA multilingual groupName list parsed cleanly
    va_res_rows = res_df.loc[res_df["State_Abbr"] == "VA"]
    assert len(va_res_rows) == 1 and va_res_rows["vote_mode"].iloc[0] == "early_voting"
    red_row = ut_canv.loc[
        ut_canv["statistic_name"] == "Disability ballots counted returned electronically"
    ].iloc[0]
    assert bool(red_row["is_redacted"]) is True
    assert pd.isna(red_row["reported_value_num"])
    mail_row = ut_canv.loc[ut_canv["statistic_name"] == "Mail ballots counted"].iloc[0]
    assert mail_row["reported_value_num"] == pytest.approx(683.0)

    # Check UT Public CVR aggregation (zero individual ballots persisted!)
    ut_cvr = pd.read_parquet(out["ut_cvr_parquet"])
    house_row = ut_cvr.loc[ut_cvr["contest_name"] == "U.S. House District 3"].iloc[0]
    assert int(house_row["ballots_evaluated"]) == 4
    assert int(house_row["valid_votes"]) == 2
    assert int(house_row["undervotes"]) == 1
    assert int(house_row["overvotes"]) == 1
    assert house_row["residual_vote_rate"] == pytest.approx(0.5)

    # ODCS Arrow parity across all 5 Enhanced Voting tables
    _assert_parquet_odcs_parity(
        out["results_parquet"],
        enhanced_voting.ENHANCED_VOTING_RESULTS_SCHEMA,
        "enhanced_voting_results",
        enhanced_voting,
    )
    _assert_parquet_odcs_parity(
        out["vr_parquet"],
        enhanced_voting.ENHANCED_VOTING_VR_SCHEMA,
        "enhanced_voting_vr",
        enhanced_voting,
    )
    _assert_parquet_odcs_parity(
        out["stats_parquet"],
        enhanced_voting.ENHANCED_VOTING_STATS_SCHEMA,
        "enhanced_voting_stats",
        enhanced_voting,
    )
    _assert_parquet_odcs_parity(
        out["ut_canvass_parquet"],
        enhanced_voting.UT_CANVASS_STATS_SCHEMA,
        "enhanced_voting_ut_canvass",
        enhanced_voting,
    )
    _assert_parquet_odcs_parity(
        out["ut_cvr_parquet"],
        enhanced_voting.UT_CVR_SUMMARY_SCHEMA,
        "enhanced_voting_ut_cvr_summary",
        enhanced_voting,
    )

    # Offline fail-closed: works with zero HTTP from cache, fails on uncached tmp dir
    offline_out = enhanced_voting.run_enhanced_voting(
        tmp_path,
        targets=("az_2026", "wa_2024"),
        offline=True,
    )
    assert offline_out["results_parquet"].is_file()

    empty_dir = tmp_path / "empty_offline"
    with pytest.raises(FileNotFoundError, match="Offline mode"):
        enhanced_voting.run_enhanced_voting(empty_dir, targets=("ri_2026",), offline=True)

    # Also test BOTH ES&S 2-row wide CSV layouts (standard Electionware + inverted header)
    ess_std_csv = tmp_path / "Gen26_EXPORT_standard.CSV"
    ess_std_csv.write_text(
        "COUNTY NUMBER,PRECINCT CODE,PRECINCT NAME,REGISTERED VOTERS - TOTAL,"
        "BALLOTS CAST - TOTAL,Governor,\n"
        ",,,,,Cand One,Cand Two\n"
        "01,0101,Providence 01,1000,630,410,220\n"
        "01,0102,Providence 02,800,500,300,200\n"
        ",Totals,Totals,1800,1130,710,420\n",
        encoding="utf-8",
    )
    ess_std_df = enhanced_voting.parse_ess_two_row_wide_csv(
        ess_std_csv, state_abbr="RI", year=2026, election_id="2026G"
    )
    assert len(ess_std_df) == 4
    std_lookup = {
        (row.precinct_id, row.precinct_name, row.contest_name, row.candidate_name): int(row.votes)
        for row in ess_std_df.itertuples(index=False)
    }
    assert std_lookup == {
        ("0101", "Providence 01", "Governor", "Cand One"): 410,
        ("0101", "Providence 01", "Governor", "Cand Two"): 220,
        ("0102", "Providence 02", "Governor", "Cand One"): 300,
        ("0102", "Providence 02", "Governor", "Cand Two"): 200,
    }

    ess_inv_csv = tmp_path / "Gen26_EXPORT_inverted.CSV"
    ess_inv_csv.write_text(
        ",,Governor,,\n"
        "Precinct Code,Precinct Name,Cand One,Cand Two\n"
        "0101,Providence 01,410,220\n"
        ",Totals,410,220\n",
        encoding="utf-8",
    )
    ess_inv_df = enhanced_voting.parse_ess_two_row_wide_csv(
        ess_inv_csv, state_abbr="RI", year=2026, election_id="2026G"
    )
    assert len(ess_inv_df) == 2
    assert int(ess_inv_df["votes"].sum()) == 630


# ---------------------------------------------------------------------------
# 2. Civera Election Archive (VA & VT)
# ---------------------------------------------------------------------------


def test_civera_va_vt_search_envelope_mode_splits_429_offline_and_odcs(tmp_path: Path) -> None:
    seen_queries: list[dict[str, Any]] = []

    va_csv = (
        "contest_id,election_id,election_date,election_type,office_name,district_type,"
        "district_name,candidate_name,division_type,division_name,is_winner,candidate_party_name,"
        "votes,election_day_votes,early_votes,absentee_votes,provisional_votes\n"
        "101,55,2026-11-03T00:00:00Z,General Election,U.S. Senator,State,Virginia,"
        "Candidate VA,County,Fairfax County,true,Democratic,350000,120000,150000,75000,5000\n"
        "101,55,2026-11-03T00:00:00Z,General Election,U.S. Senator,State,Virginia,"
        "Total Votes Cast,County,Fairfax County,false,,350000,,,,\n"
        "101,55,2026-11-03T00:00:00Z,General Election,U.S. Senator,State,Virginia,"
        "Candidate VA,City,Fairfax City,true,Democratic,10000,4000,4000,1900,100\n"
    )
    vt_csv = (
        "contest_id,election_id,election_date,election_type,office_name,district_type,"
        "district_name,candidate_name,division_type,division_name,is_winner,candidate_party_name,"
        "votes\n"
        "162777,327,2026-11-03T00:00:00Z,General Election,Representative to Congress,"
        "State,Vermont,Becca Balint,State,Vermont,true,Democratic,198758\n"
        "162777,327,2026-11-03T00:00:00Z,General Election,Representative to Congress,"
        "State,Vermont,Becca Balint,County,Chittenden County,true,Democratic,61200\n"
    )

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/api/download_search.csv"
        search_obj = json.loads(request.url.params["search"])
        # Verify mandatory Civera envelope ('global' + 'contests')
        assert "contests" in search_obj
        assert "global" in search_obj and "years" in search_obj["global"]
        assert request.url.params["division_type"] == "grand_total"
        seen_queries.append({"host": request.url.host, "search": search_obj})
        if request.url.host == "va2.elstats.civera.com":
            return httpx.Response(200, text=va_csv)
        if request.url.host == "vt2.elstats.civera.com":
            return httpx.Response(200, text=vt_csv)
        raise AssertionError(f"Unexpected Civera host: {request.url.host}")

    out = civera.run_civera(
        tmp_path,
        states=("VA", "VT"),
        year_from=2024,
        year_to=2026,
        delay_seconds=0.0,
        transport=httpx.MockTransport(handler),
    )
    assert len(seen_queries) == 2
    assert "external/companions/protocols/civera" in out["parquet"].as_posix()
    verify_parquet_receipt(out["parquet"])

    df = pd.read_parquet(out["parquet"])
    assert set(df["State_Abbr"].tolist()) == {"VA", "VT"}
    assert len(df) == 5
    assert int(df["is_summary_row"].sum()) == 1

    ffx_co = df.loc[(df["jurisdiction_name"] == "Fairfax County") & (~df["is_summary_row"])].iloc[0]
    assert ffx_co["county_fips_2022"] == "51059"
    assert ffx_co["party"] == "Democratic"
    assert int(ffx_co["votes"]) == 350000
    assert int(ffx_co["votes_early"]) == 150000
    assert int(ffx_co["votes_provisional"]) == 5000

    ffx_ci = df.loc[df["jurisdiction_name"] == "Fairfax City"].iloc[0]
    assert ffx_ci["county_fips_2022"] == "51600"

    vt_state = df.loc[(df["State_Abbr"] == "VT") & (df["division_type"] == "State")].iloc[0]
    assert pd.isna(vt_state["county_fips_2022"])
    vt_chitt = df.loc[df["jurisdiction_name"] == "Chittenden County"].iloc[0]
    assert vt_chitt["county_fips_2022"] == "50007"

    _assert_parquet_odcs_parity(
        out["parquet"], civera.CIVERA_RESULTS_SCHEMA, "civera_results", civera
    )

    # HTTP 429 rate-limit fails cleanly with descriptive RuntimeError
    def rate_limit_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            429,
            json={"errors": [{"message": "too many downloads from your connection"}]},
            request=request,
        )

    with pytest.raises(RuntimeError, match="HTTP 429"):
        civera.run_civera(
            tmp_path / "rl",
            states=("VA",),
            delay_seconds=0.0,
            transport=httpx.MockTransport(rate_limit_handler),
        )

    # Offline mode fails closed with zero HTTP on missing cache, succeeds from cache
    with pytest.raises(FileNotFoundError, match="Offline mode"):
        civera.run_civera(tmp_path / "empty_civera", states=("VT",), offline=True)
    cached_out = civera.run_civera(tmp_path, states=("VA", "VT"), offline=True)
    assert cached_out["parquet"].is_file()


# ---------------------------------------------------------------------------
# 3. Clarity / Scytl ENR (CO, NJ Essex, SC, WV via summary.json + detailxml.zip)
# ---------------------------------------------------------------------------


def test_clarity_detailxml_zip_mode_splits_residuals_dynamic_ver_and_odcs(tmp_path: Path) -> None:
    requested_urls: list[str] = []

    co_summary = [
        {
            "CAT": "Federal Offices",
            "C": "United States Senator",
            "K": "20",
            "VF": 1,
            "TP": 64,
            "PR": 64,
            "CH": ["John Hickenlooper"],
            "P": ["DEM"],
            "V": [126040],
            "PCT": [65.0],
        }
    ]
    co_xml = b"""<?xml version="1.0" encoding="utf-8"?>
<ElectionResult>
  <ElectionName>2026 General</ElectionName>
  <ElectionDate>11/3/2026</ElectionDate>
  <Region>CO</Region>
  <Contest key="20" text="United States Senator" voteFor="1" isQuestion="false">
    <Choice key="2" text="John Hickenlooper" party="DEM" totalVotes="126040">
      <VoteType name="Total Votes" votes="126040">
        <County name="Adams" votes="126040" />
      </VoteType>
    </Choice>
  </Contest>
</ElectionResult>
"""

    nj_summary = [
        {
            "CAT": "Results",
            "C": "United States Senator",
            "K": "1",
            "VF": 1,
            "TP": 578,
            "PR": 578,
            "CH": ["Cory BOOKER"],
            "P": ["DEM"],
            "V": [190],
            "PCT": [80.0],
        }
    ]
    nj_xml = b"""<?xml version="1.0" encoding="utf-8"?>
<ElectionResult>
  <ElectionName>2026 General Election</ElectionName>
  <ElectionDate>11/3/2026</ElectionDate>
  <Region>Essex</Region>
  <Contest key="1" text="United States Senator" voteFor="1" isQuestion="false">
    <VoteType name="Undervotes" votes="6">
      <Precinct name="Belleville 1-1" votes="6" />
    </VoteType>
    <VoteType name="Overvotes" votes="2">
      <Precinct name="Belleville 1-1" votes="2" />
    </VoteType>
    <Choice key="2" text="Cory BOOKER" party="DEM" totalVotes="190">
      <VoteType name="Election Day" votes="100">
        <Precinct name="Belleville 1-1" votes="100" />
      </VoteType>
      <VoteType name="Early Voting" votes="50">
        <Precinct name="Belleville 1-1" votes="50" />
      </VoteType>
      <VoteType name="Mail-In" votes="30">
        <Precinct name="Belleville 1-1" votes="30" />
      </VoteType>
      <VoteType name="Provisional" votes="7">
        <Precinct name="Belleville 1-1" votes="7" />
      </VoteType>
      <VoteType name="Emergency Votes" votes="3">
        <Precinct name="Belleville 1-1" votes="3" />
      </VoteType>
    </Choice>
  </Contest>
</ElectionResult>
"""

    sc_summary = [
        {
            "CAT": "Results",
            "C": "Governor",
            "K": "21500",
            "VF": 1,
            "TP": 46,
            "PR": 46,
            "CH": ["Candidate SC"],
            "P": ["REP"],
            "V": [5749],
            "PCT": [58.0],
        }
    ]
    # Deliberately include a redundant Total Votes alongside splits to prove zero double-count!
    sc_xml = b"""<?xml version="1.0" encoding="utf-8"?>
<ElectionResult>
  <ElectionName>2026 Statewide General Election</ElectionName>
  <ElectionDate>11/3/2026</ElectionDate>
  <Region>SC</Region>
  <Contest key="21500" text="Governor" voteFor="1" isQuestion="false">
    <Choice key="003" text="Candidate SC" party="REP" totalVotes="5749">
      <VoteType name="Election Day" votes="3824">
        <County name="Abbeville" votes="3824" />
      </VoteType>
      <VoteType name="Early Voting" votes="1877">
        <County name="Abbeville" votes="1877" />
      </VoteType>
      <VoteType name="Absentee By Mail" votes="38">
        <County name="Abbeville" votes="38" />
      </VoteType>
      <VoteType name="Provisional" votes="10">
        <County name="Abbeville" votes="10" />
      </VoteType>
      <VoteType name="Total Votes" votes="5749">
        <County name="Abbeville" votes="5749" />
      </VoteType>
    </Choice>
  </Contest>
</ElectionResult>
"""

    wv_summary = [
        {
            "CAT": "Federal",
            "C": "U.S. SENATOR",
            "K": "100",
            "VF": 1,
            "TP": 55,
            "PR": 55,
            "CH": ["SHELLEY MOORE CAPITO"],
            "P": ["REP"],
            "V": [2330],
            "PCT": [58.3],
        }
    ]
    wv_xml = b"""<?xml version="1.0" encoding="utf-8"?>
<ElectionResult>
  <ElectionName>2026 General</ElectionName>
  <ElectionDate>11/3/2026</ElectionDate>
  <Region>WV</Region>
  <Contest key="100" text="U.S. SENATOR" voteFor="1" isQuestion="false">
    <Choice key="001" text="SHELLEY MOORE CAPITO" party="REP" totalVotes="2330">
      <VoteType name="Election Day" votes="2330">
        <County name="Barbour" votes="2330" />
      </VoteType>
    </Choice>
  </Contest>
</ElectionResult>
"""

    # Also test dynamic elections.json + current_ver.txt resolution via nj_hudson_2026
    nj_hudson_elections = [
        {"State": "NJ", "County": "Hudson", "EID": "127999", "ElectionName": "2026 General"}
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        u = str(request.url)
        requested_urls.append(u)
        assert "detailtxt" not in u and "detail.txt" not in u
        if "/CO/127407/387525/json/en/summary.json" in u:
            return httpx.Response(200, json=co_summary)
        if "/CO/127407/387525/reports/detailxml.zip" in u:
            return httpx.Response(200, content=_make_zip_bytes({"detail.xml": co_xml}))
        if "/NJ/Essex/127486/387208/json/en/summary.json" in u:
            return httpx.Response(200, json=nj_summary)
        if "/NJ/Essex/127486/387208/reports/detailxml.zip" in u:
            return httpx.Response(200, content=_make_zip_bytes({"detail.xml": nj_xml}))
        if "/NJ/Hudson/elections.json" in u:
            return httpx.Response(200, json=nj_hudson_elections)
        if "/NJ/Hudson/127999/current_ver.txt" in u:
            return httpx.Response(200, text="388001")
        if "/NJ/Hudson/127999/388001/json/en/summary.json" in u:
            return httpx.Response(200, json=nj_summary)
        if "/NJ/Hudson/127999/388001/reports/detailxml.zip" in u:
            return httpx.Response(200, content=_make_zip_bytes({"detail.xml": nj_xml}))
        if "/SC/127300/386661/json/en/summary.json" in u:
            return httpx.Response(200, json=sc_summary)
        if "/SC/127300/386661/reports/detailxml.zip" in u:
            return httpx.Response(200, content=_make_zip_bytes({"detail.xml": sc_xml}))
        if "/WV/127496/387804/json/en/summary.json" in u:
            return httpx.Response(200, json=wv_summary)
        if "/WV/127496/387804/reports/detailxml.zip" in u:
            return httpx.Response(200, content=_make_zip_bytes({"detail.xml": wv_xml}))
        raise AssertionError(f"Unexpected Clarity URL: {u}")

    out = clarity.run_clarity(
        tmp_path,
        targets=("co_2026", "nj_essex_2026", "nj_hudson_2026", "sc_2026", "wv_2026"),
        transport=httpx.MockTransport(handler),
    )
    assert "external/companions/protocols/clarity" in out["results_parquet"].as_posix()
    verify_parquet_receipt(out["results_parquet"])
    verify_parquet_receipt(out["summary_parquet"])

    det = pd.read_parquet(out["results_parquet"])
    assert set(det["State_Abbr"].tolist()) == {"CO", "NJ", "SC", "WV"}

    # CO Total Votes only -> mode splits remain null, votes_total exact
    co_row = det.loc[det["State_Abbr"] == "CO"].iloc[0]
    assert co_row["county_fips_2022"] == "08001"
    assert int(co_row["votes_total"]) == 126040
    assert pd.isna(co_row["votes_election_day"])

    # SC 4-mode splits + redundant Total Votes must NOT double-count (5749, not 11498!)
    sc_row = det.loc[det["State_Abbr"] == "SC"].iloc[0]
    assert sc_row["county_fips_2022"] == "45001"
    assert int(sc_row["votes_election_day"]) == 3824
    assert int(sc_row["votes_early_voting"]) == 1877
    assert int(sc_row["votes_absentee_mail"]) == 38
    assert int(sc_row["votes_provisional"]) == 10
    assert int(sc_row["votes_total"]) == 5749

    # NJ Essex precinct splits + residual Undervotes/Overvotes separated cleanly
    nj_essex = det.loc[(det["State_Abbr"] == "NJ") & (det["county_name"] == "Essex")]
    assert set(nj_essex["county_fips_2022"].tolist()) == {"34013"}
    cand_row = nj_essex.loc[~nj_essex["is_residual_ballot_item"]].iloc[0]
    assert int(cand_row["votes_total"]) == 190
    assert int(cand_row["votes_other_mode"]) == 3
    res_rows = nj_essex.loc[nj_essex["is_residual_ballot_item"]]
    assert set(res_rows["choice_name"].tolist()) == {"Undervotes", "Overvotes"}

    # NJ Hudson dynamic elections.json + current_ver.txt resolution
    nj_hudson = det.loc[(det["State_Abbr"] == "NJ") & (det["county_name"] == "Hudson")]
    assert set(nj_hudson["county_fips_2022"].tolist()) == {"34017"}
    assert set(nj_hudson["version_id"].tolist()) == {"388001"}

    # WV county
    wv_row = det.loc[det["State_Abbr"] == "WV"].iloc[0]
    assert wv_row["county_fips_2022"] == "54001"
    assert int(wv_row["votes_election_day"]) == 2330

    _assert_parquet_odcs_parity(
        out["results_parquet"], clarity.CLARITY_RESULTS_SCHEMA, "clarity_results", clarity
    )
    _assert_parquet_odcs_parity(
        out["summary_parquet"], clarity.CLARITY_SUMMARY_SCHEMA, "clarity_summary", clarity
    )

    # Reject XML DTD / ENTITY declarations fail-closed before ET.fromstring
    for bad_xml in (
        b'<?xml version="1.0"?><!DOCTYPE foo [<!ENTITY xxe "boom">]><ElectionResult/>',
        b'<?xml version="1.0"?><!ENTITY xxe SYSTEM "file:///etc/passwd"><ElectionResult/>',
    ):
        with pytest.raises(ValueError, match=r"<!DOCTYPE/<!ENTITY"):
            clarity.parse_clarity_detail_xml_bytes(bad_xml, state_abbr="CO", year=2026)

    # Offline fail-closed
    with pytest.raises(FileNotFoundError, match="Offline mode"):
        clarity.run_clarity(tmp_path / "empty_clarity", targets=("co_2026",), offline=True)
    cached = clarity.run_clarity(tmp_path, targets=("co_2026", "sc_2026"), offline=True)
    assert cached["results_parquet"].is_file()


# ---------------------------------------------------------------------------
# 4. TX Legislative Council CKAN v3 + TED SSVR API
# ---------------------------------------------------------------------------


def test_tx_tlc_ckan_and_ssvr_unit_trap_cntyvtd_fips_and_odcs(tmp_path: Path) -> None:
    ckan_2024 = {
        "success": True,
        "result": {
            "name": "2024_general",
            "title": "2024 General Election",
            "resources": [
                {
                    "id": "res-ssvr",
                    "name": "Voter Data",
                    "format": "CSV",
                    "url": "https://ted.capitol.texas.gov/api/Offices/510/1428/vtd",
                    "last_modified": "2025-02-01T00:00:00",
                },
                {
                    "id": "res-pres",
                    "name": "President Vice-President",
                    "format": "CSV",
                    "url": "https://ted.capitol.texas.gov/api/Offices/510/1/vtd",
                    "last_modified": "2025-02-01T00:00:00",
                },
            ],
        },
    }
    ckan_vtds = {
        "success": True,
        "result": {
            "name": "vtds",
            "title": "VTDs",
            "resources": [
                {
                    "id": "res-pop",
                    "name": "VTDs_24PG_Pop.zip",
                    "format": "TXT",
                    "url": "https://data.capitol.texas.gov/dataset/vtds/vtds_24pg_pop.zip",
                    "last_modified": "2025-01-15T00:00:00",
                }
            ],
        },
    }

    # Include 5-char stripped CNTYVTD ('10001'), 7-char ('0010002'), 8-char alpha ('0050010A'),
    # and max TX county '5070001' (Zavala County 48507).
    tx_ssvr_csv = (
        "CNTYVTD,VTDKEY,Voter_Registration,Turnout,"
        "Spanish_Surname_Voter_Registration,Spanish_Surname_Turnout\n"
        '"10001",1,1000,600,200,0.20\n'
        '"0010002",2,2000,1400,400,0.10\n'
        '"0050010A",3,500,300,50,0.05\n'
        '"5070001",9712,1500,800,1200,0.85\n'
    )

    def handler(request: httpx.Request) -> httpx.Response:
        u = str(request.url)
        if "package_show" in u and request.url.params.get("id") == "2024_general":
            return httpx.Response(200, json=ckan_2024)
        if "package_show" in u and request.url.params.get("id") == "vtds":
            return httpx.Response(200, json=ckan_vtds)
        if u == tx_tlc_ckan.TX_TED_SSVR_2024_URL:
            return httpx.Response(200, text=tx_ssvr_csv)
        raise AssertionError(f"Unexpected TX URL: {u}")

    out = tx_tlc_ckan.run_tx_tlc_ckan(
        tmp_path,
        year=2024,
        ckan_packages=("2024_general", "vtds"),
        transport=httpx.MockTransport(handler),
    )
    assert "external/companions/protocols/tx_tlc_ckan" in out["ssvr_vtd_parquet"].as_posix()
    verify_parquet_receipt(out["ssvr_vtd_parquet"])
    verify_parquet_receipt(out["ssvr_county_parquet"])
    verify_parquet_receipt(out["ckan_parquet"])

    vtd_df = pd.read_parquet(out["ssvr_vtd_parquet"])
    assert list(vtd_df["cntyvtd"]) == ["0010001", "0010002", "0050010A", "5070001"]
    assert list(vtd_df["county_fips_2022"]) == ["48001", "48001", "48005", "48507"]
    assert int(vtd_df.loc[vtd_df["cntyvtd"] == "0010001", "ssvr_count"].iloc[0]) == 200
    assert vtd_df.loc[vtd_df["cntyvtd"] == "0010001", "ss_turnout_share"].iloc[0] == pytest.approx(
        0.20
    )
    assert vtd_df.loc[vtd_df["cntyvtd"] == "0010001", "ss_turnout_est_voters"].iloc[
        0
    ] == pytest.approx(120.0)

    # County rollup: 48001 has turnout 600+1400=2000, est SS voters 120+140=260 -> share 0.13
    cnty_df = pd.read_parquet(out["ssvr_county_parquet"])
    c48001 = cnty_df.loc[cnty_df["county_fips_2022"] == "48001"].iloc[0]
    assert int(c48001["vtd_count"]) == 2
    assert int(c48001["ssvr_count"]) == 600
    assert c48001["ss_turnout_share_weighted"] == pytest.approx(260.0 / 2000.0)

    ckan_df = pd.read_parquet(out["ckan_parquet"])
    assert len(ckan_df) == 3
    assert int(ckan_df["is_ted_vtd_endpoint"].sum()) == 2

    # Unit-trap guardrail: reject Spanish_Surname_Turnout > 1.0 (mistaken voter count!)
    bad_unit_csv = tmp_path / "bad_unit.csv"
    bad_unit_csv.write_text(
        "CNTYVTD,VTDKEY,Voter_Registration,Turnout,"
        "Spanish_Surname_Voter_Registration,Spanish_Surname_Turnout\n"
        '"0010001",1,1000,600,200,150\n',
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="unit-trap"):
        tx_tlc_ckan.parse_tx_ssvr_csv(bad_unit_csv)

    # Even TX county code (invalid, not in 48001..48507 odd) fails closed
    with pytest.raises(ValueError, match="254 Texas county FIPS"):
        tx_tlc_ckan.derive_tx_county_fips("0020001")

    _assert_parquet_odcs_parity(
        out["ssvr_vtd_parquet"], tx_tlc_ckan.TX_SSVR_VTD_SCHEMA, "tx_ssvr_vtd", tx_tlc_ckan
    )
    _assert_parquet_odcs_parity(
        out["ssvr_county_parquet"],
        tx_tlc_ckan.TX_SSVR_COUNTY_SCHEMA,
        "tx_ssvr_county",
        tx_tlc_ckan,
    )
    _assert_parquet_odcs_parity(
        out["ckan_parquet"],
        tx_tlc_ckan.TX_CKAN_RESOURCES_SCHEMA,
        "tx_ckan_resources",
        tx_tlc_ckan,
    )

    # Offline fail-closed
    with pytest.raises(FileNotFoundError, match="Offline mode"):
        tx_tlc_ckan.run_tx_tlc_ckan(tmp_path / "empty_tx", offline=True)
    cached = tx_tlc_ckan.run_tx_tlc_ckan(
        tmp_path, ckan_packages=("2024_general", "vtds"), offline=True
    )
    assert cached["ssvr_county_parquet"].is_file()


# ---------------------------------------------------------------------------
# 5. Redistricting Data Hub Bulk API (Tier B — Auth, Secret-Free Receipts, Streaming)
# ---------------------------------------------------------------------------


def test_rdh_api_tier_b_auth_secret_free_receipts_csv_dbf_shred_offline_and_odcs(
    tmp_path: Path,
) -> None:
    fake_user = "rdh_secret_user@example.org"
    fake_pass = "RDH_ULTRA_SECRET_PASS_9921!"
    env_file = tmp_path / "test_rdh.env"
    env_file.write_text(
        f"RDH_USERNAME={fake_user}\nRDH_PASSWORD={fake_pass}\n",
        encoding="utf-8",
    )

    prec_csv_zip = _make_zip_bytes(
        {
            "de_2026_gen_prec.csv": (
                b"UNIQUE_ID,COUNTYFP20,COUNTY_NAME,GEOID20,G26USSD,G26USSR,VAP\n"
                b"10003-01-01,003,New Castle,10003000101,1200.5,800.5,3100\n"
                b"10003-01-02,003,New Castle,10003000102,900.0,600.0,2400\n"
                b"10001-02-01,001,Kent,10001000201,500.0,700.0,1900\n"
            )
        }
    )
    dbf_bytes = _make_minimal_dbf(
        [
            ("UNIQUE_ID", "C", 12),
            ("COUNTYFP20", "C", 3),
            ("G26GOVD", "N", 8),
            ("G26GOVR", "N", 8),
        ],
        [
            {"UNIQUE_ID": "10005-01", "COUNTYFP20": "005", "G26GOVD": "400", "G26GOVR": "650"},
        ],
    )
    shp_dbf_zip = _make_zip_bytes({"de_2026_gen_shp.dbf": dbf_bytes})

    list_payload = [
        {
            "State": "Delaware",
            "Title": "Delaware 2026 General Election Precinct Results",
            "Source": "RDH",
            "Format": "CSV",
            "SizeMB": ".1",
            "Updated": "20261117",
            "Filename": "de_2026_gen_prec.zip",
            "URL": (
                "https://redistrictingdatahub.org/wp-json/download/file/"
                f"de%2Fde_2026_gen_prec.zip?username={fake_user}&password={fake_pass}&datasetid=4242"
            ),
        },
        {
            "State": "Delaware",
            "Title": "Delaware 2026 General Election Precinct Shapefile",
            "Source": "RDH",
            "Format": "SHP",
            "SizeMB": "4.5",
            "Updated": "20261117",
            "Filename": "de_2026_gen_prec.zip",
            "URL": (
                "https://redistrictingdatahub.org/wp-json/download/file/"
                "de%2Fde_2026_gen_prec_shp.zip?datasetid=4243"
            ),
        },
    ]

    seen_auth_headers: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        # Verify both query params AND Basic Auth header when use_basic_auth=True
        assert request.url.params.get("username") == fake_user
        assert request.url.params.get("password") == fake_pass
        auth_hdr = request.headers.get("authorization", "")
        seen_auth_headers.append(auth_hdr)
        expected_b64 = base64.b64encode(f"{fake_user}:{fake_pass}".encode()).decode()
        assert auth_hdr == f"Basic {expected_b64}"

        if request.url.path == "/wp-json/download/list":
            assert request.url.params.get("states") == "DE"
            assert request.url.params.get("format") == "json"
            assert request.url.params.get("keywords") == "2026"
            return httpx.Response(200, json=list_payload)
        if "de_2026_gen_prec_shp.zip" in request.url.path:
            assert request.url.params.get("datasetid") == "4243"
            return httpx.Response(200, content=shp_dbf_zip)
        if "de_2026_gen_prec.zip" in request.url.path:
            assert request.url.params.get("datasetid") == "4242"
            return httpx.Response(200, content=prec_csv_zip)
        raise AssertionError(f"Unexpected RDH URL: {request.url}")

    out = rdh_api.run_rdh_api(
        tmp_path,
        states=("DE",),
        keywords="2026",
        download_matching=True,
        prefer_csv_only=False,
        shred_raw_after_summarize=True,
        min_free_gib=0.0,
        env_file=env_file,
        use_basic_auth=True,
        transport=httpx.MockTransport(handler),
    )

    assert len(seen_auth_headers) == 3  # 1 list + 2 file downloads
    # Strict Tier B companions_api path isolation!
    assert "external/companions_api/protocols/rdh_api" in out["catalog_parquet"].as_posix()
    assert "external/companions_api/protocols/rdh_api" in out["precinct_parquet"].as_posix()
    assert "external/companions_api/protocols/rdh_api" in out["county_parquet"].as_posix()

    # Raw ZIPs were shredded AFTER Parquet + receipt verification!
    dl_dir = tmp_path / "raw" / "companions_api" / "protocols" / "rdh_api" / "downloads" / "de"
    assert not list(dl_dir.glob("*.zip"))

    # Ironclad ZERO-SECRET audit across ALL receipts, cached catalog JSONs, and Parquet tables!
    for key in ("catalog_receipt", "precinct_receipt", "county_receipt"):
        rec_text = out[key].read_text(encoding="utf-8")
        assert fake_user not in rec_text
        assert fake_pass not in rec_text
        assert "password=" not in rec_text.lower()
        assert "username=" not in rec_text.lower()
    for cached_json in (tmp_path / "raw" / "companions_api").rglob("*.json"):
        txt = cached_json.read_text(encoding="utf-8")
        assert fake_user not in txt and fake_pass not in txt

    cat_df = pd.read_parquet(out["catalog_parquet"])
    assert len(cat_df) == 2
    assert all(fake_pass not in u for u in cat_df["download_url_sanitized"].tolist())
    assert all(fake_user not in u for u in cat_df["download_url_sanitized"].tolist())

    # Check CSV + DBF summarization accuracy
    p_df = pd.read_parquet(out["precinct_parquet"])
    assert set(p_df["county_fips_2022"].tolist()) == {"10001", "10003", "10005"}
    c_df = pd.read_parquet(out["county_parquet"])
    nc_d = c_df.loc[
        (c_df["county_fips_2022"] == "10003") & (c_df["contest_column"] == "G26USSD")
    ].iloc[0]
    assert nc_d["total_votes"] == pytest.approx(2100.5)
    assert int(nc_d["precinct_count"]) == 2
    sussex_r = c_df.loc[
        (c_df["county_fips_2022"] == "10005") & (c_df["contest_column"] == "G26GOVR")
    ].iloc[0]
    assert sussex_r["total_votes"] == pytest.approx(650.0)

    verify_parquet_receipt(out["catalog_parquet"])
    verify_parquet_receipt(out["precinct_parquet"])
    verify_parquet_receipt(out["county_parquet"])

    _assert_parquet_odcs_parity(
        out["catalog_parquet"], rdh_api.RDH_CATALOG_SCHEMA, "rdh_catalog", rdh_api
    )
    _assert_parquet_odcs_parity(
        out["precinct_parquet"],
        rdh_api.RDH_PRECINCT_RETURNS_SCHEMA,
        "rdh_precinct_returns",
        rdh_api,
    )
    _assert_parquet_odcs_parity(
        out["county_parquet"],
        rdh_api.RDH_COUNTY_SUMMARY_SCHEMA,
        "rdh_county_summary",
        rdh_api,
    )

    # HTTP error exception MUST redact both username and password
    def err_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(401, text=f"bad auth {fake_user}:{fake_pass}", request=request)

    with pytest.raises(RuntimeError) as exc_info:
        rdh_api.fetch_rdh_catalog(
            ("DE",),
            keywords="2026",
            env_file=env_file,
            transport=httpx.MockTransport(err_handler),
        )
    assert fake_user not in str(exc_info.value)
    assert fake_pass not in str(exc_info.value)

    # Required state validation (empty states rejected before HTTP)
    with pytest.raises(ValueError, match="at least one 2-letter state"):
        rdh_api.fetch_rdh_catalog((), env_file=env_file)

    # Multi-state catalog gracefully skips RDH state_filter_bad jurisdictions (e.g. DC)
    def dc_skip_handler(request: httpx.Request) -> httpx.Response:
        if request.url.params.get("states") == "DC":
            return httpx.Response(
                200,
                json={"code": "state_filter_bad", "message": "Filter by state found 0 states."},
            )
        return httpx.Response(200, json=list_payload)

    multi_cat, _, _ = rdh_api.fetch_rdh_catalog(
        ("DE", "DC"),
        keywords="2026",
        env_file=env_file,
        transport=httpx.MockTransport(dc_skip_handler),
    )
    assert set(multi_cat["State_Abbr"].tolist()) == {"DE"}

    # Unmatched counties (county_fips_2022 is None) must NOT collapse in county summary!
    nofips_csv = tmp_path / "de_nofips.csv"
    nofips_csv.write_text(
        "UNIQUE_ID,COUNTY_NAME,G26USSD\nP-1,Kent,120\nP-2,Kent,80\nP-3,Sussex,350\n",
        encoding="utf-8",
    )
    _p_nf, c_nf = rdh_api.summarize_rdh_tabular_archive(nofips_csv, state_abbr="DE", year=2026)
    assert len(c_nf) == 2
    assert c_nf["county_fips_2022"].isna().all()
    nf_totals = dict(zip(c_nf["county_name"], c_nf["total_votes"], strict=True))
    assert nf_totals["Kent"] == pytest.approx(200.0)
    assert nf_totals["Sussex"] == pytest.approx(350.0)

    # Fail-closed offline=True works WITHOUT credentials on cached catalog, fails on missing cache
    offline_cat = rdh_api.run_rdh_api(
        tmp_path,
        states=("DE",),
        keywords="2026",
        download_matching=False,
        offline=True,
    )
    assert offline_cat["catalog_parquet"].is_file()

    with pytest.raises(FileNotFoundError, match="Offline mode"):
        rdh_api.run_rdh_api(tmp_path / "empty_rdh", states=("DE",), offline=True)
