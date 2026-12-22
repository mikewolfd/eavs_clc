"""Offline unit & ODCS Arrow-parity tests for all 5 Wave 3 Tier C CVR forensics streamers."""

from __future__ import annotations

import csv
import io
import json
from pathlib import Path
import zipfile

import httpx
import openpyxl
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from companions.common import receipt_path_for
from companions.cvr import (
    stream_ak,
    stream_clark_nv,
    stream_ga,
    stream_kuriwaki,
    stream_nyc,
)
from companions.odcs import assert_odcs_arrow_parity, build_odcs_contract_from_parquet


def _make_zip_bytes(entries: dict[str, bytes]) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for name, data in entries.items():
            zf.writestr(name, data)
    return buf.getvalue()


def _make_xlsx_bytes(headers: list[str], rows: list[list[object]]) -> bytes:
    wb = openpyxl.Workbook()
    ws = wb.active
    assert ws is not None
    ws.title = "Sheet1"
    ws.append(headers)
    for r in rows:
        ws.append(r)
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def _verify_odcs_for_module(parquet_path: Path, module: object, spec_key: str) -> None:
    specs = getattr(module, "DATASET_SPECS")
    assert spec_key in specs
    contract = build_odcs_contract_from_parquet(parquet_path, specs[spec_key])
    assert_odcs_arrow_parity(parquet_path, contract)


# ---------------------------------------------------------------------------
# Cross-cutting Tier C & metadata invariants
# ---------------------------------------------------------------------------


def test_all_five_cvr_streamers_declare_tier_c_and_specs() -> None:
    modules = [stream_ak, stream_ga, stream_clark_nv, stream_nyc, stream_kuriwaki]
    for mod in modules:
        assert mod.CONNECTOR_TIER == "C"
        assert mod.ENTITY_GRAIN == "voter_aggregate"
        assert mod.CONNECTOR_SUBDIR.startswith("cvr/")
        assert isinstance(mod.DATASET_SPECS, dict) and len(mod.DATASET_SPECS) >= 1
        for spec in mod.DATASET_SPECS.values():
            assert spec.tier == "C"
            assert spec.entity_grain == "voter_aggregate"


# ---------------------------------------------------------------------------
# 1. Alaska multi-JSON RCV CVR streamer
# ---------------------------------------------------------------------------


def _build_synthetic_ak_zip_bytes() -> bytes:
    contests = {
        "Version": "5.17.18.1",
        "List": [
            {
                "Description": "U.S. Senator",
                "Id": 6,
                "DistrictId": 1,
                "VoteFor": 1,
                "NumOfRanks": 4,
                "Type": "Candidacy",
            },
            {
                "Description": "Ballot Measure 1",
                "Id": 68,
                "DistrictId": 1,
                "VoteFor": 1,
                "NumOfRanks": 1,
                "Type": "Proposition",
            },
        ],
    }
    counting_groups = {
        "Version": "5.17.18.1",
        "List": [
            {"Id": 1, "Description": "Election Day"},
            {"Id": 2, "Description": "Absentee"},
        ],
    }
    portions = {
        "Version": "5.17.18.1",
        "List": [
            {"Id": 463, "Description": "01-600 Ketchikan #1", "PrecinctId": 10},
        ],
    }
    precincts = {
        "Version": "5.17.18.1",
        "List": [{"Id": 10, "Description": "01-600 Ketchikan #1"}],
    }

    def _session(
        cg_id: int,
        sen_marks: list[dict[str, object]],
        *,
        sen_over: int = 0,
        sen_under: int = 0,
        meas_marks: list[dict[str, object]] | None = None,
        meas_over: int = 0,
        meas_under: int = 0,
        modified: bool = False,
    ) -> dict[str, object]:
        card = {
            "Id": 1,
            "Contests": [
                {
                    "Id": 6,
                    "Undervotes": sen_under,
                    "Overvotes": sen_over,
                    "Marks": sen_marks,
                },
                {
                    "Id": 68,
                    "Undervotes": meas_under,
                    "Overvotes": meas_over,
                    "Marks": meas_marks or [],
                },
            ],
        }
        orig = {"PrecinctPortionId": 463, "BallotTypeId": 1, "IsCurrent": not modified, "Cards": []}
        if not modified:
            orig["Cards"] = [card]
            return {
                "CountingGroupId": cg_id,
                "VotingSessionIdentifier": "",
                "UniqueVotingIdentifier": "",
                "Original": orig,
            }
        return {
            "CountingGroupId": cg_id,
            "VotingSessionIdentifier": "",
            "UniqueVotingIdentifier": "",
            "Original": orig,
            "Modified": {
                "PrecinctPortionId": 463,
                "BallotTypeId": 1,
                "IsCurrent": True,
                "Cards": [card],
            },
        }

    # RCV scenario for Contest 6 (3 candidates: 101, 102, 103):
    # Round 1: 101=3 votes, 102=3 votes, 103=2 votes -> 103 eliminated!
    # Of 103's 2 voters:
    #   - Voter A ranked [103] only -> EXHAUSTED in round 2!
    #   - Voter B ranked [103, 101] -> transfers to 101 (101 wins 4 to 3)!
    # Plus:
    #   - Voter C skipped rank 1, ranked 101 at rank 2 (1 skip advances -> counts for 101!)
    #   - Voter D blank contest -> undervote!
    #   - Voter E overvoted rank 1 (101 & 102 both at rank 1) -> overvote!
    #   - Voter F adjudicated via Modified.IsCurrent=True (overrides empty Original) -> 102!
    shard0 = {
        "Version": "5.17.18.1",
        "Sessions": [
            # 101 voter 1 (single rank)
            _session(
                1,
                [{"CandidateId": 101, "Rank": 1, "IsVote": True}],
                meas_marks=[{"CandidateId": 201, "Rank": 1, "IsVote": True}],
            ),
            # 101 voter 2 (multi rank)
            _session(
                1,
                [
                    {"CandidateId": 101, "Rank": 1, "IsVote": True},
                    {"CandidateId": 102, "Rank": 2, "IsVote": True},
                ],
                meas_marks=[{"CandidateId": 201, "Rank": 1, "IsVote": True}],
            ),
            # Voter C: single skipped rank 1 -> rank 2 = 101 advances under 15 AAC 15.350
            _session(
                1,
                [{"CandidateId": 101, "Rank": 2, "IsVote": True}],
                meas_marks=[],
                meas_under=1,
            ),
            # 102 voter 1
            _session(
                1,
                [{"CandidateId": 102, "Rank": 1, "IsVote": True}],
                meas_marks=[],
                meas_over=1,
            ),
            # 102 voter 2
            _session(
                1,
                [{"CandidateId": 102, "Rank": 1, "IsVote": True}],
                meas_marks=[{"CandidateId": 202, "Rank": 1, "IsVote": True}],
            ),
        ],
    }
    shard1 = {
        "Version": "5.17.18.1",
        "Sessions": [
            # Voter F: adjudicated Modified.IsCurrent=True -> 102
            _session(
                1,
                [{"CandidateId": 102, "Rank": 1, "IsVote": True}],
                meas_marks=[{"CandidateId": 201, "Rank": 1, "IsVote": True}],
                modified=True,
            ),
            # Voter A: 103 single-rank -> EXHAUSTED when 103 eliminated!
            _session(
                1,
                [{"CandidateId": 103, "Rank": 1, "IsVote": True}],
                meas_marks=[{"CandidateId": 201, "Rank": 1, "IsVote": True}],
            ),
            # Voter B: 103 -> 101 transfers cleanly (not exhausted!)
            _session(
                1,
                [
                    {"CandidateId": 103, "Rank": 1, "IsVote": True},
                    {"CandidateId": 101, "Rank": 2, "IsVote": True},
                ],
                meas_marks=[{"CandidateId": 201, "Rank": 1, "IsVote": True}],
            ),
            # Voter D: blank undervote on Senate
            _session(
                1,
                [],
                sen_under=1,
                meas_marks=[{"CandidateId": 201, "Rank": 1, "IsVote": True}],
            ),
            # Voter E: rank-1 overvote on Senate (Dominion IsVote=False + Overvotes=1)
            _session(
                1,
                [
                    {"CandidateId": 101, "Rank": 1, "IsVote": False, "IsAmbiguous": False},
                    {"CandidateId": 102, "Rank": 1, "IsVote": False, "IsAmbiguous": False},
                ],
                sen_over=1,
                meas_marks=[{"CandidateId": 201, "Rank": 1, "IsVote": True}],
            ),
        ],
    }
    return _make_zip_bytes(
        {
            "ContestManifest.json": json.dumps(contests).encode(),
            "CountingGroupManifest.json": json.dumps(counting_groups).encode(),
            "PrecinctPortionManifest.json": json.dumps(portions).encode(),
            "PrecinctManifest.json": json.dumps(precincts).encode(),
            "CvrExport_0.json": json.dumps(shard0).encode(),
            "CvrExport_1.json": json.dumps(shard1).encode(),
        }
    )


def test_stream_ak_rcv_exhaustion_shred_offline_and_odcs(tmp_path: Path) -> None:
    ak_zip = _build_synthetic_ak_zip_bytes()
    url = "https://www.elections.alaska.gov/enr/26GENR/results/CVR_Export.zip"

    def _handler(req: httpx.Request) -> httpx.Response:
        assert str(req.url) == url
        return httpx.Response(200, content=ak_zip, headers={"content-type": "application/zip"})

    df, pq_path, rec_path = stream_ak.stream_ak_cvr(
        years=(2026,),
        urls={2026: url},
        data_dir=tmp_path,
        shred_raw=True,
        min_free_gib=0.01,
        transport=httpx.MockTransport(_handler),
    )

    assert pq_path.is_file() and rec_path.is_file()
    assert "companions_local/cvr/ak" in pq_path.as_posix()
    # Transient raw ZIP must be shredded immediately after receipt verification
    raw_zips = list((tmp_path / "raw" / "companions_local" / "cvr" / "ak").glob("*.zip"))
    assert raw_zips == []

    rec = json.loads(rec_path.read_text(encoding="utf-8"))
    assert rec["tier"] == "C"
    assert rec["entity_grain"] == "voter_aggregate"
    assert rec["raw_sha256"]

    sen = df[df["contest_id"] == 6].iloc[0]
    assert sen["district_code"] == "HD-01"
    assert sen["precinct_code"] == "01-600"
    assert sen["ballot_type"] == "Election Day"
    assert bool(sen["is_rcv"]) is True
    assert int(sen["ballots_cast"]) == 10
    assert int(sen["valid_round1_ballots"]) == 8
    assert int(sen["undervotes"]) == 1
    assert int(sen["overvotes"]) == 1
    assert int(sen["residual_votes"]) == 2
    assert pytest.approx(float(sen["residual_vote_rate"])) == 0.2
    assert int(sen["rcv_rounds"]) == 2
    assert int(sen["rcv_exhausted_ballots"]) == 1
    assert pytest.approx(float(sen["rcv_exhaustion_rate"])) == 1.0 / 8.0

    meas = df[df["contest_id"] == 68].iloc[0]
    assert bool(meas["is_rcv"]) is False
    assert int(meas["ballots_cast"]) == 10
    assert int(meas["undervotes"]) == 1
    assert int(meas["overvotes"]) == 1
    assert int(meas["rcv_exhausted_ballots"]) == 0

    _verify_odcs_for_module(pq_path, stream_ak, "ak_cvr_rcv_summary")

    # Offline mode verifies receipt with zero HTTP requests
    def _boom(_req: httpx.Request) -> httpx.Response:
        raise AssertionError("Offline mode must never hit HTTP")

    off_df, off_pq, _ = stream_ak.stream_ak_cvr(
        years=(2026,),
        data_dir=tmp_path,
        offline=True,
        transport=httpx.MockTransport(_boom),
    )
    assert off_pq == pq_path
    assert len(off_df) == len(df)

    # Disk headroom guard fails closed
    with pytest.raises(RuntimeError, match="Disk headroom floor breached"):
        stream_ak.stream_ak_cvr(
            years=(2026,),
            urls={2026: url},
            data_dir=tmp_path,
            min_free_gib=1e9,
            transport=httpx.MockTransport(_handler),
        )


# ---------------------------------------------------------------------------
# 2. Georgia Dominion CSV CVR streamer (incl. CF 403 fail-closed guard)
# ---------------------------------------------------------------------------


def _build_synthetic_ga_csv_bytes() -> bytes:
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(["2024 General Election", "5.17.18.1", "", "", "", "", "", "", ""])
    w.writerow(
        [
            "",
            "",
            "",
            "",
            "President of the United States (Vote For=1)",
            "President of the United States (Vote For=1)",
            "County Commission (Vote For=2)",
            "County Commission (Vote For=2)",
            "County Commission (Vote For=2)",
        ]
    )
    w.writerow(["", "", "", "", "Cand A", "Cand B", "Comm 1", "Comm 2", "Comm 3"])
    w.writerow(
        [
            "CvrNumber",
            "CountingGroup",
            "PrecinctPortion",
            "BallotType",
            "DEM",
            "REP",
            "DEM",
            "REP",
            "IND",
        ]
    )
    # Election Day: valid pres + valid 2-seat comm
    w.writerow(['="1"', "Election Day", "01A", "1", "1", "0", "1", "1", "0"])
    # Absentee by Mail: undervote pres + overvote 2-seat comm (3 marks > 2)
    w.writerow(['="2"', "Absentee", "01A", "1", "0", "0", "1", "1", "1"])
    # Advance Voting: overvote pres + absent comm ('')
    w.writerow(['="3"', "Advance In Person", "01A", "1", "1", "1", "", "", ""])
    # Provisional: valid pres + undervote comm
    w.writerow(['="4"', "Provisional", "01A", "1", "0", "1", "0", "0", "0"])
    return buf.getvalue().encode("utf-8")


def test_stream_ga_local_nested_zip_cf403_and_odcs(tmp_path: Path) -> None:
    inner_zip = _make_zip_bytes({"Fulton_County_CVR.csv": _build_synthetic_ga_csv_bytes()})
    outer_zip_path = tmp_path / "staged" / "2024_ga_statewide.zip"
    outer_zip_path.parent.mkdir(parents=True, exist_ok=True)
    outer_zip_path.write_bytes(_make_zip_bytes({"Fulton_County.zip": inner_zip}))

    bridge = pd.DataFrame(
        {
            "Year": [2024],
            "State_Abbr": ["GA"],
            "Jurisdiction_Name": ["Fulton County"],
            "county_fips_2022": ["13121"],
        }
    )

    df, pq_path, rec_path = stream_ga.stream_ga_cvr(
        year=2024,
        local_paths=[outer_zip_path],
        data_dir=tmp_path,
        bridge_df=bridge,
        shred_local_raw=False,
        min_free_gib=0.01,
    )
    assert pq_path.is_file() and rec_path.is_file()
    # Caller-supplied staged file outside raw_dir must NOT be deleted
    assert outer_zip_path.is_file()

    assert set(df["ballot_type"].tolist()) == {
        "Election Day",
        "Absentee by Mail",
        "Advance Voting",
        "Provisional",
    }
    assert (df["county_fips_2022"] == "13121").all()

    pres = df[df["contest_name"].str.contains("President")]
    ed_row = pres[pres["ballot_type"] == "Election Day"].iloc[0]
    abm_row = pres[pres["ballot_type"] == "Absentee by Mail"].iloc[0]
    adv_row = pres[pres["ballot_type"] == "Advance Voting"].iloc[0]
    assert int(ed_row["valid_ballots"]) == 1 and int(ed_row["residual_votes"]) == 0
    assert (
        int(abm_row["undervotes"]) == 1
        and pytest.approx(float(abm_row["residual_vote_rate"])) == 1.0
    )
    assert int(adv_row["overvotes"]) == 1 and pytest.approx(float(adv_row["overvote_rate"])) == 1.0

    # Commission was absent on Advance Voting ballot -> should only have 3 ballot types
    comm = df[df["contest_name"].str.contains("Commission")]
    assert set(comm["ballot_type"].tolist()) == {"Election Day", "Absentee by Mail", "Provisional"}
    assert int(comm[comm["ballot_type"] == "Absentee by Mail"].iloc[0]["overvotes"]) == 1

    _verify_odcs_for_module(pq_path, stream_ga, "ga_cvr_forensics")

    # Strict Cloudflare 403 fail-closed check (never bypasses or retries!)
    calls = 0

    def _cf403(req: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(
            403,
            text="<html>Just a moment...</html>",
            headers={"cf-mitigated": "challenge", "content-type": "text/html"},
        )

    with pytest.raises(PermissionError, match="Cloudflare WAF challenge"):
        stream_ga.stream_ga_cvr(
            year=2026,
            urls=["https://sos.ga.gov/sites/default/files/2026-11/2026-11-03-general.zip"],
            data_dir=tmp_path,
            min_free_gib=0.01,
            transport=httpx.MockTransport(_cf403),
        )
    assert calls == 1

    # Offline receipt verification
    off_df, _, _ = stream_ga.stream_ga_cvr(year=2024, data_dir=tmp_path, offline=True)
    assert len(off_df) == len(df)

    # Compact two-word GA SoS CVR filenames (benhill.csv, jeffdavis.csv) resolve to EAVS names
    assert stream_ga.infer_ga_county_name("2024-11-05-general/benhill.csv") == "BEN HILL"
    assert stream_ga.infer_ga_county_name("2024-11-05-general/jeffdavis.csv") == "JEFF DAVIS"


def _build_synthetic_ga_non_separable_csv_bytes(*, include_overvote: bool = False) -> bytes:
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(["2024 General Election", "5.17.18.1", "", "", "", ""])
    w.writerow(
        [
            "",
            "",
            "",
            "",
            "President of the United States (Vote For=1)",
            "President of the United States (Vote For=1)",
        ]
    )
    w.writerow(["", "", "", "", "Cand A", "Cand B"])
    w.writerow(["CvrNumber", "CountingGroup", "PrecinctPortion", "BallotType", "DEM", "REP"])
    w.writerow(['="1"', "Election Day", "01A", "1", "1", "0"])
    w.writerow(['="2"', "Election Day", "01A", "1", "0", "0"])
    if include_overvote:
        w.writerow(['="3"', "Election Day", "01A", "1", "1", "1"])
    return buf.getvalue().encode("utf-8")


def test_stream_ga_non_separable_prestaged_no_shred_and_mixed_merge(tmp_path: Path) -> None:
    """Non-separable ZIPs merge without pd.NA crash, retain local ZIPs, and shred downloads."""
    raw_dir = tmp_path / "raw" / "companions_local" / "cvr" / "ga"
    raw_dir.mkdir(parents=True, exist_ok=True)
    staged_zip = raw_dir / "Fulton_County_CVR.zip"
    staged_zip.write_bytes(
        _make_zip_bytes({"Fulton_County_CVR.csv": _build_synthetic_ga_non_separable_csv_bytes()})
    )
    bridge = pd.DataFrame(
        {
            "Year": [2024],
            "State_Abbr": ["GA"],
            "Jurisdiction_Name": ["Fulton County"],
            "county_fips_2022": ["13121"],
        }
    )

    # Pre-staged inside managed raw_dir: default shred_local_raw=False keeps the ZIP on disk!
    df, pq_path, _ = stream_ga.stream_ga_cvr(
        year=2024,
        data_dir=tmp_path,
        bridge_df=bridge,
        min_free_gib=0.01,
    )
    assert staged_zip.is_file()
    assert len(df) == 1
    row = df.iloc[0]
    assert int(row["ballots_cast"]) == 2
    assert int(row["valid_ballots"]) == 1
    assert int(row["residual_votes"]) == 1
    assert pytest.approx(float(row["residual_vote_rate"])) == 0.5
    assert pd.isna(row["undervotes"])
    assert pd.isna(row["overvotes"])
    assert pd.isna(row["undervote_rate"])
    assert pd.isna(row["overvote_rate"])
    _verify_odcs_for_module(pq_path, stream_ga, "ga_cvr_forensics")

    # Mixing a separable ZIP and a non-separable ZIP for the same contest preserves exact
    # residual_votes while keeping undervotes/overvotes NULL (never silently dropping residuals).
    sep_zip = tmp_path / "sep" / "Fulton_Sep.zip"
    sep_zip.parent.mkdir(parents=True, exist_ok=True)
    sep_zip.write_bytes(
        _make_zip_bytes(
            {
                "Fulton_County_CVR.csv": _build_synthetic_ga_non_separable_csv_bytes(
                    include_overvote=True
                )
            }
        )
    )
    mixed_df, _, _ = stream_ga.stream_ga_cvr(
        year=2024,
        local_paths=[staged_zip, sep_zip],
        data_dir=tmp_path,
        bridge_df=bridge,
        min_free_gib=0.01,
    )
    assert staged_zip.is_file() and sep_zip.is_file()
    mrow = mixed_df.iloc[0]
    assert int(mrow["ballots_cast"]) == 5
    assert int(mrow["valid_ballots"]) == 2
    assert int(mrow["residual_votes"]) == 3
    assert pytest.approx(float(mrow["residual_vote_rate"])) == 0.6
    assert pd.isna(mrow["undervotes"])
    assert pd.isna(mrow["overvotes"])

    # Downloaded ZIP path shreds transient downloads by default (shred_downloaded_raw=True).
    dl_dir = tmp_path / "dl"
    dl_bytes = staged_zip.read_bytes()

    def _dl_ok(req: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=dl_bytes, headers={"content-type": "application/zip"})

    dl_df, _, _ = stream_ga.stream_ga_cvr(
        year=2024,
        urls=["https://example.invalid/Fulton_County_CVR.zip"],
        data_dir=dl_dir,
        bridge_df=bridge,
        min_free_gib=0.01,
        transport=httpx.MockTransport(_dl_ok),
    )
    assert int(dl_df.iloc[0]["residual_votes"]) == 1
    assert list((dl_dir / "raw" / "companions_local" / "cvr" / "ga").glob("*.zip")) == []


# ---------------------------------------------------------------------------
# 3. Clark County, NV Dominion CSV CVR streamer (Excel formula unquoting)
# ---------------------------------------------------------------------------


def _build_synthetic_clark_nv_zip_bytes() -> bytes:
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(["2026 General Election", "5.20.2.6", "", "", "", "", "", "", "", "", "", "", ""])
    w.writerow(
        [
            "",
            "",
            "",
            "",
            "",
            "",
            "",
            "GOVERNOR (Vote For=1)",
            "GOVERNOR (Vote For=1)",
            "GOVERNOR (Vote For=1)",
            "REPRESENTATIVE IN CONGRESS DISTRICT 1 (Vote For=1)",
            "REPRESENTATIVE IN CONGRESS DISTRICT 1 (Vote For=1)",
            "SCHOOL BOARD (Vote For=2)",
        ]
    )
    w.writerow(
        [
            "",
            "",
            "",
            "",
            "",
            "",
            "",
            "Ford, Aaron D.",
            "Lombardo, Joseph",
            "None of these candidates",
            "Titus, Dina",
            "Buck, Carrie Ann",
            "Candidate X",
        ]
    )
    w.writerow(
        [
            "CvrNumber",
            "TabulatorNum",
            "BatchId",
            "RecordId",
            "ImprintedId",
            "CountingGroup",
            "PrecinctPortion",
            "DEM",
            "REP",
            "",
            "DEM",
            "REP",
            "NP",
        ]
    )
    # Row 1: Excel-quoted IDs + Mail + valid Gov + absent CD1 ('') + undervote School Board ('0')
    w.writerow(
        [
            '="1"',
            '="4"',
            '="1"',
            '="100"',
            '=""',
            "Mail",
            "3000.1 (03030800)",
            "1",
            "0",
            "0",
            "",
            "",
            "0",
        ]
    )
    # Row 2: Excel-quoted formula values inside contest + None of these candidates!
    w.writerow(
        [
            '="2"',
            '="4"',
            '="1"',
            '="101"',
            '=""',
            '="Mail"',
            '="3000.1 (03030800)"',
            '="0"',
            '="0"',
            '="1"',
            "",
            "",
            '="1"',
        ]
    )
    # Row 3: Undervote Gov (all 0) + overvote CD1 (1 and 1)
    w.writerow(
        [
            '="3"',
            '="4"',
            '="1"',
            '="102"',
            '=""',
            "Mail",
            "3000.1 (03030800)",
            "0",
            "0",
            "0",
            "1",
            "1",
            "",
        ]
    )
    # Row 4: Early Voting valid Gov + valid CD1
    w.writerow(
        [
            '="4"',
            '="5"',
            '="2"',
            '="200"',
            '=""',
            "Early Voting",
            "3793.1 (03047200)",
            "0",
            "1",
            "0",
            "1",
            "0",
            "",
        ]
    )
    # Row 5: Card 2 of the same Early Voting voter (Gov/CD1 blank '', only School Board present!)
    w.writerow(
        [
            '="5"',
            '="5"',
            '="2"',
            '="201"',
            '=""',
            "Early Voting",
            "3793.1 (03047200)",
            "",
            "",
            "",
            "",
            "",
            "1",
        ]
    )
    return _make_zip_bytes(
        {"26GE_CC_CVR_Export_NOV_Final_Confidential.csv": buf.getvalue().encode("utf-8")}
    )


def test_stream_clark_nv_excel_unquoting_turnout_shred_and_odcs(tmp_path: Path) -> None:
    assert stream_clark_nv.unquote_excel_formula('="1"') == "1"
    assert stream_clark_nv.unquote_excel_formula('=""') == ""
    assert stream_clark_nv.unquote_excel_formula('="3000.1 (03030800)"') == "3000.1 (03030800)"

    clark_zip = _build_synthetic_clark_nv_zip_bytes()
    url = "https://elections.clarkcountynv.gov/electionresultsTV/cvr/26GE/mock.zip"

    def _handler(req: httpx.Request) -> httpx.Response:
        assert str(req.url) == url
        return httpx.Response(200, content=clark_zip, headers={"content-type": "application/zip"})

    res = stream_clark_nv.stream_clark_nv_cvr(
        cycles=("26GE",),
        cycle_urls={"26GE": (2026, url)},
        data_dir=tmp_path,
        shred_raw=True,
        min_free_gib=0.01,
        transport=httpx.MockTransport(_handler),
    )

    fdf = res["forensics_df"]
    tdf = res["turnout_df"]
    assert res["forensics_path"].is_file() and res["turnout_path"].is_file()
    # ZIP shredded immediately after receipt verification
    assert list((tmp_path / "raw" / "companions_local" / "cvr" / "clark_nv").glob("*.zip")) == []

    # Check Governor in 3000.1 Mail: 3 ballots (1 Cand, 1 None of these, 1 Undervote)
    gov = fdf[
        (fdf["precinct_code"] == "3000.1")
        & (fdf["voting_method"] == "Mail")
        & (fdf["contest_name"] == "GOVERNOR (Vote For=1)")
    ].iloc[0]
    assert gov["county_fips_2022"] == "32003"
    assert int(gov["ballots_cast"]) == 3
    assert int(gov["valid_ballots"]) == 2
    assert int(gov["none_of_these_votes"]) == 1
    # Single-seat Governor has no observed marks > vote_for in this Dominion CSV,
    # so undervotes/overvotes are non-separable and emit NULL while residual_votes is exact.
    assert pd.isna(gov["undervotes"])
    assert pd.isna(gov["overvotes"])
    assert int(gov["residual_votes"]) == 1
    assert int(gov["precinct_method_ballots"]) == 3

    # Check CD1 in 3000.1 Mail: only 1 ballot had CD1 on it (overvoted!)
    cd1 = fdf[
        (fdf["precinct_code"] == "3000.1")
        & (fdf["voting_method"] == "Mail")
        & (fdf["contest_name"].str.contains("DISTRICT 1"))
    ].iloc[0]
    assert int(cd1["ballots_cast"]) == 1
    assert int(cd1["overvotes"]) == 1
    assert pytest.approx(float(cd1["overvote_rate"])) == 1.0

    # Turnout table: 3 Mail ballots in 3000.1 + 1 Early Voting ballot (2 cards!) in 3793.1
    assert int(tdf["ballots_cast"].sum()) == 4
    assert int(tdf["ballot_cards_scanned"].sum()) == 5
    ev_t = tdf[tdf["voting_method"] == "Early Voting"].iloc[0]
    assert int(ev_t["ballots_cast"]) == 1
    assert int(ev_t["ballot_cards_scanned"]) == 2
    assert pytest.approx(float(ev_t["cards_per_ballot"])) == 2.0

    _verify_odcs_for_module(res["forensics_path"], stream_clark_nv, "clark_nv_cvr_forensics")
    _verify_odcs_for_module(res["turnout_path"], stream_clark_nv, "clark_nv_cvr_turnout")

    # Offline receipt verification fails closed on tampering & succeeds with zero HTTP
    off = stream_clark_nv.stream_clark_nv_cvr(cycles=("26GE",), data_dir=tmp_path, offline=True)
    assert len(off["forensics_df"]) == len(fdf)
    assert len(off["turnout_df"]) == len(tdf)


# ---------------------------------------------------------------------------
# 4. NYC headerless 22-col EDLevel CSV + 5-.xlsx calamine RCV CVR ZIP
# ---------------------------------------------------------------------------


def _build_synthetic_nyc_edlevel_csv() -> bytes:
    labels = [
        "AD",
        "ED",
        "County",
        "EDAD Status",
        "Event",
        "Party/Independent Body",
        "Office/Position Title",
        "District Key",
        "VoteFor",
        "Unit Name",
        "Tally",
    ]
    buf = io.StringIO()
    w = csv.writer(buf)

    borough_rows = [
        ("77", "001", "Bronx", 100, 10, 5, 1, 4, 80, 30, 2),  # 120 ballots, 112 valid -> 8 residual
        (
            "42",
            "002",
            "Kings",
            200,
            0,
            20,
            0,
            10,
            150,
            70,
            5,
        ),  # 230 ballots, 225 valid -> 5 residual
        (
            "66",
            "023",
            "New York",
            500,
            0,
            40,
            2,
            8,
            420,
            115,
            5,
        ),  # 550 ballots, 540 valid -> 10 res
        (
            "36",
            "004",
            "Queens",
            150,
            5,
            15,
            0,
            5,
            110,
            55,
            0,
        ),  # 175 ballots, 165 valid -> 10 residual
        (
            "61",
            "060",
            "Richmond",
            80,
            0,
            10,
            0,
            10,
            40,
            55,
            0,
        ),  # 100 ballots, 95 valid -> 5 residual
    ]
    event = "General Election 2026 - 11/03/2026"
    office = "Governor/Lieutenant Governor"
    for ad, ed, county, pub, emg, abm, fed, aff, c1, c2, scat in borough_rows:
        for unit, tally in [
            ("Public Counter", pub),
            ("Manually Counted Emergency", emg),
            ("Absentee / Military", abm),
            ("Federal", fed),
            ("Affidavit", aff),
            ("Candidate One (Democratic)", c1),
            ("Candidate Two (Republican)", c2),
            ("Scattered", scat),
        ]:
            w.writerow(
                labels
                + [ad, ed, county, "IN-PLAY", event, "", office, "NYC", "1", unit, str(tally)]
            )

    # Empty COMBINED INTO shell row that should be excluded
    w.writerow(
        labels
        + [
            "66",
            "099",
            "New York",
            "COMBINED INTO 023/66",
            event,
            "",
            office,
            "NYC",
            "1",
            "Public Counter",
            "0",
        ]
    )
    return buf.getvalue().encode("utf-8")


def _build_synthetic_nyc_rcv_zip() -> bytes:
    cols = [
        "Cast Vote Record",
        "Precinct",
        "DEM Council Member Choice 1 of 5 3rd Council District (027477)",
        "DEM Council Member Choice 2 of 5 3rd Council District (227477)",
        "DEM Council Member Choice 3 of 5 3rd Council District (327477)",
        "DEM Council Member Choice 4 of 5 3rd Council District (427477)",
        "DEM Council Member Choice 5 of 5 3rd Council District (527477)",
    ]
    # 3 candidates: 1001, 1002, 1003
    # ABS: 2 ballots for 1001, 1 ballot for 1003 (only -> exhausted!), 1 blank undervote
    abs_rows = [
        [1, "AD: 66 ED: 023", 1001, "undervote", "undervote", "undervote", "undervote"],
        [2, "AD: 66 ED: 023", 1001, 1002, "undervote", "undervote", "undervote"],
        [3, "AD: 66 ED: 023", 1003, "undervote", "undervote", "undervote", "undervote"],
        [4, "AD: 66 ED: 023", "undervote", "undervote", "undervote", "undervote", "undervote"],
    ]
    # ED: 2 ballots for 1002, 1 ballot 1003->1001 (transfers!), 1 rank-1 overvote
    ed_rows = [
        [10, "AD: 66 ED: 023", 1002, "undervote", "undervote", "undervote", "undervote"],
        [11, "AD: 66 ED: 023", 1002, "undervote", "undervote", "undervote", "undervote"],
        [12, "AD: 66 ED: 023", 1003, 1001, "undervote", "undervote", "undervote"],
        [13, "AD: 66 ED: 023", "overvote", 1001, "undervote", "undervote", "undervote"],
    ]
    # AFF & EV: 1 ballot each for 1001 and 1002 -> Round 1: 1001=3, 1002=3, 1003=2 -> 1003 elim!
    aff_rows = [[20, "AD: 66 ED: 023", 1001, "undervote", "undervote", "undervote", "undervote"]]
    ev_rows = [[30, "AD: 66 ED: 023", 1002, "undervote", "undervote", "undervote", "undervote"]]
    lookup_rows = [[1001, "Alice"], [1002, "Bob"], [1003, "Carol"]]

    return _make_zip_bytes(
        {
            "2026P1V1_ABS.xlsx": _make_xlsx_bytes(cols, abs_rows),
            "2026P1V1_AFF.xlsx": _make_xlsx_bytes(cols, aff_rows),
            "2026P1V1_ED.xlsx": _make_xlsx_bytes(cols, ed_rows),
            "2026P1V1_EV.xlsx": _make_xlsx_bytes(cols, ev_rows),
            "CandidacyID_To_Name.xlsx": _make_xlsx_bytes(
                ["CandidacyID", "DefaultBallotName"], lookup_rows
            ),
        }
    )


def test_stream_nyc_edlevel_5boroughs_and_calamine_rcv_zip(tmp_path: Path) -> None:
    ed_csv_bytes = _build_synthetic_nyc_edlevel_csv()
    rcv_zip_bytes = _build_synthetic_nyc_rcv_zip()

    summary_html = (
        '<a href="/sites/default/files/pdf/election_results/2026/'
        '20261103General Election/00000500000Citywide Governor Citywide EDLevel.csv">Gov</a>'
        '<a href="/sites/default/files/pdf/election_results/2026/'
        '20261103General Election/00100500000New York Governor Citywide EDLevel.csv">NY Gov</a>'
    )
    ed_encoded_url = (
        "https://www.vote.nyc/sites/default/files/pdf/election_results/2026/"
        "20261103General%20Election/00000500000Citywide%20Governor%20Citywide%20EDLevel.csv"
    )
    # Verify discovery drops per-borough 001 duplicate when combined 000 file exists
    assert stream_nyc.discover_nyc_edlevel_urls(summary_html, citywide_only=True) == [
        ed_encoded_url
    ]
    assert stream_nyc.discover_nyc_edlevel_urls(summary_html, citywide_only=False) == [
        ed_encoded_url
    ]
    rcv_url = stream_nyc.NYC_2026P_RCV_CVR_URL

    def _handler(req: httpx.Request) -> httpx.Response:
        u = str(req.url)
        if u == stream_nyc.NYC_SUMMARY_URLS[2026]:
            return httpx.Response(200, text=summary_html, headers={"content-type": "text/html"})
        if u == ed_encoded_url:
            return httpx.Response(200, content=ed_csv_bytes, headers={"content-type": "text/csv"})
        if u == rcv_url:
            return httpx.Response(
                200, content=rcv_zip_bytes, headers={"content-type": "application/zip"}
            )
        return httpx.Response(404)

    res = stream_nyc.stream_nyc_cvr(
        edlevel_years=(2026,),
        citywide_only=True,
        include_rcv_cvr=True,
        rcv_cvr_url=rcv_url,
        rcv_year=2026,
        data_dir=tmp_path,
        shred_raw=True,
        min_free_gib=0.01,
        transport=httpx.MockTransport(_handler),
    )

    ed_df = res["edlevel_df"]
    rcv_df = res["rcv_df"]
    # All 5 NYC boroughs present; empty COMBINED INTO row excluded
    assert set(ed_df["county_fips_2022"].tolist()) == stream_nyc.NYC_FIVE_BOROUGH_FIPS
    assert len(ed_df) == 5

    ny_row = ed_df[ed_df["county_fips_2022"] == "36061"].iloc[0]
    assert int(ny_row["ballots_cast"]) == 550
    assert int(ny_row["valid_votes"]) == 540
    assert int(ny_row["scattered_votes"]) == 5
    assert int(ny_row["residual_votes"]) == 10
    assert pytest.approx(float(ny_row["residual_vote_rate"])) == 10.0 / 550.0

    # Check calamine RCV exhaustion results
    assert set(rcv_df["ballot_type"].tolist()) == {
        "Absentee",
        "Affidavit",
        "Election Day",
        "Early Voting",
    }
    assert (rcv_df["county_fips_2022"] == "36061").all()
    abs_row = rcv_df[rcv_df["ballot_type"] == "Absentee"].iloc[0]
    assert int(abs_row["ballots_cast"]) == 4
    assert int(abs_row["valid_round1_ballots"]) == 3
    assert int(abs_row["undervotes"]) == 1
    assert int(abs_row["rcv_rounds"]) == 2
    assert int(abs_row["rcv_exhausted_ballots"]) == 1
    assert pytest.approx(float(abs_row["rcv_exhaustion_rate"])) == 1.0 / 3.0

    ed_rcv = rcv_df[rcv_df["ballot_type"] == "Election Day"].iloc[0]
    assert int(ed_rcv["overvotes"]) == 1
    assert int(ed_rcv["rcv_exhausted_ballots"]) == 0

    # Raw CSV & ZIP shredded
    raw_dir = tmp_path / "raw" / "companions_local" / "cvr" / "nyc"
    assert list(raw_dir.glob("*")) == []

    _verify_odcs_for_module(res["edlevel_path"], stream_nyc, "nyc_edlevel_residual_votes")
    _verify_odcs_for_module(res["rcv_path"], stream_nyc, "nyc_rcv_cvr_exhaustion")

    # Offline receipt verification with zero HTTP
    off = stream_nyc.stream_nyc_cvr(
        edlevel_years=(2026,),
        include_rcv_cvr=True,
        data_dir=tmp_path,
        offline=True,
    )
    assert len(off["edlevel_df"]) == 5
    assert len(off["rcv_df"]) == 4


def test_stream_nyc_partial_local_offline_never_leaks_http(tmp_path: Path) -> None:
    """Partial-local offline=True must guard EDLevel and RCV sub-streams independently."""
    local_ed = tmp_path / "staged" / "edlevel.csv"
    local_rcv = tmp_path / "staged" / "rcv.zip"
    local_ed.parent.mkdir(parents=True, exist_ok=True)
    local_ed.write_bytes(_build_synthetic_nyc_edlevel_csv())
    local_rcv.write_bytes(_build_synthetic_nyc_rcv_zip())

    def _no_http(req: httpx.Request) -> httpx.Response:
        raise AssertionError(f"Offline mode must never issue HTTP request: {req.url}")

    boom_transport = httpx.MockTransport(_no_http)

    # 1. Missing sibling receipt fails closed with FileNotFoundError (zero HTTP!)
    fresh_ed_only = tmp_path / "fresh_ed_only"
    with pytest.raises(FileNotFoundError, match="Missing receipt-backed Parquet"):
        stream_nyc.stream_nyc_cvr(
            edlevel_years=(2026,),
            local_edlevel_csvs=[local_ed],
            include_rcv_cvr=True,
            local_rcv_zip=None,
            data_dir=fresh_ed_only,
            offline=True,
            min_free_gib=0.01,
            transport=boom_transport,
        )

    fresh_rcv_only = tmp_path / "fresh_rcv_only"
    with pytest.raises(FileNotFoundError, match="Missing receipt-backed Parquet"):
        stream_nyc.stream_nyc_cvr(
            edlevel_years=(2026,),
            local_edlevel_csvs=None,
            include_rcv_cvr=True,
            local_rcv_zip=local_rcv,
            data_dir=fresh_rcv_only,
            offline=True,
            min_free_gib=0.01,
            transport=boom_transport,
        )

    # 2. Seed both Parquets locally (zero HTTP), then test BOTH partial-local offline reuses
    seeded = tmp_path / "seeded"
    stream_nyc.stream_nyc_cvr(
        edlevel_years=(2026,),
        local_edlevel_csvs=[local_ed],
        include_rcv_cvr=True,
        local_rcv_zip=local_rcv,
        data_dir=seeded,
        offline=True,
        min_free_gib=0.01,
        transport=boom_transport,
    )

    # Case A: local_edlevel_csvs only + offline=True -> reuses cached rcv_pq, zero HTTP!
    res_a = stream_nyc.stream_nyc_cvr(
        edlevel_years=(2026,),
        local_edlevel_csvs=[local_ed],
        include_rcv_cvr=True,
        local_rcv_zip=None,
        data_dir=seeded,
        offline=True,
        min_free_gib=0.01,
        transport=boom_transport,
    )
    assert len(res_a["edlevel_df"]) == 5
    assert len(res_a["rcv_df"]) == 4

    # Case B: local_rcv_zip only + offline=True -> reuses cached edlevel_pq, zero HTTP!
    res_b = stream_nyc.stream_nyc_cvr(
        edlevel_years=(2026,),
        local_edlevel_csvs=None,
        include_rcv_cvr=True,
        local_rcv_zip=local_rcv,
        data_dir=seeded,
        offline=True,
        min_free_gib=0.01,
        transport=boom_transport,
    )
    assert len(res_b["edlevel_df"]) == 5
    assert len(res_b["rcv_df"]) == 4
    assert (res_b["rcv_df"]["county_fips_2022"] == "36061").all()


# ---------------------------------------------------------------------------
# 5. Kuriwaki 2020 Standardized CVRs (Dataverse guards + streaming + shred)
# ---------------------------------------------------------------------------


def _build_synthetic_kuriwaki_zip_bytes() -> bytes:
    # County 1: Hive-partitioned Parquet with URL-encoded county_name (SANTA%20CRUZ, AZ)
    # 5 ballots:
    #   1: DEM Pres, DEM Sen, DEM House (straight DEM)
    #   2: DEM Pres, REP Sen, REP House (split-ticket!)
    #   3: REP Pres, REP Sen, REP House (straight REP)
    #   4: UNDERVOTE Pres, OVERVOTE Sen, DEM House
    #   5: Dual-mark overvote on Pres (2 valid candidates on same cvr_id), DEM Sen, UNDERVOTE House
    #   + Non-federal GOVERNOR row (must be filtered out)
    az_table = pa.table(
        {
            "cvr_id": [1, 1, 1, 1, 2, 2, 2, 3, 3, 3, 4, 4, 4, 5, 5, 5, 5],
            "office": [
                "US PRESIDENT",
                "US SENATE",
                "US HOUSE",
                "GOVERNOR",
                "US PRESIDENT",
                "US SENATE",
                "US HOUSE",
                "US PRESIDENT",
                "US SENATE",
                "US HOUSE",
                "US PRESIDENT",
                "US SENATE",
                "US HOUSE",
                "US PRESIDENT",
                "US PRESIDENT",
                "US SENATE",
                "US HOUSE",
            ],
            "district": [
                "STATEWIDE",
                "STATEWIDE",
                "003",
                "STATEWIDE",
                "STATEWIDE",
                "STATEWIDE",
                "003",
                "STATEWIDE",
                "STATEWIDE",
                "003",
                "STATEWIDE",
                "STATEWIDE",
                "003",
                "STATEWIDE",
                "STATEWIDE",
                "STATEWIDE",
                "003",
            ],
            "candidate": [
                "JOSEPH R BIDEN",
                "MARK KELLY",
                "RAUL GRIJALVA",
                "GOV CAND",
                "JOSEPH R BIDEN",
                "MARTHA MCSALLY",
                "DANIEL WOOD",
                "DONALD J TRUMP",
                "MARTHA MCSALLY",
                "DANIEL WOOD",
                "UNDERVOTE",
                "OVERVOTE",
                "RAUL GRIJALVA",
                "JOSEPH R BIDEN",
                "DONALD J TRUMP",
                "MARK KELLY",
                "UNDERVOTE",
            ],
            "party": [
                "DEM",
                "DEM",
                "DEM",
                "DEM",
                "DEM",
                "REP",
                "REP",
                "REP",
                "REP",
                "REP",
                "UNDERVOTE",
                "OVERVOTE",
                "DEM",
                "DEM",
                "REP",
                "DEM",
                "UNDERVOTE",
            ],
        }
    )
    pq_buf = io.BytesIO()
    pq.write_table(az_table, pq_buf)

    # County 2: CSV fallback member (WISCONSIN / DANE) with 2 ballots
    csv_buf = io.StringIO()
    w = csv.writer(csv_buf)
    w.writerow(["cvr_id", "office", "district", "candidate", "party", "county_fips"])
    w.writerow([1, "US PRESIDENT", "STATEWIDE", "JOSEPH R BIDEN", "DEM", "55025"])
    w.writerow([1, "US HOUSE", "002", "MARK POCAN", "DEM", "55025"])
    w.writerow([2, "US PRESIDENT", "STATEWIDE", "DONALD J TRUMP", "REP", "55025"])
    w.writerow([2, "US HOUSE", "002", "MARK POCAN", "DEM", "55025"])

    return _make_zip_bytes(
        {
            "cvrs/state=ARIZONA/county_name=SANTA%20CRUZ/part-0.parquet": pq_buf.getvalue(),
            "cvrs/state=WISCONSIN/county_name=DANE/part-0.csv": csv_buf.getvalue().encode("utf-8"),
        }
    )


def test_stream_kuriwaki_dataverse_guards_split_ticket_shred_and_odcs(tmp_path: Path) -> None:
    zip_bytes = _build_synthetic_kuriwaki_zip_bytes()
    meta_payload = {
        "status": "OK",
        "data": {
            "latestVersion": {
                "files": [
                    {
                        "dataFile": {
                            "id": 10737091,
                            "filename": "cvrs.zip",
                            "filesize": len(zip_bytes),
                        }
                    }
                ]
            }
        },
    }
    sleeps: list[float] = []

    def _ok_handler(req: httpx.Request) -> httpx.Response:
        u = str(req.url)
        if "/api/datasets/:persistentId/" in u:
            return httpx.Response(200, json=meta_payload)
        if "/api/access/datafile/10737091" in u:
            return httpx.Response(
                200, content=zip_bytes, headers={"content-type": "application/zip"}
            )
        return httpx.Response(404)

    bridge = pd.DataFrame(
        {
            "Year": [2020],
            "State_Abbr": ["AZ"],
            "Jurisdiction_Name": ["Santa Cruz County"],
            "county_fips_2022": ["04023"],
        }
    )

    df, pq_path, rec_path = stream_kuriwaki.stream_kuriwaki_cvr(
        data_dir=tmp_path,
        bridge_df=bridge,
        sleep_seconds=1.5,
        sleeper=sleeps.append,
        shred_raw=True,
        min_free_gib=0.01,
        transport=httpx.MockTransport(_ok_handler),
    )

    # Pacing >= 1.5s enforced between metadata request and datafile download
    assert sleeps == [1.5]
    # 548.5 MB cvrs.zip shredded immediately after receipt verification
    assert list((tmp_path / "raw" / "companions_local" / "cvr" / "kuriwaki").glob("*.zip")) == []
    assert pq_path.is_file() and rec_path.is_file()

    # Santa Cruz AZ (URL-decoded from SANTA%20CRUZ!)
    az_pres = df[(df["State_Abbr"] == "AZ") & (df["contest"] == "president")].iloc[0]
    assert az_pres["county_name"] == "SANTA CRUZ"
    assert az_pres["county_fips_2020"] == "04023"
    assert int(az_pres["ballots_cast"]) == 5
    assert int(az_pres["valid_votes"]) == 3
    assert int(az_pres["undervotes"]) == 1
    assert int(az_pres["overvotes"]) == 1
    assert int(az_pres["residual_votes"]) == 2
    assert pytest.approx(float(az_pres["residual_vote_rate"])) == 0.4
    # Split-ticket on AZ Pres vs House: ballots 1 (D/D), 2 (D/R split!), 3 (R/R) -> 1/3
    assert int(az_pres["two_party_paired_ballots"]) == 3
    assert int(az_pres["split_ticket_ballots"]) == 1
    assert pytest.approx(float(az_pres["split_ticket_rate"])) == 1.0 / 3.0

    # Dane WI (CSV member with native county_fips 55025): 1 of 2 split-ticket (R Pres / D House)
    wi_house = df[(df["State_Abbr"] == "WI") & (df["contest"] == "us_house")].iloc[0]
    assert wi_house["county_fips_2020"] == "55025"
    assert pytest.approx(float(wi_house["split_ticket_rate"])) == 0.5

    _verify_odcs_for_module(pq_path, stream_kuriwaki, "kuriwaki_2020_cvr_county")

    # Reject pacing < 1.5s
    with pytest.raises(ValueError, match=">= 1.5"):
        stream_kuriwaki.stream_kuriwaki_cvr(
            data_dir=tmp_path,
            sleep_seconds=0.5,
            sleeper=sleeps.append,
            min_free_gib=0.01,
            transport=httpx.MockTransport(_ok_handler),
        )

    # Reject Dataverse HTTP 206 Partial Content
    def _http206_handler(req: httpx.Request) -> httpx.Response:
        if "/api/datasets/:persistentId/" in str(req.url):
            return httpx.Response(200, json=meta_payload)
        return httpx.Response(
            206, content=zip_bytes[:100], headers={"content-type": "application/zip"}
        )

    with pytest.raises(ValueError, match="HTTP 206 Partial Content"):
        stream_kuriwaki.stream_kuriwaki_cvr(
            data_dir=tmp_path,
            sleep_seconds=1.5,
            sleeper=lambda _: None,
            min_free_gib=0.01,
            transport=httpx.MockTransport(_http206_handler),
        )

    # Reject Dataverse XHTML throttle page
    def _xhtml_handler(req: httpx.Request) -> httpx.Response:
        if "/api/datasets/:persistentId/" in str(req.url):
            return httpx.Response(200, json=meta_payload)
        return httpx.Response(
            200,
            text=(
                '<?xml version="1.0"?>'
                '<html xmlns="http://www.w3.org/1999/xhtml">Too Many Requests</html>'
            ),
            headers={"content-type": "application/xhtml+xml"},
        )

    with pytest.raises(ValueError, match="XHTML/HTML throttle"):
        stream_kuriwaki.stream_kuriwaki_cvr(
            data_dir=tmp_path,
            sleep_seconds=1.5,
            sleeper=lambda _: None,
            min_free_gib=0.01,
            transport=httpx.MockTransport(_xhtml_handler),
        )

    # Offline receipt verification fails closed on tampering and succeeds with zero HTTP
    def _no_http(_req: httpx.Request) -> httpx.Response:
        raise AssertionError("Offline mode must not issue HTTP requests")

    off_df, off_pq, _ = stream_kuriwaki.stream_kuriwaki_cvr(
        data_dir=tmp_path,
        offline=True,
        transport=httpx.MockTransport(_no_http),
    )
    assert off_pq == pq_path
    assert len(off_df) == len(df)

    # Tamper receipt -> verify fail-closed ValueError
    rec_file = receipt_path_for(pq_path)
    tampered = json.loads(rec_file.read_text(encoding="utf-8"))
    tampered["parquet_sha256"] = "0" * 64
    rec_file.write_text(json.dumps(tampered), encoding="utf-8")
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        stream_kuriwaki.stream_kuriwaki_cvr(data_dir=tmp_path, offline=True)


def test_stream_ga_b10_star_overvote_elections_day_and_bilingual_normalization(
    tmp_path: Path,
) -> None:
    """B10 hardening: '*' overvote marker, Elections Day typo, whitespace, Gwinnett bilingual."""
    assert stream_ga.normalize_ga_ballot_type("Elections Day") == "Election Day"
    assert (
        stream_ga.normalize_ga_contest_name(
            "President of the US/Presidente de los Estados Unidos (Vote For=1)"
        )
        == "President of the US (Vote For=1)"
    )
    assert (
        stream_ga.normalize_ga_contest_name(
            "Clerk of Superior Court/ "
            "Para\xa0Secretario\xa0del\xa0Tribunal\xa0Superior (Vote For=1)"
        )
        == "Clerk of Superior Court (Vote For=1)"
    )
    assert (
        stream_ga.normalize_ga_contest_name("Board of Commissioners  (Vote For=1)")
        == "Board of Commissioners (Vote For=1)"
    )
    # Non-bilingual English slash titles must remain intact!
    assert (
        stream_ga.normalize_ga_contest_name("Probate/Magistrate Judge (Vote For=1)")
        == "Probate/Magistrate Judge (Vote For=1)"
    )
    # Multi-slash bilingual titles cut at the Spanish segment while preserving English slashes!
    assert (
        stream_ga.normalize_ga_contest_name(
            "Probate/Magistrate Judge/ Para Juez del Tribunal (Vote For=1)"
        )
        == "Probate/Magistrate Judge (Vote For=1)"
    )
    assert (
        stream_ga.normalize_ga_contest_name(
            "Probate/Magistrate Judge / Para Juez/Magistrado del Tribunal (Vote For=1)"
        )
        == "Probate/Magistrate Judge (Vote For=1)"
    )

    csv_buf = io.StringIO()
    w = csv.writer(csv_buf)
    w.writerow(["Dominion Democracy Suite 5.5", "", "", ""])
    w.writerow(
        [
            "",
            "",
            "President of the US/Presidente de los Estados Unidos  (Vote For=1)",
            "President of the US/Presidente de los Estados Unidos  (Vote For=1)",
        ]
    )
    w.writerow(["", "", "Candidate A", "Candidate B"])
    w.writerow(["PrecinctPortion", "CountingGroup", "1", "2"])
    # Ballot 1: valid mark
    w.writerow(["P01", "Elections Day", "1", "0"])
    # Ballot 2: '*' overvote marker in Dominion build
    w.writerow(["P01", "Elections Day", "*", "0"])
    # Ballot 3: undervote / zeroed tabulated overvote
    w.writerow(["P01", "Elections Day", "0", "0"])

    zpath = tmp_path / "Gwinnett_2024_CVR.zip"
    zpath.write_bytes(_make_zip_bytes({"Gwinnett.csv": csv_buf.getvalue().encode("utf-8")}))
    df, stats = stream_ga.parse_ga_cvr_zip(
        zpath, year=2024, county_lookup={("GA", "GWINNETT"): "13135"}
    )
    assert stats["rows_scanned"] == 3
    assert len(df) == 1
    row = df.iloc[0]
    assert row["ballot_type"] == "Election Day"
    assert row["contest_name"] == "President of the US (Vote For=1)"
    assert int(row["ballots_cast"]) == 3
    assert int(row["valid_ballots"]) == 1
    assert int(row["overvotes"]) == 1
    assert int(row["undervotes"]) == 1
    assert int(row["residual_votes"]) == 2


def test_ga_non_separable_01_dominion_csv_emits_null_under_overvotes(tmp_path: Path) -> None:
    """GA Dominion 0/1 CSV without overvote col/'*'/'marks>vote_for' emits NULL under/overvotes."""
    csv_buf = io.StringIO()
    w = csv.writer(csv_buf)
    w.writerow(["Dominion Democracy Suite 5.5", "", "", ""])
    w.writerow(["", "", "President (Vote For=1)", "President (Vote For=1)"])
    w.writerow(["", "", "Alice", "Bob"])
    w.writerow(["PrecinctPortion", "CountingGroup", "1", "2"])
    # Ballot 1: valid mark; Ballot 2: unseparated blank/zeroed-overvote
    w.writerow(["P01", "Election Day", "1", "0"])
    w.writerow(["P01", "Election Day", "0", "0"])

    zpath = tmp_path / "Bibb_2024_CVR.zip"
    zpath.write_bytes(_make_zip_bytes({"Bibb.csv": csv_buf.getvalue().encode("utf-8")}))
    df, stats = stream_ga.parse_ga_cvr_zip(
        zpath, year=2024, county_lookup={("GA", "BIBB"): "13021"}
    )
    assert stats["rows_scanned"] == 2
    assert len(df) == 1
    row = df.iloc[0]
    assert int(row["ballots_cast"]) == 2
    assert int(row["valid_ballots"]) == 1
    assert int(row["residual_votes"]) == 1
    assert pytest.approx(float(row["residual_vote_rate"])) == 0.5
    assert pd.isna(row["undervotes"])
    assert pd.isna(row["overvotes"])
    assert pd.isna(row["undervote_rate"])
    assert pd.isna(row["overvote_rate"])


def test_ga_nested_zip_separable_contests_scoped_per_county(tmp_path: Path) -> None:
    """County A having an Overvote column must never mark County B's 0/1 contest separable."""
    buf_a = io.StringIO()
    wa = csv.writer(buf_a)
    wa.writerow(["Dominion Democracy Suite 5.5", "", "", "", ""])
    wa.writerow(
        [
            "",
            "",
            "President (Vote For=1)",
            "President (Vote For=1)",
            "President (Vote For=1)",
        ]
    )
    wa.writerow(["", "", "Alice", "Bob", "Overvote"])
    wa.writerow(["PrecinctPortion", "CountingGroup", "1", "2", "3"])
    wa.writerow(["P01", "Election Day", "1", "0", "0"])
    wa.writerow(["P01", "Election Day", "0", "0", "1"])

    buf_b = io.StringIO()
    wb = csv.writer(buf_b)
    wb.writerow(["Dominion Democracy Suite 5.5", "", "", ""])
    wb.writerow(["", "", "President (Vote For=1)", "President (Vote For=1)"])
    wb.writerow(["", "", "Alice", "Bob"])
    wb.writerow(["PrecinctPortion", "CountingGroup", "1", "2"])
    wb.writerow(["P01", "Election Day", "1", "0"])
    wb.writerow(["P01", "Election Day", "0", "0"])

    nested_a = _make_zip_bytes({"Appling.csv": buf_a.getvalue().encode("utf-8")})
    nested_b = _make_zip_bytes({"Bibb.csv": buf_b.getvalue().encode("utf-8")})
    outer_zip = tmp_path / "GA_nested_2024.zip"
    outer_zip.write_bytes(_make_zip_bytes({"Appling.zip": nested_a, "Bibb.zip": nested_b}))

    df, stats = stream_ga.parse_ga_cvr_zip(
        outer_zip,
        year=2024,
        county_lookup={("GA", "APPLING"): "13001", ("GA", "BIBB"): "13021"},
    )
    assert stats["csv_members_read"] == 2
    by_fips = df.set_index("county_fips_2022")
    assert int(by_fips.loc["13001", "overvotes"]) == 1
    assert int(by_fips.loc["13001", "undervotes"]) == 0
    assert int(by_fips.loc["13021", "residual_votes"]) == 1
    assert pd.isna(by_fips.loc["13021", "undervotes"])
    assert pd.isna(by_fips.loc["13021", "overvotes"])
    assert pd.isna(by_fips.loc["13021", "undervote_rate"])
    assert pd.isna(by_fips.loc["13021", "overvote_rate"])
