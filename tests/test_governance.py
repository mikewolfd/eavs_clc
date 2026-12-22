"""Offline unit tests for Wave 1 governance connectors (Ferrer, LDE, BPC, Hall VBM, Voteview)."""

from __future__ import annotations

import json
import os
from pathlib import Path
import re

import httpx
import numpy as np
import pandas as pd
import pytest

from companions.common import verify_parquet_receipt
from companions.governance.bpc import (
    BPC_SOURCE_URLS,
    EMAIL_REDACTED_TOKEN,
    PHONE_REDACTED_TOKEN,
    build_bpc,
    is_blocked_bpc_file,
    scrub_bpc_dataframe,
)
from companions.governance.ferrer import (
    DEFAULT_PACE_SECONDS as FERRER_DEFAULT_PACE,
)
from companions.governance.ferrer import (
    build_ferrer,
    download_ferrer_tabs,
)
from companions.governance.hall_vbm import (
    ANALYSIS_DTA_URL,
    ANALYSIS_EXTENDED_URL,
    CA_VBM_ADOPTION_URL,
    CVAP_CROSSWALK_URL,
    PROVENANCE_PEER_REVIEWED,
    PROVENANCE_UNVERIFIED_EXT,
    build_hall_vbm,
)
from companions.governance.lde import (
    DEFAULT_PACE_SECONDS as LDE_DEFAULT_PACE,
)
from companions.governance.lde import (
    LEDB_CANDIDATE_URL,
    OSF_STORAGE_ROOT_URL,
    PLACES_GEOCODED_URL,
    build_lde,
    discover_constituency_csvs,
)
from companions.governance.voteview import VOTEVIEW_MEMBERS_URL, build_voteview


def _resolve_bpc_harvest_dir() -> Path | None:
    """Resolve optional local BPC harvest directory exclusively from `EAVS_HARVEST_DIR`."""
    raw = os.environ.get("EAVS_HARVEST_DIR", "").strip()
    if not raw:
        return None
    base = Path(raw)
    bpc_dir = base / "bpc" if (base / "bpc").is_dir() else base
    return bpc_dir if bpc_dir.is_dir() else None


_VERIFY_EMAIL_RE = re.compile(r"\b[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}\b")
_VERIFY_PHONE_RE = re.compile(
    r"(?<!\d)(?:\+?1[\s.\-/]?)?(?:\(\d{3}\)[\s.\-/]?|\d{3}[\s.\-/])\d{3}[\s.\-/]\d{4}(?!\d)"
)


# ---------------------------------------------------------------------------
# 1. Ferrer-Geyn-Thompson (Harvard Dataverse)
# ---------------------------------------------------------------------------


def _sample_ferrer_metadata() -> dict[str, object]:
    return {
        "status": "OK",
        "data": {
            "latestVersion": {
                "versionNumber": 1,
                "versionMinorNumber": 0,
                "files": [
                    {
                        "label": "county_demographics.tab",
                        "directoryLabel": "analysis_data",
                        "dataFile": {"id": 7160865, "filesize": 9392221},
                    },
                    {
                        "label": "did_election_analysis_data.tab",
                        "directoryLabel": "analysis_data",
                        "dataFile": {"id": 7160871, "filesize": 6493954},
                    },
                    {
                        "label": "elec_did_data.tab",
                        "directoryLabel": "analysis_data",
                        "dataFile": {"id": 7160843, "filesize": 3070407},
                    },
                ],
            }
        },
    }


def _sample_ferrer_tabs() -> dict[int, str]:
    demo = (
        "policy_year\tpop\tshare_nhwhite\tfips\tstate_fips\tcounty_fips\tvap\tcounty\tstate\tclerk_tier\tvbm\n"
        '2008.0\t53277.0\t0.7766\t1001.0\t1.0\t1.0\t38429.0\t"AUTAUGA"\t"AL"\t2.0\t0.0\n'
        '2012.0\t54954.0\t0.7677\t\t1.0\t3.0\t40783.0\t"BALDWIN"\t"AL"\t2.0\t0.0\n'
    )
    did = (
        "state\tcounty\tyear\tvotes\tparty\tvs\toriginal_name\tname\tdem\trep\t"
        "policy_year\tfips\tstate_fips\tcounty_fips\tturnout\tvs_dem\n"
        '"AL"\t"AUTAUGA"\t2006\t10895.0\t"REP"\t1.0\t"AL BOOTH"\t"AL BOOTH"\t'
        "0.0\t1.0\t2008.0\t1001.0\t1.0\t1.0\t0.61\t0.25\n"
        '"AL"\t"AUTAUGA"\t2012\t12000.0\t"REP"\t1.0\t"KIM KERVIN"\t"KIM KERVIN"\t'
        "0.0\t1.0\t2012.0\t1001.0\t1.0\t1.0\t0.64\t0.26\n"
    )
    # Upstream elec_did_data.tab omits `fips`; county_fips_2022 is backfilled via crosswalk.
    elec = (
        "state\tcounty\tyear\tvotes\tparty\tvs\toffice\toriginal_name\tname\t"
        "dem\trep\tpolicy_year\n"
        '"AL"\t"AUTAUGA"\t2006\t10895.0\t"REP"\t1.0\t"probate judge"\t'
        '"AL BOOTH"\t"AL BOOTH"\t0.0\t1.0\t2007.0\n'
        '"AL"\t"AUTAUGA"\t2006\t10895.0\t"REP"\t1.0\t"probate judge"\t'
        '"AL BOOTH"\t"AL BOOTH"\t0.0\t1.0\t2008.0\n'
        '"AL"\t"AUTAUGA"\t2012\t12000.0\t"REP"\t1.0\t"probate judge"\t'
        '"KIM KERVIN"\t"KIM KERVIN"\t0.0\t1.0\t2012.0\n'
    )
    return {7160865: demo, 7160871: did, 7160843: elec}


def test_ferrer_build_pacing_normalization_and_offline_reuse(tmp_path: Path) -> None:
    tabs = _sample_ferrer_tabs()
    meta = _sample_ferrer_metadata()
    sleeps: list[float] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "datasets/:persistentId" in url:
            return httpx.Response(
                200,
                json=meta,
                headers={"content-type": "application/json;charset=UTF-8"},
            )
        for fid, body in tabs.items():
            if url.endswith(f"/datafile/{fid}"):
                return httpx.Response(
                    200,
                    text=body,
                    headers={"content-type": "text/tab-separated-values"},
                )
        return httpx.Response(404)

    result = build_ferrer(
        tmp_path,
        pace_seconds=FERRER_DEFAULT_PACE,
        sleep_fn=sleeps.append,
        transport=httpx.MockTransport(_handler),
    )

    # 4 HTTP requests (metadata + 3 .tab files) -> 3 polite sleeps >= 1.5s
    assert len(sleeps) == 3
    assert all(s >= 1.5 for s in sleeps)
    assert result.paths.external_dir == (
        tmp_path.resolve() / "external" / "companions" / "governance" / "ferrer"
    )
    assert result.row_counts == {
        "county_demographics": 2,
        "did_election_analysis": 2,
        "elec_did": 3,
    }

    demo_df = pd.read_parquet(result.county_demographics_parquet)
    # 1001.0 -> "01001"; fallback (state_fips=1.0, county_fips=3.0) -> "01003" (NOT "00003"!)
    assert demo_df["county_fips_2022"].tolist() == ["01001", "01003"]
    assert demo_df["state_fips"].tolist() == ["01", "01"]
    assert demo_df["Year"].tolist() == [2008, 2012]
    assert demo_df["State_Abbr"].tolist() == ["AL", "AL"]

    did_df = pd.read_parquet(result.did_election_analysis_parquet)
    assert "name" not in did_df.columns
    assert "original_name" not in did_df.columns
    assert did_df["county_fips_2022"].tolist() == ["01001", "01001"]
    assert did_df["state_fips"].tolist() == ["01", "01"]
    assert did_df["Year"].tolist() == [2008, 2012]
    assert did_df["clerk_election_year"].tolist() == [2006, 2012]
    assert pd.isna(did_df["clerk_turnover"].iloc[0])
    assert bool(did_df["clerk_turnover"].iloc[1]) is True

    elec_df = pd.read_parquet(result.elec_did_parquet)
    assert "name" not in elec_df.columns
    assert elec_df["county_fips_2022"].tolist() == ["01001", "01001", "01001"]
    # First row: NA; second row same election term (2006): False; third row new clerk (2012): True
    assert pd.isna(elec_df["clerk_turnover"].iloc[0])
    assert bool(elec_df["clerk_turnover"].iloc[1]) is False
    assert bool(elec_df["clerk_turnover"].iloc[2]) is True

    # Receipts verify cleanly
    for pq_path in (
        result.county_demographics_parquet,
        result.did_election_analysis_parquet,
        result.elec_did_parquet,
    ):
        rec = verify_parquet_receipt(pq_path)
        assert rec["tier"] == "A"
        assert rec["entity_grain"] == "voter_aggregate"

    # Offline rebuild uses cached raw files with zero network requests
    offline_res = build_ferrer(tmp_path, offline=True)
    assert offline_res.row_counts == result.row_counts


def test_ferrer_rejects_xhtml_throttle_pages(tmp_path: Path) -> None:
    meta = _sample_ferrer_metadata()
    xhtml_body = (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<!DOCTYPE html PUBLIC "-//W3C//DTD XHTML 1.0 Strict//EN" '
        '"http://www.w3.org/TR/xhtml1/DTD/xhtml1-strict.dtd">'
        '<html xmlns="http://www.w3.org/1999/xhtml"><body>Too Many Requests</body></html>'
    )

    # Case 1: Dataverse returns application/xhtml+xml on metadata API
    def _xhtml_meta(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            text=xhtml_body,
            headers={"content-type": "application/xhtml+xml; charset=utf-8"},
        )

    with pytest.raises(ValueError, match="throttle/HTML"):
        download_ferrer_tabs(
            tmp_path / "case1",
            pace_seconds=0.0,
            transport=httpx.MockTransport(_xhtml_meta),
        )
    assert not (tmp_path / "case1" / "dataset_metadata.json").exists()

    # Case 2: Metadata succeeds, datafile returns application/xhtml+xml throttle page
    def _xhtml_datafile(request: httpx.Request) -> httpx.Response:
        if "datasets/:persistentId" in str(request.url):
            return httpx.Response(200, json=meta, headers={"content-type": "application/json"})
        return httpx.Response(
            200,
            text=xhtml_body,
            headers={"content-type": "application/xhtml+xml"},
        )

    with pytest.raises(ValueError, match="throttle/HTML"):
        download_ferrer_tabs(
            tmp_path / "case2",
            pace_seconds=0.0,
            transport=httpx.MockTransport(_xhtml_datafile),
        )
    assert not (tmp_path / "case2" / "county_demographics.tab").exists()

    # Case 3: Mislabelled text/plain response containing XHTML body still rejected by byte guard
    def _sneaky_xhtml(request: httpx.Request) -> httpx.Response:
        if "datasets/:persistentId" in str(request.url):
            return httpx.Response(200, json=meta, headers={"content-type": "application/json"})
        return httpx.Response(200, text=xhtml_body, headers={"content-type": "text/plain"})

    with pytest.raises(ValueError, match="XHTML/HTML throttle"):
        download_ferrer_tabs(
            tmp_path / "case3",
            pace_seconds=0.0,
            transport=httpx.MockTransport(_sneaky_xhtml),
        )

    # Case 4: Partial HTTP 206 response on full Dataverse download is rejected fail-closed
    def _partial_206(request: httpx.Request) -> httpx.Response:
        if "datasets/:persistentId" in str(request.url):
            return httpx.Response(200, json=meta, headers={"content-type": "application/json"})
        return httpx.Response(
            206,
            text="policy_year\tstate\n2008.0\tAL\n",
            headers={"content-type": "text/tab-separated-values"},
        )

    with pytest.raises(ValueError, match="Expected HTTP 200"):
        download_ferrer_tabs(
            tmp_path / "case4",
            pace_seconds=0.0,
            transport=httpx.MockTransport(_partial_206),
        )
    assert not (tmp_path / "case4" / "county_demographics.tab").exists()

    # Case 5: Offline mode with missing cache fails closed
    with pytest.raises(FileNotFoundError, match="Offline mode"):
        build_ferrer(tmp_path / "empty_offline", offline=True)


# ---------------------------------------------------------------------------
# 2. Local Elections in America (LDE, OSF API v2)
# ---------------------------------------------------------------------------


def _sample_lde_candidate_csv() -> str:
    return (
        "ledb_candid,full_name,firstname,lastname,fips,geo_name,state_abb,office_consolidated,"
        "year,month,district,contest,votes,vote_share,n_winners,winner,incumbent,"
        "contributor.cfscore,bonica.cid,prob_democrat,prob_republican,pid_est\n"
        "101,george gascon,george,gascon,6037,los angeles,ca,Prosecutor,2020,11,los angeles,"
        "c1,2000000,0.54,1,win,0,-0.72,12345,0.99,0.01,D\n"
        "102,jackie lacey,jackie,lacey,06037,los angeles,CA,Prosecutor,2020,11,los angeles,"
        "c1,1700000,0.46,1,lose,1,0.25,67890,0.73,0.27,D\n"
        "103,jane smith,jane,smith,1001,autauga,AL,Sheriff,2020,11,autauga,"
        "c2,15000,1.0,1,win,1,0.85,11111,0.05,0.95,R\n"
        "104,alex mayor,alex,mayor,103076,auburn,AL,Mayor,2022,8,auburn,"
        "c3,9000,0.60,1,win,0,-0.10,22222,0.65,0.35,D\n"
        "105,pat challenger,pat,challenger,103076,auburn,AL,Mayor,2022,8,auburn,"
        "c3,6000,0.40,1,lose,1,0.45,33333,0.20,0.80,R\n"
        "106,synthetic clerk,synthetic,clerk,NC_Dutchess,dutchess,NC,County Executive,2020,11,"
        "dutchess,c4,5000,1.0,1,win,NA,,44444,0.50,0.50,NA\n"
    )


def _sample_lde_places_csv() -> str:
    return (
        "fips,geo_name,state_abb,type,population_2020,n,lng,lat\n"
        "6037,los angeles,CA,County,10014009,50,-118.24,34.05\n"
        "103076,auburn,AL,City,76143,12,-85.48,32.61\n"
        "0609620,oakland unified,CA,School District,433031,20,-122.27,37.80\n"
        "NC_Dutchess,dutchess,NC,County,,3,-78.80,35.78\n"
    )


def test_lde_build_fips_candidate_names_rollup_and_osf_pagination(tmp_path: Path) -> None:
    cand_csv = _sample_lde_candidate_csv()
    places_csv = _sample_lde_places_csv()
    constituency_payloads = {
        "counties_constituency_data.csv": (
            '"","fips","state","geo_name","population_2020","mass_ideology_2020"\n'
            '"1",1001,"Alabama","Autauga County",58805,0.22\n'
        ),
        "cities_constituency_data.csv": (
            '"","fips","state","geo_name","population_2020","mass_ideology_2020"\n'
            '"1","103076","Alabama","Auburn city",76143,-0.08\n'
        ),
        "county_leg_districts_constituency_data.csv": (
            '"","fips","state","geo_name","district","pres_pctD_20","geo_type"\n'
            '"1",1089,"Alabama","Madison County",1,0.36,"County Legislative District"\n'
        ),
        "city_council_districts_constituency_data.csv": (
            '"","fips","state","geo_name","district","pres_pctD_20","geo_type"\n'
            '"1",107000,"Alabama","Birmingham","1",0.84,"City Council District"\n'
        ),
        "schools_districts_constituency_data.csv": (
            '"","fips","state","geo_name","population_2020","mass_ideology_2020"\n'
            '"1","100007","Alabama","Hoover City School District",91747,-0.01\n'
        ),
    }

    rep_p1 = "https://api.osf.io/v2/nodes/mv5e6/files/osfstorage/rep_folder/"
    rep_p2 = "https://api.osf.io/v2/nodes/mv5e6/files/osfstorage/rep_folder/?page=2"
    const_p1 = "https://api.osf.io/v2/nodes/mv5e6/files/osfstorage/const_folder/"
    const_p2 = "https://api.osf.io/v2/nodes/mv5e6/files/osfstorage/const_folder/?page=2"
    const_names = list(constituency_payloads.keys())

    def _handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url == LEDB_CANDIDATE_URL:
            return httpx.Response(200, text=cand_csv)
        if url == PLACES_GEOCODED_URL:
            return httpx.Response(200, text=places_csv)
        if url == OSF_STORAGE_ROOT_URL:
            return httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "attributes": {"kind": "folder", "name": "Replication"},
                            "relationships": {"files": {"links": {"related": {"href": rep_p1}}}},
                        }
                    ],
                    "links": {"next": None},
                },
            )
        if url == rep_p1:
            return httpx.Response(
                200,
                json={
                    "data": [
                        {"attributes": {"kind": "file", "name": "places_geocoded.csv"}},
                    ],
                    "links": {"next": rep_p2},
                },
            )
        if url == rep_p2:
            return httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "attributes": {"kind": "folder", "name": "constituency level data"},
                            "relationships": {"files": {"links": {"related": {"href": const_p1}}}},
                        }
                    ],
                    "links": {"next": None},
                },
            )
        if url == const_p1:
            return httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "attributes": {"kind": "file", "name": name, "size": 100},
                            "links": {"download": f"https://osf.io/download/{name}"},
                        }
                        for name in const_names[:3]
                    ],
                    "links": {"next": const_p2},
                },
            )
        if url == const_p2:
            return httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "attributes": {"kind": "file", "name": name, "size": 100},
                            "links": {"download": f"https://osf.io/download/{name}"},
                        }
                        for name in const_names[3:]
                    ],
                    "links": {"next": None},
                },
            )
        for name, body in constituency_payloads.items():
            if url == f"https://osf.io/download/{name}":
                return httpx.Response(200, text=body)
        return httpx.Response(404)

    sleeps: list[float] = []
    # Directly verify multi-page OSF discovery with >= 1.0s pacing
    discovered = discover_constituency_csvs(
        pace_seconds=LDE_DEFAULT_PACE,
        sleep_fn=sleeps.append,
        transport=httpx.MockTransport(_handler),
    )
    assert len(discovered) == 5
    # 5 OSF API calls (root + rep_p1 + rep_p2 + const_p1 + const_p2) -> 4 sleeps >= 1.0s
    assert len(sleeps) == 4
    assert all(s >= 1.0 for s in sleeps)

    build_sleeps: list[float] = []
    res = build_lde(
        tmp_path,
        include_constituency=True,
        pace_seconds=LDE_DEFAULT_PACE,
        sleep_fn=build_sleeps.append,
        transport=httpx.MockTransport(_handler),
    )
    assert all(s >= 1.0 for s in build_sleeps)
    assert len(res.constituency_parquets) == 5

    # Verify candidate Parquet (`public_official` grain + mapped names + FIPS splitting)
    cand_df = pd.read_parquet(res.candidates_parquet)
    assert "candidate_name" in cand_df.columns
    assert "candidate_first_name" in cand_df.columns
    assert "candidate_last_name" in cand_df.columns
    for forbidden in ("full_name", "firstname", "lastname"):
        assert forbidden not in cand_df.columns
    assert cand_df["county_fips_2022"].tolist()[:3] == ["06037", "06037", "01001"]
    assert pd.isna(cand_df["county_fips_2022"].iloc[3])
    assert cand_df["place_or_district_fips"].iloc[3] == "0103076"
    assert pd.isna(cand_df["county_fips_2022"].iloc[5])
    assert cand_df["raw_geo_fips"].iloc[5] == "NC_Dutchess"

    cand_rec = verify_parquet_receipt(res.candidates_parquet)
    assert cand_rec["entity_grain"] == "public_official"

    # Verify places Parquet (respects `type` and preserves synthetic NC_Dutchess)
    places_df = pd.read_parquet(res.places_parquet)
    assert places_df["county_fips_2022"].iloc[0] == "06037"
    assert pd.isna(places_df["county_fips_2022"].iloc[1])
    assert places_df["place_or_district_fips"].iloc[1] == "0103076"
    assert places_df["place_or_district_fips"].iloc[2] == "0609620"
    assert pd.isna(places_df["county_fips_2022"].iloc[3])
    assert places_df["raw_geo_fips"].iloc[3] == "NC_Dutchess"

    # Verify competitiveness/turnover rollup (`voter_aggregate` grain, zero names)
    comp_df = pd.read_parquet(res.competitiveness_parquet)
    comp_rec = verify_parquet_receipt(res.competitiveness_parquet)
    assert comp_rec["entity_grain"] == "voter_aggregate"
    assert "candidate_name" not in comp_df.columns

    la_row = comp_df[comp_df["county_fips_2022"] == "06037"].iloc[0]
    assert int(la_row["contest_count"]) == 1
    assert int(la_row["candidate_count"]) == 2
    assert float(la_row["contested_share"]) == pytest.approx(1.0)
    assert float(la_row["mean_winning_margin"]) == pytest.approx(0.08)
    assert float(la_row["incumbent_turnover_rate"]) == pytest.approx(1.0)
    assert float(la_row["dem_winner_share"]) == pytest.approx(1.0)

    autauga_row = comp_df[comp_df["county_fips_2022"] == "01001"].iloc[0]
    assert float(autauga_row["contested_share"]) == pytest.approx(0.0)
    assert float(autauga_row["incumbent_turnover_rate"]) == pytest.approx(0.0)
    assert float(autauga_row["rep_winner_share"]) == pytest.approx(1.0)

    # Verify constituency Parquet county FIPS padding and unnamed column removal
    cty_const = pd.read_parquet(res.constituency_parquets["counties_constituency_data"])
    assert cty_const["county_fips_2022"].tolist() == ["01001"]
    assert cty_const["State_Abbr"].tolist() == ["AL"]
    assert "" not in cty_const.columns and "Unnamed: 0" not in cty_const.columns

    city_const = pd.read_parquet(res.constituency_parquets["cities_constituency_data"])
    assert city_const["place_or_district_fips"].tolist() == ["0103076"]
    assert pd.isna(city_const["county_fips_2022"].iloc[0])

    # Cached re-run skips pacing sleeps when no HTTP fetch occurs for cached core files
    cached_sleeps: list[float] = []
    build_lde(
        tmp_path,
        include_constituency=False,
        pace_seconds=LDE_DEFAULT_PACE,
        sleep_fn=cached_sleeps.append,
        transport=httpx.MockTransport(_handler),
    )
    assert cached_sleeps == []

    # Offline rebuild from cache succeeds without network
    off_res = build_lde(tmp_path, include_constituency=True, offline=True)
    assert off_res.row_counts == res.row_counts


def test_lde_full_state_names_and_null_winner_vote_share(tmp_path: Path) -> None:
    """Upstream LDE CSVs contain 'Utah'/'Maryland' in state_abb and winners with null vote_share."""
    cand_csv = (
        "ledb_candid,full_name,firstname,lastname,fips,geo_name,state_abb,office_consolidated,"
        "year,month,contest,votes,vote_share,n_winners,winner,incumbent,pid_est\n"
        "u1,Jordan Lee,Jordan,Lee,49035,Salt Lake,Utah,Mayor,2021,11,c_ut,,NA,1,win,0,D\n"
        "m1,Casey Kim,Casey,Kim,24031,Montgomery,Maryland,Council,2022,11,c_md,500,0.62,1,win,1,D\n"
    )
    places_csv = (
        "fips,geo_name,state_abb,type,population_2020,n,lng,lat\n"
        "49035,Salt Lake,Utah,County,1185238,5,-111.89,40.76\n"
        "24031,Montgomery,Maryland,County,1062061,4,-77.20,39.15\n"
    )

    def _handler(request: httpx.Request) -> httpx.Response:
        if str(request.url) == LEDB_CANDIDATE_URL:
            return httpx.Response(200, text=cand_csv)
        if str(request.url) == PLACES_GEOCODED_URL:
            return httpx.Response(200, text=places_csv)
        return httpx.Response(404)

    res = build_lde(
        tmp_path,
        include_constituency=False,
        pace_seconds=0.0,
        transport=httpx.MockTransport(_handler),
    )
    cand_df = pd.read_parquet(res.candidates_parquet)
    assert sorted(cand_df["State_Abbr"].tolist()) == ["MD", "UT"]
    places_df = pd.read_parquet(res.places_parquet)
    assert sorted(places_df["State_Abbr"].tolist()) == ["MD", "UT"]
    comp_df = pd.read_parquet(res.competitiveness_parquet).set_index("county_fips_2022")
    assert pd.isna(comp_df.loc["49035", "mean_winner_vote_share"])
    assert float(comp_df.loc["24031", "mean_winner_vote_share"]) == pytest.approx(0.62)


# ---------------------------------------------------------------------------
# 3. Bipartisan Policy Center (BPC)
# ---------------------------------------------------------------------------


def test_bpc_pii_scrubbing_and_blocked_file_filter(tmp_path: Path) -> None:
    # 1. Verify column + free-text email & phone scrubbing
    dirty = pd.DataFrame(
        {
            "employer": ["Fairfax County"],
            "email": ["hr@fairfax.gov"],
            "phone": ["(703) 555-1212"],
            "hr_email": ["recruiter@fairfax.gov"],
            "staff_phone": ["703-555-9999"],
            "description": [
                "Apply by emailing Jane at jane.doe@fairfax.gov or call (703) 555-0199 "
                "or 703.555.0144 ext. 12. Salary $65000."
            ],
            "link": ["mailto:apply@fairfax.gov"],
            "salary_mean": [65000.0],
        }
    )
    clean, stats = scrub_bpc_dataframe(dirty)
    assert set(stats.dropped_columns) == {"email", "phone", "hr_email", "staff_phone"}
    assert stats.emails_redacted == 2
    assert stats.phones_redacted == 2
    assert EMAIL_REDACTED_TOKEN in clean["description"].iloc[0]
    assert PHONE_REDACTED_TOKEN in clean["description"].iloc[0]
    assert "jane.doe@fairfax.gov" not in clean["description"].iloc[0]
    assert "555-0199" not in clean["description"].iloc[0]
    assert "555.0144" not in clean["description"].iloc[0]
    assert clean["link"].iloc[0] == EMAIL_REDACTED_TOKEN
    assert clean["salary_mean"].iloc[0] == 65000.0

    # 2. Verify stale V1 EAVS and unjoinable equipment_ages are blocked
    assert is_blocked_bpc_file(Path("2024_EAVS_for_Public_Release_nolabel_V1.csv")) == (
        True,
        "stale_v1_eavs",
    )
    assert is_blocked_bpc_file(Path("equipment_ages_by_registered_voters.csv")) == (
        True,
        "unjoinable_equipment_ages",
    )
    assert is_blocked_bpc_file(Path("dotgov_trend_2026.csv")) == (False, None)

    # 3. End-to-end mocked GitHub raw fetch across all 5 clean BPC tables
    payloads = {
        BPC_SOURCE_URLS["dotgov_trend"]: (
            "Year,All jurisdictions,County-equivalents,20 most populous counties\n"
            "2022,24.9,31.3,42.1\n2026,38.2,47.3,63.2\n"
        ),
        BPC_SOURCE_URLS["job_descriptions"]: (
            "year,date,description,link,job_title,employer,state,salary_low_end,salary_high_end,"
            "salary_mean,pay_basis,classification_experimental,full_text_preview,"
            "full_text_length,full_text_scraped_date,full_text_file,is_duplicate_job,email,phone\n"
            '2025,03-10,"Contact hr@county.va.gov or (703) 555-0123",mailto:jobs@county.va.gov,'
            '"Election Specialist","Fairfax County",Virginia,50000,70000,60000,yearly,'
            '"election_official","Call 703-555-0199 for details",120,2025-03-11,f.txt,False,'
            "secret@county.va.gov,703-555-0000\n"
            '2025,03-11,"National role",https://example.org/jobs/1234567890,'
            '"Director","Nonprofit","Multiple States",80000,100000,90000,yearly,'
            '"top_election_official","No contact info",50,2025-03-12,g.txt,False,,\n'
        ),
        BPC_SOURCE_URLS["election_workers_w_pop"]: (
            ",year,date,description,link,job_title,employer,state_x,salary_low_end,salary_high_end,"
            "salary_mean,pay_basis,classification_experimental,upper_county,upper_state,"
            "jurisdiction,state_y,total_reg\n"
            '0,2024,05-09,"Email clerk@arapahoe.co.gov or 303-555-0100",'
            "https://example.gov/job/4496123,Voter Trainer,Arapahoe County,Colorado,58000,88000,"
            "73000,yearly,election_official,ARAPAHOE COUNTY,COLORADO,"
            "ARAPAHOE COUNTY,COLORADO,459641.0\n"
        ),
        BPC_SOURCE_URLS["leo_population"]: (
            "fips,jurisdiction,state,postal,eavs_reg,eavs_exact_jname,nd_reg,nh_reg,ak_reg,mi_reg,total_reg\n"
            "0100100000,AUTAUGA COUNTY,ALABAMA,AL,43695,AUTAUGA COUNTY,NA,NA,NA,NA,43695\n"
        ),
        BPC_SOURCE_URLS["weighted_equipment_age"]: (
            "State,Weighted Years in Use\nLouisiana,23.81\nPuerto Rico,13.92\n"
        ),
    }

    def _handler(request: httpx.Request) -> httpx.Response:
        body = payloads.get(str(request.url))
        if body is None:
            return httpx.Response(404)
        return httpx.Response(200, text=body)

    res = build_bpc(tmp_path, transport=httpx.MockTransport(_handler))
    assert set(res.parquets.keys()) == {
        "dotgov_trend",
        "job_descriptions",
        "election_workers_w_pop",
        "leo_population",
        "weighted_equipment_age",
        "workforce_state_year",
    }

    jobs_df = pd.read_parquet(res.parquets["job_descriptions"])
    assert "email" not in jobs_df.columns and "phone" not in jobs_df.columns
    assert jobs_df["State_Abbr"].iloc[0] == "VA"
    assert pd.isna(jobs_df["State_Abbr"].iloc[1])
    assert "hr@county.va.gov" not in jobs_df["description"].iloc[0]
    assert "703-555-0199" not in jobs_df["full_text_preview"].iloc[0]
    assert jobs_df["link"].iloc[1] == "https://example.org/jobs/1234567890"
    assert res.scrub_stats["job_descriptions"].dropped_columns == ("email", "phone")
    assert res.scrub_stats["job_descriptions"].emails_redacted == 2
    assert res.scrub_stats["job_descriptions"].phones_redacted == 2

    leo_df = pd.read_parquet(res.parquets["leo_population"])
    assert leo_df["county_fips_2022"].tolist() == ["01001"]
    assert leo_df["State_Abbr"].tolist() == ["AL"]

    age_df = pd.read_parquet(res.parquets["weighted_equipment_age"])
    assert age_df["State_Abbr"].tolist() == ["LA", "PR"]

    rollup_df = pd.read_parquet(res.parquets["workforce_state_year"])
    assert rollup_df["State_Abbr"].tolist() == ["VA"]
    assert int(rollup_df["job_posting_count"].iloc[0]) == 1

    for pq_path in res.parquets.values():
        verify_parquet_receipt(pq_path)


@pytest.mark.real_data
@pytest.mark.skipif(
    _resolve_bpc_harvest_dir() is None,
    reason="EAVS_HARVEST_DIR not set or BPC harvest directory unavailable.",
)
def test_bpc_real_harvest_drops_stale_files_and_scrubs_all_pii(tmp_path: Path) -> None:
    harvest_dir = _resolve_bpc_harvest_dir()
    assert harvest_dir is not None
    res = build_bpc(tmp_path, local_harvest_dir=harvest_dir)

    # Stale V1 EAVS and unjoinable equipment_ages MUST be dropped!
    assert (
        res.skipped_files.get("voting-equipment/2024_EAVS_for_Public_Release_nolabel_V1.csv")
        == "stale_v1_eavs"
    )
    assert (
        res.skipped_files.get("voting-equipment/equipment_ages_by_registered_voters.csv")
        == "unjoinable_equipment_ages"
    )

    # Clean tables parsed & receipted
    assert {
        "dotgov_trend",
        "job_descriptions",
        "election_workers_w_pop",
        "workforce_state_year",
    } <= set(res.parquets.keys())
    assert res.row_counts["dotgov_trend"] >= 3
    assert res.row_counts["job_descriptions"] > 1000
    assert res.row_counts["election_workers_w_pop"] > 1000

    # Real HR/staff emails & phone numbers WERE present and scrubbed!
    assert res.scrub_stats["job_descriptions"].emails_redacted > 0
    assert res.scrub_stats["job_descriptions"].phones_redacted > 0
    assert res.scrub_stats["election_workers_w_pop"].emails_redacted > 0

    # Exhaustively verify ZERO residual email or phone patterns in written Parquets
    for key in ("job_descriptions", "election_workers_w_pop", "dotgov_trend"):
        df = pd.read_parquet(res.parquets[key])
        verify_parquet_receipt(res.parquets[key])
        for col in df.columns:
            if pd.api.types.is_string_dtype(df[col].dtype) or df[col].dtype == object:
                vals = df[col].dropna().astype(str)
                assert not vals.str.contains(_VERIFY_EMAIL_RE, regex=True).any(), (
                    f"Residual email found in BPC {key}.{col}"
                )
                assert not vals.str.contains(_VERIFY_PHONE_RE, regex=True).any(), (
                    f"Residual phone found in BPC {key}.{col}"
                )


# ---------------------------------------------------------------------------
# 4. Andy Hall Universal VBM (P0 Provenance Gate + native pandas.read_stata)
# ---------------------------------------------------------------------------


def _make_synthetic_hall_dta_bytes(tmp_path: Path) -> bytes:
    dta_df = pd.DataFrame(
        {
            "state": ["CA", "CA", "WA", "UT"],
            "county": ["Alameda", "Alameda", "King", "Salt Lake"],
            "year": np.array([2016, 2018, 2016, 2018], dtype=np.int32),
            "prim_or_gen": ["general", "general", "general", "general"],
            "treat": np.array([0, 0, 1, 1], dtype=np.int8),
            "vbm_share": [0.62, 0.71, 0.99, 0.92],
            "turnout_share": [0.64, 0.55, 0.78, 0.61],
            "share_votes_dem": [0.75, 0.77, 0.72, 0.45],
            "cvap": [1050000.0, 1080000.0, 1500000.0, 740000.0],
        }
    )
    dta_file = tmp_path / "synthetic_analysis.dta"
    dta_df.to_stata(dta_file, write_index=False, version=118)
    return dta_file.read_bytes()


def test_hall_vbm_p0_provenance_gate_and_stata_read(tmp_path: Path) -> None:
    dta_bytes = _make_synthetic_hall_dta_bytes(tmp_path)
    ca_adopt_csv = (
        "county,vca_first_year,source,verified,notes\n"
        "Alameda,2022,CA SOS,Yes,\n"
        "Alpine,NA,NA,No,Not VCA county\n"
    )
    cvap_csv = (
        "state,county,county_fips,cvap,cvap_moe\n"
        "CA,Alameda,06001,1104010,4528\n"
        "CA,Alpine,06003,1150,168\n"
        "WA,King,53033,1550000,5200\n"
        "UT,Salt Lake,49035,780000,3100\n"
    )
    # AI-generated extension has 2018 duplicate (extension=0) + 2020/2022 AI rows (extension=1)
    extended_csv = (
        "state,county,county_id,year,treat,turnout_share,vbm_share,share_votes_dem,cvap,extension\n"
        "CA,Alameda,1,2018,0,0.55,0.71,0.77,1080000.0,0\n"
        "CA,Alameda,1,2020,0,0.79,,,1104010.0,1\n"
        "CA,Alameda,1,2022,1,,,,1104010.0,1\n"
    )

    # Default mode MUST NOT even request analysis_extended.csv!
    def _strict_peer_only_handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url == ANALYSIS_EXTENDED_URL:
            raise AssertionError(
                "P0 gate violated: analysis_extended.csv must not be fetched by default!"
            )
        if url == ANALYSIS_DTA_URL:
            return httpx.Response(200, content=dta_bytes)
        if url == CA_VBM_ADOPTION_URL:
            return httpx.Response(200, text=ca_adopt_csv)
        if url == CVAP_CROSSWALK_URL:
            return httpx.Response(200, text=cvap_csv)
        return httpx.Response(404)

    peer_dir = tmp_path / "peer_only"
    res = build_hall_vbm(peer_dir, transport=httpx.MockTransport(_strict_peer_only_handler))
    assert res.include_unverified_extension is False
    assert res.provenance_tier_counts == {PROVENANCE_PEER_REVIEWED: 4}
    assert res.row_counts == {"panel": 4, "ca_adoption": 2, "cvap_crosswalk": 4}

    panel_df = pd.read_parquet(res.panel_parquet)
    assert set(panel_df["provenance_tier"].unique()) == {PROVENANCE_PEER_REVIEWED}
    assert panel_df["county_fips_2022"].tolist() == ["06001", "06001", "53033", "49035"]
    assert panel_df["Year"].tolist() == [2016, 2018, 2016, 2018]

    ca_df = pd.read_parquet(res.ca_adoption_parquet)
    assert ca_df["county_fips_2022"].tolist() == ["06001", "06003"]
    assert int(ca_df["vca_first_year"].iloc[0]) == 2022
    assert pd.isna(ca_df["vca_first_year"].iloc[1])

    panel_rec = verify_parquet_receipt(res.panel_parquet)
    assert panel_rec["extra_meta"]["include_unverified_extension"] is False

    # Opt-in mode appends ONLY extension=1 rows tagged provenance_tier="unverified_ai_extension"
    def _with_ext_handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url == ANALYSIS_EXTENDED_URL:
            return httpx.Response(200, text=extended_csv)
        return _strict_peer_only_handler(request)

    ext_dir = tmp_path / "with_ext"
    ext_res = build_hall_vbm(
        ext_dir,
        include_unverified_extension=True,
        transport=httpx.MockTransport(_with_ext_handler),
    )
    assert ext_res.include_unverified_extension is True
    assert ext_res.provenance_tier_counts == {
        PROVENANCE_PEER_REVIEWED: 4,
        PROVENANCE_UNVERIFIED_EXT: 2,
    }
    ext_panel = pd.read_parquet(ext_res.panel_parquet)
    assert len(ext_panel) == 6
    ai_rows = ext_panel[ext_panel["provenance_tier"] == PROVENANCE_UNVERIFIED_EXT]
    assert ai_rows["Year"].tolist() == [2020, 2022]
    assert ai_rows["county_fips_2022"].tolist() == ["06001", "06001"]
    assert ai_rows["vbm_share"].isna().all()
    assert pd.isna(ai_rows["turnout_share"].iloc[1])  # 2022 missing turnout_share


# ---------------------------------------------------------------------------
# 5. Voteview Congressional DW-NOMINATE
# ---------------------------------------------------------------------------


def test_voteview_excludes_president_usa_and_emits_dual_tables(tmp_path: Path) -> None:
    fixed_lines = [
        "congress,chamber,icpsr,state_icpsr,district_code,state_abbrev,party_code,"
        "occupancy,last_means,bioname,bioguide_id,born,died,nominate_dim1,nominate_dim2,"
        "nominate_log_likelihood,nominate_geo_mean_probability,nominate_number_of_votes,"
        "nominate_number_of_errors,conditional,nokken_poole_dim1,nokken_poole_dim2",
        '119,President,99912,99,0,USA,200,,,"TRUMP, Donald John",,1946.0,,0.403,0.162,,,,,,,',
        '119,House,20100.0,40,8,VA,100,0,1,"BEYER, Donald Sternoff Jr.",'
        "B001292,1950.0,,-0.40,0.05,-10.0,0.98,500,5,,-0.41,0.04",
        '119,House,20101,40,5,VA,200,0,1,"MCGUIRE, John",'
        "M001239,1968.0,,0.60,0.15,-12.0,0.97,490,8,,0.62,0.14",
        '119,Senate,20102,40,0,VA,100,0,1,"WARNER, Mark",'
        "W000805,1954.0,,-0.20,-0.10,-8.0,0.99,510,3,,-0.19,-0.09",
        '119,Senate,20103,6,0,VT,328,0,1,"SANDERS, Bernard",'
        "S000033,1941.0,,-0.55,-0.25,-9.0,0.99,505,4,,-0.54,-0.24",
        '119,House,,6,1,VT,100,0,1,"BALINT, Becca",B001318,1968.0,,,,,,,,,,',
    ]
    csv_body = "\n".join(fixed_lines) + "\n"

    def _handler(request: httpx.Request) -> httpx.Response:
        assert str(request.url) == VOTEVIEW_MEMBERS_URL
        return httpx.Response(200, text=csv_body)

    res = build_voteview(tmp_path, transport=httpx.MockTransport(_handler))
    assert res.excluded_president_count == 1
    assert res.member_count == 5
    assert res.delegation_row_count == 2
    assert res.max_congress == 119

    members_df = pd.read_parquet(res.members_parquet)
    assert "President" not in set(members_df["chamber"].tolist())
    assert "USA" not in set(members_df["State_Abbr"].tolist())
    assert "legislator_name" in members_df.columns
    assert "bioname" not in members_df.columns
    # state_icpsr is preserved explicitly and NEVER mislabelled as Census FIPS
    assert "state_icpsr" in members_df.columns
    assert "state_fips" not in members_df.columns
    assert "county_fips_2022" not in members_df.columns
    assert members_df.loc[members_df["State_Abbr"] == "VA", "state_icpsr"].unique().tolist() == [40]
    # RefSpec icpsr-id is canonical Utf8 (float strings like "20100.0" -> "20100", blanks -> NA)
    assert pd.api.types.is_string_dtype(members_df["icpsr"].dtype)
    assert members_df["icpsr"].iloc[:4].tolist() == ["20100", "20101", "20102", "20103"]
    assert pd.isna(members_df["icpsr"].iloc[4])
    assert members_df["congress_start_year"].unique().tolist() == [2025]
    assert members_df["congress_end_year"].unique().tolist() == [2027]
    assert members_df["election_year"].unique().tolist() == [2024]

    deleg_df = pd.read_parquet(res.delegation_parquet)
    assert "legislator_name" not in deleg_df.columns

    va = deleg_df[deleg_df["State_Abbr"] == "VA"].iloc[0]
    assert int(va["delegation_size"]) == 3
    assert int(va["house_member_count"]) == 2
    assert int(va["senate_member_count"]) == 1
    assert float(va["mean_nominate_dim1"]) == pytest.approx(0.0)
    assert float(va["sd_nominate_dim1"]) == pytest.approx(
        float(np.std([-0.40, 0.60, -0.20], ddof=1))
    )
    assert float(va["dem_share"]) == pytest.approx(2 / 3)
    assert float(va["rep_share"]) == pytest.approx(1 / 3)

    vt = deleg_df[deleg_df["State_Abbr"] == "VT"].iloc[0]
    assert int(vt["delegation_size"]) == 2
    assert int(vt["nominate_dim1_n"]) == 1
    assert float(vt["mean_nominate_dim1"]) == pytest.approx(-0.55)
    assert pd.isna(vt["sd_nominate_dim1"])  # < 2 non-null nominate_dim1 values
    assert float(vt["dem_share"]) == pytest.approx(0.5)
    assert float(vt["rep_share"]) == pytest.approx(0.0)
    assert int(vt["other_party_count"]) == 1

    mem_rec = verify_parquet_receipt(res.members_parquet)
    del_rec = verify_parquet_receipt(res.delegation_parquet)
    assert mem_rec["entity_grain"] == "public_official"
    assert del_rec["entity_grain"] == "voter_aggregate"

    # Offline rebuild from cached HSall_members.csv succeeds with zero HTTP requests
    off_res = build_voteview(tmp_path, offline=True)
    assert off_res.member_count == 5
    assert off_res.delegation_row_count == 2
    assert json.loads(off_res.members_receipt.read_text(encoding="utf-8"))["tier"] == "A"


def test_hall_vbm_unmapped_county_fails_closed_and_offline_reuse(tmp_path: Path) -> None:
    dta_bytes = _make_synthetic_hall_dta_bytes(tmp_path)
    # Deliberately omit Salt Lake (UT) from CVAP crosswalk -> must fail closed!
    incomplete_cvap = (
        "state,county,county_fips,cvap,cvap_moe\n"
        "CA,Alameda,06001,1104010,4528\n"
        "WA,King,53033,1550000,5200\n"
    )
    ca_adopt = "county,vca_first_year,source,verified,notes\nAlameda,2022,CA SOS,Yes,\n"

    def _bad_handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url == ANALYSIS_DTA_URL:
            return httpx.Response(200, content=dta_bytes)
        if url == CA_VBM_ADOPTION_URL:
            return httpx.Response(200, text=ca_adopt)
        if url == CVAP_CROSSWALK_URL:
            return httpx.Response(200, text=incomplete_cvap)
        return httpx.Response(404)

    with pytest.raises(ValueError, match="failed to map 1"):
        build_hall_vbm(tmp_path / "fail_closed", transport=httpx.MockTransport(_bad_handler))

    # Offline cache reuse works with zero network once raw files are populated
    complete_cvap = incomplete_cvap + "UT,Salt Lake,49035,780000,3100\n"

    def _ok_handler(request: httpx.Request) -> httpx.Response:
        if str(request.url) == CVAP_CROSSWALK_URL:
            return httpx.Response(200, text=complete_cvap)
        return _bad_handler(request)

    ok_dir = tmp_path / "ok_offline"
    first = build_hall_vbm(ok_dir, transport=httpx.MockTransport(_ok_handler))
    second = build_hall_vbm(ok_dir, offline=True)
    assert second.row_counts == first.row_counts
    assert second.provenance_tier_counts == {PROVENANCE_PEER_REVIEWED: 4}


def test_ferrer_missing_metadata_tab_and_voteview_malformed_state_fail_closed(
    tmp_path: Path,
) -> None:
    # Ferrer metadata missing one required .tab file fails closed
    incomplete_meta = {
        "status": "OK",
        "data": {
            "latestVersion": {
                "files": [
                    {"label": "county_demographics.tab", "dataFile": {"id": 7160865}},
                ]
            }
        },
    }

    def _meta_handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200, json=incomplete_meta, headers={"content-type": "application/json"}
        )

    with pytest.raises(ValueError, match="missing required .tab file"):
        download_ferrer_tabs(
            tmp_path / "missing_tab",
            pace_seconds=0.0,
            transport=httpx.MockTransport(_meta_handler),
        )

    # Voteview House row erroneously tagged state_abbrev=USA fails closed
    bad_vv = (
        "congress,chamber,icpsr,state_icpsr,district_code,state_abbrev,party_code,"
        "occupancy,last_means,bioname,bioguide_id,born,died,nominate_dim1,nominate_dim2,"
        "nominate_log_likelihood,nominate_geo_mean_probability,nominate_number_of_votes,"
        "nominate_number_of_errors,conditional,nokken_poole_dim1,nokken_poole_dim2\n"
        '119,House,20100,99,0,USA,100,0,1,"DOE, Jane",D000001,1970.0,,-0.1,0.0,,,,,,,\n'
    )
    with pytest.raises(ValueError, match="Invalid State_Abbr"):
        build_voteview(
            tmp_path / "bad_vv",
            transport=httpx.MockTransport(lambda _r: httpx.Response(200, text=bad_vv)),
        )


def test_bpc_workforce_state_year_excludes_zero_and_outlier_salaries() -> None:
    """BPC state-year salary mean/median exclude $0 placeholders, duplicates, and >$500k typos."""
    from companions.governance.bpc import build_bpc_workforce_state_year

    jobs = pd.DataFrame(
        [
            {
                "Year": 2024,
                "State_Abbr": "TX",
                "classification_experimental": "election_official",
                "salary_mean": 50_000.0,
                "is_duplicate_job": False,
            },
            {
                "Year": 2024,
                "State_Abbr": "TX",
                "classification_experimental": "election_official",
                "salary_mean": 70_000.0,
                "is_duplicate_job": False,
            },
            {
                "Year": 2024,
                "State_Abbr": "TX",
                "classification_experimental": "election_official",
                "salary_mean": 20_819_999.2,
                "is_duplicate_job": False,
            },
            {
                "Year": 2024,
                "State_Abbr": "TX",
                "classification_experimental": "election_official",
                "salary_mean": 90_000.0,
                "is_duplicate_job": True,
            },
            {
                "Year": 2020,
                "State_Abbr": "IL",
                "classification_experimental": "top_election_official",
                "salary_mean": 0.0,
                "is_duplicate_job": False,
            },
        ]
    )
    out = build_bpc_workforce_state_year(jobs).set_index(["Year", "State_Abbr"])
    tx24 = out.loc[(2024, "TX")]
    assert int(tx24["job_posting_count"]) == 3
    assert int(tx24["salary_reported_count"]) == 2
    assert pytest.approx(float(tx24["mean_salary_mean"])) == 60_000.0
    assert pytest.approx(float(tx24["median_salary_mean"])) == 60_000.0

    il20 = out.loc[(2020, "IL")]
    assert int(il20["salary_reported_count"]) == 0
    assert pd.isna(il20["mean_salary_mean"])
    assert pd.isna(il20["median_salary_mean"])
