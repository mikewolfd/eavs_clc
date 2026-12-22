"""Offline unit & real-harvest tests for UMich VRA Section 2 and CourtListener v4 connectors."""

from __future__ import annotations

import json
import os
from pathlib import Path
import stat
from typing import Any

import httpx
import pandas as pd
import pytest

from companions.common import assert_entity_grain_pii_clean, verify_parquet_receipt
from companions.litigation.courtlistener import (
    AGGREGATE_ENTITY_GRAIN as CL_AGG_GRAIN,
)
from companions.litigation.courtlistener import (
    CONNECTOR_TIER as CL_TIER,
)
from companions.litigation.courtlistener import (
    COURTLISTENER_SEARCH_URL,
    DEFAULT_SEARCH_QUERY,
    FEDERAL_DISTRICT_COURTS,
    fetch_courtlistener_search,
    normalize_courtlistener_opinions,
    resolve_court_geography,
    run_courtlistener,
    summarize_courtlistener_court_state_year,
    summarize_courtlistener_state_year,
)
from companions.litigation.courtlistener import (
    ENTITY_GRAIN as CL_GRAIN,
)
from companions.litigation.courtlistener import (
    SUBDIR as CL_SUBDIR,
)
from companions.litigation.umich_vra import (
    CONNECTOR_TIER as VRA_TIER,
)
from companions.litigation.umich_vra import (
    ENTITY_GRAIN as VRA_GRAIN,
)
from companions.litigation.umich_vra import (
    SUBDIR as VRA_SUBDIR,
)
from companions.litigation.umich_vra import (
    UMICH_VRA_CSV_URL,
    classify_court_level,
    clean_umich_vra_dataframe,
    normalize_circuit,
    parse_state_abbr_field,
    parse_umich_vra_csv,
    run_umich_vra,
    summarize_umich_vra_state_year,
)
from eavs.fips import EAVS_STATE_ABBRS


def _resolve_real_umich_csv() -> Path | None:
    harvest_dir = os.environ.get("EAVS_HARVEST_DIR", "").strip()
    if not harvest_dir:
        return None
    candidate = Path(harvest_dir) / "umich_vra_s2" / "VRI-Database-August-2025.csv"
    return candidate if candidate.is_file() else None


REAL_UMICH_CSV: Path | None = _resolve_real_umich_csv()


# ---------------------------------------------------------------------------
# UMich VRA Section 2 (Tier A, voter_aggregate)
# ---------------------------------------------------------------------------


def test_umich_vra_connector_metadata() -> None:
    assert VRA_TIER == "A"
    assert VRA_GRAIN == "voter_aggregate"
    assert VRA_SUBDIR == "litigation/umich_vra"
    assert UMICH_VRA_CSV_URL.endswith("VRI-Database-August-2025.csv")


def test_umich_vra_state_territory_and_multi_state_normalization() -> None:
    assert parse_state_abbr_field(" ga ") == ("GA", "GA", False)
    assert parse_state_abbr_field("District of Columbia") == ("DC", "DC", False)
    assert parse_state_abbr_field("Washington, D.C.") == ("DC", "DC", False)
    assert parse_state_abbr_field("Puerto Rico") == ("PR", "PR", False)
    assert parse_state_abbr_field("U.S. Virgin Islands") == ("VI", "VI", False)
    assert parse_state_abbr_field("Northern Mariana Islands") == ("MP", "MP", False)
    assert parse_state_abbr_field("American Samoa") == ("AS", "AS", False)
    assert parse_state_abbr_field("Guam") == ("GU", "GU", False)

    # Multi-state separators + deduplication + Washington, D.C. comma protection
    assert parse_state_abbr_field("AL, GA") == ("AL", "AL,GA", True)
    assert parse_state_abbr_field("TX; LA; TX") == ("TX", "TX,LA", True)
    assert parse_state_abbr_field("Washington, D.C. and Maryland") == ("DC", "DC,MD", True)

    with pytest.raises(ValueError, match="Unrecognized State token"):
        parse_state_abbr_field("Narnia")
    with pytest.raises(ValueError, match="Missing State value"):
        parse_state_abbr_field("   ")


def test_umich_vra_circuit_and_court_level_normalization() -> None:
    assert normalize_circuit("5") == "5"
    assert normalize_circuit("11th") == "11"
    assert normalize_circuit("D.C.") == "DC"
    assert normalize_circuit("Fed.") == "FED"
    assert normalize_circuit("") is None

    assert classify_court_level("U.S.") == "scotus"
    assert classify_court_level("5th Cir.") == "appellate"
    assert classify_court_level("2d Cir") == "appellate"
    assert classify_court_level("2nd Cir.") == "appellate"
    assert classify_court_level("D.C. Cir.") == "appellate"
    assert classify_court_level("Fed. Cir.") == "appellate"
    assert classify_court_level("S. D. Tex.") == "district"
    assert classify_court_level("D. Ariz.") == "district"
    assert classify_court_level("Md.") == "state"
    # State circuit courts must not misclassify as federal appellate circuits.
    assert classify_court_level("Va. Cir. Ct.") == "state"
    assert classify_court_level("Cir. Ct.") == "state"
    assert classify_court_level("Circuit Court of Cook County") == "state"


def _synthetic_umich_df() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "Case Name": "Thompson v. Alabama",
                "Citation": "293 F. Supp. 3d 1313",
                "Other Citations (Cases) That Might be Relevant": "",
                "Court": "M.D. Ala.",
                "Circuit": "11",
                "Year": "2017",
                "State": "AL",
                "Covered": "Y",
                "Case Type": "preliminary",
                "Practice Challenged": "Felon Disenfranchisement",
                "Practice Challenged \u2013 Description": "Moral turpitude definition",
                "Non-Dilution Case?": "Y",
                "Governing Body": "State",
                "Suit Filed Subsequent to Shelby County": "Y",
                "Practice Enacted Subsequent to Shelby County": (
                    "N (though the statute was definitionally clarified in 2017)"
                ),
                "Success": "N",
                "Intent": "",
                "Violation": "",
                "Considered Gingles Factors": "y",
                "G1c - large and compact": "Y",
                "G1f": "N",
                "G2c - cohesive": "N",
                "G2f": "",
                "G3c - maj block voting": "y",
                "G3f": "Y",
                "Gall": "y",
                "Considered Senate Factors": "Y",
                "1c - history": "Y",
                "1f": "Y",
                "2c - polarized": "Y",
                "2f": "N",
                "Black": "Y",
                "Latino": "N",
                "American Indian": "N",
                "Asian American": "N",
                "Coalition": "N",
                "White": "N",
                "If Coalition, P Groups": "N",
                "Notes ": "",
                "Unnamed: 53": "Brnovich guideposts analyzed",
            },
            {
                "Case Name": "Multi-State Voters v. Boards",
                "Citation": "999 F.3d 100",
                "Other Citations (Cases) That Might be Relevant": "998 F. Supp. 3d 1",
                "Court": "11th Cir.",
                "Circuit": "11",
                "Year": "2022",
                "State": "AL, GA",
                "Covered": "Y",
                "Case Type": "Liability",
                "Practice Challenged": "At-Large Elections; Election Procedure",
                "Practice Challenged \u2013 Description": "Drop box & at-large rules",
                "Non-Dilution Case?": "Y",
                "Governing Body": "City; State",
                "Suit Filed Subsequent to Shelby County": "Y",
                "Practice Enacted Subsequent to Shelby County": "Y",
                "Success": "Y",
                "Intent": "Y",
                "Violation": "Y",
                "Considered Gingles Factors": "N",
                "G1c - large and compact": "N",
                "G1f": "",
                "G2c - cohesive": "N",
                "G2f": "",
                "G3c - maj block voting": "N",
                "G3f": "",
                "Gall": "",
                "Considered Senate Factors": "N",
                "1c - history": "N",
                "1f": "",
                "2c - polarized": "N",
                "2f": "",
                "Black": "Y",
                "Latino": "Y",
                "American Indian": "N",
                "Asian American": "N",
                "Coalition": "Y",
                "White": "N",
                "If Coalition, P Groups": "Black, Latino",
                "Notes ": "Primary note",
                "Unnamed: 53": "Overflow note",
            },
            {
                "Case Name": "In re 2012 Legislative Districting",
                "Citation": "80 A.3d 1073",
                "Other Citations (Cases) That Might be Relevant": "",
                "Court": "Md.",
                "Circuit": "4",
                "Year": "2013",
                "State": "MD",
                "Covered": "N",
                "Case Type": "Liability",
                "Practice Challenged": "Reapportionment/Redistricting Plan",
                "Practice Challenged \u2013 Description": "",
                "Non-Dilution Case?": "N",
                "Governing Body": "State",
                "Suit Filed Subsequent to Shelby County": "N",
                "Practice Enacted Subsequent to Shelby County": "N",
                "Success": "N",
                "Intent": "N",
                "Violation": "N",
                "Considered Gingles Factors": "N",
                "G1c - large and compact": "N",
                "G1f": "",
                "G2c - cohesive": "N",
                "G2f": "",
                "G3c - maj block voting": "N",
                "G3f": "",
                "Gall": "",
                "Considered Senate Factors": "N",
                "1c - history": "N",
                "1f": "",
                "2c - polarized": "N",
                "2f": "",
                "Black": "Y",
                "Latino": "N",
                "American Indian": "N",
                "Asian American": "N",
                "Coalition": "N",
                "White": "N",
                "If Coalition, P Groups": "",
                "Notes ": "",
                "Unnamed: 53": "",
            },
        ]
    )


def test_umich_vra_synthetic_cleaning_and_state_year_rollup() -> None:
    cases = clean_umich_vra_dataframe(_synthetic_umich_df())
    assert len(cases) == 3
    assert_entity_grain_pii_clean(cases, entity_grain="voter_aggregate")

    # Sorted by Year: 2013 (MD), 2017 (AL), 2022 (AL, GA)
    md_row = cases.iloc[0]
    assert md_row["State_Abbr"] == "MD"
    assert md_row["court_level"] == "state"
    assert bool(md_row["challenges_redistricting"]) is True
    assert bool(md_row["section2_violation_found"]) is False

    al_row = cases.iloc[1]
    assert al_row["case_type"] == "preliminary"
    assert bool(al_row["is_preliminary_case"]) is True
    assert bool(al_row["practice_enacted_post_shelby"]) is False
    assert bool(al_row["considered_gingles"]) is True
    assert bool(al_row["gingles_all_found"]) is True
    assert int(al_row["gingles_factors_considered_count"]) == 2
    assert int(al_row["gingles_factors_found_count"]) == 1
    assert int(al_row["senate_factors_considered_count"]) == 2
    assert int(al_row["senate_factors_found_count"]) == 1
    assert pd.isna(al_row["plaintiff_coalition_groups"])
    assert al_row["notes"] == "Brnovich guideposts analyzed"

    ms_row = cases.iloc[2]
    assert ms_row["State_Abbr"] == "AL"
    assert ms_row["state_abbr_all"] == "AL,GA"
    assert bool(ms_row["is_multi_state"]) is True
    assert bool(ms_row["challenges_at_large"]) is True
    assert bool(ms_row["challenges_election_procedure"]) is True
    assert bool(ms_row["targets_city_gov"]) is True
    assert bool(ms_row["targets_state_gov"]) is True
    assert ms_row["notes"] == "Primary note; Overflow note"

    # State-year rollup attributes multi-state case to BOTH AL and GA.
    sy = summarize_umich_vra_state_year(cases)
    assert_entity_grain_pii_clean(sy, entity_grain="voter_aggregate")
    assert len(sy) == 4
    assert sorted(zip(sy["Year"].tolist(), sy["State_Abbr"].tolist(), strict=True)) == [
        (2013, "MD"),
        (2017, "AL"),
        (2022, "AL"),
        (2022, "GA"),
    ]
    al_2017 = sy[(sy["Year"] == 2017) & (sy["State_Abbr"] == "AL")].iloc[0]
    assert int(al_2017["vra_violation_determined_count"]) == 0
    assert pd.isna(al_2017["vra_violation_found_rate"])
    assert float(al_2017["vra_plaintiff_success_rate"]) == 0.0

    ga_2022 = sy[(sy["Year"] == 2022) & (sy["State_Abbr"] == "GA")].iloc[0]
    assert int(ga_2022["vra_case_count"]) == 1
    assert int(ga_2022["vra_violation_found_count"]) == 1
    assert float(ga_2022["vra_violation_found_rate"]) == 1.0


def test_umich_vra_end_to_end_http_waf_guard_and_offline_rebuild(tmp_path: Path) -> None:
    csv_text = _synthetic_umich_df().to_csv(index=False)

    # Soft-200 HTML WAF response must fail closed.
    waf_transport = httpx.MockTransport(
        lambda _req: httpx.Response(200, text="<!DOCTYPE html><html>Just a moment...</html>")
    )
    with pytest.raises(ValueError, match="soft-200 HTML/WAF"):
        run_umich_vra(data_dir=tmp_path, transport=waf_transport)

    calls = 0

    def _ok_handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        assert str(request.url) == UMICH_VRA_CSV_URL
        return httpx.Response(200, text=csv_text)

    res = run_umich_vra(data_dir=tmp_path, transport=httpx.MockTransport(_ok_handler))
    assert calls == 1
    assert res.case_row_count == 3
    assert res.state_year_row_count == 4
    assert res.raw_csv_path == (
        tmp_path.resolve() / "raw" / "companions" / VRA_SUBDIR / "VRI-Database-August-2025.csv"
    )
    assert res.cases_parquet_path.parent == (
        tmp_path.resolve() / "external" / "companions" / VRA_SUBDIR
    )
    if os.name == "posix":
        assert stat.S_IMODE(res.cases_parquet_path.stat().st_mode) == 0o644
        assert stat.S_IMODE(res.state_year_parquet_path.stat().st_mode) == 0o644

    cases_rec = verify_parquet_receipt(res.cases_parquet_path)
    sy_rec = verify_parquet_receipt(res.state_year_parquet_path)
    assert cases_rec["tier"] == "A"
    assert cases_rec["entity_grain"] == "voter_aggregate"
    assert cases_rec["row_count"] == 3
    assert sy_rec["row_count"] == 4

    # Offline rebuild succeeds with zero network requests using the cached CSV.
    offline_res = run_umich_vra(data_dir=tmp_path, offline=True)
    assert offline_res.case_row_count == 3
    assert offline_res.state_year_row_count == 4
    assert offline_res.raw_sha256 == res.raw_sha256


@pytest.mark.real_data
@pytest.mark.skipif(
    REAL_UMICH_CSV is None,
    reason="Set EAVS_HARVEST_DIR with umich_vra_s2/VRI-Database-August-2025.csv to run.",
)
def test_umich_vra_real_harvest_csv_invariants(tmp_path: Path) -> None:
    assert REAL_UMICH_CSV is not None
    cases = parse_umich_vra_csv(REAL_UMICH_CSV)
    assert len(cases) == 466
    assert int(cases["Year"].min()) == 1982
    assert int(cases["Year"].max()) == 2024
    assert cases["Year"].isna().sum() == 0
    assert cases["State_Abbr"].isna().sum() == 0
    assert cases["State_Abbr"].nunique() == 43
    assert set(cases["State_Abbr"].tolist()).issubset(EAVS_STATE_ABBRS)
    assert not bool(cases["is_multi_state"].any())

    # Verify real-data quirk repairs
    ct_counts = cases["case_type"].value_counts().to_dict()
    assert ct_counts == {
        "liability": 357,
        "preliminary": 55,
        "remedy": 34,
        "fees": 19,
        "other": 1,
    }
    assert int((cases["plaintiff_success"] == True).sum()) == 199  # noqa: E712
    assert int((cases["section2_violation_found"] == True).sum()) == 104  # noqa: E712
    assert int((cases["is_non_dilution_case"] == True).sum()) == 125  # noqa: E712
    assert int((cases["court_level"] == "scotus").sum()) == 10
    assert int((cases["court_level"] == "state").sum()) == 1
    assert int((cases["federal_circuit"] == "DC").sum()) == 1

    # Thompson v. Alabama parenthetical 'N (...)' parsed cleanly as False.
    thompson = cases[cases["case_name"] == "Thompson v. Alabama"].iloc[0]
    assert bool(thompson["practice_enacted_post_shelby"]) is False

    # Unnamed: 53 overflow notes coalesced into notes for both 2022 Brnovich rows.
    for cname in ("Fair Fight Action, Inc. v. Raffensperger", "Johnson v. Waller County"):
        row = cases[cases["case_name"] == cname].iloc[0]
        assert row["notes"] == "Brnovich guideposts analyzed"

    # Full run_umich_vra pipeline against real CSV writes verified receipts.
    out = run_umich_vra(data_dir=tmp_path, raw_csv_path=REAL_UMICH_CSV)
    assert out.case_row_count == 466
    sy = pd.read_parquet(out.state_year_parquet_path)
    assert int(sy["vra_case_count"].sum()) == 466
    assert int(sy["vra_liability_case_count"].sum()) == 357
    assert int(sy["vra_plaintiff_success_count"].sum()) == 199
    assert int(sy["vra_violation_found_count"].sum()) == 104
    assert int(sy["vra_non_dilution_case_count"].sum()) == 125
    assert int(sy["vra_section5_covered_case_count"].sum()) == 243
    assert int(sy["vra_scotus_case_count"].sum()) == 10
    assert verify_parquet_receipt(out.cases_parquet_path)["row_count"] == 466
    assert verify_parquet_receipt(out.state_year_parquet_path)["row_count"] == len(sy)


# ---------------------------------------------------------------------------
# CourtListener REST v4 API (Tier B, public_official + voter_aggregate)
# ---------------------------------------------------------------------------


def test_courtlistener_connector_metadata() -> None:
    assert CL_TIER == "B"
    assert CL_GRAIN == "public_official"
    assert CL_AGG_GRAIN == "voter_aggregate"
    assert CL_SUBDIR == "litigation/courtlistener"
    assert "Voting Rights Act" in DEFAULT_SEARCH_QUERY
    assert "NVRA" in DEFAULT_SEARCH_QUERY
    assert "Help America Vote Act" in DEFAULT_SEARCH_QUERY


def test_courtlistener_all_94_federal_districts_valid() -> None:
    assert len(FEDERAL_DISTRICT_COURTS) == 94
    valid_circuits = {str(i) for i in range(1, 12)} | {"DC"}
    for cid, (st, circ) in FEDERAL_DISTRICT_COURTS.items():
        assert st in EAVS_STATE_ABBRS, f"Unexpected state {st!r} for {cid!r}"
        assert circ in valid_circuits, f"Unexpected circuit {circ!r} for {cid!r}"


def test_courtlistener_court_geography_mapping() -> None:
    # Federal district courts (states + DC + territories)
    assert resolve_court_geography("almd", court_jurisdiction="FD") == (
        "AL",
        "11",
        "federal_district",
    )
    assert resolve_court_geography("txwd", court_jurisdiction="FD") == (
        "TX",
        "5",
        "federal_district",
    )
    assert resolve_court_geography("nysd", court_jurisdiction="FD") == (
        "NY",
        "2",
        "federal_district",
    )
    assert resolve_court_geography("dcd", court_jurisdiction="FD") == (
        "DC",
        "DC",
        "federal_district",
    )
    assert resolve_court_geography("prd", court_jurisdiction="FD") == (
        "PR",
        "1",
        "federal_district",
    )
    assert resolve_court_geography("vid", court_jurisdiction="FD") == (
        "VI",
        "3",
        "federal_district",
    )
    assert resolve_court_geography("gud", court_jurisdiction="FD") == (
        "GU",
        "9",
        "federal_district",
    )
    assert resolve_court_geography("nmid", court_jurisdiction="FD") == (
        "MP",
        "9",
        "federal_district",
    )

    # Federal appellate & SCOTUS: State_Abbr must remain None, circuit preserved!
    assert resolve_court_geography("scotus", court_jurisdiction="F") == (None, None, "scotus")
    assert resolve_court_geography("ca5", court_jurisdiction="F") == (
        None,
        "5",
        "federal_appellate",
    )
    assert resolve_court_geography("ca11", court_jurisdiction="F") == (
        None,
        "11",
        "federal_appellate",
    )
    assert resolve_court_geography("cadc", court_jurisdiction="F") == (
        None,
        "DC",
        "federal_appellate",
    )
    assert resolve_court_geography("cafc", court_jurisdiction="F") == (
        None,
        "FED",
        "federal_appellate",
    )

    # State courts & Nebraska supreme vs bankruptcy disambiguation
    assert resolve_court_geography("ga", court_jurisdiction="S") == ("GA", None, "state_supreme")
    assert resolve_court_geography("gactapp", court_jurisdiction="SA") == (
        "GA",
        None,
        "state_appellate",
    )
    assert resolve_court_geography("cal") == ("CA", None, "state_supreme")
    assert resolve_court_geography("fladistctapp") == ("FL", None, "state_appellate")
    assert resolve_court_geography("njsuperctappdiv") == ("NJ", None, "state_appellate")
    assert resolve_court_geography("hawapp") == ("HI", None, "state_appellate")
    assert resolve_court_geography("dc") == ("DC", None, "state_supreme")
    assert resolve_court_geography("wis", court_jurisdiction="S") == ("WI", None, "state_supreme")
    assert resolve_court_geography("neb") == ("NE", None, "state_supreme")
    assert resolve_court_geography("nebraskab", court_jurisdiction="FB") == (
        "NE",
        "8",
        "federal_bankruptcy",
    )
    assert resolve_court_geography("nysb", court_jurisdiction="FB") == (
        "NY",
        "2",
        "federal_bankruptcy",
    )

    # Human-readable court_name fallback (West Virginia before Virginia!)
    assert resolve_court_geography(
        "unknown_wv_ct", court_name="Supreme Court of Appeals of West Virginia"
    ) == ("WV", None, "state_supreme")


def test_courtlistener_cursor_pagination_auth_max_pages_and_pacing() -> None:
    seen_requests: list[tuple[str, dict[str, str], str]] = []
    sleeps: list[float] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        seen_requests.append(
            (
                str(request.url),
                dict(request.url.params),
                request.headers.get("Authorization", ""),
            )
        )
        # CourtListener v4 /search/ ignores page_size; ensure we never rely on it.
        assert "page_size" not in request.url.params
        assert request.headers.get("Authorization") == "Token cl_secret_test_token"
        cursor = request.url.params.get("cursor")
        if cursor is None:
            return httpx.Response(
                200,
                json={
                    "count": 4364,
                    "next": f"{COURTLISTENER_SEARCH_URL}?cursor=page2tok&q=vra&type=o",
                    "results": [{"cluster_id": 101, "caseName": "Case One", "court_id": "gand"}],
                },
            )
        if cursor == "page2tok":
            # Verify relative next URL resolution works identically.
            return httpx.Response(
                200,
                json={
                    "count": 4364,
                    "next": "/api/rest/v4/search/?cursor=page3tok&q=vra&type=o",
                    "results": [{"cluster_id": 102, "caseName": "Case Two", "court_id": "ca11"}],
                },
            )
        assert cursor == "page3tok"
        return httpx.Response(
            200,
            json={
                "count": 4364,
                "next": None,
                "results": [{"cluster_id": 103, "caseName": "Case Three", "court_id": "scotus"}],
            },
        )

    res = fetch_courtlistener_search(
        query='"Voting Rights Act"',
        api_token="cl_secret_test_token",
        filed_after="2020-01-01",
        max_pages=5,
        sleep_seconds=0.15,
        sleep_fn=sleeps.append,
        transport=httpx.MockTransport(_handler),
    )
    assert res.pages_fetched == 3
    assert res.total_count_reported == 4364
    assert res.truncated_at_max_pages is False
    assert [r["cluster_id"] for r in res.records] == [101, 102, 103]
    assert sleeps == [0.15, 0.15]
    assert seen_requests[0][1]["filed_after"] == "2020-01-01"
    assert all(auth == "Token cl_secret_test_token" for _, _, auth in seen_requests)

    # Re-run with max_pages=2 cap -> stops cleanly with truncated_at_max_pages=True.
    sleeps.clear()
    seen_requests.clear()
    capped = fetch_courtlistener_search(
        query='"Voting Rights Act"',
        api_token="cl_secret_test_token",
        max_pages=2,
        sleep_seconds=0.1,
        sleep_fn=sleeps.append,
        transport=httpx.MockTransport(_handler),
    )
    assert capped.pages_fetched == 2
    assert capped.truncated_at_max_pages is True
    assert [r["cluster_id"] for r in capped.records] == [101, 102]
    assert sleeps == [0.1]


def test_courtlistener_pagination_security_and_loop_guards(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("COURTLISTENER_API_TOKEN", raising=False)
    with pytest.raises(RuntimeError, match="COURTLISTENER_API_TOKEN"):
        fetch_courtlistener_search(transport=httpx.MockTransport(lambda _r: httpx.Response(200)))

    # Cross-host next URL must be rejected before forwarding Authorization token.
    cross_host = httpx.MockTransport(
        lambda _r: httpx.Response(
            200,
            json={"next": "https://evil.example.org/steal?cursor=abc", "results": [{"id": 1}]},
        )
    )
    with pytest.raises(ValueError, match="host mismatch"):
        fetch_courtlistener_search(
            api_token="tok", max_pages=3, sleep_seconds=0.0, transport=cross_host
        )

    # HTTPS -> HTTP scheme downgrade must fail closed.
    downgrade = httpx.MockTransport(
        lambda _r: httpx.Response(
            200,
            json={
                "next": "http://www.courtlistener.com/api/rest/v4/search/?cursor=abc",
                "results": [{"id": 1}],
            },
        )
    )
    with pytest.raises(ValueError, match="downgraded HTTPS"):
        fetch_courtlistener_search(
            api_token="tok", max_pages=3, sleep_seconds=0.0, transport=downgrade
        )

    # Port change on same host must fail closed before forwarding Authorization token.
    port_change = httpx.MockTransport(
        lambda _r: httpx.Response(
            200,
            json={
                "next": "https://www.courtlistener.com:8443/api/rest/v4/search/?cursor=abc",
                "results": [{"id": 1}],
            },
        )
    )
    with pytest.raises(ValueError, match="port mismatch"):
        fetch_courtlistener_search(
            api_token="tok",
            max_pages=3,
            sleep_seconds=0.0,
            transport=port_change,
        )

    # Embedded userinfo in next URL must fail closed.
    userinfo = httpx.MockTransport(
        lambda _r: httpx.Response(
            200,
            json={
                "next": "https://user:pass@www.courtlistener.com/api/rest/v4/search/?cursor=abc",
                "results": [{"id": 1}],
            },
        )
    )
    with pytest.raises(ValueError, match="embedded userinfo"):
        fetch_courtlistener_search(
            api_token="tok",
            max_pages=3,
            sleep_seconds=0.0,
            transport=userinfo,
        )

    # Identical cursor loop must fail closed instead of spinning.
    loop_url = f"{COURTLISTENER_SEARCH_URL}?cursor=stuck"
    loop_transport = httpx.MockTransport(
        lambda _r: httpx.Response(200, json={"next": loop_url, "results": [{"id": 1}]})
    )
    with pytest.raises(RuntimeError, match="cursor loop"):
        fetch_courtlistener_search(
            api_token="tok", max_pages=5, sleep_seconds=0.0, transport=loop_transport
        )


def _sample_courtlistener_records() -> list[dict[str, Any]]:
    return [
        {
            "cluster_id": 9001,
            "docket_id": 5001,
            "opinions": [{"id": 7001}],
            "caseName": "Allen v. Milligan",
            "caseNameFull": "Allen v. Milligan et al.",
            "docketNumber": "21-1086",
            "dateFiled": "2023-06-08",
            "court_id": "scotus",
            "court": "Supreme Court of the United States",
            "court_jurisdiction": "F",
            "citation": ["599 U.S. 1", "143 S. Ct. 1487"],
            "citeCount": 240,
            "status": "Published",
            "judge": "Roberts",
            "suitNature": "Voting",
            "absolute_url": "/opinion/9001/allen-v-milligan/",
            # Extra unexpected PII-like keys in raw JSON must never enter output schema.
            "voter_id": "SHOULD_NOT_PROPAGATE",
            "email": "ignored@example.org",
        },
        # Duplicate cluster_id (string-formatted integer) must normalize to "9001" & deduplicate.
        {
            "cluster_id": "9001",
            "docket_id": 5001,
            "caseName": "Allen v. Milligan",
            "dateFiled": "2023-06-08",
            "court_id": "scotus",
            "court_jurisdiction": "F",
        },
        {
            "cluster_id": 9002,
            "docket_id": 5002,
            "opinions": [{"id": 7002}],
            "caseName": "Fair Fight Action v. Raffensperger",
            "dateFiled": "2022-09-30",
            "court_id": "gand",
            "court": "District Court, N.D. Georgia",
            "court_jurisdiction": "FD",
            "citation": ["634 F. Supp. 3d 1128"],
            "citeCount": 18,
            "status": "Published",
            "judge": "Steve C. Jones",
            "absolute_url": "/opinion/9002/fair-fight/",
        },
        {
            "cluster_id": 9003,
            "docket_id": 5003,
            "caseName": "Georgia Voters v. State",
            "dateFiled": "2022-11-01",
            "court_id": "ga",
            "court": "Supreme Court of Georgia",
            "court_jurisdiction": "S",
            "citation": "315 Ga. 1",
            "citeCount": 5,
            "status": "Unpublished",
            "judge": "Boggs",
        },
        {
            "cluster_id": 9004,
            "docket_id": 5004,
            "caseName": "Fifth Circuit Voting Case",
            "dateFiled": "2023-11-10",
            "court_id": "ca5",
            "court": "Court of Appeals for the Fifth Circuit",
            "court_jurisdiction": "F",
            "citation": ["85 F.4th 500"],
            "citeCount": 12,
            "status": "Published",
            "judge": "Elrod",
        },
        {
            "cluster_id": 9005,
            "docket_id": 5005,
            "caseName": "Fifth Circuit Second Voting Case",
            "dateFiled": "2023-12-01",
            "court_id": "ca5",
            "court": "Court of Appeals for the Fifth Circuit",
            "court_jurisdiction": "F",
            "citation": ["86 F.4th 10"],
            "citeCount": 8,
            "status": "Unpublished",
            "judge": "Ho",
        },
    ]


def test_courtlistener_normalization_pii_guard_and_summaries() -> None:
    opinions = normalize_courtlistener_opinions(
        _sample_courtlistener_records(),
        search_query=DEFAULT_SEARCH_QUERY,
    )
    assert len(opinions) == 5  # duplicate cluster_id=9001 collapsed
    assert pd.api.types.is_string_dtype(opinions["cluster_id"].dtype)
    assert sorted(opinions["cluster_id"].tolist()) == ["9001", "9002", "9003", "9004", "9005"]
    assert "voter_id" not in opinions.columns
    assert "email" not in opinions.columns
    assert_entity_grain_pii_clean(opinions, entity_grain="public_official")

    # Sanity-check PII guard still catches forbidden columns on both grains.
    bad_opinions = opinions.assign(voter_id="12345")
    with pytest.raises(ValueError, match="global PII block"):
        assert_entity_grain_pii_clean(bad_opinions, entity_grain="public_official")

    scotus = opinions[opinions["court_id"] == "scotus"].iloc[0]
    assert int(scotus["Year"]) == 2023
    assert pd.isna(scotus["State_Abbr"])
    assert pd.isna(scotus["federal_circuit"])
    assert scotus["court_level"] == "scotus"
    assert scotus["citation"] == "599 U.S. 1"
    assert scotus["citations_all"] == "599 U.S. 1; 143 S. Ct. 1487"
    assert int(scotus["opinion_id"]) == 7001

    gand = opinions[opinions["court_id"] == "gand"].iloc[0]
    assert gand["State_Abbr"] == "GA"
    assert gand["federal_circuit"] == "11"
    assert gand["court_level"] == "federal_district"

    ca5 = opinions[opinions["court_id"] == "ca5"].iloc[0]
    assert pd.isna(ca5["State_Abbr"])
    assert ca5["federal_circuit"] == "5"
    assert ca5["court_level"] == "federal_appellate"

    # Court/state-year counts preserve SCOTUS & merge multiple CA5 rows (null State_Abbr!).
    csy = summarize_courtlistener_court_state_year(opinions)
    assert_entity_grain_pii_clean(csy, entity_grain="voter_aggregate")
    assert len(csy) == 4
    assert int(csy["opinion_count"].sum()) == 5
    assert int(csy["published_opinion_count"].sum()) == 3
    assert int(csy["total_cite_count"].sum()) == 240 + 18 + 5 + 12 + 8
    ca5_row = csy[csy["court_id"] == "ca5"].iloc[0]
    assert int(ca5_row["opinion_count"]) == 2
    assert int(ca5_row["published_opinion_count"]) == 1
    assert int(ca5_row["unique_docket_count"]) == 2
    assert pd.isna(ca5_row["State_Abbr"])
    assert ca5_row["federal_circuit"] == "5"

    # Pure state-year helper emits unique (Year, State_Abbr) counts for state-attributable courts.
    sy = summarize_courtlistener_state_year(opinions)
    assert_entity_grain_pii_clean(sy, entity_grain="voter_aggregate")
    assert len(sy) == 1
    assert sy.iloc[0]["State_Abbr"] == "GA"
    assert int(sy.iloc[0]["Year"]) == 2022
    assert int(sy.iloc[0]["opinion_count"]) == 2
    assert int(sy.iloc[0]["federal_district_opinion_count"]) == 1
    assert int(sy.iloc[0]["state_court_opinion_count"]) == 1


def test_courtlistener_end_to_end_env_offline_cache_and_receipt_fallback(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("COURTLISTENER_API_TOKEN", raising=False)
    env_file = tmp_path / ".env.test"
    env_file.write_text('COURTLISTENER_API_TOKEN="super_secret_cl_tok"\n', encoding="utf-8")

    records = _sample_courtlistener_records()
    http_calls = 0

    def _handler(request: httpx.Request) -> httpx.Response:
        nonlocal http_calls
        http_calls += 1
        assert request.headers.get("Authorization") == "Token super_secret_cl_tok"
        cursor = request.url.params.get("cursor")
        if cursor is None:
            return httpx.Response(
                200,
                json={
                    "count": len(records),
                    "next": f"{COURTLISTENER_SEARCH_URL}?cursor=p2",
                    "results": records[:3],
                },
            )
        return httpx.Response(
            200, json={"count": len(records), "next": None, "results": records[3:]}
        )

    out = run_courtlistener(
        data_dir=tmp_path,
        env_file=env_file,
        max_pages=5,
        sleep_seconds=0.0,
        transport=httpx.MockTransport(_handler),
    )
    assert http_calls == 2
    assert out.opinion_row_count == 5
    assert out.court_state_year_row_count == 4
    assert out.pages_fetched == 2
    assert out.truncated_at_max_pages is False
    assert out.reused_verified_receipts is False
    assert out.raw_json_path is not None and out.raw_json_path.is_file()
    assert out.opinions_parquet_path.parent == (
        tmp_path.resolve() / "external" / "companions_api" / CL_SUBDIR
    )
    if os.name == "posix":
        assert stat.S_IMODE(out.raw_json_path.stat().st_mode) == 0o644
        assert stat.S_IMODE(out.opinions_parquet_path.stat().st_mode) == 0o644
        assert stat.S_IMODE(out.court_state_year_parquet_path.stat().st_mode) == 0o644

    # Secret token must never leak into cached JSON or Parquet receipts.
    for artifact in (
        out.raw_json_path,
        out.opinions_receipt_path,
        out.court_state_year_receipt_path,
    ):
        assert "super_secret_cl_tok" not in artifact.read_text(encoding="utf-8")

    op_rec = verify_parquet_receipt(out.opinions_parquet_path)
    csy_rec = verify_parquet_receipt(out.court_state_year_parquet_path)
    assert op_rec["tier"] == "B"
    assert op_rec["entity_grain"] == "public_official"
    assert csy_rec["tier"] == "B"
    assert csy_rec["entity_grain"] == "voter_aggregate"

    # Offline mode #1: rebuild deterministically from cached raw JSON without API token.
    off_cache = run_courtlistener(data_dir=tmp_path, offline=True)
    assert off_cache.opinion_row_count == 5
    assert off_cache.court_state_year_row_count == 4
    assert off_cache.reused_verified_receipts is False

    # Offline mode #2: delete raw JSON cache -> falls back to verify_parquet_receipt.
    out.raw_json_path.unlink()
    off_receipt = run_courtlistener(data_dir=tmp_path, offline=True)
    assert off_receipt.reused_verified_receipts is True
    assert off_receipt.opinion_row_count == 5
    assert off_receipt.court_state_year_row_count == 4

    # Tampering with a receipt invalidates offline receipt fallback (fail closed).
    rec_data = json.loads(out.opinions_receipt_path.read_text(encoding="utf-8"))
    rec_data["parquet_sha256"] = "0" * 64
    out.opinions_receipt_path.write_text(json.dumps(rec_data), encoding="utf-8")
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        run_courtlistener(data_dir=tmp_path, offline=True)

    # Empty data dir in offline mode fails closed with FileNotFoundError.
    with pytest.raises(FileNotFoundError, match="Offline mode"):
        run_courtlistener(data_dir=tmp_path / "empty_dir", offline=True)


def test_litigation_empty_inputs_emit_typed_arrow_schemas() -> None:
    empty_cases = clean_umich_vra_dataframe(pd.DataFrame())
    empty_vra_sy = summarize_umich_vra_state_year(empty_cases)
    assert empty_cases.empty and "State_Abbr" in empty_cases.columns
    assert empty_vra_sy.empty and "vra_case_count" in empty_vra_sy.columns

    empty_ops = normalize_courtlistener_opinions([])
    empty_csy = summarize_courtlistener_court_state_year(empty_ops)
    empty_cl_sy = summarize_courtlistener_state_year(empty_ops)
    assert empty_ops.empty and "court_id" in empty_ops.columns
    assert empty_csy.empty and "opinion_count" in empty_csy.columns
    assert empty_cl_sy.empty and "State_Abbr" in empty_cl_sy.columns
