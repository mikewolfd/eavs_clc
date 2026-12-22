"""Offline unit and real-data tests for MIT SPAE 2024 + HUD bridge & Cumulative CES streaming."""

from __future__ import annotations

import io
import json
import os
from pathlib import Path
import zipfile

import httpx
import numpy as np
import pandas as pd
import pyarrow.feather as pf
import pytest

from companions.benchmarks import survey_ces_stream, survey_spae_hud
from companions.common import (
    assert_entity_grain_pii_clean,
    paths_for,
    receipt_path_for,
    verify_parquet_receipt,
)


def _resolve_real_spae_zip() -> Path | None:
    harvest_dir = os.environ.get("EAVS_HARVEST_DIR", "").strip()
    if not harvest_dir:
        return None
    candidate = Path(harvest_dir) / "mit_spae" / "dataverse_files.zip"
    return candidate if candidate.is_file() else None


REAL_SPAE_ZIP: Path | None = _resolve_real_spae_zip()


def _build_mock_spae_zip(zip_path: Path, *, include_case_collision: bool = True) -> Path:
    """Create a mock MIT SPAE 2024 ZIP with APFS case-colliding members and an unescaped quote."""
    header = [
        "caseid",
        "weight_stacked",
        "weight_final",
        "q1",
        "q2",
        "q4",
        "q5",
        "q8",
        "q9",
        "q9_t",
        "q12",
        "q14",
        "q15",
        "q16",
        "q17",
        "q23",
        "q24",
        "q25",
        "q28",
        "q30",
        "q35",
        "q39",
        "q40",
        "q41",
        "q42",
        "inputzip",
        "birthyr",
        "inputstate",
    ]
    # 4 respondents:
    # - VA (51) r1: w=1.0, ED (q4=1), wait=10-30m (q12=3->20m), photo ID asked (q14=4, q15=1),
    #   reg prob=Yes (q9=1), easy (q5=4), run well (q8=1), equip ok (q16=2), worker exc (q17=1),
    #   confident all levels (1,1,2,3), zip=22030 (splits across 51059 & 51600)
    # - VA (51) r2: w=3.0, early (q4=2), wait=31-60m (q12=4->45m), no ID (q14=1),
    #   reg prob=No (q9=2), unescaped quote in q9_t!, diff (q5=1), run poorly (q8=3),
    #   equip problem (q16=1), worker poor (q17=4), confidence (2,3,4,4), zip=22030
    # - VA (51) r3: w=2.0, mail (q4=3), receipt prob=Yes (q23=1), marking=No (q24=2),
    #   dropoff (q25=1), wait 10-30m (q28=3), dropoff diff (q30=2), hard fill (q35=3),
    #   confidence (1,2,1,2), zip=99999 (unmatched!)
    # - CA (6) r4: w=2.0, did not vote (q1=1), reason=requested mail ballot not received (q2=13),
    #   confidence own=NA, county=1, state=1, nat=2, zip=90210 (matches 06037)
    rows = [
        [
            "1001",
            "1.0",
            "2.0",
            "6",
            "",
            "1",
            "4",
            "1",
            "1",
            '"__NA__"',
            "3",
            "4",
            "1",
            "2",
            "1",
            "",
            "",
            "",
            "",
            "",
            "",
            "1",
            "1",
            "2",
            "3",
            "22030",
            "1980",
            "51",
        ],
        [
            "1002",
            "3.0",
            "6.0",
            "6",
            "",
            "2",
            "1",
            "3",
            "2",
            'He said "check the book',
            "4",
            "1",
            "",
            "1",
            "4",
            "",
            "",
            "",
            "",
            "",
            "",
            "2",
            "3",
            "4",
            "4",
            "22030",
            "1975",
            "51",
        ],
        [
            "1003",
            "2.0",
            "4.0",
            "6",
            "",
            "3",
            "",
            "",
            "",
            '"__NA__"',
            "",
            "",
            "",
            "",
            "",
            "1",
            "2",
            "1",
            "3",
            "2",
            "3",
            "1",
            "2",
            "1",
            "2",
            "99999",
            "1990",
            "51",
        ],
        [
            "1004",
            "2.0",
            "8.0",
            "1",
            "13",
            "",
            "",
            "",
            "",
            '"__NA__"',
            "",
            "",
            "",
            "",
            "",
            "",
            "",
            "",
            "",
            "",
            "",
            "",
            "1",
            "1",
            "2",
            "90210",
            "1965",
            "6",
        ],
    ]
    tsv_text = "\n".join(["\t".join(header), *("\t".join(r) for r in rows)]) + "\n"

    with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        if include_case_collision:
            # Uppercase SPSS ingest colliding on case-insensitive macOS APFS!
            zf.writestr(
                "MITU0051_OUTPUT.tab",
                "CASEID\tWEIGHT_S\tQ1\tINPUTSTATE\n9999\t99.0\t99\t99\n",
            )
        zf.writestr("mitu0051_output.tab", tsv_text)
        zf.writestr("2024 SPAE detailed codebook.txt", "dummy codebook\n")
    return zip_path


def _sample_ces_df() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "year": [2020, 2020, 2020, 2024, 2024, 2024],
            "st": ["VA", "VA", "VA", "CA", "CA", "CA"],
            "county_fips": ["51059", "51059", None, "06037", "06037", "06073"],
            "weight_cumulative": [1.0, 3.0, 2.0, 2.0, 2.0, 1.0],
            "vv_turnout_gvm": [
                "Voted",
                "No Record of Voting",
                "No Voter File",
                "Voted",
                "Voted",
                "No Record of Voting",
            ],
            "vv_regstatus": [
                "Active",
                "Inactive",
                "No Record of Registration",
                "Active",
                "Active",
                "Dropped",
            ],
            "voted_turnout_self": ["Yes", "No", "Yes", "Yes", "Yes", "No"],
            "voted_mode": [
                "In person on election day",
                "In person before election day",
                "Voted by mail",
                "Voted by mail",
                "In person on election day",
                "Voted by mail",
            ],
            "pid3": [
                "Democrat",
                "Republican",
                "Independent",
                "Democrat",
                "Democrat",
                "Republican",
            ],
            "race": ["White", "Black", "Hispanic", "Asian", "White", "Other"],
            "gender": ["Female", "Male", "Female", "Female", "Male", None],
            "gender4": [None, None, None, 2.0, 1.0, 3.0],
            "educ": [
                "4-year",
                "High school graduate",
                "Post-grad",
                "4-year",
                "Some college",
                "2-year",
            ],
            "birthyr": [1980, 1970, 1990, 1984, 1964, 1994],
        }
    )


def test_connector_module_contracts() -> None:
    for mod, expected_name in (
        (survey_spae_hud, "survey_spae_hud"),
        (survey_ces_stream, "survey_ces_stream"),
    ):
        assert mod.CONNECTOR_NAME == expected_name
        assert mod.CONNECTOR_TIER == "C"
        assert mod.ENTITY_GRAIN == "voter_aggregate"
        assert callable(getattr(mod, f"download_{expected_name.removeprefix('survey_')}"))
        assert callable(getattr(mod, f"clean_{expected_name.removeprefix('survey_')}"))
        assert callable(getattr(mod, f"run_{expected_name.removeprefix('survey_')}"))


def test_spae_in_memory_zip_case_collision_and_unescaped_quote(tmp_path: Path) -> None:
    zip_path = _build_mock_spae_zip(tmp_path / "dataverse_files.zip", include_case_collision=True)

    with zipfile.ZipFile(zip_path, "r") as zf:
        assert survey_spae_hud.resolve_spae_zip_member(zf) == "mitu0051_output.tab"

    raw_df = survey_spae_hud.read_spae_tab_from_zip(zip_path)
    # Zero extracted files written beside the ZIP
    assert [p.name for p in tmp_path.iterdir()] == ["dataverse_files.zip"]
    # All 4 rows parsed cleanly despite unescaped quote in row 2's q9_t!
    assert len(raw_df) == 4
    assert raw_df["inputstate"].isna().sum() == 0
    assert raw_df["inputzip"].tolist() == [22030, 22030, 99999, 90210]
    # Free-text & respondent ID columns were never loaded
    assert "q9_t" not in raw_df.columns
    assert "caseid" not in raw_df.columns
    assert "birthyr" not in raw_df.columns

    # Fallback resolution when preferred name lives under a subdirectory with variant name
    # + UTF-8 BOM on column 0 does not break column matching.
    alt_zip = tmp_path / "alt.zip"
    with zipfile.ZipFile(alt_zip, "w") as zf:
        zf.writestr("UPPER/MITU0051_2024.tab", "CASEID\n1\n")
        zf.writestr(
            "lower/spae_mitu0051_2024.tab",
            "\ufeffweight_stacked\tinputstate\n1.0\t51\n".encode("utf-8"),
        )
    with zipfile.ZipFile(alt_zip, "r") as zf:
        assert survey_spae_hud.resolve_spae_zip_member(zf) == "lower/spae_mitu0051_2024.tab"
    bom_df = survey_spae_hud.read_spae_tab_from_zip(alt_zip)
    assert list(bom_df.columns) == ["weight_stacked", "inputstate"]
    assert len(bom_df) == 1


def test_spae_weighted_state_aggregation_and_hud_county_bridge(tmp_path: Path) -> None:
    zip_path = _build_mock_spae_zip(tmp_path / "dataverse_files.zip")
    hud_xwalk = pd.DataFrame(
        {
            "zip": ["22030", "22030", "90210"],
            "geoid": ["51059", "51600", "06037"],
            "res_ratio": [0.70, 0.30, 1.00],
        }
    )

    state_df, county_df, diag = survey_spae_hud.clean_spae_hud(
        zip_path,
        zip_county_df=hud_xwalk,
        year=2024,
    )
    assert county_df is not None
    assert_entity_grain_pii_clean(state_df, entity_grain="voter_aggregate")
    assert_entity_grain_pii_clean(county_df, entity_grain="voter_aggregate")
    assert "inputzip" not in county_df.columns
    assert "zip" not in county_df.columns

    # Check VA state-level weighted metrics (weights: r1=1, r2=3, r3=2 -> sum=6, sum_sq=14)
    va = state_df.loc[state_df["State_Abbr"] == "VA"].iloc[0]
    assert va["unweighted_n"] == 3
    assert va["weighted_n"] == pytest.approx(6.0)
    assert va["effective_n"] == pytest.approx(36.0 / 14.0)
    assert va["turnout_self_share"] == pytest.approx(1.0)
    assert va["mode_in_person_ed_share"] == pytest.approx(1.0 / 6.0)
    assert va["mode_early_in_person_share"] == pytest.approx(3.0 / 6.0)
    assert va["mode_mail_absentee_share"] == pytest.approx(2.0 / 6.0)
    # Wait time: r1 (w=1, 20m), r2 (w=3, 45m) -> mean = (20 + 135)/4 = 38.75, >30m = 3/4
    assert va["wait_valid_n"] == 2
    assert va["wait_10_to_30m_share"] == pytest.approx(0.25)
    assert va["wait_31_to_60m_share"] == pytest.approx(0.75)
    assert va["wait_over_30m_share"] == pytest.approx(0.75)
    assert va["wait_mean_minutes"] == pytest.approx(38.75)
    # ID & registration & polling place
    assert va["id_photo_shown_share"] == pytest.approx(0.25)
    assert va["id_no_id_shown_share"] == pytest.approx(0.75)
    assert va["id_photo_requested_share"] == pytest.approx(1.0)
    assert va["id_photo_requested_inperson_share"] == pytest.approx(0.25)
    assert va["reg_problem_rate"] == pytest.approx(0.25)
    assert va["polling_place_difficult_share"] == pytest.approx(0.75)
    assert va["polling_place_run_poorly_share"] == pytest.approx(0.75)
    assert va["equipment_problem_rate"] == pytest.approx(0.75)
    assert va["poll_worker_fair_poor_share"] == pytest.approx(0.75)
    # Confidence: own (r1=1, r2=2, r3=1 -> all confident=1.0, very=3/6=0.5)
    assert va["confidence_own_share"] == pytest.approx(1.0)
    assert va["confidence_own_very_share"] == pytest.approx(0.5)
    assert va["confidence_county_share"] == pytest.approx(3.0 / 6.0)
    assert va["confidence_state_share"] == pytest.approx(3.0 / 6.0)
    assert va["confidence_national_share"] == pytest.approx(2.0 / 6.0)
    # Mail problems (r3 only, w=2)
    assert va["mail_valid_n"] == 1
    assert va["mail_receipt_problem_rate"] == pytest.approx(1.0)
    assert va["mail_marking_problem_rate"] == pytest.approx(0.0)
    assert va["mail_hard_to_fill_share"] == pytest.approx(1.0)
    assert va["mail_returned_dropoff_share"] == pytest.approx(1.0)
    assert va["mail_dropoff_difficult_share"] == pytest.approx(1.0)
    assert va["mail_dropoff_wait_over_10m_share"] == pytest.approx(1.0)

    # Check CA non-voter mail-not-received share (r4: q1=1, q2=13)
    ca = state_df.loc[state_df["State_Abbr"] == "CA"].iloc[0]
    assert ca["turnout_self_share"] == pytest.approx(0.0)
    assert ca["mail_not_received_nonvoter_share"] == pytest.approx(1.0)

    # Check HUD county bridge: zip 22030 splits r1(w=1) & r2(w=3) by 0.7 / 0.3; zip 99999 unmatched!
    assert diag["matched_respondents"] == 3
    assert diag["unmatched_respondents"] == 1
    assert diag["unmatched_zip_share"] == pytest.approx(2.0 / 8.0)

    fairfax = county_df.loc[county_df["county_fips_2022"] == "51059"].iloc[0]
    fx_city = county_df.loc[county_df["county_fips_2022"] == "51600"].iloc[0]
    la = county_df.loc[county_df["county_fips_2022"] == "06037"].iloc[0]
    assert fairfax["State_Abbr"] == "VA"
    assert fairfax["weighted_n"] == pytest.approx(4.0 * 0.70)
    assert fx_city["weighted_n"] == pytest.approx(4.0 * 0.30)
    # Kish effective_n for weights (0.7, 2.1): (2.8^2) / (0.49 + 4.41) = 7.84 / 4.9 = 1.6
    assert fairfax["effective_n"] == pytest.approx((2.8**2) / (0.7**2 + 2.1**2))
    # VA unmatched ZIP share: r3 (w=2) out of VA total w=6 -> 1/3
    assert fairfax["unmatched_zip_share"] == pytest.approx(2.0 / 6.0)
    assert fairfax["wait_mean_minutes"] == pytest.approx(38.75)
    assert la["State_Abbr"] == "CA"
    assert la["unmatched_zip_share"] == pytest.approx(0.0)


def test_hud_usps_api_fetcher_and_spae_offline_receipt_reuse(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text("HUD_API_TOKEN=test_hud_bearer_token\n", encoding="utf-8")
    monkeypatch.delenv("HUD_API_TOKEN", raising=False)

    seen_requests: list[httpx.Request] = []

    def _hud_handler(request: httpx.Request) -> httpx.Response:
        seen_requests.append(request)
        assert request.headers["Authorization"] == "Bearer test_hud_bearer_token"
        assert request.url.params["type"] == "2"
        assert request.url.params["year"] == "2026"
        assert request.url.params["quarter"] == "3"
        q = request.url.params["query"]
        if q == "22030":
            return httpx.Response(
                200,
                json={
                    "data": {
                        "results": [
                            {"zip": "22030", "geoid": "51059", "res_ratio": 0.7},
                            {"zip": "22030", "geoid": "51600", "res_ratio": 0.3},
                        ]
                    }
                },
            )
        return httpx.Response(
            200,
            json={"data": {"results": [{"zip": "90210", "geoid": "06037", "res_ratio": 1.0}]}},
        )

    xwalk = survey_spae_hud.fetch_hud_zip_to_county_crosswalk(
        ["22030", "90210"],
        env_file=env_file,
        transport=httpx.MockTransport(_hud_handler),
    )
    assert len(seen_requests) == 2
    assert len(xwalk) == 3

    # Full run_spae_hud with receipt write + offline receipt reuse after raw removal
    data_dir = tmp_path / "data"
    paths = paths_for(data_dir, tier="C", subdir=survey_spae_hud.CONNECTOR_SUBDIR)
    paths.raw_dir.mkdir(parents=True, exist_ok=True)
    staged_zip = _build_mock_spae_zip(paths.raw_dir / "dataverse_files.zip")

    outputs = survey_spae_hud.run_spae_hud(
        data_dir=data_dir,
        fetch_hud=True,
        hud_zip_codes=["22030", "90210"],
        env_file=env_file,
        transport=httpx.MockTransport(_hud_handler),
        min_free_gib=0.001,
    )
    assert outputs["state"].is_file() and outputs["county"].is_file()
    state_rec = verify_parquet_receipt(outputs["state"])
    county_rec = verify_parquet_receipt(outputs["county"])
    assert state_rec["tier"] == "C"
    assert state_rec["entity_grain"] == "voter_aggregate"
    assert county_rec["extra_meta"]["unmatched_zip_share"] == pytest.approx(0.25)

    # Remove raw ZIP -> offline=True verifies and reuses receipt-backed Parquets cleanly
    staged_zip.unlink()
    reused = survey_spae_hud.run_spae_hud(data_dir=data_dir, offline=True, min_free_gib=0.001)
    assert reused == outputs

    # Tampering receipt causes offline=True to fail closed
    rec_path = receipt_path_for(outputs["state"])
    rec_data = json.loads(rec_path.read_text(encoding="utf-8"))
    rec_data["parquet_sha256"] = "f" * 64
    rec_path.write_text(json.dumps(rec_data), encoding="utf-8")
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        survey_spae_hud.run_spae_hud(data_dir=data_dir, offline=True, min_free_gib=0.001)


@pytest.mark.real_data
@pytest.mark.skipif(
    REAL_SPAE_ZIP is None,
    reason="Real MIT SPAE 2024 ZIP not configured via EAVS_HARVEST_DIR",
)
def test_spae_real_2024_zip_in_memory_invariants() -> None:
    assert REAL_SPAE_ZIP is not None
    raw_df = survey_spae_hud.read_spae_tab_from_zip(REAL_SPAE_ZIP)
    assert len(raw_df) == 10_200
    assert raw_df["inputstate"].isna().sum() == 0

    state_df = survey_spae_hud.clean_spae_state(raw_df, year=2024)
    assert_entity_grain_pii_clean(state_df, entity_grain="voter_aggregate")
    assert len(state_df) == 51  # 50 states + DC
    assert int(state_df["unweighted_n"].sum()) == 10_200
    # Every state's weight_stacked sums to exactly 200.0
    assert np.allclose(state_df["weighted_n"].to_numpy(dtype="float64"), 200.0, atol=1e-4)
    # Mode shares sum to 1.0 per state
    mode_sum = (
        state_df["mode_in_person_ed_share"]
        + state_df["mode_early_in_person_share"]
        + state_df["mode_mail_absentee_share"]
    )
    assert np.allclose(mode_sum.to_numpy(dtype="float64"), 1.0, atol=1e-6)
    # Wait time category shares sum to 1.0 where valid wait responses exist
    has_wait = state_df["wait_valid_n"] > 0
    wait_sum = (
        state_df.loc[has_wait, "wait_none_share"]
        + state_df.loc[has_wait, "wait_under_10m_share"]
        + state_df.loc[has_wait, "wait_10_to_30m_share"]
        + state_df.loc[has_wait, "wait_31_to_60m_share"]
        + state_df.loc[has_wait, "wait_over_60m_share"]
    )
    assert np.allclose(wait_sum.to_numpy(dtype="float64"), 1.0, atol=1e-6)
    assert (state_df.loc[has_wait, "wait_mean_minutes"] >= 0.0).all()
    assert (state_df.loc[has_wait, "wait_mean_minutes"] <= 75.0).all()


def test_ces_feather_and_dta_chunked_streaming_parity(tmp_path: Path) -> None:
    df = _sample_ces_df()
    fea_path = tmp_path / "cumulative_2006-2025.feather"
    dta_path = tmp_path / "cumulative_2006-2025.dta"
    pf.write_feather(df, fea_path)
    df.to_stata(dta_path, write_index=False, version=118)

    # Chunksize=2 forces 3 chunks for 6 rows!
    st_fea, cty_fea, diag_fea = survey_ces_stream.clean_ces_stream([fea_path], chunksize=2)
    st_dta, cty_dta, diag_dta = survey_ces_stream.clean_ces_stream([dta_path], chunksize=2)

    assert diag_fea["raw_rows_streamed"] == 6
    assert diag_dta["raw_rows_streamed"] == 6
    assert diag_fea["formats_streamed"] == ["feather"]
    assert diag_dta["formats_streamed"] == ["dta"]

    assert_entity_grain_pii_clean(st_fea, entity_grain="voter_aggregate")
    assert_entity_grain_pii_clean(cty_fea, entity_grain="voter_aggregate")
    assert "birthyr" not in st_fea.columns
    assert "birthyr" not in cty_fea.columns

    # Exact numeric parity between Arrow Feather IPC and chunked Stata reader
    pd.testing.assert_frame_equal(st_fea, st_dta, check_exact=False, atol=1e-12)
    pd.testing.assert_frame_equal(cty_fea, cty_dta, check_exact=False, atol=1e-12)

    # Check exact VA 2020 state math: w=(1,3,2), sum=6, vv=(Voted, NoRecord, NoVoterFile)
    va = st_fea.loc[(st_fea["Year"] == 2020) & (st_fea["State_Abbr"] == "VA")].iloc[0]
    assert va["unweighted_n"] == 3
    assert va["weighted_n"] == pytest.approx(6.0)
    assert va["county_fips_coverage_share"] == pytest.approx(4.0 / 6.0)
    assert va["vv_turnout_rate"] == pytest.approx(1.0 / 6.0)
    assert va["vv_turnout_matched_rate"] == pytest.approx(1.0 / 4.0)
    assert va["vv_file_match_share"] == pytest.approx(4.0 / 6.0)
    assert va["vv_reg_active_share"] == pytest.approx(1.0 / 6.0)
    # CA 2024 coalesces gender4=3 (w=1) where gender is null: female=2 / total_valid=5
    ca24 = st_fea.loc[(st_fea["Year"] == 2024) & (st_fea["State_Abbr"] == "CA")].iloc[0]
    assert ca24["gender_female_share"] == pytest.approx(2.0 / 5.0)
    assert ca24["vv_reg_active_share"] == pytest.approx(4.0 / 5.0)
    assert va["self_turnout_rate"] == pytest.approx(3.0 / 6.0)
    assert va["mode_in_person_ed_share"] == pytest.approx(1.0 / 6.0)
    assert va["mode_early_in_person_share"] == pytest.approx(3.0 / 6.0)
    assert va["mode_mail_absentee_share"] == pytest.approx(2.0 / 6.0)
    assert va["pid3_dem_share"] == pytest.approx(1.0 / 6.0)
    assert va["pid3_rep_share"] == pytest.approx(3.0 / 6.0)
    assert va["pid3_ind_share"] == pytest.approx(2.0 / 6.0)
    assert va["gender_female_share"] == pytest.approx(3.0 / 6.0)
    assert va["educ_ba_plus_share"] == pytest.approx(3.0 / 6.0)
    # Ages in 2020: 40 (w=1), 50 (w=3), 30 (w=2) -> (40 + 150 + 60) / 6 = 250/6
    assert va["mean_age"] == pytest.approx(250.0 / 6.0)

    # Check county x year rows (51059 in 2020; 06037 and 06073 in 2024)
    assert sorted(cty_fea["county_fips_2022"].tolist()) == ["06037", "06073", "51059"]
    fx = cty_fea.loc[cty_fea["county_fips_2022"] == "51059"].iloc[0]
    assert fx["weighted_n"] == pytest.approx(4.0)
    assert fx["vv_turnout_rate"] == pytest.approx(1.0 / 4.0)


def test_ces_annual_wave_csv_streaming(tmp_path: Path) -> None:
    csv_path = tmp_path / "CES24_Common.csv"
    csv_df = pd.DataFrame(
        {
            "inputstate": [51, 51, 6],
            "countyfips": ["51059", "51059", "06037"],
            "commonweight": [1.5, 0.5, 2.0],
            "CC24_401": [5, 1, 5],  # 5 = definitely voted
            "CC24_403": [1, None, 3],  # 1 = ED in-person, 3 = mail
            "pid3": [1, 2, 3],
            "gender4": [2, 1, 2],
            "educ": [5, 2, 6],
            "birthyr": [1984, 1974, 1994],
        }
    )
    csv_df.to_csv(csv_path, index=False)

    st_df, cty_df, diag = survey_ces_stream.clean_ces_stream([(csv_path, 2024)], chunksize=2)
    assert diag["formats_streamed"] == ["csv"]
    assert diag["weight_cols_used"] == ["commonweight"]
    va = st_df.loc[st_df["State_Abbr"] == "VA"].iloc[0]
    assert int(va["Year"]) == 2024
    assert va["self_turnout_rate"] == pytest.approx(1.5 / 2.0)
    assert va["mode_in_person_ed_share"] == pytest.approx(1.0)
    ca = cty_df.loc[cty_df["county_fips_2022"] == "06037"].iloc[0]
    assert ca["mode_mail_absentee_share"] == pytest.approx(1.0)


def test_ces_dataverse_throttle_rejection_pacing_shred_and_offline_reuse(tmp_path: Path) -> None:
    # 1. Reject application/xhtml+xml throttle pages cleanly
    def _throttle_handler(request: httpx.Request) -> httpx.Response:
        if "datafile" in str(request.url):
            return httpx.Response(
                200,
                headers={"Content-Type": "application/xhtml+xml; charset=UTF-8"},
                content=(
                    b'<?xml version="1.0"?><html xmlns="http://www.w3.org/1999/xhtml">'
                    b"<body>Too Many Requests</body></html>"
                ),
            )
        return httpx.Response(
            200,
            json={
                "data": {
                    "latestVersion": {
                        "files": [
                            {
                                "dataFile": {
                                    "id": 12345,
                                    "filename": "cumulative_2006-2025.feather",
                                    "filesize": 144_000_000,
                                }
                            }
                        ]
                    }
                }
            },
        )

    sleeps_throttle: list[float] = []
    with pytest.raises(ValueError, match="XHTML/HTML throttle"):
        survey_ces_stream.download_ces_stream(
            data_dir=tmp_path / "throttled",
            sleep_seconds=1.5,
            sleeper=sleeps_throttle.append,
            transport=httpx.MockTransport(_throttle_handler),
            min_free_gib=0.001,
        )
    assert sleeps_throttle == [1.5]
    # No leftover partial/corrupt raw file after throttle failure
    raw_dir_t = paths_for(
        tmp_path / "throttled", tier="C", subdir=survey_ces_stream.CONNECTOR_SUBDIR
    ).raw_dir
    assert not any(raw_dir_t.glob("*")) if raw_dir_t.exists() else True

    # 1b. Reject HTTP 206 Partial Content on full Dataverse downloads
    def _partial_206_handler(request: httpx.Request) -> httpx.Response:
        if "datafile" in str(request.url):
            return httpx.Response(
                206,
                headers={"Content-Type": "application/octet-stream"},
                content=b"ARROW1partial",
            )
        return _throttle_handler(request)

    with pytest.raises(ValueError, match="Expected HTTP 200.*HTTP 206"):
        survey_ces_stream.download_ces_stream(
            data_dir=tmp_path / "partial206",
            sleep_seconds=0.0,
            transport=httpx.MockTransport(_partial_206_handler),
            min_free_gib=0.001,
        )

    # 2. Disk headroom check fails closed BEFORE attempting download
    with pytest.raises(RuntimeError, match="Disk headroom floor breached"):
        survey_ces_stream.download_ces_stream(
            data_dir=tmp_path / "nospace",
            transport=httpx.MockTransport(_throttle_handler),
            min_free_gib=1e9,
        )

    # 3. End-to-end Dataverse Feather stream -> Parquet + receipt -> raw shred -> offline reuse
    buf = io.BytesIO()
    pf.write_feather(_sample_ces_df(), buf)
    feather_bytes = buf.getvalue()

    def _ok_handler(request: httpx.Request) -> httpx.Response:
        if "datasets/:persistentId" in str(request.url):
            return httpx.Response(
                200,
                json={
                    "data": {
                        "latestVersion": {
                            "files": [
                                {
                                    "dataFile": {
                                        "id": 99999,
                                        "filename": "cumulative_2006-2025.feather",
                                        "filesize": len(feather_bytes),
                                    }
                                }
                            ]
                        }
                    }
                },
            )
        if "/api/access/datafile/99999" in str(request.url):
            return httpx.Response(
                200,
                headers={"Content-Type": "application/octet-stream"},
                content=feather_bytes,
            )
        return httpx.Response(404)

    sleeps_ok: list[float] = []
    data_dir = tmp_path / "ces_live_mock"
    outputs = survey_ces_stream.run_ces_stream(
        data_dir=data_dir,
        sleep_seconds=1.5,
        sleeper=sleeps_ok.append,
        transport=httpx.MockTransport(_ok_handler),
        shred_raw=True,
        shred_min_bytes=1,  # Trigger shredding on small synthetic feather
        min_free_gib=0.001,
    )
    assert sleeps_ok == [1.5]
    assert outputs["state"].is_file() and outputs["county"].is_file()

    # Transient raw feather was shredded immediately after receipt verification!
    paths = paths_for(data_dir, tier="C", subdir=survey_ces_stream.CONNECTOR_SUBDIR)
    assert not (paths.raw_dir / "cumulative_2006-2025.feather").exists()

    # Receipts preserve raw_sha256 even after shredding
    st_rec = verify_parquet_receipt(outputs["state"])
    cty_rec = verify_parquet_receipt(outputs["county"])
    assert "cumulative_2006-2025.feather" in st_rec["raw_sha256"]
    assert len(st_rec["raw_sha256"]["cumulative_2006-2025.feather"]) == 64
    assert cty_rec["row_count"] == 3

    # offline=True succeeds cleanly with zero network requests by reusing receipt-backed Parquets!
    reused = survey_ces_stream.run_ces_stream(
        data_dir=data_dir,
        offline=True,
        min_free_gib=0.001,
    )
    assert reused == outputs

    # Tampered Parquet fails closed under offline=True
    outputs["state"].write_bytes(b"corrupted_parquet_bytes")
    with pytest.raises(ValueError, match="SHA-256 mismatch"):
        survey_ces_stream.run_ces_stream(
            data_dir=data_dir,
            offline=True,
            min_free_gib=0.001,
        )
