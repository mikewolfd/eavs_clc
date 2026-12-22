"""Offline unit tests for Wave 2 equity API connectors and HUD/CD118-CD119 crosswalks."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import httpx
import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

from companions.common import verify_parquet_receipt
from companions.crosswalks import cd_sld_manski, hud_zip
from companions.equity_api import (
    census_mobility_bb,
    census_s1810,
    cps_disability,
    ipums_crosscheck,
)
from companions.odcs import (
    assert_odcs_arrow_parity,
    build_odcs_contract,
    build_odcs_contract_from_parquet,
)

REPO_ROOT = Path(__file__).resolve().parents[1]

OWNED_COMPANION_MODULES = (
    census_s1810,
    census_mobility_bb,
    cps_disability,
    ipums_crosscheck,
    hud_zip,
    cd_sld_manski,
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


def test_module_metadata_and_no_hardcoded_local_paths() -> None:
    """Every Wave 2 W2-D module exposes mandatory metadata and zero hardcoded local paths."""
    expected_tiers = {
        census_s1810: "B",
        census_mobility_bb: "B",
        cps_disability: "B",
        ipums_crosscheck: "C",
        hud_zip: "B",
        cd_sld_manski: "A",
    }
    for mod in OWNED_COMPANION_MODULES:
        assert isinstance(mod.CONNECTOR_NAME, str) and mod.CONNECTOR_NAME
        assert mod.CONNECTOR_TIER == expected_tiers[mod]
        assert mod.ENTITY_GRAIN == "voter_aggregate"
        assert isinstance(mod.DATASET_SPECS, dict) and len(mod.DATASET_SPECS) >= 1

    owned_files = [
        REPO_ROOT / "companions" / "equity_api" / "census_s1810.py",
        REPO_ROOT / "companions" / "equity_api" / "census_mobility_bb.py",
        REPO_ROOT / "companions" / "equity_api" / "cps_disability.py",
        REPO_ROOT / "companions" / "equity_api" / "ipums_crosscheck.py",
        REPO_ROOT / "companions" / "crosswalks" / "hud_zip.py",
        REPO_ROOT / "companions" / "crosswalks" / "cd_sld_manski.py",
        Path(__file__),
    ]
    forbidden_tokens = ("/Users" + "/", ".gem" + "ini")
    for fpath in owned_files:
        text = fpath.read_text(encoding="utf-8")
        for token in forbidden_tokens:
            assert token not in text, f"Forbidden hardcoded path token {token!r} in {fpath.name}"


# ---------------------------------------------------------------------------
# 1. Census ACS5 S1810 Disability
# ---------------------------------------------------------------------------


def test_census_s1810_sentinel_masking_shares_secret_safety_and_odcs(tmp_path: Path) -> None:
    fake_secret = "CENSUS_TEST_SECRET_8821"
    seen_urls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_urls.append(str(request.url))
        assert request.url.params.get("key") == fake_secret
        assert request.url.path == "/data/2024/acs/acs5/subject"
        get_vars = request.url.params["get"].split(",")
        header = [*get_vars, "state", "county"]

        vals_ct: dict[str, str] = {
            "NAME": "Capitol Planning Region, Connecticut",
            "S1810_C01_001E": "10000",
            "S1810_C02_001E": "1250",
            "S1810_C03_001E": "12.5",
            "S1810_C01_015E": "2000",
            "S1810_C02_015E": "100",
            "S1810_C01_016E": "4000",
            "S1810_C02_016E": "400",
            "S1810_C01_017E": "1200",
            "S1810_C02_017E": "300",
            "S1810_C01_018E": "800",
            "S1810_C02_018E": "400",
            "S1810_C01_019E": "10000",
            "S1810_C02_019E": "320",
            "S1810_C02_023E": "100",
            "S1810_C02_026E": "200",
            "S1810_C01_029E": "10000",
            "S1810_C02_029E": "210",
            "S1810_C02_033E": "80",
            "S1810_C02_036E": "120",
            "S1810_C01_039E": "9500",
            "S1810_C02_039E": "450",
            "S1810_C02_041E": "250",
            "S1810_C02_044E": "150",
            "S1810_C01_047E": "9500",
            "S1810_C02_047E": "610",
            "S1810_C02_049E": "200",
            "S1810_C02_052E": "400",
            "S1810_C01_055E": "9500",
            "S1810_C02_055E": "260",
            "S1810_C02_057E": "80",
            "S1810_C02_060E": "160",
            "S1810_C01_063E": "8000",
            "S1810_C02_063E": "480",
            "S1810_C02_064E": "180",
            "S1810_C02_067E": "300",
            "state": "09",
            "county": "110",
        }
        # County with Census sentinels (-666666666, -888888888, -999999999)
        vals_sentinel = dict(vals_ct)
        vals_sentinel.update(
            {
                "NAME": "Kalawao County, Hawaii",
                "S1810_C01_001E": "80",
                "S1810_C02_001E": "-666666666",
                "S1810_C03_001E": "-888888888",
                "S1810_C02_023E": "-999999999",
                "state": "15",
                "county": "005",
            }
        )
        rows = [
            header,
            [vals_ct[col] for col in header],
            [vals_sentinel[col] for col in header],
        ]
        return httpx.Response(200, json=rows)

    transport = httpx.MockTransport(handler)
    res = census_s1810.run_census_s1810(
        tmp_path,
        year=2024,
        api_key=fake_secret,
        transport=transport,
    )
    assert len(seen_urls) == 1
    receipt = verify_parquet_receipt(res["parquet"])
    receipt_text = res["receipt"].read_text(encoding="utf-8")
    assert fake_secret not in receipt_text
    assert all("key=" not in u.lower() for u in receipt["source_urls"])

    df = pd.read_parquet(res["parquet"])
    assert list(df["county_fips_2022"]) == ["09110", "15005"]
    assert list(df["State_Abbr"]) == ["CT", "HI"]

    ct = df.loc[df["county_fips_2022"] == "09110"].iloc[0]
    assert ct["adult_18plus_pop"] == pytest.approx(8000.0)
    assert ct["adult_18plus_disability_pop"] == pytest.approx(1200.0)
    assert ct["adult_18plus_disability_share"] == pytest.approx(0.15)
    assert ct["senior_65plus_disability_share"] == pytest.approx(700.0 / 2000.0)
    assert ct["hearing_difficulty_18plus"] == pytest.approx(300.0)
    assert ct["hearing_difficulty_18plus_share"] == pytest.approx(300.0 / 8000.0)
    assert ct["independent_living_difficulty_18plus_share"] == pytest.approx(480.0 / 8000.0)

    hi = df.loc[df["county_fips_2022"] == "15005"].iloc[0]
    assert pd.isna(hi["disability_pop_total"])
    assert pd.isna(hi["disability_share_census_pct"])
    assert pd.isna(hi["hearing_difficulty_18plus"])

    _assert_parquet_odcs_parity(
        res["parquet"], census_s1810.S1810_SCHEMA, "census_s1810", census_s1810
    )

    # Verify HTTP error redacts key
    def err_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, text="server error", request=request)

    with pytest.raises(RuntimeError) as exc_info:
        census_s1810.fetch_census_s1810(
            year=2024,
            api_key=fake_secret,
            transport=httpx.MockTransport(err_handler),
        )
    assert fake_secret not in str(exc_info.value)


# ---------------------------------------------------------------------------
# 2. Census ACS5 Mobility, Broadband, and Language/LEP
# ---------------------------------------------------------------------------


def test_census_mobility_bb_forbids_b16001_and_fails_closed_on_all_null(tmp_path: Path) -> None:
    # Static B16001 ban
    with pytest.raises(ValueError, match="B16001"):
        census_mobility_bb.validate_acs5_variables(["B07001_001E", "B16001_001E"])

    with pytest.raises(ValueError, match="B16001"):
        census_mobility_bb.fetch_census_mobility_bb(
            year=2024,
            api_key="DUMMY_KEY",
            variables=["B16001_001E"],
            transport=httpx.MockTransport(lambda req: httpx.Response(200, json=[])),
        )

    # Runtime 100%-null fail-closed guard (simulating silent HTTP 200 null)
    def all_null_handler(request: httpx.Request) -> httpx.Response:
        cols = [*request.url.params["get"].split(","), "state", "county"]
        row1 = ["District of Columbia", *[None for _ in cols[1:-2]], "11", "001"]
        row2 = ["Capitol Planning Region, CT", *[None for _ in cols[1:-2]], "09", "110"]
        return httpx.Response(200, json=[cols, row1, row2])

    with pytest.raises(ValueError, match="silent-null guard failed"):
        census_mobility_bb.fetch_census_mobility_bb(
            year=2024,
            api_key="DUMMY_KEY",
            variables=["C16001_001E", "C16001_005E"],
            transport=httpx.MockTransport(all_null_handler),
        )


def test_census_mobility_bb_end_to_end_and_odcs(tmp_path: Path) -> None:
    fake_secret = "CENSUS_MOB_SECRET_4412"
    batch_count = 0

    dc_vals: dict[str, str] = {
        "NAME": "District of Columbia, District of Columbia",
        "B07001_001E": "10000",
        "B07001_017E": "8000",
        "B07001_033E": "1000",
        "B07001_049E": "300",
        "B07001_065E": "500",
        "B07001_081E": "200",
        "B07201_001E": "10000",
        "B07201_002E": "8000",
        "B07201_003E": "1800",
        "B07201_004E": "1100",
        "B07201_007E": "500",
        "B07201_010E": "100",
        "B07201_013E": "100",
        "B07201_014E": "200",
        "B28002_001E": "5000",
        "B28002_002E": "4500",
        "B28002_003E": "20",
        "B28002_004E": "4480",
        "B28002_005E": "4000",
        "B28002_006E": "400",
        "B28002_007E": "3800",
        "B28002_009E": "150",
        "B28002_012E": "100",
        "B28002_013E": "400",
        "C16001_001E": "9500",
        "C16001_002E": "7500",
        "C16001_005E": "400",
        "C16001_008E": "50",
        "C16001_011E": "10",
        "C16001_014E": "20",
        "C16001_017E": "30",
        "C16001_020E": "40",
        "C16001_023E": "100",
        "C16001_026E": "60",
        "C16001_029E": "30",
        "C16001_032E": "20",
        "C16001_035E": "25",
        "C16001_038E": "15",
        "B16004_024E": "6000",
        "B16004_025E": "4800",
        "B16004_026E": "700",
        "B16004_027E": "400",
        "B16004_031E": "200",
        "B16004_032E": "150",
        "B16004_036E": "200",
        "B16004_037E": "100",
        "B16004_041E": "100",
        "B16004_042E": "80",
        "B16004_046E": "2000",
        "B16004_047E": "1700",
        "B16004_048E": "150",
        "B16004_049E": "50",
        "B16004_053E": "50",
        "B16004_054E": "30",
        "B16004_058E": "70",
        "B16004_059E": "20",
        "B16004_063E": "30",
        "B16004_064E": "20",
        "B16002_001E": "5000",
        "B16002_002E": "4000",
        "B16002_004E": "120",
        "B16002_007E": "10",
        "B16002_010E": "5",
        "B16002_013E": "5",
        "B16002_016E": "10",
        "B16002_019E": "10",
        "B16002_022E": "30",
        "B16002_025E": "15",
        "B16002_028E": "5",
        "B16002_031E": "10",
        "B16002_034E": "10",
        "B16002_037E": "20",
        "state": "11",
        "county": "001",
    }

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal batch_count
        batch_count += 1
        assert request.url.params.get("key") == fake_secret
        assert "B16001" not in request.url.params["get"]
        cols = [*request.url.params["get"].split(","), "state", "county"]
        assert len(cols) <= 48
        return httpx.Response(200, json=[cols, [dc_vals[c] for c in cols]])

    res = census_mobility_bb.run_census_mobility_bb(
        tmp_path,
        year=2024,
        api_key=fake_secret,
        transport=httpx.MockTransport(handler),
    )
    assert batch_count == 2
    receipt = verify_parquet_receipt(res["parquet"])
    assert fake_secret not in res["receipt"].read_text(encoding="utf-8")
    assert all("key=" not in u.lower() for u in receipt["source_urls"])

    df = pd.read_parquet(res["parquet"])
    row = df.iloc[0]
    assert row["county_fips_2022"] == "11001"
    assert row["State_Abbr"] == "DC"
    assert row["moved_any_1yr"] == pytest.approx(2000.0)
    assert row["mobility_rate_1yr"] == pytest.approx(0.20)
    assert row["intercounty_mobility_rate"] == pytest.approx(0.10)
    assert row["broadband_any_share"] == pytest.approx(4480.0 / 5000.0)
    assert row["cellular_only_share"] == pytest.approx(400.0 / 5000.0)
    assert row["no_internet_share"] == pytest.approx(400.0 / 5000.0)
    assert row["lep_pop_5plus"] == pytest.approx(800.0)
    assert row["lep_share_5plus"] == pytest.approx(800.0 / 9500.0)
    assert row["adult_18plus_lang_pop"] == pytest.approx(8000.0)
    assert row["adult_18plus_lep_spanish"] == pytest.approx(400.0)
    assert row["adult_18plus_lep_asian_pi"] == pytest.approx(150.0)
    assert row["adult_18plus_lep_pop"] == pytest.approx(650.0)
    assert row["hh_lep_isolated_total"] == pytest.approx(250.0)
    assert row["hh_lep_isolated_share"] == pytest.approx(0.05)

    _assert_parquet_odcs_parity(
        res["parquet"],
        census_mobility_bb.MOBILITY_BB_LEP_SCHEMA,
        "census_mobility_bb",
        census_mobility_bb,
    )


# ---------------------------------------------------------------------------
# 3. Census CPS Voting 2008-2024 (4 Drift Rules + Hur & Achen Raking)
# ---------------------------------------------------------------------------


def test_cps_disability_all_four_drift_rules_raking_and_odcs(tmp_path: Path) -> None:
    fake_secret = "CENSUS_CPS_SECRET_3319"
    requests_by_year: dict[int, list[str]] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.params.get("key") == fake_secret
        yr = int(request.url.path.split("/")[2])
        req_vars = request.url.params["get"].split(",")
        requests_by_year[yr] = req_vars

        # Rule 1: 2024 geo rename
        if yr >= 2024:
            assert "STATE" in req_vars and "COUNTY" in req_vars
            assert (
                "GESTFIPS" not in req_vars and "GTCO" not in req_vars and "GTCBSA" not in req_vars
            )
        else:
            assert "GESTFIPS" in req_vars and "GTCO" in req_vars
            assert "STATE" not in req_vars and "COUNTY" not in req_vars

        # Rule 2: 2008 disability gate
        if yr == 2008:
            assert "PRDISFLG" not in req_vars
            assert not any(v.startswith("PEDIS") for v in req_vars)
        else:
            assert "PRDISFLG" in req_vars and "PEDISEAR" in req_vars

        header = [*req_vars, "state"]
        geo_st = "STATE" if yr >= 2024 else "GESTFIPS"
        geo_co = "COUNTY" if yr >= 2024 else "GTCO"

        def make_row(**kw: Any) -> list[str]:
            base = {
                geo_st: "11",
                geo_co: "1",  # unpadded -> must zfill(3) to 11001!
                "PWSSWGT": "100.0",
                "PRTAGE": "35",
                "PRCITSHP": "1",
                "PES1": "1",
                "PES2": "-1",
                "PES3": "-1",
                "PES4": "-1",
                "PES5": "1",
                "PES6": "1",
                "PRDISFLG": "2",
                "PEDISEAR": "2",
                "PEDISEYE": "2",
                "PEDISREM": "2",
                "PEDISPHY": "2",
                "PEDISDRS": "2",
                "PEDISOUT": "2",
                "state": "11",
            }
            base.update({k: str(v) for k, v in kw.items()})
            return [base[c] for c in header]

        if yr == 2008:
            rows = [
                make_row(PWSSWGT="600", PES1="1", PES5="1", PES6="1"),
                make_row(PWSSWGT="400", PES1="2", PES2="1", PES4="1"),  # illness=1 in 2008
                make_row(PWSSWGT="100", PRTAGE="16", PES1="-1"),  # youth excluded
                make_row(PWSSWGT="100", PRCITSHP="5", PES1="-1"),  # noncitizen excluded
            ]
        elif yr == 2020:
            # 2020 COVID recode: PES4=4 illness, PES4=3 COVID, PES4=1 out of town!
            # PES3=5 is COVID, PES3=6 is English difficulty!
            rows = [
                make_row(PWSSWGT="600", PES1="1", PES5="2", PES6="2", PRDISFLG="2"),
                make_row(
                    PWSSWGT="100",
                    PES1="2",
                    PES2="1",
                    PES4="4",  # illness/disability in 2020!
                    PRDISFLG="1",
                    PEDISPHY="1",
                ),
                make_row(
                    PWSSWGT="100",
                    PES1="2",
                    PES2="1",
                    PES4="3",  # COVID in 2020!
                    PRDISFLG="1",
                    PEDISPHY="1",
                ),
                make_row(
                    PWSSWGT="100",
                    PES1="2",
                    PES2="1",
                    PES4="1",  # out-of-town in 2020 (must NOT count as illness!)
                    PRDISFLG="2",
                ),
                make_row(
                    PWSSWGT="100",
                    PES1="2",
                    PES2="2",
                    PES3="5",  # COVID not registered in 2020
                    PRDISFLG="2",
                ),
                make_row(
                    PWSSWGT="100",
                    PES1="2",
                    PES2="2",
                    PES3="6",  # English difficulty in 2020
                    PRDISFLG="2",
                ),
            ]
        else:
            # 2024: exact Hur-Achen raking math fixture!
            # Disabled (weight 250): 150 voted (60%), 100 did not vote -> raw_dis = 0.60
            # Non-disabled (weight 750): 600 voted (80%), 150 did not vote -> raw_nondis = 0.80
            # Total valid (weight 1000): 750 voted -> raw_turnout_valid_resp = 0.75
            # Plus 1 non-respondent (PES1=-9, w=250) -> census_coded = 750/1250 = 0.60
            rows = [
                make_row(PWSSWGT="150", PES1="1", PES5="2", PES6="2", PRDISFLG="1", PEDISEAR="1"),
                make_row(
                    PWSSWGT="100",
                    PES1="2",
                    PES2="1",
                    PES4="1",  # illness=1 in 2024
                    PRDISFLG="1",
                    PEDISEAR="1",
                ),
                make_row(PWSSWGT="600", PES1="1", PES5="1", PES6="1", PRDISFLG="2"),
                make_row(
                    PWSSWGT="150",
                    PES1="2",
                    PES2="2",
                    PES3="5",  # English difficulty=5 in 2024
                    PRDISFLG="2",
                ),
                make_row(PWSSWGT="250", PES1="-9", COUNTY="0", PRDISFLG="2"),  # unid county
            ]
        return httpx.Response(200, json=[header, *rows])

    vep_bench = pd.DataFrame(
        [
            # Simulates live UF VEP 2008 CT/MS/TX where vep_turnout_rate is null but
            # highest_office_votes and vep are populated (580 / 1000 == 0.58).
            {
                "Year": 2008,
                "State_Abbr": "DC",
                "vep_turnout_rate": np.nan,
                "highest_office_votes": 580,
                "vep": 1000,
            },
            {
                "Year": 2020,
                "State_Abbr": "DC",
                "vep_turnout_rate": 0.64,
                "highest_office_votes": 640,
                "vep": 1000,
            },
            {
                "Year": 2024,
                "State_Abbr": "DC",
                "vep_turnout_rate": 0.60,
                "highest_office_votes": 600,
                "vep": 1000,
            },
        ]
    )

    res = cps_disability.run_cps_disability(
        tmp_path,
        years=(2008, 2020, 2024),
        api_key=fake_secret,
        vep_df=vep_bench,
        transport=httpx.MockTransport(handler),
    )

    receipt = verify_parquet_receipt(res["state_parquet"])
    assert fake_secret not in res["state_receipt"].read_text(encoding="utf-8")
    assert all("key=" not in u.lower() for u in receipt["source_urls"])

    st_df = pd.read_parquet(res["state_parquet"])
    assert list(st_df["Year"]) == [2008, 2020, 2024]

    # 2008 checks
    r08 = st_df.loc[st_df["Year"] == 2008].iloc[0]
    assert bool(r08["disability_module_available"]) is False
    assert bool(r08["covid_recode_2020"]) is False
    assert r08["geo_schema_vintage"] == "GESTFIPS_GTCO_PRE2024"
    assert pd.isna(r08["raw_disability_turnout_rate"])
    assert r08["nonvote_illness_disability_share"] == pytest.approx(1.0)
    assert pd.isna(r08["nonvote_covid_share"])
    assert r08["raked_turnout_rate"] == pytest.approx(0.58)

    # 2020 COVID recode checks
    r20 = st_df.loc[st_df["Year"] == 2020].iloc[0]
    assert bool(r20["covid_recode_2020"]) is True
    assert bool(r20["disability_module_available"]) is True
    # PES4 valid weights = 300 (100 illness[code 4], 100 covid[code 3], 100 out-of-town[code 1])
    assert r20["nonvote_illness_disability_share"] == pytest.approx(1.0 / 3.0)
    assert r20["nonvote_covid_share"] == pytest.approx(1.0 / 3.0)
    # PES3 valid weights = 200 (100 covid[code 5], 100 english[code 6])
    assert r20["nonreg_covid_share"] == pytest.approx(0.5)
    assert r20["nonreg_english_difficulty_share"] == pytest.approx(0.5)

    # 2024 Hur & Achen (2013) raking exact math checks
    r24 = st_df.loc[st_df["Year"] == 2024].iloc[0]
    assert r24["geo_schema_vintage"] == "STATE_COUNTY_2024"
    assert bool(r24["covid_recode_2020"]) is False
    assert r24["raw_turnout_valid_resp"] == pytest.approx(0.75)
    assert r24["raw_turnout_census_coded"] == pytest.approx(750.0 / 1250.0)
    assert r24["raking_voter_factor"] == pytest.approx(0.60 / 0.75)
    assert r24["raking_nonvoter_factor"] == pytest.approx(0.40 / 0.25)
    assert r24["raked_turnout_rate"] == pytest.approx(0.60)
    assert r24["turnout_overreport_gap"] == pytest.approx(0.15)
    expected_raked_dis = (0.80 * 0.60) / (0.80 * 0.60 + 1.60 * 0.40)
    expected_raked_nondis = (0.80 * 0.80) / (0.80 * 0.80 + 1.60 * 0.20)
    assert r24["raked_disability_turnout_rate"] == pytest.approx(expected_raked_dis)
    assert r24["raked_nondisability_turnout_rate"] == pytest.approx(expected_raked_nondis)
    assert r24["raked_disability_turnout_gap"] == pytest.approx(
        expected_raked_dis - expected_raked_nondis
    )
    assert r24["raked_hearing_turnout_rate"] == pytest.approx(expected_raked_dis)
    assert r24["nonreg_english_difficulty_share"] == pytest.approx(1.0)
    assert pd.isna(r24["nonvote_covid_share"])

    # Identified-county subset zero-padded COUNTY="1" -> "11001" and excluded COUNTY="0"
    co_df = pd.read_parquet(res["county_parquet"])
    co24 = co_df.loc[co_df["Year"] == 2024].iloc[0]
    assert co24["county_fips_2022"] == "11001"
    assert co24["unweighted_cvap_n"] == 4  # 5th row had COUNTY="0" -> excluded from county subset

    _assert_parquet_odcs_parity(
        res["state_parquet"], cps_disability.CPS_STATE_SCHEMA, "cps_voting_state", cps_disability
    )
    _assert_parquet_odcs_parity(
        res["county_parquet"], cps_disability.CPS_COUNTY_SCHEMA, "cps_voting_county", cps_disability
    )


# ---------------------------------------------------------------------------
# 4. IPUMS v2 Client & Aggregate-Only Cross-Check
# ---------------------------------------------------------------------------


def test_ipums_raw_auth_header_catalog_extract_poll_and_crosscheck(tmp_path: Path) -> None:
    fake_ipums_key = "IPUMS_RAW_TOKEN_7721"

    # Reject accidental Bearer prefix
    with pytest.raises(ValueError, match="WITHOUT 'Bearer '"):
        ipums_crosscheck.build_ipums_headers(f"Bearer {fake_ipums_key}")

    poll_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal poll_calls
        # Must use RAW Authorization header (NO Bearer prefix!)
        assert request.headers.get("Authorization") == fake_ipums_key
        path = request.url.path
        page = request.url.params.get("pageNumber", "1")
        if path == "/metadata/cps/samples" and page == "1":
            return httpx.Response(
                200,
                json={
                    "data": [
                        {"name": "cps2012_11s", "description": "CPS Nov 2012"},
                        {"name": "cps2014_11s", "description": "CPS Nov 2014"},
                    ],
                    "links": {
                        "nextPage": "https://api.ipums.org/metadata/cps/samples?version=2&pageNumber=2&pageSize=500"
                    },
                },
            )
        if path == "/metadata/cps/samples" and page == "2":
            return httpx.Response(
                200,
                json={
                    "data": [
                        {"name": "cps2024_11s", "description": "CPS Nov 2024"},
                        {"name": "cps2026_11s", "description": "CPS Nov 2026"},
                    ],
                    "links": {},
                },
            )
        if path == "/metadata/nhgis/datasets":
            return httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "name": "2020_PL94171",
                            "group": "2020 Census",
                            "description": "PL 94-171 Redistricting",
                        },
                        {
                            "name": "2020_DHCa",
                            "group": "2020 Census",
                            "description": "DHC File A",
                        },
                    ],
                    "links": {},
                },
            )
        if path == "/extracts" and request.method == "POST":
            return httpx.Response(200, json={"number": 42, "status": "queued"})
        if path == "/extracts/42" and request.method == "GET":
            poll_calls += 1
            status = "completed" if poll_calls >= 2 else "started"
            return httpx.Response(200, json={"number": 42, "status": status})
        return httpx.Response(404, json={"error": "not found"})

    transport = httpx.MockTransport(handler)

    # Extract submit + poll workflow
    defn = ipums_crosscheck.build_cps_extract_definition(samples=["cps2024_11s"])
    submitted = ipums_crosscheck.submit_ipums_extract(
        "cps", defn, api_key=fake_ipums_key, transport=transport
    )
    assert submitted["number"] == 42
    final = ipums_crosscheck.poll_ipums_extract(
        "cps", 42, api_key=fake_ipums_key, poll_interval=0.0, max_polls=5, transport=transport
    )
    assert final["status"] == "completed"
    assert poll_calls == 2

    # Local synthetic IPUMS CPS CSV with person IDs (must NEVER be persisted into external_dir)
    local_csv = tmp_path / "transient_ipums_cps.csv"
    pd.DataFrame(
        [
            {
                "YEAR": 2024,
                "STATEFIP": 11,
                "CPSIDP": 9990001,
                "SERIAL": 10,
                "PERNUM": 1,
                "AGE": 40,
                "CITIZEN": 1,
                "VOTED": 2,
                "DIFFANY": 2,
                "VOSUPPWT": 150.0,
            },
            {
                "YEAR": 2024,
                "STATEFIP": 11,
                "CPSIDP": 9990002,
                "SERIAL": 11,
                "PERNUM": 1,
                "AGE": 42,
                "CITIZEN": 1,
                "VOTED": 1,
                "DIFFANY": 2,
                "VOSUPPWT": 100.0,
            },
            {
                "YEAR": 2024,
                "STATEFIP": 11,
                "CPSIDP": 9990003,
                "SERIAL": 12,
                "PERNUM": 1,
                "AGE": 30,
                "CITIZEN": 1,
                "VOTED": 2,
                "DIFFANY": 1,
                "VOSUPPWT": 600.0,
            },
            {
                "YEAR": 2024,
                "STATEFIP": 11,
                "CPSIDP": 9990004,
                "SERIAL": 13,
                "PERNUM": 1,
                "AGE": 31,
                "CITIZEN": 1,
                "VOTED": 1,
                "DIFFANY": 1,
                "VOSUPPWT": 150.0,
            },
        ]
    ).to_csv(local_csv, index=False)

    census_agg = pd.DataFrame(
        [
            {
                "Year": 2024,
                "State_Abbr": "DC",
                "raw_turnout_valid_resp": 0.752,
                "raw_disability_turnout_rate": 0.598,
                "raw_disability_turnout_gap": -0.201,
            }
        ]
    )

    out_root = tmp_path / "data"
    res = ipums_crosscheck.run_ipums_crosscheck(
        out_root,
        api_key=fake_ipums_key,
        discover_catalog=True,
        ipums_microdata=local_csv,
        census_state_df=census_agg,
        transport=transport,
    )

    verify_parquet_receipt(res["catalog_parquet"])
    verify_parquet_receipt(res["crosscheck_parquet"])
    assert fake_ipums_key not in res["catalog_receipt"].read_text(encoding="utf-8")
    assert fake_ipums_key not in res["crosscheck_receipt"].read_text(encoding="utf-8")

    cat_df = pd.read_parquet(res["catalog_parquet"])
    assert {"cps2014_11s", "cps2024_11s", "cps2026_11s", "2020_PL94171", "2020_DHCa"}.issubset(
        set(cat_df["resource_name"].tolist())
    )

    xc_df = pd.read_parquet(res["crosscheck_parquet"])
    assert len(xc_df) == 1
    assert bool(xc_df.iloc[0]["crosscheck_pass"]) is True
    assert xc_df.iloc[0]["turnout_abs_diff"] == pytest.approx(0.002)
    assert "CPSIDP" not in xc_df.columns and "SERIAL" not in xc_df.columns

    # Ensure zero microdata CSVs leaked into external_dir
    ext_files = list((out_root / "external").rglob("*"))
    assert not any(p.suffix in {".csv", ".gz", ".dat"} for p in ext_files)

    _assert_parquet_odcs_parity(
        res["catalog_parquet"],
        ipums_crosscheck.IPUMS_CATALOG_SCHEMA,
        "ipums_catalog",
        ipums_crosscheck,
    )
    _assert_parquet_odcs_parity(
        res["crosscheck_parquet"],
        ipums_crosscheck.IPUMS_CROSSCHECK_SCHEMA,
        "ipums_cps_crosscheck",
        ipums_crosscheck,
    )


# ---------------------------------------------------------------------------
# 5. HUD USPS Crosswalks (2026 Q3, types 1/2/3/5/7, DC 1100, ZCTA3 & CD119)
# ---------------------------------------------------------------------------


def test_hud_zip_all_five_types_dc1100_zcta3_rollup_and_odcs(tmp_path: Path) -> None:
    fake_hud_token = "HUD_BEARER_SECRET_6610"

    payloads: dict[str, list[dict[str, Any]]] = {
        "1": [
            {
                "zip": "20001",
                "geoid": "11001004702",
                "city": "WASHINGTON",
                "state": "DC",
                "res_ratio": 1.0,
                "bus_ratio": 1.0,
                "oth_ratio": 1.0,
                "tot_ratio": 1.0,
            }
        ],
        "2": [
            {
                "zip": "20001",
                "geoid": "11001",
                "city": "WASHINGTON",
                "state": "DC",
                "res_ratio": 1.0,
                "bus_ratio": 1.0,
                "oth_ratio": 1.0,
                "tot_ratio": 1.0,
            },
            {
                "zip": "06103",
                "geoid": "09110",
                "city": "HARTFORD",
                "state": "CT",
                "res_ratio": 0.75,
                "bus_ratio": 0.80,
                "oth_ratio": 0.50,
                "tot_ratio": 0.75,
            },
            {
                "zip": "06103",
                "geoid": "09140",
                "city": "HARTFORD",
                "state": "CT",
                "res_ratio": 0.25,
                "bus_ratio": 0.20,
                "oth_ratio": 0.50,
                "tot_ratio": 0.25,
            },
            {
                "zip": "06105",
                "geoid": "09110",
                "city": "HARTFORD",
                "state": "CT",
                "res_ratio": 1.0,
                "bus_ratio": 1.0,
                "oth_ratio": 1.0,
                "tot_ratio": 1.0,
            },
        ],
        "3": [
            {
                "zip": "20001",
                "geoid": "47900",
                "city": "WASHINGTON",
                "state": "DC",
                "res_ratio": 1.0,
                "bus_ratio": 1.0,
                "oth_ratio": 1.0,
                "tot_ratio": 1.0,
            }
        ],
        "5": [
            {
                "zip": "20001",
                "geoid": "1100",  # DC emits 1100 in HUD type=5!
                "city": "WASHINGTON",
                "state": "DC",
                "res_ratio": 1.0,
                "bus_ratio": 1.0,
                "oth_ratio": 1.0,
                "tot_ratio": 1.0,
            },
            {
                "zip": "06103",
                "geoid": "0901",
                "city": "HARTFORD",
                "state": "CT",
                "res_ratio": 1.0,
                "bus_ratio": 1.0,
                "oth_ratio": 1.0,
                "tot_ratio": 1.0,
            },
            {
                "zip": "06105",
                "geoid": "0901",
                "city": "HARTFORD",
                "state": "CT",
                "res_ratio": 1.0,
                "bus_ratio": 1.0,
                "oth_ratio": 1.0,
                "tot_ratio": 1.0,
            },
        ],
        "7": [
            {
                "county": "11001",
                "geoid": "20001",  # HUD type=7 puts county in `county` and ZIP in `geoid`!
                "city": "WASHINGTON",
                "state": "DC",
                "res_ratio": 0.08,
                "bus_ratio": 0.07,
                "oth_ratio": 0.08,
                "tot_ratio": 0.08,
            }
        ],
    }

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers.get("Authorization") == f"Bearer {fake_hud_token}"
        assert request.url.params.get("year") == "2026"
        assert request.url.params.get("quarter") == "3"
        assert request.url.params.get("query") == "All"
        t = request.url.params["type"]
        return httpx.Response(200, json={"data": {"results": payloads[t]}})

    res = hud_zip.run_hud_zip_crosswalks(
        tmp_path,
        year=2026,
        quarter=3,
        types=(1, 2, 3, 5, 7),
        hud_api_token=fake_hud_token,
        transport=httpx.MockTransport(handler),
    )

    # Secret never appears in any receipt
    for k, path in res.items():
        if k.endswith("_receipt"):
            assert fake_hud_token not in path.read_text(encoding="utf-8")
        elif k.endswith("_parquet"):
            verify_parquet_receipt(path)

    # Check type=7 normalized (zip5=20001, zcta3=200, geoid=11001)
    c7 = pd.read_parquet(res["county_zip_parquet"])
    assert c7.iloc[0]["zip5"] == "20001"
    assert c7.iloc[0]["zcta3"] == "200"
    assert c7.iloc[0]["geoid"] == "11001"

    # Check zcta3_to_county rollup (061 -> 09110 gets 1.75/2.0=0.875, 09140 gets 0.25/2.0=0.125)
    z3 = pd.read_parquet(res["zcta3_to_county_parquet"])
    ct_z3 = z3.loc[z3["zcta3"] == "061"].set_index("county_fips_2022")
    assert ct_z3.loc["09110", "res_ratio"] == pytest.approx(0.875)
    assert ct_z3.loc["09140", "res_ratio"] == pytest.approx(0.125)
    assert bool(ct_z3.loc["09110", "is_primary_county"]) is True
    assert bool(ct_z3.loc["09140", "is_primary_county"]) is False
    assert ct_z3["res_ratio"].sum() == pytest.approx(1.0)
    assert set(z3["aggregation_weight_basis"].tolist()) == {"equal_zip_weight_fallback"}

    # Check weighted zcta3_to_county rollup (Mapping & DataFrame zip_weights + unmatched fallback)
    zip_co_df = pd.read_parquet(res["zip_county_parquet"])
    z3_weighted_map = hud_zip.build_zcta3_to_county(
        zip_co_df,
        zip_weights={"06103": 1000.0, "06105": 3000.0},
    )
    ct_w = z3_weighted_map.loc[z3_weighted_map["zcta3"] == "061"].set_index("county_fips_2022")
    assert ct_w.loc["09110", "res_ratio"] == pytest.approx(3750.0 / 4000.0)
    assert ct_w.loc["09140", "res_ratio"] == pytest.approx(250.0 / 4000.0)
    assert set(ct_w["aggregation_weight_basis"].tolist()) == {"external_zip_weights"}
    dc_w = z3_weighted_map.loc[z3_weighted_map["zcta3"] == "200"]
    assert dc_w.iloc[0]["aggregation_weight_basis"] == "equal_zip_weight_fallback"

    z3_weighted_df = hud_zip.build_zcta3_to_county(
        zip_co_df,
        zip_weights=pd.DataFrame({"zip5": ["06103", "06105"], "res_addresses": [1000.0, 3000.0]}),
        weight_basis="usps_residential_addresses",
    )
    ct_wdf = z3_weighted_df.loc[z3_weighted_df["zcta3"] == "061"].set_index("county_fips_2022")
    assert ct_wdf.loc["09110", "res_ratio"] == pytest.approx(0.9375)
    assert set(ct_wdf["aggregation_weight_basis"].tolist()) == {"usps_residential_addresses"}

    # Check unified zip_to_county_cd119 (DC 1100 preserved + 1198 Census code)
    uni = pd.read_parquet(res["zip_to_county_cd119_parquet"])
    dc_row = uni.loc[uni["zip5"] == "20001"].iloc[0]
    assert dc_row["county_fips_2022"] == "11001"
    assert dc_row["cd_geoid_119"] == "1100"
    assert dc_row["cd_geoid_119_census"] == "1198"
    assert bool(dc_row["is_single_county_zip"]) is True
    assert bool(dc_row["is_single_cd_zip"]) is True

    # Verify ODCS Arrow parity, year/CD119 concept tags, and dim_* FKs on ALL 7 HUD artifacts
    for tname in ("zip_tract", "zip_county", "zip_cbsa", "zip_cd119", "county_zip"):
        _assert_parquet_odcs_parity(
            res[f"{tname}_parquet"],
            hud_zip.HUD_CROSSWALK_SCHEMA,
            f"hud_{tname}",
            hud_zip,
        )
        assert hud_zip.DATASET_SPECS[f"hud_{tname}"].concept_tags["year"] == (
            "crosswalk-vintage-year"
        )
    _assert_parquet_odcs_parity(
        res["zcta3_to_county_parquet"],
        hud_zip.ZCTA3_COUNTY_SCHEMA,
        "zcta3_to_county",
        hud_zip,
    )
    _assert_parquet_odcs_parity(
        res["zip_to_county_cd119_parquet"],
        hud_zip.ZIP_COUNTY_CD119_SCHEMA,
        "zip_to_county_cd119",
        hud_zip,
    )
    z3_spec = hud_zip.DATASET_SPECS["zcta3_to_county"]
    assert z3_spec.concept_tags["year"] == "crosswalk-vintage-year"
    assert {(r.from_columns, r.to_dataset, r.to_columns) for r in z3_spec.relationships} == {
        (("county_fips_2022",), "dim_county_2022", ("county_fips_2022",)),
        (("State_Abbr",), "dim_state", ("State_Abbr",)),
    }
    uni_spec = hud_zip.DATASET_SPECS["zip_to_county_cd119"]
    assert uni_spec.concept_tags["year"] == "crosswalk-vintage-year"
    assert uni_spec.concept_tags["cd_geoid_119"] is None
    assert uni_spec.concept_tags["cd_geoid_119_census"] == "cd-119"
    assert {(r.from_columns, r.to_dataset, r.to_columns) for r in uni_spec.relationships} == {
        (("county_fips_2022",), "dim_county_2022", ("county_fips_2022",)),
        (("State_Abbr",), "dim_state", ("State_Abbr",)),
        (("cd_geoid_119_census",), "dim_cd_119", ("cd_geoid_119",)),
    }
    uni_contract = build_odcs_contract(hud_zip.ZIP_COUNTY_CD119_SCHEMA, uni_spec)
    props_by_name = {p["name"]: p for p in uni_contract["schema"][0]["properties"]}
    raw_cd_concepts = [
        cp["value"]
        for cp in props_by_name["cd_geoid_119"].get("customProperties", [])
        if cp.get("vendor") == "ddk" and cp.get("property") == "concept"
    ]
    canon_cd_concepts = [
        cp["value"]
        for cp in props_by_name["cd_geoid_119_census"].get("customProperties", [])
        if cp.get("vendor") == "ddk" and cp.get("property") == "concept"
    ]
    assert raw_cd_concepts == [], "Raw HUD cd_geoid_119 must NOT inherit cd-119 concept"
    assert canon_cd_concepts == ["urn:ddk:geography:concept:cd-119"]


# ---------------------------------------------------------------------------
# 6. Census rel2020 CD118/CD119, CT COUSUB Bridge, & Manski Bounds Engine
# ---------------------------------------------------------------------------


def test_cd_sld_rel2020_ct_town_bridge_and_odcs(tmp_path: Path) -> None:
    cd119_county_txt = "\ufeff" + "\n".join(
        [
            "|".join(
                [
                    "OID_CD119_20",
                    "GEOID_CD119_20",
                    "NAMELSAD_CD119_20",
                    "AREALAND_CD119_20",
                    "AREAWATER_CD119_20",
                    "MTFCC_CD119_20",
                    "FUNCSTAT_CD119_20",
                    "OID_COUNTY_20",
                    "GEOID_COUNTY_20",
                    "NAMELSAD_COUNTY_20",
                    "AREALAND_COUNTY_20",
                    "AREAWATER_COUNTY_20",
                    "MTFCC_COUNTY_20",
                    "CLASSFP_COUNTY_20",
                    "FUNCSTAT_COUNTY_20",
                    "AREALAND_PART",
                    "AREAWATER_PART",
                ]
            ),
            (
                "1|5600|Congressional District (at Large)|1000|10|G5200|N|"
                "10|56001|Albany County|1000|10|G4020|H1|A|1000|10"
            ),
            (
                "2|0901|Congressional District 1|200|10|G5200|N|"
                "20|09003|Hartford County|200|10|G4020|H4|N|200|10"
            ),
        ]
    )
    cd118_county_txt = cd119_county_txt.replace("CD119_20", "CD118_20")
    cd119_aiannh_txt = "\ufeff" + "\n".join(
        [
            "|".join(
                [
                    "OID_CD119_20",
                    "GEOID_CD119_20",
                    "NAMELSAD_CD119_20",
                    "AREALAND_CD119_20",
                    "AREAWATER_CD119_20",
                    "MTFCC_CD119_20",
                    "FUNCSTAT_CD119_20",
                    "OID_AIANNH_20",
                    "GEOID_AIANNH_20",
                    "NAMELSAD_AIANNH_20",
                    "AREALAND_AIANNH_20",
                    "AREAWATER_AIANNH_20",
                    "MTFCC_AIANNH_20",
                    "CLASSFP_AIANNH_20",
                    "FUNCSTAT_AIANNH_20",
                    "AREALAND_PART",
                    "AREAWATER_PART",
                ]
            ),
            "1|5600|Congressional District (at Large)|1000|10|G5200|N|||||||||700|5",
            (
                "1|5600|Congressional District (at Large)|1000|10|G5200|N|"
                "99|4610|Wind River Reservation|300|5|G2100|D1|A|300|5"
            ),
        ]
    )
    # Two real CT towns from eavs/assets/ct_town_planning_region_fips.csv:
    # 0900304300 (BERLIN TOWN) -> 09110 (Capitol Planning Region)
    # 0900308490 (BRISTOL TOWN) -> 09140 (Naugatuck Valley Planning Region)
    cd119_cousub_txt = "\ufeff" + "\n".join(
        [
            "|".join(
                [
                    "OID_CD119_20",
                    "GEOID_CD119_20",
                    "NAMELSAD_CD119_20",
                    "AREALAND_CD119_20",
                    "AREAWATER_CD119_20",
                    "MTFCC_CD119_20",
                    "FUNCSTAT_CD119_20",
                    "OID_COUSUB_20",
                    "GEOID_COUSUB_20",
                    "NAMELSAD_COUSUB_20",
                    "AREALAND_COUSUB_20",
                    "AREAWATER_COUSUB_20",
                    "MTFCC_COUSUB_20",
                    "CLASSFP_COUSUB_20",
                    "FUNCSTAT_COUSUB_20",
                    "AREALAND_PART",
                    "AREAWATER_PART",
                ]
            ),
            (
                "2|0901|Congressional District 1|200|10|G5200|N|"
                "31|0900304300|Berlin town|120|4|G4040|T1|A|120|4"
            ),
            (
                "2|0901|Congressional District 1|200|10|G5200|N|"
                "32|0900308490|Bristol town|80|6|G4040|T5|C|80|6"
            ),
        ]
    )

    body_map = {
        cd_sld_manski.CD119_COUNTY_URL: cd119_county_txt,
        cd_sld_manski.CD118_COUNTY_URL: cd118_county_txt,
        cd_sld_manski.CD119_AIANNH_URL: cd119_aiannh_txt,
        cd_sld_manski.CD119_COUSUB_URL: cd119_cousub_txt,
    }

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text=body_map[str(request.url)])

    res = cd_sld_manski.run_cd_sld_manski(
        tmp_path,
        transport=httpx.MockTransport(handler),
    )

    for k, path in res.items():
        if k.endswith("_parquet"):
            verify_parquet_receipt(path)

    ct_bridge = pd.read_parquet(res["cd119_ct_town_bridge_parquet"])
    assert list(ct_bridge["ct_town_fips"]) == ["0900304300", "0900308490"]
    assert list(ct_bridge["town_name"]) == ["BERLIN TOWN", "BRISTOL TOWN"]
    assert list(ct_bridge["county_fips_2020"]) == ["09003", "09003"]
    assert list(ct_bridge["county_fips_2022"]) == ["09110", "09140"]

    cd119_2022 = pd.read_parquet(res["cd119_county_2022_parquet"])
    ct_rows = cd119_2022.loc[cd119_2022["State_Abbr"] == "CT"]
    assert list(ct_rows["county_fips_2022"]) == ["09110", "09140"]
    assert ct_rows["via_ct_town_bridge"].all()

    aiannh = pd.read_parquet(res["cd119_aiannh_parquet"])
    assert len(aiannh) == 1  # blank non-tribal remainder excluded
    assert aiannh.iloc[0]["aiannh_geoid"] == "4610"

    _assert_parquet_odcs_parity(
        res["cd119_county_2020_parquet"],
        cd_sld_manski.CD_COUNTY_2020_SCHEMA,
        "cd119_county_2020",
        cd_sld_manski,
    )
    _assert_parquet_odcs_parity(
        res["cd118_county_2020_parquet"],
        cd_sld_manski.CD_COUNTY_2020_SCHEMA,
        "cd118_county_2020",
        cd_sld_manski,
    )
    _assert_parquet_odcs_parity(
        res["cd119_county_2022_parquet"],
        cd_sld_manski.CD_COUNTY_2022_SCHEMA,
        "cd119_county_2022",
        cd_sld_manski,
    )
    _assert_parquet_odcs_parity(
        res["cd119_ct_town_bridge_parquet"],
        cd_sld_manski.CT_CD119_TOWN_BRIDGE_SCHEMA,
        "cd119_ct_town_bridge",
        cd_sld_manski,
    )
    _assert_parquet_odcs_parity(
        res["cd119_aiannh_parquet"],
        cd_sld_manski.CD119_AIANNH_SCHEMA,
        "cd119_aiannh",
        cd_sld_manski,
    )


def test_manski_bounds_engine_exact_math_and_odcs(tmp_path: Path) -> None:
    crosswalk = pd.DataFrame(
        [
            # CD 0101: 100% unsplit county 01001
            {
                "cd_geoid_119": "0101",
                "county_fips_2022": "01001",
                "county_land_share_in_cd": 1.0,
                "arealand_part": 1000,
                "is_split_county": False,
            },
            # CD 0102: unsplit 01003 (200 voters) + split 01005 (w=0.4 of 1000 = 400)
            # exact_share = 200 / 600 = 1/3 < 0.50 -> requires_manski_bounds = True!
            {
                "cd_geoid_119": "0102",
                "county_fips_2022": "01003",
                "county_land_share_in_cd": 1.0,
                "arealand_part": 200,
                "is_split_county": False,
            },
            {
                "cd_geoid_119": "0102",
                "county_fips_2022": "01005",
                "county_land_share_in_cd": 0.4,
                "arealand_part": 400,
                "is_split_county": True,
            },
            # CD 0103: rest of split county 01005 (w=0.6) + high-rate split county 01007 (w=0.5)
            {
                "cd_geoid_119": "0103",
                "county_fips_2022": "01007",
                "county_land_share_in_cd": 0.5,
                "arealand_part": 500,
                "is_split_county": True,
            },
        ]
    )
    county_metrics = pd.DataFrame(
        [
            {"county_fips_2022": "01001", "rejected": 50.0, "cast": 500.0, "rate": 0.10},
            {"county_fips_2022": "01003", "rejected": 40.0, "cast": 200.0, "rate": 0.20},
            {"county_fips_2022": "01005", "rejected": 100.0, "cast": 1000.0, "rate": 0.10},
            {"county_fips_2022": "01007", "rejected": 800.0, "cast": 1000.0, "rate": 0.80},
        ]
    )

    # 1. Rate-from-counts mode (Duncan-Davis / Manski exact sharp bounds)
    res_rate = cd_sld_manski.aggregate_county_to_cd_manski(
        county_metrics,
        crosswalk,
        metric_col="rejected",
        denom_col="cast",
    ).set_index("cd_geoid")

    # CD 0101 (unsplit): exact point == lower == upper
    assert res_rate.loc["0101", "exact_share"] == pytest.approx(1.0)
    assert bool(res_rate.loc["0101", "has_split_counties"]) is False
    assert bool(res_rate.loc["0101", "requires_manski_bounds"]) is False
    assert res_rate.loc["0101", "cd_metric_lower"] == pytest.approx(0.10)
    assert res_rate.loc["0101", "cd_metric_weighted_est"] == pytest.approx(0.10)
    assert res_rate.loc["0101", "cd_metric_upper"] == pytest.approx(0.10)
    assert res_rate.loc["0101", "cd_metric_point_safe"] == pytest.approx(0.10)
    assert res_rate.loc["0101", "manski_bound_width"] == pytest.approx(0.0)

    # CD 0102 (exact_share = 200/600 = 1/3 < 0.50):
    # Split 01005: D=1000, D_part=400, Y=100 -> Y_min=max(0, 100-600)=0, Y_max=min(100, 400)=100
    assert res_rate.loc["0102", "exact_share"] == pytest.approx(1.0 / 3.0)
    assert bool(res_rate.loc["0102", "has_split_counties"]) is True
    assert bool(res_rate.loc["0102", "requires_manski_bounds"]) is True
    assert pd.isna(res_rate.loc["0102", "cd_metric_point_safe"])
    assert res_rate.loc["0102", "cd_metric_lower"] == pytest.approx(40.0 / 600.0)
    assert res_rate.loc["0102", "cd_metric_weighted_est"] == pytest.approx(80.0 / 600.0)
    assert res_rate.loc["0102", "cd_metric_upper"] == pytest.approx(140.0 / 600.0)

    # CD 0103 (split high-rate 01007: D=1000, D_part=500, Y=800 -> Y_min=300, Y_max=500)
    assert res_rate.loc["0103", "exact_share"] == pytest.approx(0.0)
    assert bool(res_rate.loc["0103", "requires_manski_bounds"]) is True
    assert res_rate.loc["0103", "cd_metric_lower"] == pytest.approx(0.60)
    assert res_rate.loc["0103", "cd_metric_weighted_est"] == pytest.approx(0.80)
    assert res_rate.loc["0103", "cd_metric_upper"] == pytest.approx(1.00)

    # 2. Bounded rate mode must match rate-from-counts identically when weighted by cast!
    res_bounded = cd_sld_manski.aggregate_county_to_cd_manski(
        county_metrics,
        crosswalk,
        metric_col="rate",
        weight_col="cast",
        mode="rate",
    ).set_index("cd_geoid")
    assert np.allclose(
        res_bounded["cd_metric_lower"].to_numpy("float64"),
        res_rate["cd_metric_lower"].to_numpy("float64"),
    )
    assert np.allclose(
        res_bounded["cd_metric_upper"].to_numpy("float64"),
        res_rate["cd_metric_upper"].to_numpy("float64"),
    )

    # 3. Extensive count mode
    res_cnt = cd_sld_manski.aggregate_county_to_cd_manski(
        county_metrics,
        crosswalk,
        metric_col="rejected",
        mode="count",
    ).set_index("cd_geoid")
    assert res_cnt.loc["0102", "cd_metric_lower"] == pytest.approx(40.0)
    assert res_cnt.loc["0102", "cd_metric_weighted_est"] == pytest.approx(80.0)
    assert res_cnt.loc["0102", "cd_metric_upper"] == pytest.approx(140.0)

    # 4. ODCS Arrow parity on Manski aggregate table
    out_pq = tmp_path / "cd_manski_aggregate.parquet"
    res_rate.reset_index().to_parquet(out_pq, index=False)
    _assert_parquet_odcs_parity(
        out_pq,
        cd_sld_manski.MANSKI_AGG_SCHEMA,
        "cd_manski_aggregate",
        cd_sld_manski,
    )


def test_ipums_summarize_handles_missing_age_and_citizen_columns() -> None:
    """Regression: omitting optional AGE/CITIZEN columns must not crash with AttributeError."""
    minimal_df = pd.DataFrame(
        [
            {"YEAR": 2024, "STATEFIP": 11, "VOTED": 2, "DIFFANY": 2, "VOSUPPWT": 60.0},
            {"YEAR": 2024, "STATEFIP": 11, "VOTED": 1, "DIFFANY": 2, "VOSUPPWT": 40.0},
            {"YEAR": 2024, "STATEFIP": 11, "VOTED": 2, "DIFFANY": 1, "VOSUPPWT": 160.0},
            {"YEAR": 2024, "STATEFIP": 11, "VOTED": 1, "DIFFANY": 1, "VOSUPPWT": 40.0},
        ]
    )
    agg = ipums_crosscheck.summarize_ipums_cps_microdata(minimal_df)
    assert len(agg) == 1
    row = agg.iloc[0]
    assert row["State_Abbr"] == "DC"
    assert row["ipums_unweighted_cvap_n"] == 4
    assert row["ipums_turnout_valid_resp"] == pytest.approx(220.0 / 300.0)
    assert row["ipums_disability_turnout_rate"] == pytest.approx(0.60)
    assert row["ipums_nondisability_turnout_rate"] == pytest.approx(0.80)


def test_ct_town_table_loads_canonical_town_names() -> None:
    """Regression: _load_ct_town_table resolves eavs/assets/ct_town_planning_region_fips.csv."""
    tbl = cd_sld_manski._load_ct_town_table()
    assert len(tbl) == 169
    assert all(bool(town_name) for _, town_name in tbl.values())
    assert tbl["0900304300"] == ("09110", "BERLIN TOWN")
    assert tbl["0900308490"] == ("09140", "BRISTOL TOWN")


def test_manski_bounded_rate_validation_and_partial_weight_split_guard() -> None:
    """Regression: bounded_rate rejects out-of-bounds values; w < 1 always treated as split."""
    cw = pd.DataFrame(
        [
            {
                "cd_geoid_119": "0102",
                "county_fips_2022": "01005",
                "county_land_share_in_cd": 0.4,
                "arealand_part": 400,
                # Deliberately stale/incorrect False flag on a partial-share row!
                "is_split_county": False,
            }
        ]
    )
    # 1. Partial-share row with stale is_split_county=False must STILL compute split bounds
    metrics_counts = pd.DataFrame(
        [{"county_fips_2022": "01005", "rejected": 100.0, "cast": 1000.0}]
    )
    res_counts = cd_sld_manski.aggregate_county_to_cd_manski(
        metrics_counts,
        cw,
        metric_col="rejected",
        denom_col="cast",
    )
    row = res_counts.iloc[0]
    assert bool(row["has_split_counties"]) is True
    assert bool(row["requires_manski_bounds"]) is True
    assert row["exact_share"] == pytest.approx(0.0)
    assert pd.isna(row["cd_metric_point_safe"])
    assert row["cd_metric_lower"] == pytest.approx(0.0)
    assert row["cd_metric_weighted_est"] == pytest.approx(0.10)
    assert row["cd_metric_upper"] == pytest.approx(100.0 / 400.0)

    # 2. Out-of-bounds rate (> value_max or < value_min) must fail closed in bounded_rate mode
    bad_hi = pd.DataFrame([{"county_fips_2022": "01005", "rate": 1.25, "cast": 1000.0}])
    with pytest.raises(ValueError, match="out-of-bounds"):
        cd_sld_manski.aggregate_county_to_cd_manski(
            bad_hi,
            cw,
            metric_col="rate",
            weight_col="cast",
            mode="rate",
            value_min=0.0,
            value_max=1.0,
        )

    bad_lo = pd.DataFrame([{"county_fips_2022": "01005", "rate": -0.05, "cast": 1000.0}])
    with pytest.raises(ValueError, match="out-of-bounds"):
        cd_sld_manski.aggregate_county_to_cd_manski(
            bad_lo,
            cw,
            metric_col="rate",
            weight_col="cast",
            mode="rate",
            value_min=0.0,
            value_max=1.0,
        )
