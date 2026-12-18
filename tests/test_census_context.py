"""Offline mocked tests (+ opt-in @pytest.mark.network tests) for census_context connectors."""

from __future__ import annotations

import ast
from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
import inspect
import io
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from urllib.parse import parse_qs, urlparse
import zipfile

import httpx
from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from census_context import (
    DEFAULT_PRE_ELECTION_DAYS,
    MANIFEST_PATH,
    MI_SEC203_MCD_TO_COUNTY,
    SEC203_COVERAGE_LEVELS,
    build_county_cvap_5yr,
    build_sec203_table,
    default_openfema_raw_path,
    download_acs5_b29001,
    download_sec203_zip,
    ensure_cached_raw,
    fetch_openfema_disasters,
    fetch_pre_election_disasters,
    join_county_cvap_to_eavs,
    join_openfema_to_eavs,
    join_sec203_to_eavs,
    load_manifest,
    manifest_asset_raw_path,
    parse_acs5_county_b29001,
    parse_sec203_zip,
    pre_election_window,
    run_census_context_pipeline,
)
import census_context.config as census_context_config
import census_context.cvap_county as census_context_cvap_mod
import census_context.openfema as census_context_openfema_mod
import census_context.pipeline as census_context_pipeline_mod
from census_context.pipeline import main as census_context_main
import census_context.sec203 as census_context_sec203_mod
from eavs.config import CLEANED_DATA_DIR
from eavs.download import DEFAULT_USER_AGENT
from eavs.geo_bridge import build_geo_bridge
from eavs.provenance import extract_fips_shift_errata


def _resolve_real_timeseries_path() -> Path:
    env_path = os.environ.get("EAVS_TIMESERIES_PATH", "").strip()
    return Path(env_path) if env_path else CLEANED_DATA_DIR / "timeseries.parquet"


def _sha256(payload: bytes) -> str:
    return sha256(payload).hexdigest()


def _make_acs5_b29001_dat() -> bytes:
    lines = [
        "GEO_ID|B29001_E001|B29001_M001|B29001_E002|B29001_M002",
        "0100000US|240000000|100000|50000000|50000",
        "0400000US09|2600000|5000|500000|2000",
        # CT Planning Regions 2022+ (SUMLEVEL 050)
        "0500000US09110|720000|3600|150000|1200",
        "0500000US09120|220000|2200|45000|800",
        # IL Cook County (Chicago board + Cook County roll up together!)
        "0500000US17031|3600000|9000|800000|3000",
        # MO Jackson County (Kansas City board + Jackson County roll up together!)
        "0500000US29095|520000|2600|110000|900",
        # WI Milwaukee County & St. Croix County
        "0500000US55079|650000|3250|140000|1000",
        "0500000US55109|70000|700|15000|300",
        # AL Autauga County (single county, unrounded non-multiple-of-5 estimate)
        "0500000US01001|45123|451|9001|201",
        # PR municipio (SUMLEVEL 050)
        "0500000US72001|14000|280|3000|100",
        # Zero-CVAP synthetic edge case (rel_moe must be NA, never inf)
        "0500000US15005|0|10|0|10",
        # Non-050 summary levels that must be ignored
        "1400000US09110000100|3000|150|500|50",
        "5001900US0901|550000|4000|110000|900",
    ]
    return ("\n".join(lines) + "\n").encode("utf-8")


def _make_sec203_zip_bytes() -> bytes:
    """Build a synthetic Section 203 ZIP with latin-1 0xf1 (ñ) and all 3 coverage tiers."""
    header = "SUMLVL,LEVEL,S203_GEOID,ST,CNTY,MCD,NAMELSAD,LANGUAGE,VACIT,VACLEP,LEPPCT,FLAG_COV"
    rows = [
        # Tier 1: Statewide (CA, FL, TX)
        "040,State,0400000US06,06,000,00000,California,Hispanic,26000000,2200000,8.5,1",
        "040,State,0400000US12,12,000,00000,Florida,Hispanic,15000000,1400000,9.3,1",
        "040,State,0400000US48,48,000,00000,Texas,Hispanic,19000000,1900000,10.0,1",
        # Tier 2: County (incl. literal latin-1 0xf1 Doña Ana + multi-language LA + AK boroughs)
        "050,County,0500000US35013,35,013,00000,Doña Ana County,Hispanic,145000,25000,17.2,1",
        (
            "050,County,0500000US06037,06,037,00000,Los Angeles County,"
            "Chinese alone or in combination,6000000,220000,3.7,1"
        ),
        (
            "050,County,0500000US06037,06,037,00000,Los Angeles County,"
            "Korean alone or in combination,6000000,95000,1.6,1"
        ),
        (
            "050,County,0500000US17031,17,031,00000,Cook County,"
            "Chinese alone or in combination,3600000,45000,1.3,1"
        ),
        "050,County,0500000US17031,17,031,00000,Cook County,Hispanic,3600000,320000,8.9,1",
        # Alaska boroughs (ST=02) -> roll up onto statewide AK row
        (
            "050,County,0500000US02050,02,050,00000,Bethel Census Area,"
            "Yup'ik alone or in combination,12000,2800,23.3,1"
        ),
        (
            "050,County,0500000US02180,02,180,00000,Nome Census Area,"
            "Inupiat alone or in combination,6500,900,13.8,1"
        ),
        # Uncovered candidate row (FLAG_COV=0) MUST be excluded
        "050,County,0500000US01001,01,001,00000,Autauga County,Hispanic,45000,100,0.2,0",
        # Tier 3: MCD with CNTY='000' (CT, MA multi-lang + Town city, RI, WI, and 4 MI MCDs)
        "060,MCD,0600000US0900008070,09,000,08070,Bridgeport town,Hispanic,85000,14000,16.5,1",
        "060,MCD,0600000US2500037000,25,000,37000,Lowell city,Hispanic,72000,6000,8.3,1",
        (
            "060,MCD,0600000US2500037000,25,000,37000,Lowell city,"
            "Cambodian alone or in combination,72000,4200,5.8,1"
        ),
        "060,MCD,0600000US2500040710,25,000,40710,Methuen Town city,Hispanic,35000,3100,8.9,1",
        "060,MCD,0600000US4400059000,44,000,59000,Providence city,Hispanic,115000,19000,16.5,1",
        "060,MCD,0600000US5500053000,55,000,53000,Milwaukee city,Hispanic,390000,24000,6.2,1",
        "060,MCD,0600000US2600016720,26,000,16720,Clyde township,Hispanic,1500,120,8.0,1",
        "060,MCD,0600000US2600018560,26,000,18560,Covert township,Hispanic,1900,140,7.4,1",
        "060,MCD,0600000US2600027740,26,000,27740,Fennville city,Hispanic,900,90,10.0,1",
        (
            "060,MCD,0600000US2600036280,26,000,36280,Hamtramck city,"
            "Bangladeshi alone or in combination,14000,1800,12.9,1"
        ),
    ]
    csv_bytes = ("\n".join([header, *rows]) + "\n").encode("latin-1")
    assert b"\xf1" in csv_bytes  # Confirm literal Latin-1 ñ byte (not UTF-8).

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("sect203_Determined_Areas_Only.csv", csv_bytes)
    return buf.getvalue()


def test_pinned_manifest_integrity_and_zero_api_key_urls() -> None:
    manifest = load_manifest(MANIFEST_PATH)
    assert {
        "acs5_b29001_2024",
        "acs5_b29001_2023",
        "vra_sec203_2021",
        "openfema_v2",
    }.issubset(manifest.keys())
    assert "geocorr_2022_cd119" not in manifest

    hex64 = re.compile(r"^[0-9a-f]{64}$")
    acs24 = manifest["acs5_b29001_2024"]
    assert acs24["vintage"] == "2020-2024"
    assert acs24["acs_end_year"] == 2024
    # Table-Based ACS Summary File B29001 is unrounded (grid=1), unlike CVAP Special Tabulation.
    assert acs24["cvap_rounding_grid"] == 1
    assert acs24["sha256sum"] == "d9d5f7ae71d82b4933b2729f6c6156ff25211d99c2900778f2604d4fd5e8506d"
    assert "api.census.gov" not in str(acs24["url"])

    acs23 = manifest["acs5_b29001_2023"]
    assert acs23["vintage"] == "2019-2023"
    assert acs23["cvap_rounding_grid"] == 1
    assert hex64.match(str(acs23["sha256sum"]))

    s203 = manifest["vra_sec203_2021"]
    assert s203["encoding"] == "latin-1"
    assert s203["member_csv"] == "sect203_Determined_Areas_Only.csv"
    assert s203["sha256sum"] == "2d6b21e91f279989c23210c91b6c4db66e5d73154c76b61ec83edc4d6f3e22d6"

    fema = manifest["openfema_v2"]
    assert fema["county_fips_vintage"] == "county_fips_2020"
    assert str(fema["endpoint"]).startswith("https://www.fema.gov/api/open/v2/")


def test_acs5_b29001_parse_download_sha256_and_county_rollup_first_join(tmp_path: Path) -> None:
    dat_bytes = _make_acs5_b29001_dat()
    dat_sha = _sha256(dat_bytes)
    mock_manifest = {
        "acs5_b29001_2024": {
            "vintage": "2020-2024",
            "acs_end_year": 2024,
            "url": "https://example.test/acs5/2024/acsdt5y2024-b29001.dat",
            "sha256sum": dat_sha,
            "cvap_rounding_grid": 1,
        },
        "acs5_b29001_2023": {
            "vintage": "2019-2023",
            "acs_end_year": 2023,
            "url": "https://example.test/acs5/2023/acsdt5y2023-b29001.dat",
            "sha256sum": dat_sha,
            "cvap_rounding_grid": 1,
        },
    }
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps(mock_manifest), encoding="utf-8")

    seen_uas: set[str] = set()
    hits = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal hits
        hits += 1
        seen_uas.add(request.headers["user-agent"])
        return httpx.Response(200, content=dat_bytes)

    out_pq = tmp_path / "external" / "county_cvap_5yr.parquet"
    cvap_df = build_county_cvap_5yr(
        acs_end_year=2024,
        raw_dir=tmp_path / "raw",
        out_path=out_pq,
        manifest_path=manifest_path,
        transport=httpx.MockTransport(handler),
    )

    assert hits == 1
    assert seen_uas == {DEFAULT_USER_AGENT}
    assert len(cvap_df) == 9  # Only 0500000US rows (excludes 010/040/140/500)
    assert list(cvap_df.columns) == [
        "county_fips_2022",
        "state_fips",
        "cvap_5yr_est",
        "cvap_5yr_moe",
        "cvap_5yr_vintage",
        "race_schema_vintage",
        "cvap_rounding_grid",
        "cvap_5yr_rel_moe",
    ]
    assert cvap_df["county_fips_2022"].is_monotonic_increasing
    assert (cvap_df["cvap_5yr_vintage"] == "2020-2024").all()
    assert (cvap_df["race_schema_vintage"] == "spd15_1997").all()
    assert (cvap_df["cvap_rounding_grid"] == 1).all()

    by_fips = cvap_df.set_index("county_fips_2022")
    assert int(by_fips.loc["09110", "cvap_5yr_est"]) == 720_000
    assert int(by_fips.loc["09110", "cvap_5yr_moe"]) == 3_600
    assert float(by_fips.loc["09110", "cvap_5yr_rel_moe"]) == pytest.approx(0.005)
    assert int(by_fips.loc["01001", "cvap_5yr_est"]) == 45_123
    assert pd.isna(by_fips.loc["15005", "cvap_5yr_rel_moe"])

    # Parquet contract: single row group, ZSTD compression, statistics enabled.
    pf = pq.ParquetFile(out_pq)
    assert pf.metadata.num_row_groups == 1
    assert pf.metadata.row_group(0).column(0).compression == "ZSTD"
    assert all(
        pf.metadata.row_group(0).column(i).is_stats_set
        for i in range(pf.metadata.row_group(0).num_columns)
    )

    # Second run reuses cached verified file with 0 HTTP hits.
    build_county_cvap_5yr(
        acs_end_year=2024,
        raw_dir=tmp_path / "raw",
        out_path=out_pq,
        manifest_path=manifest_path,
        transport=httpx.MockTransport(handler),
    )
    assert hits == 1

    # Optional 2023 vintage + 2027 SPD-15 boundary verification.
    dat_file = tmp_path / "raw" / "acs5_b29001" / "2024" / "acsdt5y2024-b29001.dat"
    cvap_2027 = parse_acs5_county_b29001(dat_file, acs_end_year=2027)
    assert (cvap_2027["cvap_5yr_vintage"] == "2023-2027").all()
    assert (cvap_2027["race_schema_vintage"] == "spd15_2024").all()

    cvap_2023 = build_county_cvap_5yr(
        acs_end_year=2023,
        raw_dir=tmp_path / "raw",
        out_path=None,
        manifest_path=manifest_path,
        transport=httpx.MockTransport(handler),
    )
    assert (cvap_2023["cvap_5yr_vintage"] == "2019-2023").all()

    # Fail-closed SHA-256 mismatch leaves no corrupt file or .tmp behind.
    bad_dir = tmp_path / "bad_sha"
    with pytest.raises(ValueError, match="Checksum mismatch"):
        download_acs5_b29001(
            acs_end_year=2024,
            raw_dir=bad_dir,
            manifest_path=manifest_path,
            transport=httpx.MockTransport(lambda _: httpx.Response(200, content=b"tampered")),
        )
    assert not list(bad_dir.rglob("*.dat"))
    assert not list(bad_dir.rglob("*.tmp"))

    # County-rollup-first join: CT towns in Capitol Planning Region (09110), IL Chicago + Cook
    # (17031), MO Kansas City + Jackson (29095), WI single-county + multi-county + historical
    # 2008 whole-county WI row, and negative sentinel masking (-99).
    ts_df = pd.DataFrame(
        {
            "Year": [2024, 2024, 2024, 2024, 2024, 2024, 2024, 2024, 2024, 2008],
            "State_Abbr": ["CT", "CT", "IL", "IL", "MO", "MO", "WI", "WI", "AK", "WI"],
            "FIPSCode": [
                "0900337070",  # Hartford Town -> 09110
                "0900302060",  # Avon Town -> 09110
                "1714000000",  # Chicago City -> 17031
                "1703100000",  # Cook County -> 17031
                "2938000000",  # Kansas City Board -> 29095
                "2909500000",  # Jackson County -> 29095
                "53000",  # Milwaukee City -> 55079 (municipality_single_county)
                "00100",  # Abbotsford - Multiple Counties -> NA (excluded!)
                "02000",  # Alaska statewide -> NA (excluded!)
                None,  # 2008 WI whole-county row -> 55109 (geo_resolution == "county")
            ],
            "Jurisdiction_Name": [
                "HARTFORD TOWN",
                "AVON TOWN",
                "CHICAGO CITY",
                "COOK COUNTY",
                "KANSAS CITY CITY",
                "JACKSON COUNTY",
                "CITY OF MILWAUKEE - MILWAUKEE COUNTY",
                "CITY OF ABBOTSFORD - MULTIPLE COUNTIES",
                "ALASKA",
                "ST. CROIX COUNTY",
            ],
            "regist_tot": [
                100_000,
                44_000,
                1_500_000,
                1_380_000,
                200_000,
                216_000,
                325_000,
                1_200,
                600_000,
                56_000,
            ],
            "regist_actv": [
                80_000,
                -99,
                1_200_000,
                1_140_000,
                180_000,
                184_000,
                260_000,
                1_000,
                500_000,
                50_000,
            ],
            "turnout_tot": [
                50_000,
                22_000,
                1_100_000,
                1_060_000,
                130_000,
                130_000,
                260_000,
                900,
                340_000,
                42_000,
            ],
        }
    )
    geo_bridge = build_geo_bridge(ts_df, out_path=None)

    # Inject a Census -555555555 controlled-MOE sentinel on 29095 to verify P1-4 sanitization.
    cvap_with_neg_moe = cvap_df.copy()
    cvap_with_neg_moe.loc[
        cvap_with_neg_moe["county_fips_2022"] == "29095", "cvap_5yr_moe"
    ] = -555555555

    joined = join_county_cvap_to_eavs(
        cvap_with_neg_moe, ts_df, geo_bridge, year=(2008, 2024)
    ).set_index(["Year", "county_fips_2022"])

    assert set(joined.index) == {
        (2024, "09110"),
        (2024, "17031"),
        (2024, "29095"),
        (2024, "55079"),
        (2008, "55109"),
    }

    # CT 09110 rolled up both towns BEFORE dividing by 720,000 CVAP, masked -99 active reg,
    # exposes per-metric reporting counts (1/2 reporting for regist_actv vs 2/2 for regist_tot),
    # and suppresses CVAP rates due to partial_county_reporting while preserving raw rolled counts.
    ct = joined.loc[(2024, "09110")]
    assert int(ct["eavs_jurisdictions_in_county"]) == 2
    assert int(ct["regist_tot_reporting_jurisdictions"]) == 2
    assert int(ct["regist_actv_reporting_jurisdictions"]) == 1
    assert int(ct["turnout_tot_reporting_jurisdictions"]) == 2
    assert not bool(ct["is_partial_wi_county"])
    assert float(ct["regist_tot"]) == pytest.approx(144_000.0)
    assert float(ct["regist_actv"]) == pytest.approx(80_000.0)
    assert float(ct["turnout_tot"]) == pytest.approx(72_000.0)
    assert ct["county_rate_suppressed_reason"] == "partial_county_reporting"
    assert pd.isna(ct["county_registration_rate"])
    assert pd.isna(ct["county_active_registration_rate"])
    assert pd.isna(ct["county_turnout_rate_cvap"])
    assert int(ct["cvap_rounding_grid"]) == 1
    assert not bool(ct["cvap_high_moe_flag"])
    assert not bool(ct["county_rate_exceeds_one_flag"])
    assert bool(ct["is_partial_county_reporting"])

    # IL Cook County combines Chicago City + suburban Cook County -> 2,880,000 / 3,600,000 = 0.80.
    il = joined.loc[(2024, "17031")]
    assert int(il["eavs_jurisdictions_in_county"]) == 2
    assert int(il["regist_tot_reporting_jurisdictions"]) == 2
    assert float(il["county_registration_rate"]) == pytest.approx(0.80)
    assert float(il["county_turnout_rate_cvap"]) == pytest.approx(2_160_000 / 3_600_000)
    assert not bool(il["cvap_high_moe_flag"])
    assert not bool(il["county_rate_exceeds_one_flag"])
    assert not bool(il["is_partial_county_reporting"])

    # MO Jackson County: -555555555 controlled-MOE sentinel nulled along with cvap_5yr_rel_moe!
    mo = joined.loc[(2024, "29095")]
    assert int(mo["eavs_jurisdictions_in_county"]) == 2
    assert float(mo["county_registration_rate"]) == pytest.approx(0.80)
    assert pd.isna(mo["cvap_5yr_moe"])
    assert pd.isna(mo["cvap_5yr_rel_moe"])
    assert not bool(mo["cvap_high_moe_flag"])
    assert not bool(mo["county_rate_exceeds_one_flag"])
    assert not bool(mo["is_partial_county_reporting"])

    # WI 2024 municipality rollup is partial & suppresses rates with explicit reason,
    # whereas WI 2008 whole-county row is NOT partial and retains unmasked rates!
    wi24 = joined.loc[(2024, "55079")]
    assert bool(wi24["is_partial_wi_county"])
    assert wi24["county_rate_suppressed_reason"] == "partial_wi_county_mcd_exclusion"
    assert pd.isna(wi24["county_registration_rate"])
    assert pd.isna(wi24["county_active_registration_rate"])
    assert pd.isna(wi24["county_turnout_rate_cvap"])
    assert not bool(wi24["county_rate_exceeds_one_flag"])
    assert float(wi24["regist_tot"]) == pytest.approx(325_000.0)

    wi08 = joined.loc[(2008, "55109")]
    assert not bool(wi08["is_partial_wi_county"])
    assert pd.isna(wi08["county_rate_suppressed_reason"])
    assert float(wi08["county_registration_rate"]) == pytest.approx(56_000 / 70_000)
    assert float(wi08["county_turnout_rate_cvap"]) == pytest.approx(42_000 / 70_000)

    # Empty filtered year preserves canonical Arrow dtypes & rejects bool year.
    empty_joined = join_county_cvap_to_eavs(cvap_df, ts_df, geo_bridge, year=2016)
    assert empty_joined.empty
    assert empty_joined["Year"].dtype == pd.ArrowDtype(pa.int64())
    assert empty_joined["is_partial_wi_county"].dtype == pd.ArrowDtype(pa.bool_())
    assert empty_joined["county_rate_suppressed_reason"].dtype == pd.ArrowDtype(pa.string())
    assert empty_joined["cvap_high_moe_flag"].dtype == pd.ArrowDtype(pa.bool_())
    assert empty_joined["county_rate_exceeds_one_flag"].dtype == pd.ArrowDtype(pa.bool_())
    assert empty_joined["is_partial_county_reporting"].dtype == pd.ArrowDtype(pa.bool_())
    assert empty_joined["regist_tot_reporting_jurisdictions"].dtype == pd.ArrowDtype(pa.int64())

    with pytest.raises(ValueError, match="bool"):
        join_county_cvap_to_eavs(cvap_df, ts_df, geo_bridge, year=True)


def test_county_cvap_qa_flags_high_moe_exceeds_one_and_partial_reporting() -> None:
    """Verify non-destructive CVAP QA flags preserve raw rates and honor exact boundaries."""
    cvap_df = pd.DataFrame(
        {
            "county_fips_2022": [
                "48301",  # Loving TX-like: rel_moe = 30/33 = 0.909 > 0.20, rates > 1.0
                "08111",  # San Juan CO-like: rel_moe = 119/580 = 0.205 > 0.20, turnout > 1.0
                "01001",  # Exact boundary: rel_moe = 100/500 = 0.20 (NOT >0.20), rate = 1.0
                "15005",  # Zero CVAP: rel_moe is NA -> cvap_high_moe_flag = False
                "38001",  # Single-jurisdiction ND county missing regist_tot -> NOT partial rollup
                "23003",  # Multi-jurisdiction ME county with 1/2 turnout missing -> partial
                "23017",  # Multi-jurisdiction ME county with 1/2 regist_tot missing -> partial
                "01003",  # Active registration rate > 1.0 only -> county_rate_exceeds_one_flag
            ],
            "cvap_5yr_est": [33, 580, 500, 0, 1_000, 10_000, 10_000, 1_000],
            "cvap_5yr_moe": [30, 119, 100, 10, 50, 200, 200, 50],
            "cvap_5yr_vintage": ["2020-2024"] * 8,
            "race_schema_vintage": ["spd15_1997"] * 8,
            "cvap_rounding_grid": [1] * 8,
        }
    )
    ts_df = pd.DataFrame(
        {
            "Year": [2024] * 10,
            "State_Abbr": ["TX", "CO", "AL", "HI", "ND", "ME", "ME", "ME", "ME", "AL"],
            "FIPSCode": [
                "4830100000",
                "0811100000",
                "0100100000",
                "1500500000",
                "3800100000",
                "2300310565",
                "2300327050",
                "2301704545",
                "2301756205",
                "0100300000",
            ],
            "Jurisdiction_Name": [
                "LOVING COUNTY",
                "SAN JUAN COUNTY",
                "AUTAUGA COUNTY",
                "KALAWAO COUNTY",
                "ADAMS COUNTY",
                "CARIBOU CITY",
                "FORT KENT TOWN",
                "BETHEL TOWN",
                "OXFORD TOWN",
                "BALDWIN COUNTY",
            ],
            "regist_tot": [128, 828, 500, np.nan, np.nan, 4_000, 3_000, 4_000, -99, np.nan],
            "regist_actv": [111, 740, 500, np.nan, np.nan, 3_500, 2_500, 3_500, 2_500, 1_050],
            "turnout_tot": [114, 597, 500, np.nan, 750, 2_500, np.nan, 2_500, 1_800, 700],
        }
    )
    bridge = build_geo_bridge(ts_df, out_path=None)
    joined = join_county_cvap_to_eavs(cvap_df, ts_df, bridge, year=2024).set_index(
        "county_fips_2022"
    )

    for flag_col in (
        "cvap_high_moe_flag",
        "county_rate_exceeds_one_flag",
        "is_partial_county_reporting",
    ):
        assert joined[flag_col].dtype == pd.ArrowDtype(pa.bool_())

    # Loving TX: high MOE + exceeds 1.0, raw rates preserved intact (never nulled).
    tx = joined.loc["48301"]
    assert bool(tx["cvap_high_moe_flag"])
    assert bool(tx["county_rate_exceeds_one_flag"])
    assert not bool(tx["is_partial_county_reporting"])
    assert float(tx["county_registration_rate"]) == pytest.approx(128 / 33)
    assert float(tx["county_turnout_rate_cvap"]) == pytest.approx(114 / 33)

    # San Juan CO: rel_moe = 0.2052 > 0.20 -> flagged.
    co = joined.loc["08111"]
    assert bool(co["cvap_high_moe_flag"])
    assert bool(co["county_rate_exceeds_one_flag"])

    # Exact boundary: rel_moe == 0.20 and rates == 1.0 are NOT flagged.
    bnd = joined.loc["01001"]
    assert not bool(bnd["cvap_high_moe_flag"])
    assert not bool(bnd["county_rate_exceeds_one_flag"])
    assert not bool(bnd["is_partial_county_reporting"])

    # Null rel_moe (zero CVAP) -> False, not NA.
    hi = joined.loc["15005"]
    assert not bool(hi["cvap_high_moe_flag"])
    assert not bool(hi["county_rate_exceeds_one_flag"])
    assert not bool(hi["is_partial_county_reporting"])

    # Single-jurisdiction ND county missing registration -> NOT a partial multi-jurisdiction rollup.
    nd = joined.loc["38001"]
    assert int(nd["eavs_jurisdictions_in_county"]) == 1
    assert int(nd["regist_tot_reporting_jurisdictions"]) == 0
    assert not bool(nd["is_partial_county_reporting"])

    # Multi-jurisdiction ME counties with missing turnout or masked regist_tot -> partial = True,
    # and all 3 CVAP rates are masked with county_rate_suppressed_reason='partial_county_reporting'.
    for me_fips in ("23003", "23017"):
        me_row = joined.loc[me_fips]
        assert bool(me_row["is_partial_county_reporting"])
        assert me_row["county_rate_suppressed_reason"] == "partial_county_reporting"
        assert pd.isna(me_row["county_registration_rate"])
        assert pd.isna(me_row["county_active_registration_rate"])
        assert pd.isna(me_row["county_turnout_rate_cvap"])
        assert not bool(me_row["county_rate_exceeds_one_flag"])

    # Active registration rate > 1.0 triggers county_rate_exceeds_one_flag when reg_rate is NA.
    al_actv = joined.loc["01003"]
    assert pd.isna(al_actv["county_registration_rate"])
    assert float(al_actv["county_active_registration_rate"]) == pytest.approx(1.05)
    assert bool(al_actv["county_rate_exceeds_one_flag"])


def test_county_cvap_masks_wi_mcd_and_vt_errata_and_ignores_zero_reported_metrics() -> None:
    """R1-1 MAJOR #3 & R1-3 WARNING #9: mask WI/VT shifted rates & fix 0%-reported partial flag."""
    cvap_df = pd.DataFrame(
        {
            "county_fips_2022": ["50003", "55079", "17031"],
            "cvap_5yr_est": [10_000, 100_000, 3_600_000],
            "cvap_5yr_moe": [200, 1_000, 9_000],
            "cvap_5yr_vintage": ["2020-2024"] * 3,
            "race_schema_vintage": ["spd15_1997"] * 3,
            "cvap_rounding_grid": [1] * 3,
        }
    )
    ts_df = pd.DataFrame(
        {
            # VT 2024 (shifted erratum) & VT 2022 (clean cycle), WI 2024 MCD (suppressed),
            # IL 2014 Cook County (2/2 reg reported, 0/2 turnout reported -> NOT partial!).
            "Year": [2024, 2022, 2024, 2014, 2014],
            "State_Abbr": ["VT", "VT", "WI", "IL", "IL"],
            "FIPSCode": [
                "5000362875",  # Sandgate VT (Bennington County 50003) in 2024 shifted cycle
                "5000362875",  # Sandgate VT in 2022 clean cycle
                "53000",  # Milwaukee WI MCD in 2024
                "1714000000",  # Chicago City IL in 2014 (turnout missing)
                "1703100000",  # Cook County IL in 2014 (turnout missing)
            ],
            "Jurisdiction_Name": [
                "SANDGATE",
                "SANDGATE",
                "CITY OF MILWAUKEE - MILWAUKEE COUNTY",
                "CHICAGO CITY",
                "COOK COUNTY",
            ],
            "regist_tot": [12_000, 9_000, 120_000, 1_500_000, 1_380_000],
            "regist_actv": [11_000, 8_500, 110_000, 1_200_000, 1_140_000],
            "turnout_tot": [11_500, 6_000, 115_000, np.nan, np.nan],
        }
    )
    bridge = build_geo_bridge(ts_df, out_path=None)
    joined = join_county_cvap_to_eavs(cvap_df, ts_df, bridge, year=(2014, 2022, 2024)).set_index(
        ["Year", "county_fips_2022"]
    )

    # VT 2024 is affected by VT_S_TOWN_FIPS_SHIFT -> all 3 rates masked, exceeds_one_flag False!
    vt24 = joined.loc[(2024, "50003")]
    assert vt24["county_rate_suppressed_reason"] == "upstream_errata:VT_S_TOWN_FIPS_SHIFT"
    assert pd.isna(vt24["county_registration_rate"])
    assert pd.isna(vt24["county_active_registration_rate"])
    assert pd.isna(vt24["county_turnout_rate_cvap"])
    assert not bool(vt24["county_rate_exceeds_one_flag"])
    assert float(vt24["regist_tot"]) == pytest.approx(12_000.0)

    # VT 2022 is NOT in VT_S_TOWN_FIPS_SHIFT years (2014;2016;2020;2024) -> rates intact!
    vt22 = joined.loc[(2022, "50003")]
    assert pd.isna(vt22["county_rate_suppressed_reason"])
    assert float(vt22["county_registration_rate"]) == pytest.approx(0.90)
    assert float(vt22["county_turnout_rate_cvap"]) == pytest.approx(0.60)

    # WI 2024 MCD-cycle county has raw rate > 1.0 but is masked -> exceeds_one_flag False!
    wi24 = joined.loc[(2024, "55079")]
    assert wi24["county_rate_suppressed_reason"] == "partial_wi_county_mcd_exclusion"
    assert pd.isna(wi24["county_registration_rate"])
    assert pd.isna(wi24["county_active_registration_rate"])
    assert pd.isna(wi24["county_turnout_rate_cvap"])
    assert not bool(wi24["county_rate_exceeds_one_flag"])

    # IL 2014 Cook County: 2/2 reg reported, 0/2 turnout reported (already NA) -> NOT partial!
    il14 = joined.loc[(2014, "17031")]
    assert int(il14["eavs_jurisdictions_in_county"]) == 2
    assert int(il14["regist_tot_reporting_jurisdictions"]) == 2
    assert int(il14["regist_actv_reporting_jurisdictions"]) == 2
    assert int(il14["turnout_tot_reporting_jurisdictions"]) == 0
    assert pd.isna(il14["county_turnout_rate_cvap"])
    assert float(il14["county_registration_rate"]) == pytest.approx(0.80)
    assert not bool(il14["is_partial_county_reporting"])


def test_county_cvap_partial_county_masking_precedence_and_vintage_gap_warning() -> None:
    """R2-1 m1: mask partial multi-jurisdiction counties with precedence + warn on >2y gap."""
    cvap_df = pd.DataFrame(
        {
            "county_fips_2022": ["23003", "55079", "50003"],
            "cvap_5yr_est": [10_000, 100_000, 10_000],
            "cvap_5yr_moe": [200, 1_000, 200],
            "cvap_5yr_vintage": ["2020-2024"] * 3,
            "race_schema_vintage": ["spd15_1997"] * 3,
            "cvap_rounding_grid": [1] * 3,
        }
    )
    ts_df = pd.DataFrame(
        {
            "Year": [2024] * 7,
            "State_Abbr": ["ME", "ME", "ME", "WI", "WI", "VT", "VT"],
            "FIPSCode": [
                "2300310565",  # ME Aroostook town 1 (raw sum > CVAP to verify post-mask flag!)
                "2300327050",  # ME Aroostook town 2
                "2300334435",  # ME Aroostook town 3 (missing turnout -> 2/3 partial)
                "53000",  # WI Milwaukee MCD 1
                "75125",  # WI Milwaukee MCD 2 (South Milwaukee, missing turnout -> partial + WI)
                "5000362875",  # VT Bennington town 1 (shifted cycle)
                "5000304825",  # VT Bennington town 2 (missing turnout -> partial + VT errata)
            ],
            "Jurisdiction_Name": [
                "CARIBOU CITY",
                "FORT KENT TOWN",
                "HOULTON TOWN",
                "CITY OF MILWAUKEE - MILWAUKEE COUNTY",
                "CITY OF SOUTH MILWAUKEE - MILWAUKEE COUNTY",
                "SANDGATE",
                "BENNINGTON",
            ],
            "regist_tot": [6_000, 6_000, 500, 60_000, 10_000, 6_000, 6_000],
            "regist_actv": [5_500, 5_500, 400, 55_000, 9_000, 5_500, 5_500],
            "turnout_tot": [5_200, 5_100, np.nan, 45_000, np.nan, 4_500, np.nan],
        }
    )
    bridge = build_geo_bridge(ts_df, out_path=None)

    # Gap == 0 (2024 vs 2020-2024) must NOT emit a vintage-gap warning.
    warnings_2024: list[str] = []
    sink_id = logger.add(warnings_2024.append, level="WARNING")
    try:
        joined = join_county_cvap_to_eavs(cvap_df, ts_df, bridge, year=2024).set_index(
            "county_fips_2022"
        )
    finally:
        logger.remove(sink_id)
    assert not any("vintage gap" in msg.lower() for msg in warnings_2024)

    # ME partial multi-jurisdiction county: raw rate > 1.0 masked, exceeds_one_flag False!
    me = joined.loc["23003"]
    assert bool(me["is_partial_county_reporting"])
    assert me["county_rate_suppressed_reason"] == "partial_county_reporting"
    assert pd.isna(me["county_registration_rate"])
    assert pd.isna(me["county_active_registration_rate"])
    assert pd.isna(me["county_turnout_rate_cvap"])
    assert not bool(me["county_rate_exceeds_one_flag"])
    assert float(me["regist_tot"]) == pytest.approx(12_500.0)
    assert float(me["turnout_tot"]) == pytest.approx(10_300.0)

    # Precedence: partial_wi_county_mcd_exclusion > upstream_errata > partial_county_reporting.
    wi = joined.loc["55079"]
    assert bool(wi["is_partial_wi_county"])
    assert bool(wi["is_partial_county_reporting"])
    assert wi["county_rate_suppressed_reason"] == "partial_wi_county_mcd_exclusion"
    assert pd.isna(wi["county_registration_rate"])

    vt = joined.loc["50003"]
    assert bool(vt["is_partial_county_reporting"])
    assert vt["county_rate_suppressed_reason"] == "upstream_errata:VT_S_TOWN_FIPS_SHIFT"
    assert pd.isna(vt["county_registration_rate"])

    # Exact 2-year boundary (2022 vs 2024) must NOT warn; >2-year gap (2020 vs 2024) MUST warn!
    ts_multi = pd.DataFrame(
        {
            "Year": [2022, 2020],
            "State_Abbr": ["ME", "ME"],
            "FIPSCode": ["2300310565", "2300310565"],
            "Jurisdiction_Name": ["CARIBOU CITY", "CARIBOU CITY"],
            "regist_tot": [5_000, 5_000],
            "regist_actv": [4_500, 4_500],
            "turnout_tot": [3_500, 3_500],
        }
    )
    bridge_multi = build_geo_bridge(ts_multi, out_path=None)

    warnings_2022: list[str] = []
    sink_22 = logger.add(warnings_2022.append, level="WARNING")
    try:
        join_county_cvap_to_eavs(cvap_df, ts_multi, bridge_multi, year=2022)
    finally:
        logger.remove(sink_22)
    assert not any("vintage gap" in msg.lower() for msg in warnings_2022)

    warnings_2020: list[str] = []
    sink_20 = logger.add(warnings_2020.append, level="WARNING")
    try:
        join_county_cvap_to_eavs(cvap_df, ts_multi, bridge_multi, year=2020)
    finally:
        logger.remove(sink_20)
    assert any("election_year=2020" in msg and "acs_end_year=2024" in msg for msg in warnings_2020)

    # Explicit acs_end_year column on cvap_county_df also triggers vintage-gap warning (> 2y).
    cvap_explicit = cvap_df.assign(acs_end_year=2020)
    warnings_explicit: list[str] = []
    sink_exp = logger.add(warnings_explicit.append, level="WARNING")
    try:
        join_county_cvap_to_eavs(cvap_explicit, ts_df, bridge, year=2024)
    finally:
        logger.remove(sink_exp)
    assert any(
        "election_year=2024" in msg and "acs_end_year=2020" in msg for msg in warnings_explicit
    )


def test_sec203_latin1_parse_download_and_3tier_eavs_join(tmp_path: Path) -> None:
    zip_bytes = _make_sec203_zip_bytes()
    zip_sha = _sha256(zip_bytes)
    mock_manifest = {
        "vra_sec203_2021": {
            "determination_year": 2021,
            "url": "https://example.test/rdo/Sec203_PUF_2021_12_01.zip",
            "member_csv": "sect203_Determined_Areas_Only.csv",
            "encoding": "latin-1",
            "sha256sum": zip_sha,
        }
    }
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps(mock_manifest), encoding="utf-8")

    out_pq = tmp_path / "external" / "vra_sec203.parquet"
    sec_df = build_sec203_table(
        determination_year=2021,
        raw_dir=tmp_path / "raw",
        out_path=out_pq,
        manifest_path=manifest_path,
        transport=httpx.MockTransport(lambda _: httpx.Response(200, content=zip_bytes)),
    )

    # Uncovered Autauga row (FLAG_COV=0) was excluded; Doña Ana (0xf1 ñ) decoded cleanly!
    assert len(sec_df) == 20
    assert (sec_df["FLAG_COV"] == "1").all()
    assert "Doña Ana County" in set(sec_df["NAMELSAD"].tolist())
    assert "Autauga County" not in set(sec_df["NAMELSAD"].tolist())
    assert (sec_df["determination_year"] == 2021).all()
    assert (tmp_path / "raw" / "vra_sec203" / "2021" / "Sec203_PUF_2021_12_01.zip").is_file()

    # R4 B1: Explicit manifest_key override infers subdir/version from the manifest entry.
    manifest_2026 = tmp_path / "manifest_2026.json"
    manifest_2026.write_text(
        json.dumps(
            {
                "vra_sec203_2026": {
                    "determination_year": 2026,
                    "url": "https://example.test/rdo/Sec203_PUF_2026_12_01.zip",
                    "member_csv": "sect203_Determined_Areas_Only.csv",
                    "encoding": "latin-1",
                    "sha256sum": zip_sha,
                }
            }
        ),
        encoding="utf-8",
    )
    raw_2026 = tmp_path / "raw_2026"
    dl_2026 = download_sec203_zip(
        manifest_key="vra_sec203_2026",
        raw_dir=raw_2026,
        manifest_path=manifest_2026,
        transport=httpx.MockTransport(lambda _: httpx.Response(200, content=zip_bytes)),
    )
    assert dl_2026 == raw_2026 / "vra_sec203" / "2026" / "Sec203_PUF_2026_12_01.zip"
    assert dl_2026 == manifest_asset_raw_path(
        "vra_sec203_2026", raw_dir=raw_2026, manifest_path=manifest_2026
    )
    sec_2026 = build_sec203_table(
        manifest_key="vra_sec203_2026",
        raw_dir=raw_2026,
        out_path=None,
        manifest_path=manifest_2026,
        offline=True,
    )
    assert (sec_2026["determination_year"] == 2026).all()

    # Verify fail-closed checksum on download_sec203_zip.
    with pytest.raises(ValueError, match="Checksum mismatch"):
        download_sec203_zip(
            determination_year=2021,
            raw_dir=tmp_path / "bad_sec",
            manifest_path=manifest_path,
            transport=httpx.MockTransport(lambda _: httpx.Response(200, content=b"badzip")),
        )

    # Verify MI_SEC203_MCD_TO_COUNTY has all 4 verified codes.
    assert set(MI_SEC203_MCD_TO_COUNTY.keys()) == {
        ("26", "16720"),
        ("26", "18560"),
        ("26", "27740"),
        ("26", "36280"),
    }

    # Build representative 10-digit + WI 5-digit + legacy 5-digit MA EAVS rows.
    ts_df = pd.DataFrame(
        {
            "Year": [2024] * 14,
            "State_Abbr": [
                "CA",
                "CA",
                "NM",
                "IL",
                "AK",
                "CT",
                "MA",
                "MA",
                "RI",
                "WI",
                "MI",
                "MI",
                "MI",
                "AL",
            ],
            "FIPSCode": [
                "0600300000",  # Alpine CA (statewide only)
                "0603700000",  # Los Angeles CA (statewide + county Chinese/Korean)
                "3501300000",  # Doña Ana NM (county)
                "1714000000",  # Chicago City IL (municipal board -> Cook County 17031)
                "02000",  # Alaska statewide (2 covered boroughs in fixture)
                "0900108070",  # Bridgeport CT (10-digit MCD -> (09, 08070))
                "2501737000",  # Lowell MA (10-digit MCD -> (25, 37000), 2 languages!)
                "25009",  # Legacy 5-digit Methuen MA (name fallback for 'Methuen Town city')
                "4400759000",  # Providence RI (10-digit MCD -> (44, 59000))
                "53000",  # Milwaukee WI (5-digit MCD -> (55, 53000))
                "2600500000",  # Allegan County MI (partial county: Clyde + Fennville)
                "2615900000",  # Van Buren County MI (partial county: Covert)
                "2616300000",  # Wayne County MI (partial county: Hamtramck Bangladeshi)
                "0100100000",  # Autauga County AL (uncovered)
            ],
            "Jurisdiction_Name": [
                "ALPINE COUNTY",
                "LOS ANGELES COUNTY",
                "DONA ANA COUNTY",
                "CHICAGO CITY",
                "ALASKA",
                "BRIDGEPORT TOWN",
                "LOWELL CITY",
                "METHUEN TOWN",
                "PROVIDENCE CITY",
                "CITY OF MILWAUKEE - MILWAUKEE COUNTY",
                "ALLEGAN COUNTY",
                "VAN BUREN COUNTY",
                "WAYNE COUNTY",
                "AUTAUGA COUNTY",
            ],
        }
    )
    geo_bridge = build_geo_bridge(ts_df, out_path=None)
    joined = join_sec203_to_eavs(sec_df, ts_df, geo_bridge).set_index("Jurisdiction_Name")

    assert len(joined) == len(ts_df)
    assert set(joined["sec203_coverage_level"].tolist()).issubset(SEC203_COVERAGE_LEVELS)

    # CA Alpine: statewide Hispanic only.
    assert bool(joined.loc["ALPINE COUNTY", "sec203_covered"])
    assert bool(joined.loc["ALPINE COUNTY", "sec203_statewide_covered"])
    assert joined.loc["ALPINE COUNTY", "sec203_coverage_level"] == "statewide"
    assert joined.loc["ALPINE COUNTY", "sec203_languages"] == "Hispanic"

    # CA Los Angeles: statewide > county precedence, BOTH flags True, merged languages.
    assert joined.loc["LOS ANGELES COUNTY", "sec203_coverage_level"] == "statewide"
    assert bool(joined.loc["LOS ANGELES COUNTY", "sec203_statewide_covered"])
    assert bool(joined.loc["LOS ANGELES COUNTY", "sec203_county_covered"])
    assert joined.loc["LOS ANGELES COUNTY", "sec203_languages"] == (
        "Chinese alone or in combination; Hispanic; Korean alone or in combination"
    )

    # NM Doña Ana & IL Chicago (via Cook County 17031).
    assert joined.loc["DONA ANA COUNTY", "sec203_coverage_level"] == "county"
    assert joined.loc["DONA ANA COUNTY", "sec203_languages"] == "Hispanic"
    assert joined.loc["CHICAGO CITY", "sec203_coverage_level"] == "county"
    assert joined.loc["CHICAGO CITY", "sec203_languages"] == (
        "Chinese alone or in combination; Hispanic"
    )

    # AK statewide borough rollup.
    assert joined.loc["ALASKA", "sec203_coverage_level"] == "statewide_ak_boroughs"
    assert int(joined.loc["ALASKA", "sec203_ak_covered_boroughs_count"]) == 2
    assert joined.loc["ALASKA", "sec203_ak_languages"] == (
        "Inupiat alone or in combination; Yup'ik alone or in combination"
    )

    # MCDs: CT, MA (multi-lang Lowell + legacy 5-digit Methuen), RI, WI.
    for jn in (
        "BRIDGEPORT TOWN",
        "LOWELL CITY",
        "METHUEN TOWN",
        "PROVIDENCE CITY",
        "CITY OF MILWAUKEE - MILWAUKEE COUNTY",
    ):
        assert joined.loc[jn, "sec203_coverage_level"] == "mcd"
        assert bool(joined.loc[jn, "sec203_covered"])
    assert joined.loc["LOWELL CITY", "sec203_languages"] == (
        "Cambodian alone or in combination; Hispanic"
    )

    # MI 4 MCDs -> 3 parent counties with sec203_partial_county_mcd=True.
    assert bool(joined.loc["ALLEGAN COUNTY", "sec203_partial_county_mcd"])
    assert joined.loc["ALLEGAN COUNTY", "sec203_coverage_level"] == "partial_county_mcd"
    assert joined.loc["ALLEGAN COUNTY", "sec203_partial_county_mcds"] == (
        "Clyde township; Fennville city"
    )
    assert joined.loc["ALLEGAN COUNTY", "sec203_languages"] == "Hispanic"
    assert bool(joined.loc["VAN BUREN COUNTY", "sec203_partial_county_mcd"])
    assert joined.loc["VAN BUREN COUNTY", "sec203_partial_county_mcds"] == "Covert township"
    assert bool(joined.loc["WAYNE COUNTY", "sec203_partial_county_mcd"])
    assert joined.loc["WAYNE COUNTY", "sec203_languages"] == "Bangladeshi alone or in combination"

    # Uncovered AL county.
    assert not bool(joined.loc["AUTAUGA COUNTY", "sec203_covered"])
    assert joined.loc["AUTAUGA COUNTY", "sec203_coverage_level"] == "none"
    assert pd.isna(joined.loc["AUTAUGA COUNTY", "sec203_languages"])


def test_sec203_blocks_place_as_mcd_collision_handles_float_flag_cov_and_warns_unmatched() -> None:
    # P1-6: IL Bloomington municipal board (1706613000) has trailing 5 digits "13000" (PLACE,
    # NOT MCD!), and ME synthetic township (2309999901) has trailing "99901". Neither may
    # fabricate an MCD key even if sec203_df contains ("17", "13000") or ("23", "99901").
    # Also verify float FLAG_COV (1.0 / np.nan) matches covered rows cleanly & warns unmatched!
    sec_float = pd.DataFrame(
        {
            "LEVEL": ["MCD", "MCD", "County", "County"],
            "ST": ["17", "23", "35", "01"],
            "CNTY": ["000", "000", "013", "001"],
            "MCD": ["13000", "99901", "00000", "00000"],
            "NAMELSAD": ["Colliding IL MCD", "Colliding ME MCD", "Doña Ana County", "Autauga"],
            "LANGUAGE": ["Hispanic", "Hispanic", "Hispanic", "Hispanic"],
            "FLAG_COV": [1.0, 1.0, 1.0, np.nan],
        }
    )
    ts_df = pd.DataFrame(
        {
            "Year": [2024, 2024, 2024, 2024],
            "State_Abbr": ["IL", "ME", "NM", "AL"],
            "FIPSCode": ["1706613000", "2309999901", "3501300000", "0100100000"],
            "Jurisdiction_Name": [
                "BLOOMINGTON CITY",
                "ALBANY TWP",
                "DONA ANA COUNTY",
                "AUTAUGA COUNTY",
            ],
        }
    )
    bridge = build_geo_bridge(ts_df, out_path=None)

    warnings: list[str] = []
    sink_id = logger.add(warnings.append, level="WARNING")
    try:
        joined = join_sec203_to_eavs(sec_float, ts_df, bridge).set_index("Jurisdiction_Name")
    finally:
        logger.remove(sink_id)

    assert not bool(joined.loc["BLOOMINGTON CITY", "sec203_covered"])
    assert joined.loc["BLOOMINGTON CITY", "sec203_coverage_level"] == "none"
    assert not bool(joined.loc["ALBANY TWP", "sec203_covered"])
    assert bool(joined.loc["DONA ANA COUNTY", "sec203_covered"])
    assert joined.loc["DONA ANA COUNTY", "sec203_coverage_level"] == "county"
    assert not bool(joined.loc["AUTAUGA COUNTY", "sec203_covered"])
    assert any("did not match any EAVS row" in msg for msg in warnings)

    # R1-3 Finding 14: single-state AL slice must NOT warn about unrelated states' MCDs.
    al_only = ts_df[ts_df["State_Abbr"] == "AL"].copy()
    al_bridge = build_geo_bridge(al_only, out_path=None)
    al_warnings: list[str] = []
    sink_id2 = logger.add(al_warnings.append, level="WARNING")
    try:
        join_sec203_to_eavs(sec_float, al_only, al_bridge)
    finally:
        logger.remove(sink_id2)
    assert not any("did not match any EAVS row" in msg for msg in al_warnings)


def test_sec203_maps_renumbered_ma_city_charter_10digit_mcds() -> None:
    """Real EAVS 10-digit codes for Randolph/Southbridge MA alias to updated Census MCDs."""
    sec_ma = pd.DataFrame(
        {
            "LEVEL": ["MCD", "MCD"],
            "ST": ["25", "25"],
            "CNTY": ["000", "000"],
            "MCD": ["56000", "63345"],
            "NAMELSAD": ["Randolph Town city", "Southbridge Town city"],
            "LANGUAGE": ["Vietnamese alone or in combination", "Hispanic"],
            "FLAG_COV": ["1", "1"],
        }
    )
    ts_ma = pd.DataFrame(
        {
            "Year": [2024, 2024],
            "State_Abbr": ["MA", "MA"],
            "FIPSCode": ["2502155955", "2502763270"],
            "Jurisdiction_Name": ["RANDOLPH TOWN", "SOUTHBRIDGE TOWN"],
        }
    )
    bridge_ma = build_geo_bridge(ts_ma, out_path=None)
    joined = join_sec203_to_eavs(sec_ma, ts_ma, bridge_ma).set_index("Jurisdiction_Name")
    assert bool(joined.loc["RANDOLPH TOWN", "sec203_covered"])
    assert joined.loc["RANDOLPH TOWN", "sec203_coverage_level"] == "mcd"
    assert joined.loc["RANDOLPH TOWN", "sec203_languages"] == "Vietnamese alone or in combination"
    assert bool(joined.loc["SOUTHBRIDGE TOWN", "sec203_covered"])
    assert joined.loc["SOUTHBRIDGE TOWN", "sec203_coverage_level"] == "mcd"
    assert joined.loc["SOUTHBRIDGE TOWN", "sec203_languages"] == "Hispanic"


def test_sec203_slim_default_vs_include_all_eavs_cols() -> None:
    """Default join emits slim 19-column schema; include_all_eavs_cols=True keeps full width."""
    sec_df = pd.DataFrame(
        {
            "LEVEL": ["MCD", "MCD", "County"],
            "ST": ["25", "25", "35"],
            "CNTY": ["000", "000", "013"],
            "MCD": ["56000", "63345", "00000"],
            "NAMELSAD": ["Randolph Town city", "Southbridge Town city", "Doña Ana County"],
            "LANGUAGE": ["Vietnamese alone or in combination", "Hispanic", "Hispanic"],
            "FLAG_COV": ["1", "1", "1"],
        }
    )
    ts_wide = pd.DataFrame(
        {
            "eavs_row_id": [
                "2024|MA|2502155955|RANDOLPH TOWN|1",
                "2024|MA|2502763270|SOUTHBRIDGE TOWN|1",
                "2024|NM|3501300000|DONA ANA COUNTY|1",
            ],
            "Year": [2024, 2024, 2024],
            "State_Abbr": ["MA", "MA", "NM"],
            "FIPSCode": ["2502155955", "2502763270", "3501300000"],
            "Jurisdiction_Name": ["RANDOLPH TOWN", "SOUTHBRIDGE TOWN", "DONA ANA COUNTY"],
            "regist_tot": [22_000, 11_000, 130_000],
            "turnout_tot": [15_000, 7_500, 75_000],
            "mail_count": [6_000, 2_000, 20_000],
            "extra_eavs_col": ["a", "b", "c"],
        }
    )
    bridge = build_geo_bridge(ts_wide, out_path=None)

    slim = join_sec203_to_eavs(sec_df, ts_wide, bridge)
    expected_slim_cols = [
        "eavs_row_id",
        "Year",
        "State_Abbr",
        "FIPSCode",
        "Jurisdiction_Name",
        "canonical_geo_id",
        "county_fips_2020",
        "county_fips_2022",
        "geo_resolution",
        "sec203_covered",
        "sec203_coverage_level",
        "sec203_languages",
        "sec203_partial_county_mcd",
        "sec203_partial_county_mcds",
        "sec203_statewide_covered",
        "sec203_statewide_languages",
        "sec203_county_covered",
        "sec203_ak_covered_boroughs_count",
        "sec203_ak_languages",
    ]
    assert list(slim.columns) == expected_slim_cols
    assert len(slim.columns) == 19
    assert "regist_tot" not in slim.columns
    assert "extra_eavs_col" not in slim.columns

    wide = join_sec203_to_eavs(sec_df, ts_wide, bridge, include_all_eavs_cols=True)
    for extra in ("regist_tot", "turnout_tot", "mail_count", "extra_eavs_col"):
        assert extra in wide.columns
    assert len(wide.columns) == len(ts_wide.columns) + 4 + 10
    assert wide["sec203_covered"].tolist() == slim["sec203_covered"].tolist() == [True, True, True]
    assert (
        wide["sec203_coverage_level"].tolist()
        == slim["sec203_coverage_level"].tolist()
        == ["mcd", "mcd", "county"]
    )
    assert wide["sec203_languages"].tolist() == slim["sec203_languages"].tolist()


def test_openfema_paginated_fetch_ct_legacy_vintage_territories_and_strict_guards() -> None:
    assert DEFAULT_PRE_ELECTION_DAYS == 95
    assert pre_election_window(2024) == (date(2024, 8, 2), date(2024, 11, 5))
    assert pre_election_window(2024, days_before=60) == (date(2024, 9, 6), date(2024, 11, 5))

    page0 = [
        {
            "id": "rec-ct-1",
            "disasterNumber": 4820,
            "femaDeclarationString": "DR-4820-CT",
            "state": "CT",
            "fipsStateCode": "09",
            "fipsCountyCode": "001",  # Legacy CT Fairfield County!
            "declarationType": "DR",
            "incidentType": "Severe Storm",
            "incidentBeginDate": "2024-08-18T00:00:00.000Z",
            "incidentEndDate": "2024-08-19T00:00:00.000Z",
            "declarationDate": "2024-09-20T00:00:00.000Z",
            "designatedArea": "Fairfield County",
        },
        {
            "id": "rec-nc-1",
            "disasterNumber": 4827,
            "femaDeclarationString": "DR-4827-NC",
            "state": "NC",
            "fipsStateCode": "37",
            "fipsCountyCode": "021",
            "declarationType": "DR",
            "incidentType": "Hurricane",
            "incidentBeginDate": "2024-09-25T15:30:00.500Z",
            "incidentEndDate": "2024-10-02T00:00:00.000Z",
            "declarationDate": "2024-09-28T00:00:00.000Z",
            "designatedArea": "Buncombe County",
        },
    ]
    page1 = [
        {
            "id": "rec-ak-1",
            "disasterNumber": 4859,
            "femaDeclarationString": "DR-4859-AK",
            "state": "AK",
            "fipsStateCode": "02",
            "fipsCountyCode": "180",
            "declarationType": "DR",
            "incidentType": "Severe Storm",
            "incidentBeginDate": "2024-10-20T00:00:00.000Z",
            "incidentEndDate": "2024-10-23T00:00:00.000Z",
            "declarationDate": "2025-01-10T00:00:00.000Z",
            "designatedArea": "Bering Strait REAA",
        },
        {
            "id": "rec-ak-2",
            "disasterNumber": 4859,
            "femaDeclarationString": "DR-4859-AK",
            "state": "AK",
            "fipsStateCode": "02",
            "fipsCountyCode": "188",
            "declarationType": "DR",
            "incidentType": "Severe Storm",
            "incidentBeginDate": "2024-10-20T00:00:00.000Z",
            "incidentEndDate": None,
            "declarationDate": "2025-01-10T00:00:00.000Z",
            "designatedArea": "Northwest Arctic Borough",
        },
        {
            "id": "rec-pr-1",
            "disasterNumber": 4850,
            "femaDeclarationString": "DR-4850-PR",
            "state": "PR",
            "fipsStateCode": "72",
            "fipsCountyCode": "001",
            "declarationType": "DR",
            "incidentType": "Tropical Storm",
            "incidentBeginDate": "2024-08-13T00:00:00.000Z",
            "incidentEndDate": "2024-08-15T00:00:00.000Z",
            "declarationDate": "2024-11-12T00:00:00.000Z",
            "designatedArea": "Adjuntas (Municipio)",
        },
        {
            "id": "rec-pr-2",
            "disasterNumber": 4850,
            "femaDeclarationString": "DR-4850-PR",
            "state": "PR",
            "fipsStateCode": "72",
            "fipsCountyCode": "007",
            "declarationType": "DR",
            "incidentType": "Tropical Storm",
            "incidentBeginDate": "2024-08-13T00:00:00.000Z",
            "incidentEndDate": "2024-08-15T00:00:00.000Z",
            "declarationDate": "2024-11-12T00:00:00.000Z",
            "designatedArea": "Aguas Buenas (Municipio)",
        },
        {
            "id": "rec-vi-1",
            "disasterNumber": 4841,
            "femaDeclarationString": "DR-4841-VI",
            "state": "VI",
            "fipsStateCode": "78",
            "fipsCountyCode": "010",
            "declarationType": "DR",
            "incidentType": "Tropical Storm",
            "incidentBeginDate": "2024-08-13T00:00:00.000Z",
            "incidentEndDate": "2024-08-15T00:00:00.000Z",
            "declarationDate": "2024-10-25T00:00:00.000Z",
            "designatedArea": "St. Croix (Island)",
        },
        {
            "id": "rec-mt-tribal",
            "disasterNumber": 4847,
            "femaDeclarationString": "DR-4847-MT",
            "state": "MT",
            "fipsStateCode": "30",
            "fipsCountyCode": "000",  # Tribal reservation non-county (NOT statewide!)
            "declarationType": "DR",
            "incidentType": "Severe Storm",
            "incidentBeginDate": "2024-09-10T00:00:00.000Z",
            "incidentEndDate": "2024-09-11T00:00:00.000Z",
            "declarationDate": "2024-10-15T00:00:00.000Z",
            "designatedArea": "Crow Indian Reservation",
        },
        {
            "id": "rec-wa-sw",
            "disasterNumber": 4900,
            "femaDeclarationString": "DR-4900-WA",
            "state": "WA",
            "fipsStateCode": "53",
            "fipsCountyCode": "000",  # Genuine Statewide declaration
            "declarationType": "DR",
            "incidentType": "Severe Storm",
            "incidentBeginDate": "2024-10-01T00:00:00.000Z",
            "incidentEndDate": "2024-10-03T00:00:00.000Z",
            "declarationDate": "2024-10-20T00:00:00.000Z",
            "designatedArea": "Statewide",
        },
    ]

    all_mock = [*page0, *page1]
    seen_skips: list[int] = []
    seen_orderbys: list[str] = []
    seen_filters: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        qs = parse_qs(urlparse(str(request.url)).query)
        seen_filters.append(qs["$filter"][0])
        seen_orderbys.append(qs["$orderby"][0])
        skip = int(qs["$skip"][0])
        top = int(qs["$top"][0])
        seen_skips.append(skip)
        return httpx.Response(
            200, json={"DisasterDeclarationsSummaries": all_mock[skip : skip + top]}
        )

    # Pass tz-aware datetime crossing UTC midnight: 2024-11-04T23:30:00-05:00 == 2024-11-05 UTC!
    end_tz = datetime(2024, 11, 4, 23, 30, 0, tzinfo=timezone(timedelta(hours=-5)))
    fema_df = fetch_openfema_disasters(
        start_date=datetime(2024, 8, 1, 12, 0, 0),
        end_date=end_tz,
        declaration_types=("DR",),
        page_size=4,
        transport=httpx.MockTransport(handler),
    )

    assert seen_skips == [0, 4, 8]
    assert set(seen_orderbys) == {"id asc"}
    assert "incidentBeginDate lt '2024-11-06T00:00:00.000Z'" in seen_filters[0]
    assert len(fema_df) == 9

    # R1-1 MAJOR #5: MT tribal 000 row is tribal/non-county (NOT statewide); WA "Statewide" IS!
    mt_row = fema_df[fema_df["state_abbr"] == "MT"].iloc[0]
    assert not bool(mt_row["is_statewide_declaration"])
    assert bool(mt_row["is_tribal_noncounty_declaration"])
    assert pd.isna(mt_row["county_fips_2020"])

    wa_row = fema_df[fema_df["state_abbr"] == "WA"].iloc[0]
    assert bool(wa_row["is_statewide_declaration"])
    assert not bool(wa_row["is_tribal_noncounty_declaration"])
    assert pd.isna(wa_row["county_fips_2020"])

    # Join onto EAVS geo bridge: CT town uses county_fips_2020="09001", AK + PR + VI roll up!
    ts_df = pd.DataFrame(
        {
            "Year": [2024] * 8,
            "State_Abbr": ["CT", "CT", "NC", "AK", "PR", "VI", "MT", "WA"],
            "FIPSCode": [
                "0900108070",
                "0900337070",
                "3702100000",
                "02000",
                None,
                None,
                "3011100000",
                "5303300000",
            ],
            "Jurisdiction_Name": [
                "BRIDGEPORT TOWN",
                "HARTFORD TOWN",
                "BUNCOMBE COUNTY",
                "ALASKA",
                "PUERTO RICO",
                "U.S. VIRGIN ISLANDS",
                "YELLOWSTONE COUNTY",
                "KING COUNTY",
            ],
        }
    )
    geo_bridge = build_geo_bridge(ts_df, out_path=None)

    # Append a post-election disaster (2024-11-08) AND an EM row with NaN is_statewide_declaration
    # and missing fema_declaration_string to verify P1-3 guards!
    extra_rows = pd.DataFrame(
        {
            "disaster_number": pd.Series([4999, 3600], dtype=pd.ArrowDtype(pa.int64())),
            "fema_declaration_string": pd.Series([None, None], dtype=pd.ArrowDtype(pa.string())),
            "state_abbr": pd.Series(["CT", "CT"], dtype=pd.ArrowDtype(pa.string())),
            "fips_state_code": pd.Series(["09", "09"], dtype=pd.ArrowDtype(pa.string())),
            "fips_county_code": pd.Series(["003", "003"], dtype=pd.ArrowDtype(pa.string())),
            "county_fips_2020": pd.Series(["09003", "09003"], dtype=pd.ArrowDtype(pa.string())),
            "is_statewide_declaration": [False, np.nan],  # NaN must NOT evaluate truthy!
            "is_tribal_noncounty_declaration": [False, np.nan],
            "declaration_type": pd.Series(["DR", "EM"], dtype=pd.ArrowDtype(pa.string())),
            "incident_type": pd.Series(["Flood", "Severe Storm"], dtype=pd.ArrowDtype(pa.string())),
            "incident_begin_date": pd.Series(
                ["2024-11-08", "2024-10-01"], dtype=pd.ArrowDtype(pa.string())
            ),  # Post-election DR must be excluded
            "incident_end_date": pd.Series(
                ["2024-11-09", "2024-10-02"], dtype=pd.ArrowDtype(pa.string())
            ),
            "declaration_date": pd.Series(
                ["2024-11-10", "2024-10-03"], dtype=pd.ArrowDtype(pa.string())
            ),
            "designated_area": pd.Series(
                ["Hartford County", "Hartford County"], dtype=pd.ArrowDtype(pa.string())
            ),
        }
    )
    fema_plus = pd.concat([fema_df, extra_rows], ignore_index=True)

    joined_dr = join_openfema_to_eavs(fema_plus, geo_bridge, year=2024).set_index(
        "Jurisdiction_Name"
    )

    # Bridgeport CT matches DR-4820-CT via county_fips_2020='09001'; Hartford's post-election
    # 2024-11-08 DR is strictly excluded even with days_before=None!
    bpt = joined_dr.loc["BRIDGEPORT TOWN"]
    assert bpt["county_fips_2020"] == "09001" and bpt["county_fips_2022"] == "09120"
    assert bool(bpt["has_pre_election_dr"])
    assert int(bpt["dr_count"]) == 1
    assert bpt["disaster_numbers"] == "DR-4820-CT"
    assert int(bpt["days_before_election_min"]) == (date(2024, 11, 5) - date(2024, 8, 18)).days

    assert not bool(joined_dr.loc["HARTFORD TOWN", "has_pre_election_dr"])

    # When EM is included, NaN is_statewide_declaration is False (not truthy!) and prefix is "EM-".
    joined_em = join_openfema_to_eavs(
        fema_plus, geo_bridge, year=2024, declaration_types=("DR", "EM")
    ).set_index("Jurisdiction_Name")
    assert bool(joined_em.loc["HARTFORD TOWN", "has_pre_election_dr"])
    assert joined_em.loc["HARTFORD TOWN", "disaster_numbers"] == "EM-3600-CT"

    # Buncombe NC (Helene 2024-09-25 -> 41 days before 2024-11-05).
    nc = joined_dr.loc["BUNCOMBE COUNTY"]
    assert bool(nc["has_pre_election_dr"])
    assert int(nc["days_before_election_min"]) == 41
    assert nc["incident_types"] == "Hurricane"

    # AK, PR, and VI statewide/territory rollups!
    assert "fema_ak_declared_boroughs_count" not in joined_dr.columns
    ak = joined_dr.loc["ALASKA"]
    assert bool(ak["has_pre_election_dr"])
    assert int(ak["dr_count"]) == 1
    assert int(ak["fema_substate_declared_units_count"]) == 2
    assert int(ak["days_before_election_min"]) == 16

    pr = joined_dr.loc["PUERTO RICO"]
    assert bool(pr["has_pre_election_dr"])
    assert pr["disaster_numbers"] == "DR-4850-PR"
    assert int(pr["fema_substate_declared_units_count"]) == 2

    vi = joined_dr.loc["U.S. VIRGIN ISLANDS"]
    assert bool(vi["has_pre_election_dr"])
    assert vi["disaster_numbers"] == "DR-4841-VI"
    assert int(vi["fema_substate_declared_units_count"]) == 1

    # Montana tribal 000 declaration surfaces under state_* tribal columns, NEVER county DR!
    mt = joined_dr.loc["YELLOWSTONE COUNTY"]
    assert not bool(mt["has_pre_election_dr"])
    assert not bool(mt["has_statewide_declaration"])
    assert pd.isna(mt["statewide_disaster_numbers"])
    assert bool(mt["state_has_tribal_noncounty_declaration"])
    assert mt["state_tribal_noncounty_disaster_numbers"] == "DR-4847-MT"
    assert mt["state_tribal_noncounty_areas"] == "Crow Indian Reservation"
    assert "has_tribal_noncounty_declaration" not in joined_dr.columns
    assert "tribal_noncounty_disaster_numbers" not in joined_dr.columns
    assert "tribal_noncounty_areas" not in joined_dr.columns

    # Genuine WA "Statewide" 000 declaration populates BOTH has_statewide_declaration AND county
    # pre-election DR summary (has_pre_election_dr, dr_count, incident_types, days_before_min)!
    wa = joined_dr.loc["KING COUNTY"]
    assert bool(wa["has_pre_election_dr"])
    assert int(wa["dr_count"]) == 1
    assert wa["disaster_numbers"] == "DR-4900-WA"
    assert wa["incident_types"] == "Severe Storm"
    assert wa["earliest_incident_begin"] == "2024-10-01"
    assert wa["latest_incident_end"] == "2024-10-03"
    assert int(wa["days_before_election_min"]) == (date(2024, 11, 5) - date(2024, 10, 1)).days
    assert bool(wa["has_statewide_declaration"])
    assert wa["statewide_disaster_numbers"] == "DR-4900-WA"
    assert not bool(wa["state_has_tribal_noncounty_declaration"])
    assert pd.isna(wa["state_tribal_noncounty_disaster_numbers"])
    assert pd.isna(wa["state_tribal_noncounty_areas"])

    # Configurable pre-election window (days_before=60 excludes Aug 18 CT & Aug 13 PR/VI storms!).
    joined_60 = join_openfema_to_eavs(fema_plus, geo_bridge, year=2024, days_before=60).set_index(
        "Jurisdiction_Name"
    )
    assert not bool(joined_60.loc["BRIDGEPORT TOWN", "has_pre_election_dr"])
    assert not bool(joined_60.loc["PUERTO RICO", "has_pre_election_dr"])
    assert bool(joined_60.loc["BUNCOMBE COUNTY", "has_pre_election_dr"])
    assert bool(joined_60.loc["ALASKA", "has_pre_election_dr"])

    # Convenience wrapper fetch_pre_election_disasters computes exact exclusive next-day cutoff.
    win_filters: list[str] = []

    def win_handler(request: httpx.Request) -> httpx.Response:
        win_filters.append(parse_qs(urlparse(str(request.url)).query)["$filter"][0])
        return httpx.Response(200, json={"DisasterDeclarationsSummaries": []})

    empty_df = fetch_pre_election_disasters(
        2024, days_before=30, transport=httpx.MockTransport(win_handler)
    )
    assert empty_df.empty
    assert "2024-10-06T00:00:00.000Z" in win_filters[0]
    assert "lt '2024-11-06T00:00:00.000Z'" in win_filters[0]


def test_openfema_raw_json_capture_reuse_refresh_and_tamper_guards(tmp_path: Path) -> None:
    """R1-4 BLOCKER #3: OpenFEMA raw JSON capture persists atomically, reuses, and fails closed."""
    sample = [
        {
            "id": "rec-nc-1",
            "disasterNumber": 4827,
            "femaDeclarationString": "DR-4827-NC",
            "state": "NC",
            "fipsStateCode": "37",
            "fipsCountyCode": "021",
            "declarationType": "DR",
            "incidentType": "Hurricane",
            "incidentBeginDate": "2024-09-25T00:00:00.000Z",
            "incidentEndDate": "2024-10-02T00:00:00.000Z",
            "declarationDate": "2024-09-28T00:00:00.000Z",
            "designatedArea": "Buncombe County",
        }
    ]
    calls = 0

    def handler(_: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, json={"DisasterDeclarationsSummaries": sample})

    raw_cache = default_openfema_raw_path(2024, 95, raw_dir=tmp_path / "raw")
    df1 = fetch_pre_election_disasters(
        2024,
        days_before=95,
        raw_cache_path=raw_cache,
        transport=httpx.MockTransport(handler),
    )
    assert calls == 1
    assert raw_cache.exists()
    assert not list(raw_cache.parent.glob("*.tmp"))

    payload = json.loads(raw_cache.read_text(encoding="utf-8"))
    assert payload["metadata"]["record_count"] == 1
    assert payload["metadata"]["start_date"] == "2024-08-02"
    assert payload["metadata"]["end_date"] == "2024-11-05"
    assert len(payload["metadata"]["records_sha256"]) == 64

    # Second call reuses cached raw JSON with 0 HTTP hits.
    df2 = fetch_pre_election_disasters(
        2024,
        days_before=95,
        raw_cache_path=raw_cache,
        transport=httpx.MockTransport(handler),
    )
    assert calls == 1
    assert df2.equals(df1)

    # refresh=True forces live re-fetch.
    fetch_pre_election_disasters(
        2024,
        days_before=95,
        raw_cache_path=raw_cache,
        refresh=True,
        transport=httpx.MockTransport(handler),
    )
    assert calls == 2

    # Different window against existing cache fails closed unless refresh=True.
    with pytest.raises(ValueError, match="query window mismatch"):
        fetch_pre_election_disasters(
            2024,
            days_before=60,
            raw_cache_path=raw_cache,
            transport=httpx.MockTransport(handler),
        )

    # Tampered raw JSON fails closed on checksum mismatch.
    payload["records"][0]["designatedArea"] = "Tampered County"
    raw_cache.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(ValueError, match="checksum mismatch"):
        fetch_pre_election_disasters(
            2024,
            days_before=95,
            raw_cache_path=raw_cache,
            transport=httpx.MockTransport(handler),
        )


def test_openfema_statewide_dr_summary_dedup_and_state_scoped_tribal_columns() -> None:
    """R2-1 MAJOR M4: statewide DRs populate summaries + dedup; tribal cols are state-scoped."""
    fema_df = pd.DataFrame(
        {
            "disaster_number": pd.Series([4910, 4910, 4911, 4818], dtype=pd.ArrowDtype(pa.int64())),
            "fema_declaration_string": pd.Series(
                ["DR-4910-OR", "DR-4910-OR", "DR-4911-OR", "DR-4818-NY"],
                dtype=pd.ArrowDtype(pa.string()),
            ),
            "state_abbr": pd.Series(["OR", "OR", "OR", "NY"], dtype=pd.ArrowDtype(pa.string())),
            "fips_state_code": pd.Series(
                ["41", "41", "41", "36"], dtype=pd.ArrowDtype(pa.string())
            ),
            "fips_county_code": pd.Series(
                ["000", "051", "039", "000"], dtype=pd.ArrowDtype(pa.string())
            ),
            "county_fips_2020": pd.Series(
                [None, "41051", "41039", None], dtype=pd.ArrowDtype(pa.string())
            ),
            "is_statewide_declaration": pd.Series(
                [True, False, False, False], dtype=pd.ArrowDtype(pa.bool_())
            ),
            "is_tribal_noncounty_declaration": pd.Series(
                [False, False, False, True], dtype=pd.ArrowDtype(pa.bool_())
            ),
            "declaration_type": pd.Series(
                ["DR", "DR", "DR", "DR"], dtype=pd.ArrowDtype(pa.string())
            ),
            "incident_type": pd.Series(
                ["Wildfire", "Wildfire", "Flood", "Severe Storm"],
                dtype=pd.ArrowDtype(pa.string()),
            ),
            "incident_begin_date": pd.Series(
                ["2024-10-05", "2024-10-05", "2024-10-20", "2024-08-09"],
                dtype=pd.ArrowDtype(pa.string()),
            ),
            "incident_end_date": pd.Series(
                ["2024-10-08", "2024-10-08", "2024-10-22", "2024-08-10"],
                dtype=pd.ArrowDtype(pa.string()),
            ),
            "declaration_date": pd.Series(
                ["2024-10-12", "2024-10-12", "2024-10-25", "2024-09-12"],
                dtype=pd.ArrowDtype(pa.string()),
            ),
            "designated_area": pd.Series(
                [
                    "Statewide",
                    "Multnomah (County)",
                    "Lane (County)",
                    "St. Regis Mohawk Indian Reservation",
                ],
                dtype=pd.ArrowDtype(pa.string()),
            ),
        }
    )
    ts_df = pd.DataFrame(
        {
            "Year": [2024] * 4,
            "State_Abbr": ["OR", "OR", "OR", "NY"],
            "FIPSCode": ["4100500000", "4105100000", "4103900000", "3606100000"],
            "Jurisdiction_Name": [
                "CLACKAMAS COUNTY",  # Pure statewide DR only
                "MULTNOMAH COUNTY",  # Both statewide DR-4910-OR and county DR-4910-OR (dedup!)
                "LANE COUNTY",  # Statewide DR-4910-OR + county DR-4911-OR (dr_count == 2!)
                "NEW YORK COUNTY",  # Manhattan NY: tribal reservation is state-scoped only!
            ],
        }
    )
    bridge = build_geo_bridge(ts_df, out_path=None)
    joined = join_openfema_to_eavs(fema_df, bridge, year=2024).set_index("Jurisdiction_Name")

    # Clackamas County OR: pure genuine "Statewide" DR populates full pre-election summary.
    clack = joined.loc["CLACKAMAS COUNTY"]
    assert bool(clack["has_pre_election_dr"])
    assert int(clack["dr_count"]) == 1
    assert clack["disaster_numbers"] == "DR-4910-OR"
    assert clack["incident_types"] == "Wildfire"
    assert clack["earliest_incident_begin"] == "2024-10-05"
    assert clack["latest_incident_end"] == "2024-10-08"
    assert int(clack["days_before_election_min"]) == 31
    assert bool(clack["has_statewide_declaration"])
    assert clack["statewide_disaster_numbers"] == "DR-4910-OR"

    # Multnomah County OR: duplicate DR-4910-OR (statewide + county) deduplicates to dr_count == 1.
    mult = joined.loc["MULTNOMAH COUNTY"]
    assert bool(mult["has_pre_election_dr"])
    assert int(mult["dr_count"]) == 1
    assert mult["disaster_numbers"] == "DR-4910-OR"
    assert mult["incident_types"] == "Wildfire"
    assert int(mult["days_before_election_min"]) == 31
    assert bool(mult["has_statewide_declaration"])

    # Lane County OR: statewide DR-4910-OR + county DR-4911-OR combine cleanly to dr_count == 2.
    lane = joined.loc["LANE COUNTY"]
    assert bool(lane["has_pre_election_dr"])
    assert int(lane["dr_count"]) == 2
    assert lane["disaster_numbers"] == "DR-4910-OR; DR-4911-OR"
    assert lane["incident_types"] == "Flood; Wildfire"
    assert lane["earliest_incident_begin"] == "2024-10-05"
    assert lane["latest_incident_end"] == "2024-10-22"
    assert int(lane["days_before_election_min"]) == 16
    assert bool(lane["has_statewide_declaration"])
    assert lane["statewide_disaster_numbers"] == "DR-4910-OR"

    # Manhattan NY: St. Regis Mohawk reservation is surfaced strictly as state_* tribal columns.
    nyc = joined.loc["NEW YORK COUNTY"]
    assert not bool(nyc["has_pre_election_dr"])
    assert int(nyc["dr_count"]) == 0
    assert not bool(nyc["has_statewide_declaration"])
    assert bool(nyc["state_has_tribal_noncounty_declaration"])
    assert nyc["state_tribal_noncounty_disaster_numbers"] == "DR-4818-NY"
    assert nyc["state_tribal_noncounty_areas"] == "St. Regis Mohawk Indian Reservation"


def test_census_context_submodules_zero_runtime_warnings_and_cli_orchestration(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """R1-3 WARNING #10 & R1-2 P0 #1: zero runpy RuntimeWarnings + python -m census_context CLI."""
    for mod in (
        "census_context",
        "census_context.pipeline",
        "census_context.cvap_county",
        "census_context.sec203",
        "census_context.openfema",
    ):
        res = subprocess.run(
            [sys.executable, "-W", "error", "-m", mod, "--help"],
            capture_output=True,
            text=True,
            check=False,
        )
        assert res.returncode == 0, f"{mod} --help emitted warning/error: {res.stderr}"

    # End-to-end mocked CLI run of `python -m census_context` writing all external + enriched files.
    dat_bytes = _make_acs5_b29001_dat()
    sec_bytes = _make_sec203_zip_bytes()
    mock_manifest = {
        "acs5_b29001_2024": {
            "vintage": "2020-2024",
            "acs_end_year": 2024,
            "url": "https://example.test/acs5/acsdt5y2024-b29001.dat",
            "sha256sum": _sha256(dat_bytes),
            "cvap_rounding_grid": 1,
        },
        "vra_sec203_2021": {
            "determination_year": 2021,
            "url": "https://example.test/sec203/Sec203_PUF_2021_12_01.zip",
            "member_csv": "sect203_Determined_Areas_Only.csv",
            "encoding": "latin-1",
            "sha256sum": _sha256(sec_bytes),
        },
        "openfema_v2": {
            "endpoint": "https://example.test/openfema/DisasterDeclarationsSummaries",
            "county_fips_vintage": "county_fips_2020",
        },
    }
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps(mock_manifest), encoding="utf-8")

    fema_records = [
        {
            "id": "rec-ct-1",
            "disasterNumber": 4820,
            "femaDeclarationString": "DR-4820-CT",
            "state": "CT",
            "fipsStateCode": "09",
            "fipsCountyCode": "001",
            "declarationType": "DR",
            "incidentType": "Severe Storm",
            "incidentBeginDate": "2024-08-18T00:00:00.000Z",
            "incidentEndDate": "2024-08-19T00:00:00.000Z",
            "declarationDate": "2024-09-20T00:00:00.000Z",
            "designatedArea": "Fairfield County",
        },
        {
            "id": "rec-mt-tribal",
            "disasterNumber": 4847,
            "femaDeclarationString": "DR-4847-MT",
            "state": "MT",
            "fipsStateCode": "30",
            "fipsCountyCode": "000",
            "declarationType": "DR",
            "incidentType": "Severe Storm",
            "incidentBeginDate": "2024-08-06T00:00:00.000Z",
            "incidentEndDate": "2024-08-07T00:00:00.000Z",
            "declarationDate": "2024-10-15T00:00:00.000Z",
            "designatedArea": "Crow Indian Reservation",
        },
    ]

    def mock_http(request: httpx.Request) -> httpx.Response:
        path_str = request.url.path
        if path_str.endswith(".dat"):
            return httpx.Response(200, content=dat_bytes)
        if path_str.endswith(".zip"):
            return httpx.Response(200, content=sec_bytes)
        return httpx.Response(200, json={"DisasterDeclarationsSummaries": fema_records})

    mock_transport = httpx.MockTransport(mock_http)
    real_build_http_client = httpx.Client

    def fake_build_http_client(*, transport: httpx.BaseTransport | None = None) -> httpx.Client:
        return real_build_http_client(transport=transport or mock_transport)

    monkeypatch.setattr("census_context.config.build_http_client", fake_build_http_client)
    monkeypatch.setattr("census_context.openfema.build_http_client", fake_build_http_client)

    ts_df = pd.DataFrame(
        {
            "Year": [2024, 2024],
            "State_Abbr": ["CT", "IL"],
            "FIPSCode": ["0900108070", "1703100000"],
            "Jurisdiction_Name": ["BRIDGEPORT TOWN", "COOK COUNTY"],
            "regist_tot": [80_000, 1_500_000],
            "regist_actv": [70_000, 1_200_000],
            "turnout_tot": [45_000, 1_100_000],
        }
    )
    ts_path = tmp_path / "timeseries.parquet"
    ts_df.to_parquet(ts_path, index=False)
    bridge_path = tmp_path / "eavs_geo_bridge.parquet"
    build_geo_bridge(ts_df, out_path=bridge_path)

    raw_dir = tmp_path / "raw"
    ext_dir = tmp_path / "external"
    out_dir = tmp_path / "enriched" / "census_context"
    census_context_main(
        [
            "--year",
            "2024",
            "--days-before",
            "95",
            "--timeseries-parquet",
            str(ts_path),
            "--geo-bridge-parquet",
            str(bridge_path),
            "--raw-dir",
            str(raw_dir),
            "--external-dir",
            str(ext_dir),
            "--out-dir",
            str(out_dir),
            "--manifest",
            str(manifest_path),
        ]
    )

    assert (ext_dir / "county_cvap_5yr.parquet").exists()
    assert (ext_dir / "vra_sec203.parquet").exists()
    assert (ext_dir / "openfema_disasters.parquet").exists()
    assert (raw_dir / "openfema" / "openfema_2024_d95.json").exists()
    cvap_out = pd.read_parquet(out_dir / "cvap_5yr_county_2024.parquet")
    sec_out = pd.read_parquet(out_dir / "sec203_eavs_2024.parquet")
    fema_out = pd.read_parquet(out_dir / "openfema_pre_election_2024.parquet")
    assert len(cvap_out) == 2
    assert len(sec_out) == 2 and bool(sec_out["sec203_covered"].all())
    assert len(fema_out) == 2
    assert not bool(fema_out["has_statewide_declaration"].any())
    assert bool(
        fema_out.set_index("Jurisdiction_Name").loc["BRIDGEPORT TOWN", "has_pre_election_dr"]
    )


def test_config_reexports_removed_ensure_cached_raw_and_default_window_consistency(
    tmp_path: Path,
) -> None:
    """R2-2 P2 #6 & R2-4 BLOCKER #1: no dead eavs re-exports, single 95d default, cached guard."""
    removed_reexports = (
        "RAW_DATA_DIR",
        "STATE_ABBR_TO_FIPS",
        "STATE_FIPS_TO_ABBR",
        "align_eavs_geo_bridge",
        "PARQUET_KWARGS",
        "apply_arrow_schema",
        "clean_opt_str",
        "clean_opt_str_scalar",
        "write_parquet_atomic",
    )
    for name in removed_reexports:
        assert not hasattr(census_context_config, name), f"Dead re-export still present: {name}"
    cc_paths = census_context_config.paths_for(tmp_path / "cc_root")
    cc_root = (tmp_path / "cc_root").resolve()
    assert cc_paths.raw_dir == cc_root / "raw" / "census_context"
    assert cc_paths.external_dir == cc_root / "external"
    assert cc_paths.out_dir == cc_root / "enriched" / "census_context"
    assert cc_paths.county_cvap_parquet == cc_root / "external" / "county_cvap_5yr.parquet"
    assert cc_paths.sec203_parquet == cc_root / "external" / "vra_sec203.parquet"
    assert cc_paths.openfema_parquet == cc_root / "external" / "openfema_disasters.parquet"
    # R3-4 INVARIANT 1: ensure_cached_raw moved to census_context.pipeline; config has zero
    # census_context imports (no circular import cycle).
    assert not hasattr(census_context_config, "ensure_cached_raw")
    config_tree = ast.parse(Path(census_context_config.__file__).read_text(encoding="utf-8"))
    for node in ast.walk(config_tree):
        if isinstance(node, ast.ImportFrom) and node.module:
            assert not node.module.startswith("census_context"), (
                f"Circular import found in census_context/config.py: {node.module}"
            )
        elif isinstance(node, ast.Import):
            for alias in node.names:
                assert not alias.name.startswith("census_context"), (
                    f"Circular import found in census_context/config.py: {alias.name}"
                )

    # Single canonical default window across openfema, pipeline, and ensure_cached_raw,
    # and __main__.py remains a pure CLI delegator without transitional re-exports.
    assert DEFAULT_PRE_ELECTION_DAYS == 95
    main_tree = ast.parse(
        (Path(census_context_pipeline_mod.__file__).parent / "__main__.py").read_text(
            encoding="utf-8"
        )
    )
    main_imported = {
        alias.name
        for node in ast.walk(main_tree)
        if isinstance(node, ast.ImportFrom)
        for alias in node.names
    }
    assert main_imported == {"annotations", "main"}
    assert run_census_context_pipeline is census_context_pipeline_mod.run_census_context_pipeline
    assert ensure_cached_raw is census_context_pipeline_mod.ensure_cached_raw
    assert (
        inspect.signature(run_census_context_pipeline).parameters["days_before"].default
        == DEFAULT_PRE_ELECTION_DAYS
    )
    assert (
        inspect.signature(ensure_cached_raw).parameters["days_before"].default
        == DEFAULT_PRE_ELECTION_DAYS
    )

    raw_dir = tmp_path / "raw"
    acs_expected = manifest_asset_raw_path("acs5_b29001_2024", raw_dir=raw_dir)
    sec_expected = manifest_asset_raw_path("vra_sec203_2021", raw_dir=raw_dir)
    fema_expected = default_openfema_raw_path(2024, 95, raw_dir=raw_dir)
    assert acs_expected == raw_dir / "acs5_b29001" / "2024" / "acsdt5y2024-b29001.dat"
    assert sec_expected == raw_dir / "vra_sec203" / "2021" / "Sec203_PUF_2021_12_01.zip"

    # Missing all 3 files fails closed with FileNotFoundError.
    with pytest.raises(FileNotFoundError, match="Missing cached census_context raw file"):
        ensure_cached_raw(year=2024, days_before=95, raw_dir=raw_dir)

    # Partial cache (2 of 3 present) still fails closed naming the missing OpenFEMA file.
    acs_expected.parent.mkdir(parents=True, exist_ok=True)
    acs_expected.write_bytes(b"dat")
    sec_expected.parent.mkdir(parents=True, exist_ok=True)
    sec_expected.write_bytes(b"zip")
    with pytest.raises(FileNotFoundError, match="openfema_2024_d95.json"):
        ensure_cached_raw(year=2024, days_before=95, raw_dir=raw_dir)

    # All 3 present -> returns canonical path mapping.
    fema_expected.parent.mkdir(parents=True, exist_ok=True)
    fema_expected.write_text("{}", encoding="utf-8")
    resolved = ensure_cached_raw(year=2024, days_before=95, raw_dir=raw_dir)
    assert resolved == {
        "acs5_b29001": acs_expected,
        "vra_sec203": sec_expected,
        "openfema": fema_expected,
    }


def test_cli_skip_downloads_and_custom_timeseries_no_global_bridge_leak(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """R2-4 BLOCKER #1 & R2-3 Finding 5: --skip-downloads fail-closed + full-ts bridge isolation."""
    dat_bytes = _make_acs5_b29001_dat()
    sec_bytes = _make_sec203_zip_bytes()
    mock_manifest = {
        "acs5_b29001_2024": {
            "vintage": "2020-2024",
            "acs_end_year": 2024,
            "url": "https://example.test/acs5/acsdt5y2024-b29001.dat",
            "sha256sum": _sha256(dat_bytes),
            "cvap_rounding_grid": 1,
        },
        "vra_sec203_2021": {
            "determination_year": 2021,
            "url": "https://example.test/sec203/Sec203_PUF_2021_12_01.zip",
            "member_csv": "sect203_Determined_Areas_Only.csv",
            "encoding": "latin-1",
            "sha256sum": _sha256(sec_bytes),
        },
        "openfema_v2": {
            "endpoint": "https://example.test/openfema/DisasterDeclarationsSummaries",
            "county_fips_vintage": "county_fips_2020",
        },
    }
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps(mock_manifest), encoding="utf-8")

    # Multi-year custom timeseries (2022 + 2024) with >15% regist_tot jump in 2024 (no sibling
    # bridge). Auto-build must use FULL ts_df (not single-year slice) and ignore global bridge!
    ts_df = pd.DataFrame(
        {
            "Year": [2022, 2024, 2022, 2024],
            "State_Abbr": ["CT", "CT", "IL", "IL"],
            "FIPSCode": ["0900108070", "0900108070", "1703100000", "1703100000"],
            "Jurisdiction_Name": [
                "BRIDGEPORT TOWN",
                "BRIDGEPORT TOWN",
                "COOK COUNTY",
                "COOK COUNTY",
            ],
            "regist_tot": [50_000, 80_000, 1_500_000, 1_550_000],  # CT +60% jump, IL +3.3%
            "regist_actv": [45_000, 70_000, 1_200_000, 1_240_000],
            "turnout_tot": [30_000, 45_000, 1_050_000, 1_100_000],
        }
    )
    custom_ts_dir = tmp_path / "custom_ts"
    custom_ts_dir.mkdir()
    ts_path = custom_ts_dir / "timeseries.parquet"
    ts_df.to_parquet(ts_path, index=False)

    # Plant a poisoned global GEO_BRIDGE_PATH elsewhere; custom --timeseries-parquet must NEVER
    # read it (only sibling bridge next to ts_path or explicit --geo-bridge-parquet).
    poison_bridge = tmp_path / "global_cleaned" / "eavs_geo_bridge.parquet"
    poison_bridge.parent.mkdir(parents=True)
    pd.DataFrame(
        {
            "eavs_row_id": ["POISON"],
            "canonical_geo_id": ["99999"],
            "Year": [2024],
            "State_Abbr": ["ZZ"],
            "FIPSCode": ["9999900000"],
            "Jurisdiction_Name": ["POISON COUNTY"],
            "county_fips_2020": ["99999"],
            "county_fips_2022": ["99999"],
            "geo_resolution": ["county"],
            "regist_tot_jump_flag": [False],
        }
    ).to_parquet(poison_bridge, index=False)
    monkeypatch.setattr("eavs.geo_bridge.GEO_BRIDGE_PATH", poison_bridge)

    raw_dir = tmp_path / "raw"
    ext_dir = tmp_path / "external"
    out_dir = tmp_path / "enriched" / "census_context"

    # 1. Conflicting --skip-downloads + --refresh-openfema fails closed immediately.
    with pytest.raises(ValueError, match="Conflicting flags"):
        census_context_main(
            [
                "--skip-downloads",
                "--refresh-openfema",
                "--timeseries-parquet",
                str(ts_path),
                "--raw-dir",
                str(raw_dir),
                "--external-dir",
                str(ext_dir),
                "--out-dir",
                str(out_dir),
                "--manifest",
                str(manifest_path),
            ]
        )

    # 2. --skip-downloads with unpopulated raw_dir fails closed with FileNotFoundError.
    with pytest.raises(FileNotFoundError, match="Missing cached census_context raw file"):
        census_context_main(
            [
                "--skip-downloads",
                "--timeseries-parquet",
                str(ts_path),
                "--raw-dir",
                str(raw_dir),
                "--external-dir",
                str(ext_dir),
                "--out-dir",
                str(out_dir),
                "--manifest",
                str(manifest_path),
            ]
        )

    # 3. Populate all 3 raw files locally (including valid OpenFEMA d95 raw JSON cache),
    # then run --skip-downloads with a failing HTTP trap to prove zero HTTP calls!
    acs_raw = manifest_asset_raw_path(
        "acs5_b29001_2024", raw_dir=raw_dir, manifest_path=manifest_path
    )
    acs_raw.parent.mkdir(parents=True, exist_ok=True)
    acs_raw.write_bytes(dat_bytes)

    sec_raw = manifest_asset_raw_path(
        "vra_sec203_2021", raw_dir=raw_dir, manifest_path=manifest_path
    )
    sec_raw.parent.mkdir(parents=True, exist_ok=True)
    sec_raw.write_bytes(sec_bytes)

    fema_records = [
        {
            "id": "rec-ct-1",
            "disasterNumber": 4820,
            "femaDeclarationString": "DR-4820-CT",
            "state": "CT",
            "fipsStateCode": "09",
            "fipsCountyCode": "001",
            "declarationType": "DR",
            "incidentType": "Severe Storm",
            "incidentBeginDate": "2024-08-18T00:00:00.000Z",
            "incidentEndDate": "2024-08-19T00:00:00.000Z",
            "declarationDate": "2024-09-20T00:00:00.000Z",
            "designatedArea": "Fairfield County",
        }
    ]
    fema_raw = default_openfema_raw_path(2024, 95, raw_dir=raw_dir)
    fetch_pre_election_disasters(
        2024,
        days_before=95,
        raw_cache_path=fema_raw,
        manifest_path=manifest_path,
        transport=httpx.MockTransport(
            lambda _: httpx.Response(200, json={"DisasterDeclarationsSummaries": fema_records})
        ),
    )

    http_attempts = 0

    def fail_on_http(request: httpx.Request) -> httpx.Response:
        nonlocal http_attempts
        http_attempts += 1
        raise AssertionError(f"Unexpected HTTP request under --skip-downloads: {request.url}")

    real_client = httpx.Client
    monkeypatch.setattr(
        "census_context.config.build_http_client",
        lambda *, transport=None: real_client(
            transport=transport or httpx.MockTransport(fail_on_http)
        ),
    )
    monkeypatch.setattr(
        "census_context.openfema.build_http_client",
        lambda *, transport=None: real_client(
            transport=transport or httpx.MockTransport(fail_on_http)
        ),
    )

    census_context_main(
        [
            "--skip-downloads",
            "--timeseries-parquet",
            str(ts_path),
            "--raw-dir",
            str(raw_dir),
            "--external-dir",
            str(ext_dir),
            "--out-dir",
            str(out_dir),
            "--manifest",
            str(manifest_path),
        ]
    )
    assert http_attempts == 0

    fema_out = pd.read_parquet(out_dir / "openfema_pre_election_2024.parquet").set_index(
        "Jurisdiction_Name"
    )
    # Poison global bridge was NOT leaked, and full-timeseries bridge preserved 2022->2024 jump!
    assert set(fema_out.index) == {"BRIDGEPORT TOWN", "COOK COUNTY"}
    assert bool(fema_out.loc["BRIDGEPORT TOWN", "regist_tot_jump_flag"])
    assert not bool(fema_out.loc["COOK COUNTY", "regist_tot_jump_flag"])
    assert bool(fema_out.loc["BRIDGEPORT TOWN", "has_pre_election_dr"])


def test_parsers_and_validation_guards_fail_closed(tmp_path: Path) -> None:
    # ACS 5-yr parser guards: bad header, negative estimate, duplicate county FIPS.
    bad_hdr = tmp_path / "bad_hdr.dat"
    bad_hdr.write_text("WRONG|B29001_E001|B29001_M001\n0500000US01001|100|10\n", encoding="utf-8")
    with pytest.raises(ValueError, match="Unexpected ACS 5-yr B29001 header"):
        parse_acs5_county_b29001(bad_hdr)

    neg_dat = tmp_path / "neg.dat"
    neg_dat.write_text("GEO_ID|B29001_E001|B29001_M001\n0500000US01001|-5|10\n", encoding="utf-8")
    with pytest.raises(ValueError, match="Negative value"):
        parse_acs5_county_b29001(neg_dat)

    dup_dat = tmp_path / "dup.dat"
    dup_dat.write_text(
        "GEO_ID|B29001_E001|B29001_M001\n0500000US01001|100|10\n0500000US01001|100|10\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="Duplicate county FIPS"):
        parse_acs5_county_b29001(dup_dat)

    # VRA §203 direct parse_sec203_zip Arrow dtype check & missing member fail-closed.
    good_zip = tmp_path / "sec203.zip"
    good_zip.write_bytes(_make_sec203_zip_bytes())
    parsed_sec = parse_sec203_zip(good_zip, determination_year=2026)
    assert parsed_sec["ST"].dtype == pd.ArrowDtype(pa.string())
    assert parsed_sec["VACIT"].dtype == pd.ArrowDtype(pa.int64())
    assert parsed_sec["LEPPCT"].dtype == pd.ArrowDtype(pa.float64())
    assert (parsed_sec["determination_year"] == 2026).all()

    bad_zip = tmp_path / "bad_sec203.zip"
    with zipfile.ZipFile(bad_zip, "w") as zf:
        zf.writestr("other.csv", "a,b\n1,2\n")
    with pytest.raises(ValueError, match="Expected exactly 1 ZIP member"):
        parse_sec203_zip(bad_zip)

    # OpenFEMA strict date parsing, max_pages validation, and payload validation guards.
    with pytest.raises(ValueError, match="cannot exceed"):
        fetch_openfema_disasters(start_date="2024-11-05", end_date="2024-09-01")
    with pytest.raises(ValueError, match="Invalid ISO date"):
        fetch_openfema_disasters(start_date="2024-11-05GARBAGE", end_date="2024-11-05")
    with pytest.raises(ValueError, match="max_pages"):
        fetch_openfema_disasters(start_date="2024-10-01", end_date="2024-10-02", max_pages=0)
    with pytest.raises(ValueError, match="Unexpected OpenFEMA v2 response"):
        fetch_openfema_disasters(
            start_date="2024-10-01",
            end_date="2024-10-02",
            transport=httpx.MockTransport(lambda _: httpx.Response(200, json={"unexpected": []})),
        )


def test_county_cvap_excludes_all_88_consolidated_townships_and_scopes_fips_errata(
    tmp_path: Path,
) -> None:
    """R3-1 MINOR-1 & R3-2 P2 #4: exclude all--88 townships from partial flag & scope errata."""
    cvap_df = pd.DataFrame(
        {
            "county_fips_2022": ["23003", "23017", "23021", "23029", "23005"],
            "cvap_5yr_est": [10_000, 10_000, 10_000, 10_000, 10_000],
            "cvap_5yr_moe": [200, 200, 200, 200, 200],
            "cvap_5yr_vintage": ["2020-2024"] * 5,
            "race_schema_vintage": ["spd15_1997"] * 5,
            "cvap_rounding_grid": [1] * 5,
        }
    )

    # 1. Cleaned Parquet + sentinels_df:
    #    - 23003 (Aroostook): 2 active towns + 1 all--88 consolidated township -> UNMASKED!
    #    - 23017 (Oxford): 2 active towns + 1 mixed (-88, -88, -99) township -> PARTIAL (masked)!
    #    - 23021 (Piscataquis): 2 active towns + 1 blank (no -88) township -> PARTIAL (masked)!
    #    - 23029 (Washington): 2 active towns where 1 reports reg/actv and has turnout_tot=-88
    #      (2022 ME turnout-only consolidation pattern) -> UNMASKED!
    #    - 23005 (Cumberland): 1 active town + 1 all--88 township -> UNMASKED!
    ts_cleaned = pd.DataFrame(
        {
            "eavs_row_id": [
                "2024|ME|2300310565|CARIBOU CITY|1",
                "2024|ME|2300327050|FORT KENT TOWN|1",
                "2024|ME|2300313900|CONNOR TWP|1",
                "2024|ME|2301704545|BETHEL TOWN|1",
                "2024|ME|2301756205|OXFORD TOWN|1",
                "2024|ME|2301742835|MAGALLOWAY TWP|1",
                "2024|ME|2302118475|DOVER-FOXCROFT TOWN|1",
                "2024|ME|2302129850|GREENVILLE TOWN|1",
                "2024|ME|2302137095|KINGSBURY PLT|1",
                "2024|ME|2302909585|CALAIS CITY|1",
                "2024|ME|2302942450|MACHIAS TOWN|1",
                "2024|ME|2300560545|PORTLAND CITY|1",
                "2024|ME|2300599999|UNORG TWP|1",
            ],
            "Year": [2024] * 13,
            "State_Abbr": ["ME"] * 13,
            "FIPSCode": [
                "2300310565",
                "2300327050",
                "2300313900",
                "2301704545",
                "2301756205",
                "2301742835",
                "2302118475",
                "2302129850",
                "2302137095",
                "2302909585",
                "2302942450",
                "2300560545",
                "2300599999",
            ],
            "Jurisdiction_Name": [
                "CARIBOU CITY",
                "FORT KENT TOWN",
                "CONNOR TWP",
                "BETHEL TOWN",
                "OXFORD TOWN",
                "MAGALLOWAY TWP",
                "DOVER-FOXCROFT TOWN",
                "GREENVILLE TOWN",
                "KINGSBURY PLT",
                "CALAIS CITY",
                "MACHIAS TOWN",
                "PORTLAND CITY",
                "UNORG TWP",
            ],
            "regist_tot": [
                5_000,
                3_000,
                np.nan,
                4_000,
                3_500,
                np.nan,
                4_000,
                3_000,
                np.nan,
                4_000,
                3_000,
                8_000,
                np.nan,
            ],
            "regist_actv": [
                4_500,
                2_800,
                np.nan,
                3_800,
                3_200,
                np.nan,
                3_800,
                2_800,
                np.nan,
                3_800,
                2_800,
                7_500,
                np.nan,
            ],
            "turnout_tot": [
                4_000,
                2_900,
                np.nan,
                3_200,
                2_800,
                np.nan,
                3_100,
                2_400,
                np.nan,
                3_000,
                np.nan,
                7_000,
                np.nan,
            ],
        }
    )
    sentinels_df = pd.DataFrame(
        {
            "eavs_row_id": [
                "2024|ME|2300313900|CONNOR TWP|1",
                "2024|ME|2300313900|CONNOR TWP|1",
                "2024|ME|2300313900|CONNOR TWP|1",
                "2024|ME|2301742835|MAGALLOWAY TWP|1",
                "2024|ME|2301742835|MAGALLOWAY TWP|1",
                "2024|ME|2301742835|MAGALLOWAY TWP|1",
                "2024|ME|2302942450|MACHIAS TOWN|1",
                "2024|ME|2300599999|UNORG TWP|1",
                "2024|ME|2300599999|UNORG TWP|1",
            ],
            "Year": [2024] * 9,
            "State_Abbr": ["ME"] * 9,
            "FIPSCode": [
                "2300313900",
                "2300313900",
                "2300313900",
                "2301742835",
                "2301742835",
                "2301742835",
                "2302942450",
                "2300599999",
                "2300599999",
            ],
            "Jurisdiction_Name": [
                "CONNOR TWP",
                "CONNOR TWP",
                "CONNOR TWP",
                "MAGALLOWAY TWP",
                "MAGALLOWAY TWP",
                "MAGALLOWAY TWP",
                "MACHIAS TOWN",
                "UNORG TWP",
                "UNORG TWP",
            ],
            "variable": [
                "regist_tot",
                "regist_actv",
                "turnout_tot",
                "regist_tot",
                "regist_actv",
                "turnout_tot",
                "turnout_tot",
                "regist_tot",
                "turnout_tot",
            ],
            "sentinel_code": [-88, -88, -88, -88, -88, -99, -88, -88, -77],
        }
    )
    bridge = build_geo_bridge(ts_cleaned, out_path=None)
    joined = join_county_cvap_to_eavs(
        cvap_df, ts_cleaned, bridge, year=2024, sentinels_df=sentinels_df
    ).set_index("county_fips_2022")

    # 23003: 3 total jurisdictions, 1 all--88 -> 2 active, 2/2 reporting -> UNMASKED!
    aroostook = joined.loc["23003"]
    assert int(aroostook["eavs_jurisdictions_in_county"]) == 3
    assert int(aroostook["turnout_tot_reporting_jurisdictions"]) == 2
    assert not bool(aroostook["is_partial_county_reporting"])
    assert pd.isna(aroostook["county_rate_suppressed_reason"])
    assert float(aroostook["county_registration_rate"]) == pytest.approx(0.80)
    assert float(aroostook["county_turnout_rate_cvap"]) == pytest.approx(0.69)

    # 23005: 2 jurisdictions, 1 consolidated (-88 regist_tot, -77 turnout_tot) -> UNMASKED!
    cumb = joined.loc["23005"]
    assert int(cumb["eavs_jurisdictions_in_county"]) == 2
    assert not bool(cumb["is_partial_county_reporting"])
    assert float(cumb["county_turnout_rate_cvap"]) == pytest.approx(0.70)

    # 23029: 2022 ME turnout-only consolidation (numeric reg/actv, turnout_tot=-88, no -99) ->
    # excluded from turnout active denominator without masking 100%-reported registration rates!
    wash = joined.loc["23029"]
    assert int(wash["eavs_jurisdictions_in_county"]) == 2
    assert int(wash["regist_tot_reporting_jurisdictions"]) == 2
    assert int(wash["turnout_tot_reporting_jurisdictions"]) == 1
    assert not bool(wash["is_partial_county_reporting"])
    assert pd.isna(wash["county_rate_suppressed_reason"])
    assert float(wash["county_registration_rate"]) == pytest.approx(0.70)
    assert float(wash["county_active_registration_rate"]) == pytest.approx(0.66)
    assert float(wash["county_turnout_rate_cvap"]) == pytest.approx(0.30)

    # 23017 (mixed -88/-99) and 23021 (unconfirmed blank) -> STILL MASKED!
    for fips_partial in ("23017", "23021"):
        row = joined.loc[fips_partial]
        assert bool(row["is_partial_county_reporting"]), f"{fips_partial} must stay partial"
        assert row["county_rate_suppressed_reason"] == "partial_county_reporting"
        assert pd.isna(row["county_turnout_rate_cvap"])

    # 2. Inline raw -88 without sentinels_df also excludes consolidated township cleanly!
    ts_inline = pd.DataFrame(
        {
            "Year": [2024, 2024, 2024],
            "State_Abbr": ["ME", "ME", "ME"],
            "FIPSCode": ["2300310565", "2300327050", "2300313900"],
            "Jurisdiction_Name": ["CARIBOU CITY", "FORT KENT TOWN", "CONNOR TWP"],
            "regist_tot": [5_000, 3_000, -88],
            "regist_actv": [4_500, 2_800, -88],
            "turnout_tot": [4_000, 2_900, -88],
        }
    )
    inline_joined = join_county_cvap_to_eavs(cvap_df, ts_inline, year=2024).set_index(
        "county_fips_2022"
    )
    assert not bool(inline_joined.loc["23003", "is_partial_county_reporting"])
    assert float(inline_joined.loc["23003", "county_turnout_rate_cvap"]) == pytest.approx(0.69)

    # 3. Canonical extract_fips_shift_errata (replacing private _extract_fips_shift_errata)
    #    ignores single-jurisdiction scopes while honoring "multi_jurisdiction" and "statewide"!
    assert not hasattr(census_context_cvap_mod, "_extract_fips_shift_errata")
    custom_errata = pd.DataFrame(
        {
            "erratum_id": [
                "ME_SINGLE_COUNTY_FIPS_TYPO",
                "ME_SINGLE_JURIS_FIPS_TYPO",
                "VT_MULTI_FIPS_SHIFT",
                "NH_STATEWIDE_FIPS_SHIFT",
            ],
            "state_abbr": ["ME", "ME", "VT", "NH"],
            "years": ["2024", "2024", "2024", "2024"],
            "scope": ["jurisdiction", "single_jurisdiction", "multi_jurisdiction", "statewide"],
            "affected_columns": ["FIPSCode", "FIPSCode", "FIPSCode;regist_tot", "FIPSCode"],
        }
    )
    err_map = extract_fips_shift_errata(custom_errata)
    assert ("ME", 2024) not in err_map
    assert err_map[("VT", 2024)] == ["VT_MULTI_FIPS_SHIFT"]
    assert err_map[("NH", 2024)] == ["NH_STATEWIDE_FIPS_SHIFT"]

    me_scoped = join_county_cvap_to_eavs(
        cvap_df, ts_inline, year=2024, errata_df=custom_errata
    ).set_index("county_fips_2022")
    assert pd.isna(me_scoped.loc["23003", "county_rate_suppressed_reason"])
    assert float(me_scoped.loc["23003", "county_turnout_rate_cvap"]) == pytest.approx(0.69)

    # 4. Pipeline auto-loads sibling *_sentinels.parquet so ME all--88 townships stay unmasked.
    ts_dir = tmp_path / "cleaned"
    ts_dir.mkdir()
    ts_path = ts_dir / "timeseries.parquet"
    ts_me = ts_cleaned[ts_cleaned["FIPSCode"].str.startswith("23003")].copy()
    ts_me.to_parquet(ts_path, index=False)
    sentinels_df[sentinels_df["FIPSCode"].str.startswith("23003")].to_parquet(
        ts_dir / "timeseries_sentinels.parquet", index=False
    )

    dat_bytes = ("GEO_ID|B29001_E001|B29001_M001\n0500000US23003|10000|200\n").encode("utf-8")
    sec_bytes = _make_sec203_zip_bytes()
    mock_manifest = {
        "acs5_b29001_2024": {
            "vintage": "2020-2024",
            "acs_end_year": 2024,
            "url": "https://example.test/acs5/acsdt5y2024-b29001.dat",
            "sha256sum": _sha256(dat_bytes),
            "cvap_rounding_grid": 1,
        },
        "vra_sec203_2021": {
            "determination_year": 2021,
            "url": "https://example.test/sec203/Sec203_PUF_2021_12_01.zip",
            "member_csv": "sect203_Determined_Areas_Only.csv",
            "encoding": "latin-1",
            "sha256sum": _sha256(sec_bytes),
        },
        "openfema_v2": {
            "endpoint": "https://example.test/openfema/DisasterDeclarationsSummaries",
            "county_fips_vintage": "county_fips_2020",
        },
    }
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps(mock_manifest), encoding="utf-8")
    raw_dir = tmp_path / "raw"
    acs_raw = manifest_asset_raw_path(
        "acs5_b29001_2024", raw_dir=raw_dir, manifest_path=manifest_path
    )
    acs_raw.parent.mkdir(parents=True, exist_ok=True)
    acs_raw.write_bytes(dat_bytes)
    sec_raw = manifest_asset_raw_path(
        "vra_sec203_2021", raw_dir=raw_dir, manifest_path=manifest_path
    )
    sec_raw.parent.mkdir(parents=True, exist_ok=True)
    sec_raw.write_bytes(sec_bytes)
    fema_raw = default_openfema_raw_path(2024, 95, raw_dir=raw_dir)
    fetch_pre_election_disasters(
        2024,
        days_before=95,
        raw_cache_path=fema_raw,
        manifest_path=manifest_path,
        transport=httpx.MockTransport(
            lambda _: httpx.Response(200, json={"DisasterDeclarationsSummaries": []})
        ),
    )

    outputs = run_census_context_pipeline(
        year=2024,
        timeseries_parquet=ts_path,
        raw_dir=raw_dir,
        external_dir=tmp_path / "external",
        out_dir=tmp_path / "enriched",
        manifest_path=manifest_path,
        skip_downloads=True,
    )
    pipe_cvap = pd.read_parquet(outputs["cvap_5yr_county"]).set_index("county_fips_2022")
    assert not bool(pipe_cvap.loc["23003", "is_partial_county_reporting"])
    assert pd.isna(pipe_cvap.loc["23003", "county_rate_suppressed_reason"])
    assert float(pipe_cvap.loc["23003", "county_turnout_rate_cvap"]) == pytest.approx(0.69)

    # 5. Pipeline --sentinels-path fails closed when missing and loads an explicit non-sibling file.
    with pytest.raises(FileNotFoundError, match="Sentinel ledger"):
        run_census_context_pipeline(
            year=2024,
            timeseries_parquet=ts_path,
            sentinels_path=tmp_path / "missing_sentinels.parquet",
            raw_dir=raw_dir,
            external_dir=tmp_path / "external_missing_sent",
            out_dir=tmp_path / "enriched_missing_sent",
            manifest_path=manifest_path,
            skip_downloads=True,
        )

    alt_ts_dir = tmp_path / "cleaned_no_sibling"
    alt_ts_dir.mkdir()
    alt_ts_path = alt_ts_dir / "timeseries.parquet"
    ts_me.to_parquet(alt_ts_path, index=False)
    explicit_sent_path = tmp_path / "external_sentinels_ledger.parquet"
    sentinels_df[sentinels_df["FIPSCode"].str.startswith("23003")].to_parquet(
        explicit_sent_path, index=False
    )
    explicit_out_dir = tmp_path / "enriched_explicit_sent"
    census_context_main(
        [
            "--year",
            "2024",
            "--timeseries-parquet",
            str(alt_ts_path),
            "--sentinels-path",
            str(explicit_sent_path),
            "--raw-dir",
            str(raw_dir),
            "--external-dir",
            str(tmp_path / "external_explicit_sent"),
            "--out-dir",
            str(explicit_out_dir),
            "--manifest",
            str(manifest_path),
            "--skip-downloads",
        ]
    )
    explicit_cvap = pd.read_parquet(explicit_out_dir / "cvap_5yr_county_2024.parquet").set_index(
        "county_fips_2022"
    )
    assert not bool(explicit_cvap.loc["23003", "is_partial_county_reporting"])
    assert pd.isna(explicit_cvap.loc["23003", "county_rate_suppressed_reason"])
    assert float(explicit_cvap.loc["23003", "county_turnout_rate_cvap"]) == pytest.approx(0.69)


def test_county_cvap_tightened_88_guard_rejects_regist_actv_only_and_partial_sentinels() -> None:
    """R4 B1: regist_actv=-88 alone or partial/-77-only sentinels never exclude active units."""
    cvap_df = pd.DataFrame(
        {
            "county_fips_2022": ["23003", "23005", "23007", "23009", "23011"],
            "cvap_5yr_est": [10_000] * 5,
            "cvap_5yr_moe": [200] * 5,
            "cvap_5yr_vintage": ["2020-2024"] * 5,
            "race_schema_vintage": ["spd15_1997"] * 5,
            "cvap_rounding_grid": [1] * 5,
        }
    )
    ts_df = pd.DataFrame(
        {
            "eavs_row_id": [
                # 23003: Town 2 has regist_actv=-88 alone with blank reg/turnout -> PARTIAL!
                "2024|ME|2300310565|CARIBOU|1",
                "2024|ME|2300313900|ACTV88_BLANK|1",
                # 23005: Town 2 has regist_actv=-88 while regist_tot/turnout_tot are -99 -> PARTIAL!
                "2024|ME|2300560545|PORTLAND|1",
                "2024|ME|2300599999|ACTV88_99|1",
                # 23007: Town 2 has regist_actv=-88 with valid positive reg/turnout -> UNMASKED!
                "2024|ME|2300700001|TOWN_A|1",
                "2024|ME|2300700002|ACTV88_VALID|1",
                # 23009: Town 2 has regist_tot=-88 only while turnout_tot is blank -> PARTIAL!
                "2024|ME|2300908780|BUCKSPORT|1",
                "2024|ME|2300999999|REG88_ONLY|1",
                # 23011: Town 2 has regist_tot=-77 and turnout_tot=-77 (no -88) -> PARTIAL!
                "2024|ME|2301100001|AUGUSTA|1",
                "2024|ME|2301199999|SKIP77_ONLY|1",
            ],
            "Year": [2024] * 10,
            "State_Abbr": ["ME"] * 10,
            "FIPSCode": [
                "2300310565",
                "2300313900",
                "2300560545",
                "2300599999",
                "2300700001",
                "2300700002",
                "2300908780",
                "2300999999",
                "2301100001",
                "2301199999",
            ],
            "Jurisdiction_Name": [
                "CARIBOU",
                "ACTV88_BLANK",
                "PORTLAND",
                "ACTV88_99",
                "TOWN_A",
                "ACTV88_VALID",
                "BUCKSPORT",
                "REG88_ONLY",
                "AUGUSTA",
                "SKIP77_ONLY",
            ],
            "regist_tot": [5_000, np.nan, 5_000, -99, 4_000, 3_000, 5_000, -88, 5_000, -77],
            "regist_actv": [4_500, -88, 4_500, -88, -88, -88, 4_500, -88, 4_500, -77],
            "turnout_tot": [4_000, np.nan, 4_000, -99, 3_000, 2_500, 4_000, np.nan, 4_000, -77],
        }
    )
    bridge = build_geo_bridge(ts_df, out_path=None)
    joined = join_county_cvap_to_eavs(cvap_df, ts_df, bridge, year=2024).set_index(
        "county_fips_2022"
    )

    for fips_partial in ("23003", "23005", "23009", "23011"):
        row = joined.loc[fips_partial]
        assert bool(row["is_partial_county_reporting"]), f"{fips_partial} must remain partial"
        assert row["county_rate_suppressed_reason"] == "partial_county_reporting"
        assert pd.isna(row["county_turnout_rate_cvap"])

    # 23007: both towns report valid regist_tot & turnout_tot while regist_actv=-88 -> NOT dropped!
    c23007 = joined.loc["23007"]
    assert not bool(c23007["is_partial_county_reporting"])
    assert pd.isna(c23007["county_rate_suppressed_reason"])
    assert int(c23007["turnout_tot_reporting_jurisdictions"]) == 2
    assert float(c23007["county_turnout_rate_cvap"]) == pytest.approx(0.55)
    assert float(c23007["county_registration_rate"]) == pytest.approx(0.70)
    assert pd.isna(c23007["county_active_registration_rate"])


def test_county_cvap_2022_me_turnout_consolidation_and_monotonic_guard() -> None:
    """R5 B: 2022 ME turnout -88 consolidation unmasks clean counties; active>total guard nulls."""
    cvap_df = pd.DataFrame(
        {
            "county_fips_2022": ["23003", "23017", "24039", "01001"],
            "cvap_5yr_est": [10_000, 10_000, 1_000, 1_000],
            "cvap_5yr_moe": [200, 200, 50, 50],
            "cvap_5yr_vintage": ["2020-2024"] * 4,
            "race_schema_vintage": ["spd15_1997"] * 4,
            "cvap_rounding_grid": [1] * 4,
        }
    )
    ts_df = pd.DataFrame(
        {
            "Year": [2022, 2022, 2022, 2022, 2022, 2022, 2022, 2022],
            "State_Abbr": ["ME", "ME", "ME", "ME", "ME", "ME", "MD", "AL"],
            "FIPSCode": [
                # 23003: 2 active towns + 1 turnout-consolidated (-88) township -> UNMASKED!
                "2300310565",
                "2300327050",
                "2300313900",
                # 23017: 1 active + 1 turnout-consolidated (-88) + 1 missing (-99) -> MASKED!
                "2301704545",
                "2301742835",
                "2301756205",
                # 24039: Somerset MD-like active > total inversion -> both reg rates nulled!
                "2403900000",
                # 01001: Exact active == total equality -> both reg rates preserved!
                "0100100000",
            ],
            "Jurisdiction_Name": [
                "CARIBOU CITY",
                "FORT KENT TOWN",
                "CONNOR TWP",
                "BETHEL TOWN",
                "MAGALLOWAY TWP",
                "OXFORD TOWN",
                "SOMERSET COUNTY",
                "AUTAUGA COUNTY",
            ],
            "regist_tot": [4_000, 3_670, 330, 4_000, 32, 3_000, 950, 1_000],
            "regist_actv": [3_800, 3_457, 243, 3_800, 26, 2_800, 1_050, 1_000],
            "turnout_tot": [3_000, 2_500, -88, 2_800, -88, -99, 700, 800],
        }
    )
    bridge = build_geo_bridge(ts_df, out_path=None)

    warnings: list[str] = []
    sink_id = logger.add(warnings.append, level="WARNING")
    try:
        joined = join_county_cvap_to_eavs(cvap_df, ts_df, bridge, year=2022).set_index(
            "county_fips_2022"
        )
    finally:
        logger.remove(sink_id)

    # 23003: 2022 ME consolidation unmasks registration AND turnout without distorting counts.
    c23003 = joined.loc["23003"]
    assert int(c23003["eavs_jurisdictions_in_county"]) == 3
    assert int(c23003["regist_tot_reporting_jurisdictions"]) == 3
    assert int(c23003["turnout_tot_reporting_jurisdictions"]) == 2
    assert not bool(c23003["is_partial_county_reporting"])
    assert pd.isna(c23003["county_rate_suppressed_reason"])
    assert float(c23003["county_registration_rate"]) == pytest.approx(0.80)
    assert float(c23003["county_active_registration_rate"]) == pytest.approx(0.75)
    assert float(c23003["county_turnout_rate_cvap"]) == pytest.approx(0.55)

    # 23017: genuine -99 missing turnout still triggers partial_county_reporting masking.
    c23017 = joined.loc["23017"]
    assert bool(c23017["is_partial_county_reporting"])
    assert c23017["county_rate_suppressed_reason"] == "partial_county_reporting"
    assert pd.isna(c23017["county_registration_rate"])
    assert pd.isna(c23017["county_turnout_rate_cvap"])

    # 24039: monotonic guard suppresses BOTH registration rates while preserving turnout & counts.
    md = joined.loc["24039"]
    assert pd.isna(md["county_registration_rate"])
    assert pd.isna(md["county_active_registration_rate"])
    assert float(md["county_turnout_rate_cvap"]) == pytest.approx(0.70)
    assert float(md["regist_tot"]) == pytest.approx(950.0)
    assert float(md["regist_actv"]) == pytest.approx(1_050.0)
    assert not bool(md["county_rate_exceeds_one_flag"])
    assert any("monotonic invariant violation" in msg and "MD 24039" in msg for msg in warnings)

    # 01001: exact equality (active == total) is NOT suppressed.
    al = joined.loc["01001"]
    assert float(al["county_registration_rate"]) == pytest.approx(1.0)
    assert float(al["county_active_registration_rate"]) == pytest.approx(1.0)
    assert float(al["county_turnout_rate_cvap"]) == pytest.approx(0.80)


def test_openfema_dr_count_includes_unnumbered_declarations_and_deduplicates() -> None:
    """R3-3 Finding 9: dr_count counts distinct unnumbered declarations alongside numbered ones."""
    election_day = date(2024, 11, 5)
    # 1. Mixed: 1 numbered + 1 distinct unnumbered -> dr_count == 2!
    summary_mixed = census_context_openfema_mod._summarize_declarations(
        [
            {
                "disaster_number": 4820,
                "fema_declaration_string": "DR-4820-CT",
                "incident_type": "Severe Storm",
                "incident_begin_date": "2024-08-18",
                "incident_end_date": "2024-08-19",
            },
            {
                "disaster_number": None,
                "fema_declaration_string": "DR-9999-CT",
                "incident_type": "Flood",
                "incident_begin_date": "2024-10-01",
                "incident_end_date": "2024-10-02",
            },
        ],
        election_day,
    )
    assert summary_mixed[0] is True
    assert summary_mixed[1] == 2
    assert summary_mixed[2] == "DR-4820-CT; DR-9999-CT"
    assert summary_mixed[3] == "Flood; Severe Storm"

    # 2. Duplicate string across numbered and unnumbered -> deduplicates to dr_count == 1!
    summary_dup = census_context_openfema_mod._summarize_declarations(
        [
            {
                "disaster_number": 4820,
                "fema_declaration_string": "DR-4820-CT",
                "incident_type": "Severe Storm",
                "incident_begin_date": "2024-08-18",
            },
            {
                "disaster_number": None,
                "fema_declaration_string": "DR-4820-CT",
                "incident_type": "Severe Storm",
                "incident_begin_date": "2024-08-18",
            },
        ],
        election_day,
    )
    assert summary_dup[1] == 1
    assert summary_dup[2] == "DR-4820-CT"

    # 3. End-to-end join_openfema_to_eavs preserves mixed numbered + unnumbered dr_count == 2.
    fema_df = pd.DataFrame(
        {
            "disaster_number": pd.Series([4820, pd.NA], dtype=pd.ArrowDtype(pa.int64())),
            "fema_declaration_string": pd.Series(
                ["DR-4820-CT", "DR-9999-CT"], dtype=pd.ArrowDtype(pa.string())
            ),
            "state_abbr": pd.Series(["CT", "CT"], dtype=pd.ArrowDtype(pa.string())),
            "fips_state_code": pd.Series(["09", "09"], dtype=pd.ArrowDtype(pa.string())),
            "fips_county_code": pd.Series(["001", "001"], dtype=pd.ArrowDtype(pa.string())),
            "county_fips_2020": pd.Series(["09001", "09001"], dtype=pd.ArrowDtype(pa.string())),
            "is_statewide_declaration": pd.Series([False, False], dtype=pd.ArrowDtype(pa.bool_())),
            "is_tribal_noncounty_declaration": pd.Series(
                [False, False], dtype=pd.ArrowDtype(pa.bool_())
            ),
            "declaration_type": pd.Series(["DR", "DR"], dtype=pd.ArrowDtype(pa.string())),
            "incident_type": pd.Series(["Severe Storm", "Flood"], dtype=pd.ArrowDtype(pa.string())),
            "incident_begin_date": pd.Series(
                ["2024-08-18", "2024-10-01"], dtype=pd.ArrowDtype(pa.string())
            ),
            "incident_end_date": pd.Series(
                ["2024-08-19", "2024-10-02"], dtype=pd.ArrowDtype(pa.string())
            ),
            "declaration_date": pd.Series(
                ["2024-09-20", "2024-10-05"], dtype=pd.ArrowDtype(pa.string())
            ),
            "designated_area": pd.Series(
                ["Fairfield County", "Fairfield County"], dtype=pd.ArrowDtype(pa.string())
            ),
        }
    )
    ts_ct = pd.DataFrame(
        {
            "Year": [2024],
            "State_Abbr": ["CT"],
            "FIPSCode": ["0900108070"],
            "Jurisdiction_Name": ["BRIDGEPORT TOWN"],
        }
    )
    joined = join_openfema_to_eavs(fema_df, build_geo_bridge(ts_ct, out_path=None), year=2024)
    assert int(joined.iloc[0]["dr_count"]) == 2
    assert joined.iloc[0]["disaster_numbers"] == "DR-4820-CT; DR-9999-CT"


def test_submodule_clis_skip_downloads_offline_fail_closed_and_zero_http(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Submodule CLIs (`cvap_county`, `sec203`, `openfema`) support `--skip-downloads` offline."""
    dat_bytes = _make_acs5_b29001_dat()
    sec_bytes = _make_sec203_zip_bytes()
    mock_manifest = {
        "acs5_b29001_2024": {
            "vintage": "2020-2024",
            "acs_end_year": 2024,
            "url": "https://example.test/acs5/acsdt5y2024-b29001.dat",
            "sha256sum": _sha256(dat_bytes),
            "cvap_rounding_grid": 1,
        },
        "vra_sec203_2021": {
            "determination_year": 2021,
            "url": "https://example.test/sec203/Sec203_PUF_2021_12_01.zip",
            "member_csv": "sect203_Determined_Areas_Only.csv",
            "encoding": "latin-1",
            "sha256sum": _sha256(sec_bytes),
        },
        "openfema_v2": {
            "endpoint": "https://example.test/openfema/DisasterDeclarationsSummaries",
            "county_fips_vintage": "county_fips_2020",
        },
    }
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps(mock_manifest), encoding="utf-8")

    raw_dir = tmp_path / "raw"
    cvap_out = tmp_path / "out" / "cvap.parquet"
    sec_out = tmp_path / "out" / "sec203.parquet"
    fema_out = tmp_path / "out" / "openfema.parquet"
    fema_raw = default_openfema_raw_path(2024, 95, raw_dir=raw_dir)

    # Trap any HTTP attempt across all 3 submodules.
    http_hits = 0

    def fail_http(request: httpx.Request) -> httpx.Response:
        nonlocal http_hits
        http_hits += 1
        raise AssertionError(f"Unexpected HTTP call in offline mode: {request.url}")

    real_client = httpx.Client
    monkeypatch.setattr(
        "census_context.config.build_http_client",
        lambda *, transport=None: real_client(
            transport=transport or httpx.MockTransport(fail_http)
        ),
    )
    monkeypatch.setattr(
        "census_context.openfema.build_http_client",
        lambda *, transport=None: real_client(
            transport=transport or httpx.MockTransport(fail_http)
        ),
    )

    # 1. Missing raw caches fail closed with FileNotFoundError and 0 HTTP calls.
    with pytest.raises(FileNotFoundError, match="Offline mode"):
        census_context_cvap_mod.main(
            [
                "--skip-downloads",
                "--raw-dir",
                str(raw_dir),
                "--out",
                str(cvap_out),
                "--manifest",
                str(manifest_path),
            ]
        )
    with pytest.raises(FileNotFoundError, match="Offline mode"):
        census_context_sec203_mod.main(
            [
                "--skip-downloads",
                "--raw-dir",
                str(raw_dir),
                "--out",
                str(sec_out),
                "--manifest",
                str(manifest_path),
            ]
        )
    with pytest.raises(FileNotFoundError, match="Offline mode"):
        census_context_openfema_mod.main(
            [
                "--skip-downloads",
                "--raw-cache-path",
                str(fema_raw),
                "--out",
                str(fema_out),
            ]
        )
    with pytest.raises(ValueError, match="Conflicting flags"):
        census_context_openfema_mod.main(
            [
                "--skip-downloads",
                "--refresh",
                "--raw-cache-path",
                str(fema_raw),
                "--out",
                str(fema_out),
            ]
        )
    assert http_hits == 0

    # 2. Populate valid caches and run all 3 CLIs with --skip-downloads (0 HTTP calls).
    acs_raw = manifest_asset_raw_path(
        "acs5_b29001_2024", raw_dir=raw_dir, manifest_path=manifest_path
    )
    acs_raw.parent.mkdir(parents=True, exist_ok=True)
    acs_raw.write_bytes(dat_bytes)

    sec_raw = manifest_asset_raw_path(
        "vra_sec203_2021", raw_dir=raw_dir, manifest_path=manifest_path
    )
    sec_raw.parent.mkdir(parents=True, exist_ok=True)
    sec_raw.write_bytes(sec_bytes)

    fetch_pre_election_disasters(
        2024,
        days_before=95,
        raw_cache_path=fema_raw,
        manifest_path=manifest_path,
        transport=httpx.MockTransport(
            lambda _: httpx.Response(
                200,
                json={
                    "DisasterDeclarationsSummaries": [
                        {
                            "id": "rec-1",
                            "disasterNumber": 4820,
                            "femaDeclarationString": "DR-4820-CT",
                            "state": "CT",
                            "fipsStateCode": "09",
                            "fipsCountyCode": "001",
                            "declarationType": "DR",
                            "incidentType": "Severe Storm",
                            "incidentBeginDate": "2024-08-18T00:00:00.000Z",
                            "incidentEndDate": "2024-08-19T00:00:00.000Z",
                            "declarationDate": "2024-09-20T00:00:00.000Z",
                            "designatedArea": "Fairfield County",
                        }
                    ]
                },
            )
        ),
    )

    census_context_cvap_mod.main(
        [
            "--skip-downloads",
            "--raw-dir",
            str(raw_dir),
            "--out",
            str(cvap_out),
            "--manifest",
            str(manifest_path),
        ]
    )
    census_context_sec203_mod.main(
        [
            "--skip-downloads",
            "--raw-dir",
            str(raw_dir),
            "--out",
            str(sec_out),
            "--manifest",
            str(manifest_path),
        ]
    )
    census_context_openfema_mod.main(
        [
            "--skip-downloads",
            "--raw-cache-path",
            str(fema_raw),
            "--out",
            str(fema_out),
        ]
    )
    assert http_hits == 0
    assert len(pd.read_parquet(cvap_out)) == 9
    assert len(pd.read_parquet(sec_out)) == 20
    assert len(pd.read_parquet(fema_out)) == 1


@pytest.mark.network
def test_live_substate_cvap_sec203_and_openfema_against_real_eavs(tmp_path: Path) -> None:
    """Opt-in network verification against live Census/OpenFEMA + real 2024 EAVS."""
    ts_path = _resolve_real_timeseries_path()
    if not ts_path.exists():
        pytest.skip(
            f"Real EAVS timeseries Parquet not found at {ts_path}; "
            "set EAVS_TIMESERIES_PATH or run `just clean-timeseries` first."
        )
    ts_full = pd.read_parquet(ts_path)
    ts24 = ts_full[ts_full["Year"] == 2024].copy()
    bridge24 = build_geo_bridge(ts24, out_path=None)
    sent_path = ts_path.with_name(f"{ts_path.stem}_sentinels.parquet")
    sent24 = None
    if sent_path.is_file():
        sent_full = pd.read_parquet(sent_path)
        sent24 = sent_full[sent_full["Year"] == 2024].copy()

    # 1. Live 5-year ACS B29001 (2024) SHA-256 verified + >=98% (100%) county match.
    cvap_df = build_county_cvap_5yr(
        acs_end_year=2024,
        raw_dir=tmp_path / "raw",
        out_path=tmp_path / "county_cvap_5yr.parquet",
    )
    assert len(cvap_df) == 3222
    assert (cvap_df["cvap_rounding_grid"] == 1).all()
    cvap_joined = join_county_cvap_to_eavs(cvap_df, ts24, bridge24, year=2024, sentinels_df=sent24)
    non_wi_terr = cvap_joined[
        ~cvap_joined["State_Abbr"].isin(["WI", "AK", "AS", "GU", "MP", "PR", "VI"])
    ]
    matched_counties = int(non_wi_terr["cvap_5yr_est"].notna().sum())
    total_counties = len(non_wi_terr)
    assert total_counties == 3042
    assert matched_counties == 3042
    assert (matched_counties / total_counties) >= 0.98
    wi_rows = cvap_joined[cvap_joined["State_Abbr"] == "WI"]
    assert len(wi_rows) == 72
    assert wi_rows["is_partial_wi_county"].all()
    assert (wi_rows["county_rate_suppressed_reason"] == "partial_wi_county_mcd_exclusion").all()
    assert wi_rows["county_registration_rate"].isna().all()
    assert wi_rows["county_turnout_rate_cvap"].isna().all()
    vt_rows = cvap_joined[cvap_joined["State_Abbr"] == "VT"]
    assert len(vt_rows) == 14
    assert (
        vt_rows["county_rate_suppressed_reason"] == "upstream_errata:VT_S_TOWN_FIPS_SHIFT"
    ).all()
    assert vt_rows["county_registration_rate"].isna().all()
    assert vt_rows["county_turnout_rate_cvap"].isna().all()
    assert not vt_rows["county_rate_exceeds_one_flag"].any()
    assert len(cvap_joined[cvap_joined["State_Abbr"] == "CT"]) == 9  # 9 CT Planning Regions!
    if sent24 is not None:
        me_rows = cvap_joined[cvap_joined["State_Abbr"] == "ME"].set_index("county_fips_2022")
        assert not me_rows["is_partial_county_reporting"].any()
        for fips_me in ("23003", "23017", "23021", "23029"):
            assert pd.isna(me_rows.loc[fips_me, "county_rate_suppressed_reason"])
            assert 0.60 <= float(me_rows.loc[fips_me, "county_turnout_rate_cvap"]) <= 0.85

    # 2. Live VRA §203 (2021 PUF) SHA-256 verified + 100% coverage mapping across all 3 tiers.
    sec_df = build_sec203_table(
        determination_year=2021,
        raw_dir=tmp_path / "raw",
        out_path=tmp_path / "vra_sec203.parquet",
    )
    assert len(sec_df) == 391
    assert "Doña Ana County" in set(sec_df["NAMELSAD"].tolist())
    sec_joined = join_sec203_to_eavs(sec_df, ts24, bridge24)
    assert len(sec_joined) == len(ts24)

    # Statewide: CA (58) + FL (67) + TX (254) = 379 rows.
    assert set(sec_joined[sec_joined["sec203_statewide_covered"]]["State_Abbr"].unique()) == {
        "CA",
        "FL",
        "TX",
    }
    # Non-AK County: all 232 non-AK covered county FIPS present in 2024 EAVS matched!
    covered_non_ak_fips = set(
        (
            sec_df[(sec_df["LEVEL"] == "County") & (sec_df["ST"] != "02")]["ST"]
            + sec_df[(sec_df["LEVEL"] == "County") & (sec_df["ST"] != "02")]["CNTY"]
        ).tolist()
    )
    matched_non_ak_fips = set(
        sec_joined[sec_joined["sec203_county_covered"]]["county_fips_2020"].dropna().tolist()
    )
    assert covered_non_ak_fips == matched_non_ak_fips
    assert len(matched_non_ak_fips) == 232

    # AK 13 covered boroughs rolled up onto statewide AK row.
    ak_row = sec_joined[sec_joined["State_Abbr"] == "AK"].iloc[0]
    assert ak_row["sec203_coverage_level"] == "statewide_ak_boroughs"
    assert int(ak_row["sec203_ak_covered_boroughs_count"]) == 13

    # MCDs: 50 WI + 10 CT + 19 MA + 3 RI = 82 direct MCDs + 3 MI partial-county rollups (4 MCDs).
    mcd_by_st = (
        sec_joined[sec_joined["sec203_coverage_level"] == "mcd"]
        .groupby("State_Abbr")
        .size()
        .to_dict()
    )
    assert mcd_by_st == {"CT": 10, "MA": 19, "RI": 3, "WI": 50}
    mi_partial = sec_joined[sec_joined["sec203_partial_county_mcd"]]
    assert set(mi_partial["county_fips_2020"].tolist()) == {"26005", "26159", "26163"}

    # 3. Live OpenFEMA v2 Aug-Nov 2024 CT legacy (DR-4820-CT) + PR/VI territory rollups + Fall DRs.
    fema_df = fetch_openfema_disasters(
        start_date="2024-08-01",
        end_date="2024-11-05",
        declaration_types=("DR",),
        raw_cache_path=tmp_path / "openfema_2024_live.json",
    )
    assert len(fema_df) > 400
    assert not fema_df["is_statewide_declaration"].any()
    assert fema_df["is_tribal_noncounty_declaration"].any()
    fema_joined = join_openfema_to_eavs(fema_df, bridge24, year=2024)
    assert int(fema_joined["has_statewide_declaration"].sum()) == 0
    assert int(fema_joined["state_has_tribal_noncounty_declaration"].sum()) > 0
    # CT DR-4820-CT covers legacy 09001 (Fairfield), 09005 (Litchfield), 09009 (New Haven).
    ct_dr = fema_joined[(fema_joined["State_Abbr"] == "CT") & fema_joined["has_pre_election_dr"]]
    assert set(ct_dr["county_fips_2020"].unique().tolist()) == {"09001", "09005", "09009"}
    # PR (DR-4850-PR, 38 municipios) and VI (DR-4841-VI, 3 islands) roll up onto territory rows!
    pr_row = fema_joined[fema_joined["State_Abbr"] == "PR"].iloc[0]
    assert bool(pr_row["has_pre_election_dr"])
    assert "DR-4850-PR" in str(pr_row["disaster_numbers"])
    assert int(pr_row["fema_substate_declared_units_count"]) >= 38
    vi_row = fema_joined[fema_joined["State_Abbr"] == "VI"].iloc[0]
    assert bool(vi_row["has_pre_election_dr"])
    assert "DR-4841-VI" in str(vi_row["disaster_numbers"])
    assert int(vi_row["fema_substate_declared_units_count"]) >= 3

    # Pre-election 60-day Fall 2024 window (Helene/Milton/AK):
    fema_fall = fetch_pre_election_disasters(2024, days_before=60)
    fema_fall_joined = join_openfema_to_eavs(fema_fall, bridge24, year=2024, days_before=60)
    matched_fall_counties = fema_fall_joined[
        fema_fall_joined["has_pre_election_dr"] & (fema_fall_joined["State_Abbr"] != "AK")
    ]["county_fips_2020"].nunique()
    assert matched_fall_counties >= 350
    assert "fema_ak_declared_boroughs_count" not in fema_fall_joined.columns
    ak_fall = fema_fall_joined[fema_fall_joined["State_Abbr"] == "AK"].iloc[0]
    assert int(ak_fall["fema_substate_declared_units_count"]) == 2
