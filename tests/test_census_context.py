"""Offline mocked tests (+ opt-in @pytest.mark.network tests) for census_context connectors."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
import io
import json
import os
from pathlib import Path
import re
from urllib.parse import parse_qs, urlparse
import zipfile

from census_context import (
    CD119_METHODOLOGY_NOTE,
    GEOCORR_WEIGHT_BASIS,
    MANIFEST_PATH,
    MI_SEC203_MCD_TO_COUNTY,
    SEC203_COVERAGE_LEVELS,
    allocate_county_metrics_to_cd119,
    build_county_cvap_5yr,
    build_geocorr_cd119_url,
    build_sec203_table,
    download_acs5_b29001,
    download_sec203_zip,
    extract_geocorr_csv_url,
    fetch_geocorr_cd119,
    fetch_openfema_disasters,
    fetch_pre_election_disasters,
    join_county_cvap_to_eavs,
    join_openfema_to_eavs,
    join_sec203_to_eavs,
    load_manifest,
    parse_acs5_county_b29001,
    parse_geocorr_cd119_csv,
    parse_sec203_zip,
    pre_election_window,
    state_to_geocorr_code,
)
import httpx
from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from eavs.config import CLEANED_DATA_DIR
from eavs.download import DEFAULT_USER_AGENT
from eavs.geo_bridge import build_geo_bridge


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
        "geocorr_2022_cd119",
    }.issubset(manifest.keys())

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

    gc = manifest["geocorr_2022_cd119"]
    assert gc["weight_basis"] == "pop20"
    assert gc["program"] == "apps.geocorr2022.sas"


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
    # AND exposes per-metric reporting counts (1/2 reporting for regist_actv vs 2/2 for regist_tot).
    ct = joined.loc[(2024, "09110")]
    assert int(ct["eavs_jurisdictions_in_county"]) == 2
    assert int(ct["regist_tot_reporting_jurisdictions"]) == 2
    assert int(ct["regist_actv_reporting_jurisdictions"]) == 1
    assert int(ct["turnout_tot_reporting_jurisdictions"]) == 2
    assert not bool(ct["is_partial_wi_county"])
    assert float(ct["regist_tot"]) == pytest.approx(144_000.0)
    assert float(ct["regist_actv"]) == pytest.approx(80_000.0)
    assert float(ct["turnout_tot"]) == pytest.approx(72_000.0)
    assert float(ct["county_registration_rate"]) == pytest.approx(144_000 / 720_000)
    assert float(ct["county_turnout_rate_cvap"]) == pytest.approx(72_000 / 720_000)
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

    # WI 2024 municipality rollup is partial, whereas WI 2008 whole-county row is NOT partial!
    assert bool(joined.loc[(2024, "55079"), "is_partial_wi_county"])
    assert not bool(joined.loc[(2008, "55109"), "is_partial_wi_county"])

    # Empty filtered year preserves canonical Arrow dtypes & rejects bool year.
    empty_joined = join_county_cvap_to_eavs(cvap_df, ts_df, geo_bridge, year=2016)
    assert empty_joined.empty
    assert empty_joined["Year"].dtype == pd.ArrowDtype(pa.int64())
    assert empty_joined["is_partial_wi_county"].dtype == pd.ArrowDtype(pa.bool_())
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
            "regist_tot": [128, 828, 500, np.nan, np.nan, 4_000, 3_000, 4_000, -99, 950],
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

    # Multi-jurisdiction ME counties with missing turnout or masked regist_tot -> partial = True.
    assert bool(joined.loc["23003", "is_partial_county_reporting"])
    assert bool(joined.loc["23017", "is_partial_county_reporting"])

    # Active registration rate > 1.0 triggers county_rate_exceeds_one_flag even if reg_rate <= 1.0.
    al_actv = joined.loc["01003"]
    assert float(al_actv["county_registration_rate"]) == pytest.approx(0.95)
    assert float(al_actv["county_active_registration_rate"]) == pytest.approx(1.05)
    assert bool(al_actv["county_rate_exceeds_one_flag"])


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
            "id": "rec-mt-sw",
            "disasterNumber": 4847,
            "femaDeclarationString": "DR-4847-MT",
            "state": "MT",
            "fipsStateCode": "30",
            "fipsCountyCode": "000",  # Statewide / tribal reservation non-county
            "declarationType": "DR",
            "incidentType": "Severe Storm",
            "incidentBeginDate": "2024-09-10T00:00:00.000Z",
            "incidentEndDate": "2024-09-11T00:00:00.000Z",
            "declarationDate": "2024-10-15T00:00:00.000Z",
            "designatedArea": "Crow Indian Reservation",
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
        page_size=3,
        transport=httpx.MockTransport(handler),
    )

    assert seen_skips == [0, 3, 6]
    assert set(seen_orderbys) == {"id asc"}
    assert "incidentBeginDate lt '2024-11-06T00:00:00.000Z'" in seen_filters[0]
    assert len(fema_df) == 8

    # Statewide/tribal fipsCountyCode=='000' -> is_statewide_declaration=True, county_fips_2020=NA.
    mt_row = fema_df[fema_df["state_abbr"] == "MT"].iloc[0]
    assert bool(mt_row["is_statewide_declaration"])
    assert pd.isna(mt_row["county_fips_2020"])

    # Join onto EAVS geo bridge: CT town uses county_fips_2020="09001", AK + PR + VI roll up!
    ts_df = pd.DataFrame(
        {
            "Year": [2024] * 7,
            "State_Abbr": ["CT", "CT", "NC", "AK", "PR", "VI", "MT"],
            "FIPSCode": [
                "0900108070",
                "0900337070",
                "3702100000",
                "02000",
                None,
                None,
                "3011100000",
            ],
            "Jurisdiction_Name": [
                "BRIDGEPORT TOWN",
                "HARTFORD TOWN",
                "BUNCOMBE COUNTY",
                "ALASKA",
                "PUERTO RICO",
                "U.S. VIRGIN ISLANDS",
                "YELLOWSTONE COUNTY",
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
    ak = joined_dr.loc["ALASKA"]
    assert bool(ak["has_pre_election_dr"])
    assert int(ak["dr_count"]) == 1
    assert int(ak["fema_ak_declared_boroughs_count"]) == 2
    assert int(ak["fema_substate_declared_units_count"]) == 2
    assert int(ak["days_before_election_min"]) == 16

    pr = joined_dr.loc["PUERTO RICO"]
    assert bool(pr["has_pre_election_dr"])
    assert pr["disaster_numbers"] == "DR-4850-PR"
    assert int(pr["fema_substate_declared_units_count"]) == 2
    assert int(pr["fema_ak_declared_boroughs_count"]) == 0

    vi = joined_dr.loc["U.S. VIRGIN ISLANDS"]
    assert bool(vi["has_pre_election_dr"])
    assert vi["disaster_numbers"] == "DR-4841-VI"
    assert int(vi["fema_substate_declared_units_count"]) == 1
    assert int(vi["fema_ak_declared_boroughs_count"]) == 0

    # Montana county NOT falsely flagged as county-designated by fipsCountyCode=='000'.
    mt = joined_dr.loc["YELLOWSTONE COUNTY"]
    assert not bool(mt["has_pre_election_dr"])
    assert bool(mt["has_statewide_declaration"])
    assert mt["statewide_disaster_numbers"] == "DR-4847-MT"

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


def test_geocorr_cd119_url_parsing_fetch_and_duncan_davis_delegation() -> None:
    assert state_to_geocorr_code("PA") == "Pa42"
    assert state_to_geocorr_code("42") == "Pa42"
    assert state_to_geocorr_code("Pa42") == "Pa42"
    assert state_to_geocorr_code("CT") == "Ct09"
    assert state_to_geocorr_code("PR") == "Pr72"

    # P2-2: Territories outside the 52 Geocorr jurisdictions (AS/GU/MP/VI) fail closed.
    for unsupported in ("AS", "GU", "MP", "VI", "60", "As60"):
        with pytest.raises(ValueError, match="Unsupported"):
            state_to_geocorr_code(unsupported)

    url = build_geocorr_cd119_url("Pa42")
    parsed = urlparse(url)
    qs = parse_qs(parsed.query, keep_blank_values=True)
    assert parsed.netloc == "mcdc.missouri.edu"
    assert qs["_PROGRAM"] == ["apps.geocorr2022.sas"]
    assert qs["_SERVICE"] == ["MCDC_long"]
    assert qs["state"] == ["Pa42"]
    assert qs["g1_"] == ["county"]
    assert qs["g2_"] == ["cd119"]
    assert qs["wtvar"] == ["pop20"]
    assert qs["nozerob"] == ["1"]
    assert qs["fileout"] == ["1"]
    assert qs["filefmt"] == ["csv"]
    assert qs["kiloms"] == ["0"]  # Mandatory SAS EDTPARMS parameter!
    assert "latitude" in qs and "longitude" in qs
    assert "cousub20" in CD119_METHODOLOGY_NOTE
    assert "cousub23" in CD119_METHODOLOGY_NOTE

    # Verify HTML CSV extraction handles trailing whitespace inside href, custom ports, and errors.
    html_ok = (
        '<html><body><a href="/temp/geocorr2022_12345.csv " target="_blank">csv</a></body></html>'
    )
    assert (
        extract_geocorr_csv_url(html_ok, base_url="http://localhost:8443/cgi-bin/broker")
        == "http://localhost:8443/temp/geocorr2022_12345.csv"
    )
    with pytest.raises(ValueError, match="SAS error"):
        extract_geocorr_csv_url("<html><H1>This request completed with errors.</H1></html>")

    # Realistic Geocorr 2022 CSV (descriptive row 1, trailing spaces on afact, no stab col).
    geocorr_csv = (
        '"county","cd119","CountyName","pop20","afact"\n'
        '"County code","Congressional district code (119th Congress)",'
        '"County name","Total population (2020 Census)",'
        '"county-to-cd119 allocation factor"\n'
        '"42049","16","Erie PA",270876,1 \n'
        '"42015","04","Bradford PA",59967,1 \n'
        '"42091","04","Montgomery PA",624322,0.7288 \n'
        '"42091","01","Montgomery PA",118298,0.1381 \n'
        '"42091","05","Montgomery PA",113933,0.133 \n'
    )

    def mock_geocorr(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/cgi-bin/broker":
            return httpx.Response(200, text=html_ok, headers={"content-type": "text/html"})
        if request.url.path == "/temp/geocorr2022_12345.csv":
            return httpx.Response(200, text=geocorr_csv, headers={"content-type": "text/csv"})
        return httpx.Response(404)

    weights = fetch_geocorr_cd119("PA", transport=httpx.MockTransport(mock_geocorr))
    assert len(weights) == 5
    assert (weights["weight_basis"] == GEOCORR_WEIGHT_BASIS).all()
    assert set(weights["cd119"].tolist()) == {"PA-01", "PA-04", "PA-05", "PA-16"}
    assert weights["county_fips_2022"].tolist() == ["42015", "42049", "42091", "42091", "42091"]

    # P2-2: SAS error banner appearing past 1024 bytes is still caught cleanly.
    late_error_html = (" " * 1500) + "<H1>This request completed with errors.</H1>"
    with pytest.raises(ValueError, match="SAS error"):
        fetch_geocorr_cd119(
            "PA",
            transport=httpx.MockTransport(lambda _: httpx.Response(200, text=late_error_html)),
        )

    # Also verify direct parse_geocorr_cd119_csv with stab column & leading-zero CT region.
    ct_csv = (
        '"county","cd119","stab","pop20","afact"\n'
        '"Connecticut planning region","CD119","State abbr","Pop 2020","afact"\n'
        '"9110","1","CT",568226,0.582\n'
    )
    ct_w = parse_geocorr_cd119_csv(ct_csv)
    assert ct_w.loc[0, "county_fips_2022"] == "09110"
    assert ct_w.loc[0, "cd119"] == "CT-01"
    assert ct_w.loc[0, "weight_basis"] == "pop20"

    # Delegate to eavs.geo_bridge.allocate_split_district_with_bounds for Duncan-Davis bounds.
    county_df = pd.DataFrame(
        {
            "Year": [2024, 2024, 2024],
            "State_Abbr": ["PA", "PA", "PA"],
            "county_fips_2022": ["42049", "42015", "42091"],
            "numerator": [552, 200, 1601],
            "denominator": [50_000, 20_000, 172_884],
        }
    )
    allocated = allocate_county_metrics_to_cd119(county_df, weights).set_index("cd119")
    assert (allocated["weight_basis"] == "pop20").all()

    # Whole-county district PA-16: exact 0 bound width, whole_county_denominator_share == 1.0.
    pa16 = allocated.loc["PA-16"]
    assert pa16["dd_bound_width"] == pytest.approx(0.0)
    assert pa16["whole_county_denominator_share"] == pytest.approx(1.0)
    assert not bool(pa16["has_missing_county"])
    assert not bool(pa16["has_invalid_binomial_county"])

    # Mixed whole + split PA-04: valid Duncan-Davis ordering 0 <= LB <= point <= UB <= 1.
    pa04 = allocated.loc["PA-04"]
    expected_denom = 20_000 + 0.7288 * 172_884
    assert pa04["allocated_denominator"] == pytest.approx(expected_denom)
    assert pa04["dd_rate_lb"] <= pa04["point_rate"] <= pa04["dd_rate_ub"]
    assert pa04["dd_bound_width"] > 0.0
    assert pa04["whole_county_denominator_share"] == pytest.approx(20_000 / expected_denom)
    assert int(pa04["n_counties_reporting"]) == 2 and int(pa04["n_counties_missing"]) == 0

    # Fail-closed check: drop split county 42091 -> PA-04 must fail closed with NaN rates/bounds!
    partial_county_df = county_df[county_df["county_fips_2022"] != "42091"].copy()
    alloc_partial = allocate_county_metrics_to_cd119(partial_county_df, weights).set_index("cd119")
    pa04_miss = alloc_partial.loc["PA-04"]
    assert bool(pa04_miss["has_missing_county"])
    assert int(pa04_miss["n_counties_reporting"]) == 1
    assert int(pa04_miss["n_counties_missing"]) == 1
    assert pa04_miss["missing_county_weight_share"] == pytest.approx(0.7288 / (1.0 + 0.7288))
    assert np.isnan(pa04_miss["point_rate"])
    assert np.isnan(pa04_miss["dd_rate_lb"])
    assert np.isnan(pa04_miss["dd_rate_ub"])
    assert np.isnan(pa04_miss["whole_county_denominator_share"])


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

    # Geocorr state code and afact range guards.
    with pytest.raises(ValueError, match="Mismatched Geocorr state code"):
        state_to_geocorr_code("Pa06")
    bad_afact_csv = '"county","cd119","afact"\n"County code","CD119","afact"\n"42001","13",1.25\n'
    with pytest.raises(ValueError, match=r"outside \[0, 1\]"):
        parse_geocorr_cd119_csv(bad_afact_csv)


@pytest.mark.network
def test_live_substate_cvap_sec203_openfema_and_geocorr_against_real_eavs(tmp_path: Path) -> None:
    """Opt-in network verification against live Census/OpenFEMA/Geocorr + real 2024 EAVS."""
    ts_path = _resolve_real_timeseries_path()
    if not ts_path.exists():
        pytest.skip(
            f"Real EAVS timeseries Parquet not found at {ts_path}; "
            "set EAVS_TIMESERIES_PATH or run `just clean-timeseries` first."
        )
    ts_full = pd.read_parquet(ts_path)
    ts24 = ts_full[ts_full["Year"] == 2024].copy()
    bridge24 = build_geo_bridge(ts24, out_path=None)

    # 1. Live 5-year ACS B29001 (2024) SHA-256 verified + >=98% (100%) county match.
    cvap_df = build_county_cvap_5yr(
        acs_end_year=2024,
        raw_dir=tmp_path / "raw",
        out_path=tmp_path / "county_cvap_5yr.parquet",
    )
    assert len(cvap_df) == 3222
    assert (cvap_df["cvap_rounding_grid"] == 1).all()
    cvap_joined = join_county_cvap_to_eavs(cvap_df, ts24, bridge24, year=2024)
    non_wi_terr = cvap_joined[
        ~cvap_joined["State_Abbr"].isin(["WI", "AK", "AS", "GU", "MP", "PR", "VI"])
    ]
    matched_counties = int(non_wi_terr["cvap_5yr_est"].notna().sum())
    total_counties = len(non_wi_terr)
    assert total_counties == 3042
    assert matched_counties == 3042
    assert (matched_counties / total_counties) >= 0.98
    assert cvap_joined[cvap_joined["State_Abbr"] == "WI"]["is_partial_wi_county"].all()
    assert len(cvap_joined[cvap_joined["State_Abbr"] == "CT"]) == 9  # 9 CT Planning Regions!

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
    )
    assert len(fema_df) > 400
    fema_joined = join_openfema_to_eavs(fema_df, bridge24, year=2024)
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
    ak_fall = fema_fall_joined[fema_fall_joined["State_Abbr"] == "AK"].iloc[0]
    assert int(ak_fall["fema_ak_declared_boroughs_count"]) == 2
    assert int(ak_fall["fema_substate_declared_units_count"]) == 2

    # 4. Live MCDC Geocorr 2022 PA CD119 fetch + Duncan-Davis bounds on real 2024 PA EAVS.
    pa_weights = fetch_geocorr_cd119("PA")
    assert (pa_weights["weight_basis"] == "pop20").all()
    assert pa_weights["cd119"].nunique() == 17

    pa_ts = ts24[ts24["State_Abbr"] == "PA"].copy()
    pa_bridge = bridge24[bridge24["State_Abbr"] == "PA"].copy()
    pa_merged = pa_ts.merge(
        pa_bridge[["FIPSCode", "Jurisdiction_Name", "county_fips_2022"]],
        on=["FIPSCode", "Jurisdiction_Name"],
        how="left",
    )
    pa_merged["mail_rej_clean"] = pd.to_numeric(pa_merged["mail_rej_tot"], errors="coerce")
    pa_merged["mail_den_clean"] = (
        pd.to_numeric(pa_merged["mail_count"], errors="coerce") + pa_merged["mail_rej_clean"]
    )
    pa_cd = allocate_county_metrics_to_cd119(
        pa_merged.rename(columns={"mail_rej_clean": "numerator", "mail_den_clean": "denominator"}),
        pa_weights,
    )
    assert len(pa_cd) == 17
    assert (pa_cd["weight_basis"] == "pop20").all()
    assert not pa_cd["has_missing_county"].any()
    assert not pa_cd["has_invalid_binomial_county"].any()
    assert (pa_cd["dd_rate_lb"] <= pa_cd["point_rate"] + 1e-12).all()
    assert (pa_cd["point_rate"] <= pa_cd["dd_rate_ub"] + 1e-12).all()
