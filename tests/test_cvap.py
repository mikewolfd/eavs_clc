"""Offline mocked tests (+ opt-in network test) for zero-key 1-year ACS State CVAP."""

from __future__ import annotations

import csv
from hashlib import sha256
import io
import json
from pathlib import Path
import re
import zipfile

import httpx
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import eavs.cvap as cvap_mod
from eavs.cvap import (
    CVAP_MANIFEST_PATH,
    ELECTION_TO_CVAP_VINTAGE,
    STATE_CVAP_STATES,
    STATE_FIPS_TO_META,
    build_state_cvap,
    download_state_cvap_sources,
    load_cvap_manifest,
    load_state_cvap,
    parse_acs1_2019_state_b29001,
    parse_acs1_table_b29001,
    race_schema_vintage_for_acs_year,
)
from eavs.cvap import (
    main as cvap_main,
)
from eavs.download import DEFAULT_USER_AGENT
from eavs.io import parse_acs_b29001_dat, parse_nonneg_int


def _sha256(payload: bytes) -> str:
    return sha256(payload).hexdigest()


def _make_table_dat(
    vintage: int,
    states: tuple[tuple[str, str, str, str], ...] = STATE_CVAP_STATES,
    *,
    overrides: dict[str, tuple[int, int]] | None = None,
) -> bytes:
    """Build a synthetic pipe-delimited acsdt1yYYYY-b29001.dat file."""
    overrides = overrides or {}
    lines = [
        "GEO_ID|B29001_E001|B29001_M001|B29001_E002|B29001_M002",
        "0100000US|240000000|100000|50000000|50000",
        "0500000US01001|42000|500|10000|200",
    ]
    for idx, (fips, abbr, _join_name, _dir) in enumerate(states, start=1):
        est, moe = overrides.get(abbr, (100_000 * idx + vintage, 1_000 + idx))
        lines.append(f"0400000US{fips}|{est}|{moe}|{est // 4}|{moe // 2}")
    return ("\n".join(lines) + "\n").encode("utf-8")


def _make_legacy_2019_pair(
    state_fips: str,
    state_abbr: str,
    state_name: str,
    *,
    est: int,
    moe: int,
    logrecno: str = "0000001",
    include_latin1_county: bool = True,
) -> tuple[bytes, bytes]:
    """Build synthetic (zip_bytes, geo_csv_bytes) matching 2019 ACS Seq 0178 layout."""
    st_lower = state_abbr.lower()

    geo_buf = io.StringIO()
    geo_writer = csv.writer(geo_buf)
    # State total row: 53 cols; col[2]=040, col[3]=00, col[4]=LOGRECNO, col[9]=STATE,
    # col[48]=GEOID, col[49]=NAME.
    state_row = [""] * 53
    state_row[0] = "ACSST"
    state_row[1] = state_abbr
    state_row[2] = "040"
    state_row[3] = "00"
    state_row[4] = logrecno
    state_row[9] = state_fips
    state_row[48] = f"04000US{state_fips}"
    state_row[49] = state_name
    geo_writer.writerow(state_row)

    # Decoy SUMLEVEL=040 with COMPONENT=01 (must be ignored).
    comp_row = list(state_row)
    comp_row[3] = "01"
    comp_row[4] = "0000002"
    geo_writer.writerow(comp_row)

    # Decoy county/municipio row with Latin-1 accent characters.
    if include_latin1_county:
        county_row = [""] * 53
        county_row[0] = "ACSST"
        county_row[1] = state_abbr
        county_row[2] = "050"
        county_row[3] = "00"
        county_row[4] = "0000003"
        county_row[9] = state_fips
        county_row[48] = f"05000US{state_fips}001"
        county_row[49] = "Bayamón / Añasco"
        geo_writer.writerow(county_row)

    geo_bytes = geo_buf.getvalue().encode("latin-1")

    def _seq_txt(val: int) -> bytes:
        buf = io.StringIO()
        writer = csv.writer(buf)
        # 23 columns; col[5]=LOGRECNO, col[6]=B29001_001
        row_main = ["ACSSF", "2019", "1", st_lower, "0178", logrecno, str(val)] + ["0"] * 16
        row_other = ["ACSSF", "2019", "1", st_lower, "0178", "0000003", "999"] + ["0"] * 16
        writer.writerow(row_main)
        writer.writerow(row_other)
        return buf.getvalue().encode("latin-1")

    zip_buf = io.BytesIO()
    with zipfile.ZipFile(zip_buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(f"e20191{st_lower}0178000.txt", _seq_txt(est))
        zf.writestr(f"m20191{st_lower}0178000.txt", _seq_txt(moe))
    return zip_buf.getvalue(), geo_bytes


def test_cvap_manifest_structure_urls_sha256_and_52_state_table() -> None:
    manifest = load_cvap_manifest(CVAP_MANIFEST_PATH)
    vintages = manifest["vintages"]
    assert set(vintages.keys()) == {"2019", "2021", "2023", "2025"}

    # Canonical 52-state table: 50 states + DC + PR, excluding AS/GU/MP/VI.
    assert len(STATE_CVAP_STATES) == 52
    assert len(STATE_FIPS_TO_META) == 52
    abbrs = {abbr for _, abbr, _, _ in STATE_CVAP_STATES}
    assert len(abbrs) == 52
    assert {"DC", "PR", "ND"}.issubset(abbrs)
    assert {"AS", "GU", "MP", "VI"}.isdisjoint(abbrs)
    dc_entry = [row for row in STATE_CVAP_STATES if row[1] == "DC"][0]
    assert dc_entry == ("11", "DC", "District of Columbia", "DistrictofColumbia")

    # 2019 legacy per-state config never points at UnitedStates/ or api.census.gov,
    # and pins exact 64-hex SHA-256 digests for all 104 files (52 .zip + 52 .csv).
    hex64 = re.compile(r"^[0-9a-f]{64}$")
    v19 = vintages["2019"]
    assert v19["election_year"] == 2020
    assert v19["format"] == "legacy_seq_by_state"
    assert v19["base_url"].startswith("https://www2.census.gov/programs-surveys/acs/summary_file/")
    assert "api.census.gov" not in v19["base_url"]
    assert "UnitedStates" not in v19["base_url"]
    assert "{dir_name}" in v19["base_url"]
    assert v19["expected_states"] == 52
    assert isinstance(v19.get("sha256"), dict)
    expected_2019_files = {
        *(f"20191{abbr.lower()}0178000.zip" for _, abbr, _, _ in STATE_CVAP_STATES),
        *(f"g20191{abbr.lower()}.csv" for _, abbr, _, _ in STATE_CVAP_STATES),
    }
    assert set(v19["sha256"].keys()) == expected_2019_files
    assert len(v19["sha256"]) == 104
    assert all(hex64.match(str(digest)) for digest in v19["sha256"].values())
    assert not hasattr(cvap_mod, "_download_atomic_file")
    assert not hasattr(cvap_mod, "PARQUET_KWARGS")

    # 2021 / 2023 / 2025 table-based SF configs carry valid URLs and 64-hex SHA-256s.
    for vintage_key, expected_ey in (("2021", 2022), ("2023", 2024), ("2025", 2026)):
        entry = vintages[vintage_key]
        assert entry["election_year"] == expected_ey
        assert entry["format"] == "table_based_sf"
        assert entry["url"].startswith("https://www2.census.gov/programs-surveys/acs/summary_file/")
        assert "api.census.gov" not in entry["url"]
        assert hex64.match(entry["sha256sum"]), f"Invalid SHA-256 for {vintage_key}"
        assert entry["expected_states"] == 52
        assert ELECTION_TO_CVAP_VINTAGE[expected_ey] == int(vintage_key)


def test_race_schema_vintage_boundary() -> None:
    assert race_schema_vintage_for_acs_year(2019) == "spd15_1997"
    assert race_schema_vintage_for_acs_year(2025) == "spd15_1997"
    assert race_schema_vintage_for_acs_year(2026) == "spd15_1997"
    assert race_schema_vintage_for_acs_year(2027) == "spd15_2024"
    assert race_schema_vintage_for_acs_year(2029) == "spd15_2024"
    with pytest.raises(ValueError, match="Invalid ACS vintage"):
        race_schema_vintage_for_acs_year(0)


def test_parse_acs1_table_b29001_valid_and_error_guards(tmp_path: Path) -> None:
    dat_path = tmp_path / "acsdt1y2023-b29001.dat"
    dat_path.write_bytes(
        _make_table_dat(2023, overrides={"ND": (589_860, 3_270), "DC": (508_689, 3_565)})
    )
    df = parse_acs1_table_b29001(dat_path, cvap_vintage=2023)
    assert len(df) == 52
    assert list(df.columns) == [
        "Year",
        "State_Abbr",
        "state_join",
        "cvap_est",
        "cvap_moe",
        "cvap_vintage",
        "race_schema_vintage",
    ]
    assert df["Year"].dtype == pd.ArrowDtype(pa.int64())
    assert df["State_Abbr"].dtype == pd.ArrowDtype(pa.string())
    assert df["state_join"].dtype == pd.ArrowDtype(pa.string())
    assert df["cvap_est"].dtype == pd.ArrowDtype(pa.int64())
    assert df["cvap_moe"].dtype == pd.ArrowDtype(pa.int64())
    assert df["cvap_vintage"].dtype == pd.ArrowDtype(pa.int64())
    assert df["race_schema_vintage"].dtype == pd.ArrowDtype(pa.string())
    assert (df["Year"] == 2024).all()
    assert (df["cvap_vintage"] == 2023).all()
    assert (df["race_schema_vintage"] == "spd15_1997").all()
    assert df["State_Abbr"].is_monotonic_increasing

    nd = df[df["State_Abbr"] == "ND"].iloc[0]
    assert int(nd["cvap_est"]) == 589_860
    assert int(nd["cvap_moe"]) == 3_270
    assert nd["state_join"] == "North Dakota"

    # Error guards: bad header, negative/non-int value, duplicate state, count mismatch.
    bad_hdr = tmp_path / "bad_hdr.dat"
    bad_hdr.write_text("WRONG|B29001_E001|B29001_M001\n0400000US38|589860|3270\n", encoding="utf-8")
    with pytest.raises(ValueError, match="Unexpected ACS B29001 header"):
        parse_acs1_table_b29001(bad_hdr, cvap_vintage=2023, expected_states=1)

    neg_val = tmp_path / "neg.dat"
    neg_val.write_text("GEO_ID|B29001_E001|B29001_M001\n0400000US38|-5|100\n", encoding="utf-8")
    with pytest.raises(ValueError, match="Negative value"):
        parse_acs1_table_b29001(neg_val, cvap_vintage=2023, expected_states=1)

    bad_int = tmp_path / "bad_int.dat"
    bad_int.write_text("GEO_ID|B29001_E001|B29001_M001\n0400000US38|589860|NA\n", encoding="utf-8")
    with pytest.raises(ValueError, match="Non-integer value"):
        parse_acs1_table_b29001(bad_int, cvap_vintage=2023, expected_states=1)

    dup_state = tmp_path / "dup.dat"
    dup_state.write_text(
        "GEO_ID|B29001_E001|B29001_M001\n0400000US38|589860|3270\n0400000US38|589860|3270\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="Duplicate state FIPS"):
        parse_acs1_table_b29001(dup_state, cvap_vintage=2023, expected_states=None)

    short_dat = tmp_path / "short.dat"
    short_dat.write_text(
        "GEO_ID|B29001_E001|B29001_M001\n0400000US38|589860|3270\n", encoding="utf-8"
    )
    with pytest.raises(ValueError, match="Expected 52 state rows"):
        parse_acs1_table_b29001(short_dat, cvap_vintage=2023, expected_states=52)


def test_parse_acs1_2019_state_b29001_latin1_and_error_guards(tmp_path: Path) -> None:
    zip_bytes, geo_bytes = _make_legacy_2019_pair(
        "72", "PR", "Puerto Rico", est=2_579_596, moe=4_489, include_latin1_county=True
    )
    zpath = tmp_path / "20191pr0178000.zip"
    gpath = tmp_path / "g20191pr.csv"
    zpath.write_bytes(zip_bytes)
    gpath.write_bytes(geo_bytes)

    rec = parse_acs1_2019_state_b29001(zpath, gpath, election_year=2020, expected_state_fips="72")
    assert rec == {
        "Year": 2020,
        "State_Abbr": "PR",
        "state_join": "Puerto Rico",
        "cvap_est": 2_579_596,
        "cvap_moe": 4_489,
        "cvap_vintage": 2019,
        "race_schema_vintage": "spd15_1997",
    }

    # Wrong expected_state_fips fails closed.
    with pytest.raises(ValueError, match="State FIPS mismatch"):
        parse_acs1_2019_state_b29001(zpath, gpath, expected_state_fips="38")

    # Missing SUMLEVEL=040 / COMPONENT=00 row fails closed (UnitedStates/ regression guard).
    no_state_geo = tmp_path / "g20191us.csv"
    row_010 = [""] * 53
    row_010[2], row_010[3], row_010[4], row_010[9] = "010", "00", "0000001", "00"
    buf = io.StringIO()
    csv.writer(buf).writerow(row_010)
    no_state_geo.write_bytes(buf.getvalue().encode("latin-1"))
    with pytest.raises(ValueError, match="Expected exactly 1 SUMLEVEL=040"):
        parse_acs1_2019_state_b29001(zpath, no_state_geo)


def test_build_state_cvap_offline_mock_4_cycles_caching_and_hash_guards(tmp_path: Path) -> None:
    payloads: dict[str, bytes] = {}

    # 2019 legacy per-state pairs for all 52 states (all 104 SHA-256 digests pinned).
    sha256_2019: dict[str, str] = {}
    for idx, (fips, abbr, join_name, acs_dir) in enumerate(STATE_CVAP_STATES, start=1):
        est = 567_545 if abbr == "ND" else 200_000 * idx
        moe = 3_405 if abbr == "ND" else 2_000 + idx
        zbytes, gbytes = _make_legacy_2019_pair(fips, abbr, join_name, est=est, moe=moe)
        base = f"/acs/2019/{acs_dir}"
        zname = f"20191{abbr.lower()}0178000.zip"
        gname = f"g20191{abbr.lower()}.csv"
        payloads[f"{base}/{zname}"] = zbytes
        payloads[f"{base}/{gname}"] = gbytes
        sha256_2019[zname] = _sha256(zbytes)
        sha256_2019[gname] = _sha256(gbytes)

    # 2021, 2023, 2025 table-based SF files.
    dat_2021 = _make_table_dat(2021, overrides={"ND": (576_588, 2_518)})
    dat_2023 = _make_table_dat(2023, overrides={"ND": (589_860, 3_270)})
    dat_2025 = _make_table_dat(2025, overrides={"ND": (601_423, 4_621)})
    payloads["/acs/2021/acsdt1y2021-b29001.dat"] = dat_2021
    payloads["/acs/2023/acsdt1y2023-b29001.dat"] = dat_2023
    payloads["/acs/2025/acsdt1y2025-b29001.dat"] = dat_2025

    mock_manifest = {
        "dataset": "state_cvap_1yr",
        "vintages": {
            "2019": {
                "election_year": 2020,
                "cvap_vintage": 2019,
                "format": "legacy_seq_by_state",
                "base_url": "https://example.test/acs/2019/{dir_name}/",
                "zip_template": "20191{st_lower}0178000.zip",
                "geo_template": "g20191{st_lower}.csv",
                "expected_states": 52,
                "sha256": sha256_2019,
            },
            "2021": {
                "election_year": 2022,
                "cvap_vintage": 2021,
                "format": "table_based_sf",
                "url": "https://example.test/acs/2021/acsdt1y2021-b29001.dat",
                "sha256sum": _sha256(dat_2021),
                "expected_states": 52,
            },
            "2023": {
                "election_year": 2024,
                "cvap_vintage": 2023,
                "format": "table_based_sf",
                "url": "https://example.test/acs/2023/acsdt1y2023-b29001.dat",
                "sha256sum": _sha256(dat_2023),
                "expected_states": 52,
            },
            "2025": {
                "election_year": 2026,
                "cvap_vintage": 2025,
                "format": "table_based_sf",
                "url": "https://example.test/acs/2025/acsdt1y2025-b29001.dat",
                "sha256sum": _sha256(dat_2025),
                "expected_states": 52,
            },
        },
    }
    manifest_path = tmp_path / "cvap_manifest.json"
    manifest_path.write_text(json.dumps(mock_manifest), encoding="utf-8")

    seen_paths: list[str] = []
    seen_uas: set[str] = set()

    def handler(request: httpx.Request) -> httpx.Response:
        seen_paths.append(request.url.path)
        seen_uas.add(request.headers["user-agent"])
        body = payloads.get(request.url.path)
        if body is None:
            return httpx.Response(404, text="Not Found")
        return httpx.Response(200, content=body)

    raw_dir = tmp_path / "raw_cvap"
    out_path = tmp_path / "external" / "state_cvap_1yr.parquet"
    df = build_state_cvap(
        election_years=(2020, 2022, 2024, 2026),
        raw_dir=raw_dir,
        out_path=out_path,
        manifest_path=manifest_path,
        transport=httpx.MockTransport(handler),
    )

    assert seen_uas == {DEFAULT_USER_AGENT}
    assert len(seen_paths) == 52 * 2 + 3
    assert "/acs/2019/DistrictofColumbia/20191dc0178000.zip" in seen_paths
    assert len(df) == 208
    assert not df.duplicated(subset=["Year", "State_Abbr"]).any()
    assert not df.isna().any().any()
    assert not list(raw_dir.rglob("*.tmp"))

    # Verify Parquet metadata (single row group, ZSTD) and roundtrip load.
    pq_file = pq.ParquetFile(out_path)
    assert pq_file.metadata.num_row_groups == 1
    assert pq_file.metadata.row_group(0).column(0).compression == "ZSTD"

    loaded = load_state_cvap(out_path)
    pd.testing.assert_frame_equal(df, loaded)
    nd_by_year = loaded[loaded["State_Abbr"] == "ND"].set_index("Year")
    assert int(nd_by_year.loc[2020, "cvap_est"]) == 567_545
    assert int(nd_by_year.loc[2020, "cvap_moe"]) == 3_405
    assert int(nd_by_year.loc[2020, "cvap_vintage"]) == 2019
    assert int(nd_by_year.loc[2022, "cvap_est"]) == 576_588
    assert int(nd_by_year.loc[2024, "cvap_est"]) == 589_860
    assert int(nd_by_year.loc[2026, "cvap_est"]) == 601_423

    # Second run reuses cached files with zero HTTP requests.
    seen_paths.clear()
    build_state_cvap(
        election_years=(2020, 2022, 2024, 2026),
        raw_dir=raw_dir,
        out_path=out_path,
        manifest_path=manifest_path,
        transport=httpx.MockTransport(handler),
    )
    assert seen_paths == []

    # Offline rebuild (--skip-downloads) verifies all 107 cached SHA-256s with zero HTTP calls.
    offline_out = tmp_path / "external" / "state_cvap_offline.parquet"
    offline_df = build_state_cvap(
        election_years=(2020, 2022, 2024, 2026),
        raw_dir=raw_dir,
        out_path=offline_out,
        manifest_path=manifest_path,
        offline=True,
    )
    pd.testing.assert_frame_equal(df, offline_df)
    assert offline_out.is_file()

    # Offline rebuild fails closed with FileNotFoundError when any cached raw file is missing.
    with pytest.raises(
        FileNotFoundError,
        match=r"Offline mode \(--skip-downloads\): missing cached raw file",
    ):
        build_state_cvap(
            election_years=(2024,),
            raw_dir=tmp_path / "empty_offline_raw",
            out_path=None,
            manifest_path=manifest_path,
            offline=True,
        )
    with pytest.raises(
        FileNotFoundError,
        match=r"Offline mode \(--skip-downloads\): missing cached raw file",
    ):
        build_state_cvap(
            election_years=(2020,),
            raw_dir=tmp_path / "empty_offline_raw_2019",
            out_path=None,
            manifest_path=manifest_path,
            offline=True,
        )

    # Hash mismatch on table_based_sf fails closed and leaves no files behind.
    bad_dir = tmp_path / "raw_bad_hash"
    with pytest.raises(ValueError, match="Checksum mismatch"):
        download_state_cvap_sources(
            election_years=(2024,),
            raw_dir=bad_dir,
            manifest_path=manifest_path,
            transport=httpx.MockTransport(lambda _: httpx.Response(200, content=b"tampered")),
        )
    assert not list(bad_dir.rglob("*.dat"))
    assert not list(bad_dir.rglob("*.tmp"))

    # HTTP 404 on legacy 2019 fails closed and cleans up tmp.
    bad_404_dir = tmp_path / "raw_404"
    with pytest.raises(httpx.HTTPStatusError):
        download_state_cvap_sources(
            election_years=(2020,),
            raw_dir=bad_404_dir,
            manifest_path=manifest_path,
            transport=httpx.MockTransport(lambda _: httpx.Response(404)),
        )
    assert not list(bad_404_dir.rglob("*.tmp"))

    # Hash mismatch on legacy 2019 fails closed and leaves no files or tmp behind.
    bad_2019_dir = tmp_path / "raw_bad_2019_hash"
    with pytest.raises(ValueError, match="Checksum mismatch"):
        download_state_cvap_sources(
            election_years=(2020,),
            raw_dir=bad_2019_dir,
            manifest_path=manifest_path,
            transport=httpx.MockTransport(lambda _: httpx.Response(200, content=b"tampered-2019")),
        )
    assert not list(bad_2019_dir.rglob("*.zip"))
    assert not list(bad_2019_dir.rglob("*.tmp"))

    # Missing pinned SHA-256 on legacy 2019 fails closed (no unverified download fallback).
    missing_hash_manifest = json.loads(json.dumps(mock_manifest))
    del missing_hash_manifest["vintages"]["2019"]["sha256"]["20191al0178000.zip"]
    missing_hash_path = tmp_path / "missing_2019_sha.json"
    missing_hash_path.write_text(json.dumps(missing_hash_manifest), encoding="utf-8")
    with pytest.raises(ValueError, match="Missing pinned sha256"):
        download_state_cvap_sources(
            election_years=(2020,),
            raw_dir=tmp_path / "raw_missing_sha",
            manifest_path=missing_hash_path,
            transport=httpx.MockTransport(handler),
        )


def test_shared_io_parse_nonneg_int_and_parse_acs_b29001_dat_both_sumlevels(
    tmp_path: Path,
) -> None:
    assert parse_nonneg_int("0") == 0
    assert parse_nonneg_int(" 12345 ") == 12345
    assert parse_nonneg_int(7) == 7
    assert parse_nonneg_int("-5") is None
    assert parse_nonneg_int("12.5") is None
    assert parse_nonneg_int("NA") is None
    assert parse_nonneg_int(None) is None
    assert parse_nonneg_int(True) is None

    dat_path = tmp_path / "mixed.dat"
    dat_path.write_text(
        "GEO_ID|B29001_E001|B29001_M001\n"
        "0400000US01|3800000|12000\n"
        "0500000US01001|42000|500\n"
        "0500000US09110|720000|3100\n",
        encoding="utf-8",
    )
    st_df = parse_acs_b29001_dat(dat_path, sumlevel="040", geoid_len=2)
    assert st_df["geo_fips"].tolist() == ["01"]
    assert st_df["cvap_est"].tolist() == [3_800_000]
    assert st_df["cvap_moe"].tolist() == [12_000]

    cnty_df = parse_acs_b29001_dat(dat_path, sumlevel="050", geoid_len=5, header_label="ACS 5-yr")
    assert cnty_df["geo_fips"].tolist() == ["01001", "09110"]
    assert cnty_df["cvap_est"].tolist() == [42_000, 720_000]
    assert cnty_df["cvap_moe"].tolist() == [500, 3_100]


def test_cvap_cli_flags_delegate(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    calls: list[tuple[str, list[int], bool]] = []

    def fake_dl(**kwargs):
        calls.append(("download", list(kwargs["election_years"]), bool(kwargs.get("offline"))))
        return {}

    def fake_build(**kwargs):
        calls.append(("build", list(kwargs["election_years"]), bool(kwargs.get("offline"))))
        return pd.DataFrame()

    monkeypatch.setattr("eavs.cvap.download_state_cvap_sources", fake_dl)
    monkeypatch.setattr("eavs.cvap.build_state_cvap", fake_build)

    cvap_main(["--years", "2020", "2024", "--download-only", "--raw-dir", str(tmp_path)])
    cvap_main(["--years", "2022", "--out", str(tmp_path / "cvap.parquet")])
    cvap_main(["--years", "2024", "--skip-downloads", "--out", str(tmp_path / "offline.parquet")])
    cvap_main(["--years", "2020", "--download-only", "--skip-downloads"])
    assert calls == [
        ("download", [2020, 2024], False),
        ("build", [2022], False),
        ("build", [2024], True),
        ("download", [2020], True),
    ]


@pytest.mark.network
def test_live_census_state_cvap_2019_to_2025_matches_pinned_spot_checks(tmp_path: Path) -> None:
    """Opt-in network test: fetch live zero-key 2019/2021/2023/2025 1-yr ACS B29001."""
    out_path = tmp_path / "state_cvap_1yr.parquet"
    df = build_state_cvap(
        election_years=(2020, 2022, 2024, 2026),
        raw_dir=tmp_path / "raw",
        out_path=out_path,
    )
    assert len(df) == 208
    assert df.groupby("Year")["State_Abbr"].nunique().to_dict() == {
        2020: 52,
        2022: 52,
        2024: 52,
        2026: 52,
    }
    indexed = df.set_index(["Year", "State_Abbr"])

    expected = {
        (2020, "ND"): (567_545, 3_405, 2019),
        (2020, "DC"): (536_768, 3_759, 2019),
        (2020, "PR"): (2_579_596, 4_489, 2019),
        (2022, "ND"): (576_588, 2_518, 2021),
        (2022, "DC"): (502_670, 3_677, 2021),
        (2022, "PR"): (2_674_230, 5_344, 2021),
        (2024, "ND"): (589_860, 3_270, 2023),
        (2024, "DC"): (508_689, 3_565, 2023),
        (2024, "PR"): (2_670_201, 4_698, 2023),
        (2026, "ND"): (601_423, 4_621, 2025),
        (2026, "DC"): (521_375, 5_936, 2025),
        (2026, "PR"): (2_700_113, 4_578, 2025),
    }
    for (year, abbr), (exp_est, exp_moe, exp_vintage) in expected.items():
        row = indexed.loc[(year, abbr)]
        assert int(row["cvap_est"]) == exp_est
        assert int(row["cvap_moe"]) == exp_moe
        assert int(row["cvap_vintage"]) == exp_vintage
        assert row["race_schema_vintage"] == "spd15_1997"
