"""Unit tests for Wave 1A DRY schema extraction and Parquet writer core."""

from __future__ import annotations

import gzip
import io
import json
from pathlib import Path
import shutil
import subprocess
import time
import zipfile

import pandas as pd
import pyarrow.parquet as pq
import pytest

from companions.intake import (
    SCHEMA_CATALOG_COLUMNS,
    canonical_header_sig,
    detect_pii_columns,
    probe_bytes_sample,
    probe_manifest_entries,
    sniff_csv_header_and_dialect,
    sniff_magic_format,
    validate_table_columns,
    write_silver_parquet,
)


def test_magic_format_ignores_misleading_extensions() -> None:
    # XLSX bytes disguised with .pdf filename (matches NV 2026 polling files).
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("xl/workbook.xml", "<workbook/>")
    assert sniff_magic_format(buf.getvalue(), "nv_2026_polls_20783.pdf") == "xlsx"

    # TSV bytes disguised as .txt (matches MT 2026G precinct file).
    tsv = b"County ID\tCounty\tPrecinct\tRace\tVotes\n01\tBEAVERHEAD\tP01\tSEN\t41\n"
    assert sniff_magic_format(tsv, "mt_2026g.txt") == "tsv"

    # GZIP-wrapped CSV with UTF-8 BOM (matches NV 2024 precinct file).
    gz_csv = gzip.compress(
        b"\xef\xbb\xbfJurisdiction,Precinct,Race,Candidate,Votes\nA,P1,Gov,X,1\n"
    )
    assert sniff_magic_format(gz_csv, "nv_2024_prec.csv.gz") == "csv"


def test_header_sig_order_and_case_invariant() -> None:
    s1 = canonical_header_sig(["County Name", "Precinct_ID", "Votes"])
    s2 = canonical_header_sig(["votes", "county_name", "Precinct ID"])
    assert len(s1) == 16
    assert s1 == s2


def test_dominion_4row_header_detection() -> None:
    raw = (
        "County General 2024,5.17.18.1,,,,\n"
        ",President (Vote For=1),President (Vote For=1),US Senate (Vote For=1),\n"
        ",Alice,Bob,Carol,\n"
        ",DEM,REP,DEM,\n"
        "Cast Vote Record,Tabulator,Batch,Precinct,Ballot Type\n"
        "1,100,1,P1,Mail\n"
    )
    delim, idx, span, cols, vendor = sniff_csv_header_and_dialect(raw)
    assert delim == ","
    assert idx == 0
    assert span == 4
    assert vendor == "dominion_csv_4row"
    assert "President (Vote For=1)" in cols


def test_probe_routes_clarity_az_pii_and_mislabels() -> None:
    clarity_xml = b'<?xml version="1.0"?><ElectionResult><Region>Parker</Region></ElectionResult>'
    r_xml = probe_bytes_sample(clarity_xml, r2_key="tx/parker/detail.xml", sha256="a" * 64)
    assert r_xml.route == "clarity_xml"
    assert r_xml.vendor_hint == "clarity_xml"

    az_json = json.dumps(
        [{"CountyName": "Apache", "ContestName": "President", "ChoiceTotalVotes": 100}]
    ).encode()
    r_az = probe_bytes_sample(az_json, r2_key="az/all_county_races.json", sha256="b" * 64)
    assert r_az.route == "json_enr"
    assert r_az.vendor_hint == "az_cdn_json"

    pii_csv = b"voter_id,first_name,last_name,precinct,votes\n123,Jane,Doe,P1,1\n"
    r_pii = probe_bytes_sample(pii_csv, r2_key="fl/port_st_lucie.csv", sha256="c" * 64)
    assert r_pii.route == "quarantine_pii_restricted"
    assert "voter_id" in json.loads(r_pii.pii_columns_json)
    assert detect_pii_columns(["voter_id", "precinct"]) == ["voter_id"]

    # Public ballot candidate columns (MT 2026G) must NOT trip voter PII quarantine.
    mt_tsv = (
        b"County ID\tCounty\tPrecinct\tRace\tCandidate Last Name\tVotes\tFull Name On Ballot\n"
        b"01\tBEAVERHEAD\tP01\tSEN\tSMITH\t41\tALICE SMITH\n"
    )
    r_mt = probe_bytes_sample(mt_tsv, r2_key="mt/mt_2026g.txt.gz", sha256="d" * 64)
    assert r_mt.route == "tabular"
    assert json.loads(r_mt.pii_columns_json) == []

    # Clarity summary CSV with "(Vote For 1)" + vote totals must NOT misclassify as Dominion 4-row.
    clarity_sum = (
        "line number,contest name,choice name,party name,total votes,percent\n"
        "1,United States Senator (Vote For 1),Alice,DEM,3898,66.60\n"
        "2,United States Senator (Vote For 1),Bob,REP,1955,33.40\n"
        "3,Governor (Vote For 1),Carol,DEM,4000,70.00\n"
        "4,Governor (Vote For 1),Dan,REP,1714,30.00\n"
        "5,AG (Vote For 1),Eve,DEM,3500,60.00\n"
    )
    _, _, span, _, vendor = sniff_csv_header_and_dialect(clarity_sum)
    assert span == 1
    assert vendor != "dominion_csv_4row"


def test_probe_manifest_dedups_sha_and_skips_cache_and_parts(tmp_path: Path) -> None:
    fetches: list[str] = []

    def fake_fetch(key: str, nbytes: int) -> bytes:
        fetches.append(key)
        return b"County,Precinct,Office,Votes\nA,P1,Gov,10\n"

    entries = [
        {"r2_key": "companions-cache/foo/bar.parquet", "sha256": "1" * 64, "bytes": 100},
        {"r2_key": "raw/tarrant/ballots.zip.part000", "sha256": "2" * 64, "bytes": 100},
        {"r2_key": "raw/openelections/a.csv", "sha256": "3" * 64, "bytes": 50},
        {"r2_key": "raw/openelections/a_dup.csv", "sha256": "3" * 64, "bytes": 50},
    ]
    out_pq = tmp_path / "schema_catalog.parquet"
    df, counts = probe_manifest_entries(
        entries,
        fetch_sample_fn=fake_fetch,
        out_parquet=out_pq,
        unmapped_json=tmp_path / "unmapped.json",
        min_free_gib=1.0,
    )
    assert fetches == ["raw/openelections/a.csv"]
    assert list(df.columns) == list(SCHEMA_CATALOG_COLUMNS)
    assert counts["skip_already_parquet"] == 1
    assert counts["skip_ballot_image_parts"] == 1
    assert counts["tabular"] == 1
    assert pq.read_metadata(out_pq).num_rows == 3


def test_writers_fail_fast_on_column_drift_and_pii(tmp_path: Path) -> None:
    df = pd.DataFrame({"state": ["GA"], "votes": [42]})
    with pytest.raises(ValueError, match="missing="):
        validate_table_columns(df, ["state", "vote_count"], context="unit_test")

    bad_pii = pd.DataFrame({"voter_id": ["x"], "votes": [1]})
    with pytest.raises(ValueError):
        write_silver_parquet(
            bad_pii,
            tmp_path / "bad.parquet",
            expected_columns=["voter_id", "votes"],
            source_urls=["https://example.org/a.csv"],
        )

    out_pq, out_rec = write_silver_parquet(
        df,
        tmp_path / "good.parquet",
        expected_columns=["state", "votes"],
        source_urls=["https://example.org/good.csv"],
    )
    assert out_pq.is_file() and out_rec.is_file()
    assert json.loads(out_rec.read_text())["row_count"] == 1


@pytest.mark.skipif(shutil.which("duckdb") is None, reason="duckdb CLI not installed")
def test_duckdb_dark_mode_fast_startup() -> None:
    t0 = time.monotonic()
    proc = subprocess.run(
        ["duckdb", "-dark-mode", "-batch", "-noheader", "-c", "SELECT 42;"],
        input="",
        capture_output=True,
        text=True,
        timeout=5,
        check=True,
    )
    elapsed = time.monotonic() - t0
    assert "42" in proc.stdout
    assert elapsed < 1.5
