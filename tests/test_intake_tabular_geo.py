"""Unit tests for Wave 2A (tabular/DuckDB/tar) and Wave 2C (GeoJSON) adapters."""

from __future__ import annotations

import io
import json
from pathlib import Path
import shutil
import tarfile

import pandas as pd
import pyarrow.parquet as pq
import pytest

from companions.intake.adapters.geojson import (
    GEOJSON_FEATURES_ARROW_SCHEMA,
    GEOJSON_FEATURES_COLUMNS,
    parse_geojson_features,
)
from companions.intake.adapters.tabular import (
    csv_to_parquet_duckdb,
    drop_subtotal_rows,
    stream_tar_csv_bundle,
)
from companions.intake.writers import write_silver_parquet


def test_drop_subtotal_rows() -> None:
    df = pd.DataFrame(
        {"county": ["Ada", "Boise", "Total", "Grand Total"], "votes": [10, 20, 30, 30]}
    )
    clean, dropped = drop_subtotal_rows(df, key_col="county")
    assert dropped == 2
    assert len(clean) == 2


@pytest.mark.skipif(shutil.which("duckdb") is None, reason="duckdb CLI not installed")
def test_csv_to_parquet_duckdb_tsv_bom(tmp_path: Path) -> None:
    tsv_path = tmp_path / "mt_sample.txt"
    tsv_path.write_text(
        "\ufeffCounty\tPrecinct\tVotes\nBEAVERHEAD\tP01\t41\nBEAVERHEAD\tP02\t55\n",
        encoding="utf-8",
    )
    out_pq = tmp_path / "mt_sample.parquet"
    n = csv_to_parquet_duckdb(tsv_path, out_pq, delimiter="\t")
    assert n == 2
    assert pq.read_metadata(out_pq).num_rows == 2


def test_stream_tar_csv_bundle_skips_multirow_and_empty(tmp_path: Path) -> None:
    tp = tmp_path / "openelections_sample.tar.gz"
    with tarfile.open(tp, "w:gz") as tf:
        for name, data in (
            ("state/2026/a.csv", b"county,precinct,office,votes\nAda,P1,Gov,12\n"),
            ("state/2026/b.csv", b"county,precinct,office,votes\nBoise,P2,Gov,8\n"),
            ("state/2026/empty.csv", b""),
            ("state/2026/readme.txt", b"ignored"),
        ):
            ti = tarfile.TarInfo(name=name)
            ti.size = len(data)
            tf.addfile(ti, io.BytesIO(data))
    df, skipped = stream_tar_csv_bundle(tp, source_r2_key="raw/oe/sample.tar.gz")
    assert len(df) == 2
    assert len(skipped) == 1
    assert skipped[0]["reason"] == "empty"
    assert set(df["_source_member"]) == {"state/2026/a.csv", "state/2026/b.csv"}


def test_parse_geojson_features_bounds_and_silver_write(tmp_path: Path) -> None:
    fc = {
        "type": "FeatureCollection",
        "features": [
            {
                "type": "Feature",
                "id": "db-1",
                "geometry": {"type": "Point", "coordinates": [-121.3153, 44.0582]},
                "properties": {"name": "Deschutes Library Drop Box"},
            },
            {
                "type": "Feature",
                "id": "bad-pt",
                "geometry": {"type": "Point", "coordinates": [999.0, 44.0]},
                "properties": {"name": "Invalid Coord"},
            },
        ],
    }
    df = parse_geojson_features(
        json.dumps(fc).encode(),
        source_r2_key="raw/or/deschutes.geojson",
    )
    assert list(df.columns) == list(GEOJSON_FEATURES_COLUMNS)
    assert len(df) == 2
    assert bool(df.loc[0, "coords_valid"]) is True
    assert bool(df.loc[1, "coords_valid"]) is False
    out_pq, _ = write_silver_parquet(
        df,
        tmp_path / "dropboxes.parquet",
        expected_columns=GEOJSON_FEATURES_COLUMNS,
        arrow_schema=GEOJSON_FEATURES_ARROW_SCHEMA,
        source_urls=["https://example.org/deschutes.geojson"],
        entity_grain="public_facility",
    )
    assert out_pq.is_file()
