"""Tests for the descriptor that `ddk publish-external` reads."""

from __future__ import annotations

from pathlib import Path

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from companions.ddk_descriptor import build_descriptor
from companions.odcs import emit_catalog_odcs_contracts
from eavs.io import file_sha256

PRECINCTS = "external/companions_local/crosswalks/precinct_2024_expansion"


@pytest.fixture
def data_dir(tmp_path: Path) -> Path:
    tables = {
        "enriched/dim_state.parquet": {"State_Abbr": ["FL", "GA"]},
        **{
            f"{PRECINCTS}/state={state}.parquet": {
                "election_year": [2024],
                "State_Abbr": [state],
                "county_fips_2022": ["12001"],
                "precinct_raw": ["1"],
            }
            for state in ("FL", "GA")
        },
    }
    # Precincts also link to counties; that list is not in this small catalog.
    for rel, columns in tables.items():
        path = tmp_path / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.table(columns), path)
    emit_catalog_odcs_contracts(tmp_path, out_dir=tmp_path / "odcs")
    return tmp_path


def _describe(data_dir: Path, *, extra_bytes: int = 0, etag: str = '"abc"') -> dict:
    def public(request: httpx.Request) -> httpx.Response:
        assert request.method == "HEAD"
        path = data_dir / request.url.path.removeprefix("/data/")
        if not path.is_file():
            return httpx.Response(404)
        size = path.stat().st_size + extra_bytes
        return httpx.Response(200, headers={"content-length": str(size), "etag": etag})

    base_url = "https://example.test"
    with httpx.Client(base_url=base_url, transport=httpx.MockTransport(public)) as client:
        return build_descriptor(data_dir, data_dir / "odcs", base_url=base_url, client=client)


def test_describes_files_links_and_lineage(data_dir: Path) -> None:
    descriptor = _describe(data_dir)
    tables = {t["table_name"]: t for t in descriptor["tables"]}
    assert set(tables) == {"dim-state", "precinct-2024-expansion"}
    precincts = tables["precinct-2024-expansion"]
    assert precincts["partition_keys"] == ["State_Abbr"]
    assert precincts["members"] == [
        {
            "remote_key": f"data/{PRECINCTS}/state={state}.parquet",
            "sha256": file_sha256(data_dir / PRECINCTS / f"state={state}.parquet"),
            "size": (data_dir / PRECINCTS / f"state={state}.parquet").stat().st_size,
            "rows": 1,
            "etag": "abc",
            "partition_values": {"State_Abbr": state},
        }
        for state in ("FL", "GA")
    ]
    (state,) = tables["dim-state"]["members"]
    assert "partition_values" not in state
    assert tables["dim-state"]["partition_keys"] == []
    assert [
        (r["source"]["dataset"], r["target"]["dataset"]) for r in descriptor["relationships"]
    ] == [("precinct-2024-expansion", "dim-state")]
    assert {p["name"] for p in descriptor["product"]["outputPorts"]} == set(tables)
    assert "inputPorts" not in descriptor["product"]


@pytest.mark.parametrize(
    ("public", "message"),
    [
        ({"extra_bytes": 1}, "bytes in public but"),
        ({"etag": 'W/"abc"'}, "no strong ETag"),
        ({"etag": ""}, "no strong ETag"),
    ],
)
def test_refuses_a_public_file_that_is_not_this_one(
    data_dir: Path, public: dict, message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        _describe(data_dir, **public)


def test_refuses_a_file_that_is_not_public(data_dir: Path) -> None:
    (data_dir / "enriched" / "dim_state.parquet").rename(data_dir / "elsewhere.parquet")
    with pytest.raises(httpx.HTTPStatusError):
        _describe(data_dir)
