"""Tests for the descriptor that `ddk publish-external` reads."""

from __future__ import annotations

import hashlib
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


def _md5(path: Path) -> str:
    return hashlib.md5(path.read_bytes(), usedforsecurity=False).hexdigest()


def _describe(
    data_dir: Path, *, extra_bytes: int = 0, etag: str | None = None, public: bool = True
) -> dict:
    def respond(request: httpx.Request) -> httpx.Response:
        assert request.method == "HEAD"
        path = data_dir / request.url.path.removeprefix("/data/")
        if not public:
            return httpx.Response(404)
        size = path.stat().st_size + extra_bytes
        tag = f'"{_md5(path)}"' if etag is None else etag
        return httpx.Response(200, headers={"content-length": str(size), "etag": tag})

    base_url = "https://example.test"
    with httpx.Client(base_url=base_url, transport=httpx.MockTransport(respond)) as client:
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
            "etag": _md5(data_dir / PRECINCTS / f"state={state}.parquet"),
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
    assert {(t["role"], t["origin"]) for t in tables.values()} == {("derived", "rule")}
    assert (descriptor["purpose"], descriptor["audience"]) == ("public-release", "public")
    assert {p["name"] for p in descriptor["product"]["outputPorts"]} == set(tables)
    assert "inputPorts" not in descriptor["product"]


def test_lineage_runs_from_the_source_to_the_table_built_from_it(data_dir: Path) -> None:
    table = pa.table({"county_fips_2022": ["12001"], "State_Abbr": ["FL"]})
    pq.write_table(table, data_dir / "enriched" / "dim_county_2022.parquet")
    emit_catalog_odcs_contracts(data_dir, out_dir=data_dir / "odcs")
    assert {
        "upstream": "dim-county-2022",
        "downstream": "precinct-2024-expansion",
    } in _describe(data_dir)["derivations"]


@pytest.mark.parametrize(
    "public", [{"extra_bytes": 1}, {"etag": '"of another file"'}, {"etag": ""}]
)
def test_refuses_a_public_file_that_is_not_this_one(data_dir: Path, public: dict) -> None:
    with pytest.raises(ValueError, match="in public but"):
        _describe(data_dir, **public)


def test_refuses_a_file_that_changed_after_the_catalog_was_emitted(data_dir: Path) -> None:
    pq.write_table(
        pa.table({"State_Abbr": ["FL", "TX"]}), data_dir / "enriched" / "dim_state.parquet"
    )
    with pytest.raises(ValueError, match="changed after the catalog was emitted"):
        _describe(data_dir)


def test_refuses_a_file_that_is_not_public(data_dir: Path) -> None:
    with pytest.raises(httpx.HTTPStatusError):
        _describe(data_dir, public=False)
