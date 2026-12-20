"""Tests for the descriptor that `ddk publish-external` reads."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from companions.ddk_descriptor import USER_AGENT, build_descriptor, main
from companions.odcs import emit_catalog_odcs_contracts
from eavs.io import file_sha256

PRECINCTS = "external/companions_local/crosswalks/precinct_2024_expansion"


@pytest.fixture
def data_dir(tmp_path: Path) -> Path:
    tables = {
        "enriched/dim_state.parquet": {"State_Abbr": ["FL", "GA"], "state_fips": ["12", "13"]},
        "external/vra_sec203.parquet": {
            "S203_GEOID": ["12001"],
            "LANGUAGE": ["Spanish"],
            "ST": ["12"],
        },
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
    data_dir: Path,
    *,
    extra_bytes: int = 0,
    etag: str | None = None,
    public: bool = True,
    tamper_get_body: bool = False,
) -> dict:
    def respond(request: httpx.Request) -> httpx.Response:
        path = data_dir / request.url.path.removeprefix("/data/")
        if not public:
            return httpx.Response(404)
        body = path.read_bytes()
        size = len(body) + extra_bytes
        tag = f'"{_md5(path)}"' if etag is None else etag
        headers = {"content-length": str(size), "etag": tag}
        if request.method == "HEAD":
            return httpx.Response(200, headers=headers)
        if request.method == "GET":
            payload = (b"X" * len(body)) if tamper_get_body else body
            return httpx.Response(200, headers=headers, content=payload)
        raise AssertionError(f"Unexpected HTTP method {request.method}")

    base_url = "https://example.test"
    with httpx.Client(
        base_url=base_url,
        headers={"User-Agent": USER_AGENT},
        transport=httpx.MockTransport(respond),
    ) as client:
        return build_descriptor(data_dir, data_dir / "odcs", base_url=base_url, client=client)


def test_describes_files_links_ports_identities_and_lineage(data_dir: Path) -> None:
    descriptor = _describe(data_dir)
    tables = {t["table_name"]: t for t in descriptor["tables"]}
    assert set(tables) == {"dim-state", "precinct-2024-expansion", "vra-sec203"}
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
    assert {
        (r["source"]["dataset"], r["target"]["dataset"]) for r in descriptor["relationships"]
    } == {
        ("precinct-2024-expansion", "dim-state"),
        ("vra-sec203", "dim-state"),
    }
    assert (descriptor["purpose"], descriptor["audience"]) == ("public-release", "public")
    # inputPorts and outputPorts are preserved without flattening.
    assert {p["name"] for p in descriptor["product"]["inputPorts"]} == {"vra-sec203"}
    assert {p["name"] for p in descriptor["product"]["outputPorts"]} == {
        "dim-state",
        "precinct-2024-expansion",
    }
    # Alternate unique-key identities are forwarded from project.ddk.json.
    dim_id_fields = {
        tuple(f["path"][0]["field"] for f in ident["fields"])
        for ident in descriptor["identities"]
        if ident["dataset"] == "dim-state"
    }
    assert dim_id_fields == {("State_Abbr",), ("state_fips",)}


def test_lineage_runs_from_the_source_to_the_table_built_from_it(data_dir: Path) -> None:
    table = pa.table({"county_fips_2022": ["12001"], "State_Abbr": ["FL"]})
    pq.write_table(table, data_dir / "enriched" / "dim_county_2022.parquet")
    emit_catalog_odcs_contracts(data_dir, out_dir=data_dir / "odcs")
    assert {
        "upstream": "dim-county-2022",
        "downstream": "precinct-2024-expansion",
    } in _describe(data_dir)["derivations"]


def test_accepts_verified_multipart_etag_and_rejects_tampered_multipart_bytes(
    data_dir: Path,
) -> None:
    multipart = '"0123456789abcdef0123456789abcdef-2"'
    descriptor = _describe(data_dir, etag=multipart)
    (state_member,) = next(
        t["members"] for t in descriptor["tables"] if t["table_name"] == "dim-state"
    )
    assert state_member["etag"] == "0123456789abcdef0123456789abcdef-2"

    with pytest.raises(ValueError, match="multipart public content mismatch"):
        _describe(data_dir, etag=multipart, tamper_get_body=True)


@pytest.mark.parametrize(
    "public",
    [
        {"extra_bytes": 1},
        {"etag": '"of another file"'},
        {"etag": '"00000000000000000000000000000000"'},
        {"etag": 'W/"0123456789abcdef0123456789abcdef"'},
        {"etag": ""},
    ],
)
def test_refuses_a_public_file_that_is_not_this_one(data_dir: Path, public: dict) -> None:
    with pytest.raises(ValueError, match="in public but"):
        _describe(data_dir, **public)


def test_refuses_a_file_that_changed_after_the_catalog_was_emitted(data_dir: Path) -> None:
    pq.write_table(
        pa.table({"State_Abbr": ["FL", "TX"], "state_fips": ["12", "48"]}),
        data_dir / "enriched" / "dim_state.parquet",
    )
    with pytest.raises(ValueError, match="changed after the catalog was emitted"):
        _describe(data_dir)


def test_refuses_a_file_that_is_not_public(data_dir: Path) -> None:
    with pytest.raises(httpx.HTTPStatusError):
        _describe(data_dir, public=False)


def test_guards_empty_partitions_and_unknown_lineage_targets(data_dir: Path) -> None:
    manifest_path = data_dir / "odcs" / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    for entry in manifest["contracts"]:
        if "partitions" in entry:
            entry["partitions"] = []
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(ValueError, match="empty 'partitions'"):
        _describe(data_dir)

    emit_catalog_odcs_contracts(data_dir, out_dir=data_dir / "odcs")
    lineage_path = data_dir / "odcs" / "lineage.json"
    lineage = json.loads(lineage_path.read_text(encoding="utf-8"))
    lineage["edges"].append(
        {
            "from_id": "eavs_dim_state",
            "from_kind": "local_dataset",
            "to_dataset_id": "missing_downstream_dataset",
            "to_origin": "rule",
            "to_role": "derived",
        }
    )
    lineage_path.write_text(json.dumps(lineage), encoding="utf-8")
    with pytest.raises(ValueError, match="unknown dataset_id"):
        _describe(data_dir)


def test_cli_main_sends_explicit_user_agent(
    data_dir: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen_ua: list[str] = []

    def respond(request: httpx.Request) -> httpx.Response:
        seen_ua.append(request.headers.get("user-agent", ""))
        path = data_dir / request.url.path.removeprefix("/data/")
        return httpx.Response(
            200,
            headers={"content-length": str(path.stat().st_size), "etag": f'"{_md5(path)}"'},
        )

    real_client = httpx.Client

    def _patched_client(*args, **kwargs):
        kwargs["transport"] = httpx.MockTransport(respond)
        return real_client(*args, **kwargs)

    monkeypatch.setattr("companions.ddk_descriptor.httpx.Client", _patched_client)
    out_file = tmp_path / "desc.json"
    main(
        [
            "--data-dir",
            str(data_dir),
            "--odcs-dir",
            str(data_dir / "odcs"),
            "--base-url",
            "https://example.test",
            "--out",
            str(out_file),
        ]
    )
    assert out_file.is_file()
    assert seen_ua and all(ua == USER_AGENT for ua in seen_ua)
