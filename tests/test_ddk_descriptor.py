"""Tests for the descriptor that `ddk publish-external` reads."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from companions.ddk_descriptor import (
    PINNED_FEDERATION_ANCHORS,
    PUBLISHER_DISCOVERY_EXT,
    USER_AGENT,
    _assert_dag_tarjan,
    _project_public_lineage,
    build_descriptor,
    main,
)
from companions.odcs import emit_catalog_odcs_contracts
from eavs.io import file_sha256

PRECINCTS = "external/companions_local/crosswalks/precinct_crosswalk_2024"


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
                "qa_status": ["PASS"],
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
    assert set(tables) == {"dim-state", "precinct-crosswalk-2024", "vra-sec203"}
    precincts = tables["precinct-crosswalk-2024"]
    assert precincts["partition_keys"] == ["State_Abbr"]
    assert precincts["layer"] == "linked"
    assert precincts["series"] == {
        "id": "urn:eavs-clc:series:precinct-crosswalk",
        "edition": "2024",
        "title": "U.S. Precinct-to-Block Crosswalk",
    }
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
        ("precinct-crosswalk-2024", "dim-state"),
        ("vra-sec203", "dim-state"),
    }
    assert (descriptor["purpose"], descriptor["audience"]) == ("public-release", "public")
    # Multi-product ODPS emission preserves inputPorts and outputPorts without legacy 'product'.
    assert "product" not in descriptor
    all_in_ports = {
        p["name"] for pdoc in descriptor["products"].values() for p in pdoc.get("inputPorts", [])
    }
    all_out_ports = {
        p["name"] for pdoc in descriptor["products"].values() for p in pdoc.get("outputPorts", [])
    }
    assert all_in_ports == {"vra-sec203"}
    assert all_out_ports == {"dim-state", "precinct-crosswalk-2024"}
    # Alternate unique-key identities are forwarded from project.ddk.json.
    dim_id_fields = {
        tuple(f["path"][0]["field"] for f in ident["fields"])
        for ident in descriptor["identities"]
        if ident["dataset"] == "dim-state"
    }
    assert dim_id_fields == {("State_Abbr",), ("state_fips",)}
    # Publisher discovery extension binds all selected datasets.
    disc = descriptor["extensions"][PUBLISHER_DISCOVERY_EXT]
    assert disc["schemaVersion"] == 1
    assert {r["target"]["datasetId"] for r in disc["records"]} == {
        "urn:eavs-clc:dataset:dim-state",
        "urn:eavs-clc:dataset:precinct-crosswalk-2024",
        "urn:eavs-clc:dataset:vra-sec203",
    }


def test_lineage_runs_from_the_source_to_the_table_built_from_it(data_dir: Path) -> None:
    table = pa.table({"county_fips_2022": ["12001"], "State_Abbr": ["FL"]})
    pq.write_table(table, data_dir / "enriched" / "dim_county_2022.parquet")
    emit_catalog_odcs_contracts(data_dir, out_dir=data_dir / "odcs")
    assert {
        "upstream": "dim-county-2022",
        "downstream": "precinct-crosswalk-2024",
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
    with pytest.raises(ValueError, match="lineage.json changed or missing"):
        _describe(data_dir)
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["lineage_sha256"] = file_sha256(lineage_path)
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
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


def test_retries_transient_http_errors_and_sends_identity_header(
    data_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("companions.ddk_descriptor._RETRY_BACKOFF_SECONDS", 0.0)
    attempts: dict[str, int] = {}
    seen_accept_encoding: list[str] = []

    def respond(request: httpx.Request) -> httpx.Response:
        seen_accept_encoding.append(request.headers.get("accept-encoding", ""))
        key = f"{request.method}:{request.url.path}"
        attempts[key] = attempts.get(key, 0) + 1
        if attempts[key] == 1:
            return httpx.Response(503)
        path = data_dir / request.url.path.removeprefix("/data/")
        return httpx.Response(
            200,
            headers={"content-length": str(path.stat().st_size), "etag": f'"{_md5(path)}"'},
        )

    base_url = "https://example.test"
    with httpx.Client(
        base_url=base_url,
        headers={"User-Agent": USER_AGENT, "Accept-Encoding": "identity"},
        transport=httpx.MockTransport(respond),
    ) as client:
        descriptor = build_descriptor(data_dir, data_dir / "odcs", base_url=base_url, client=client)

    assert len(descriptor["tables"]) == 3
    assert all(enc == "identity" for enc in seen_accept_encoding)
    assert all(count == 2 for count in attempts.values())


def test_multipart_stream_if_match_uppercase_etag_and_overflow_abort(data_dir: Path) -> None:
    upper_etag = '"0123456789ABCDEF0123456789ABCDEF-2"'
    seen_if_match: list[str] = []

    class _ChunkedStream(httpx.SyncByteStream):
        def __init__(self, chunks: list[bytes], counter: list[int] | None = None) -> None:
            self._chunks = chunks
            self._counter = counter

        def __iter__(self):
            for chunk in self._chunks:
                if self._counter is not None:
                    self._counter[0] += 1
                yield chunk

    def respond_ok(request: httpx.Request) -> httpx.Response:
        path = data_dir / request.url.path.removeprefix("/data/")
        body = path.read_bytes()
        headers = {"content-length": str(len(body)), "etag": upper_etag}
        if request.method == "HEAD":
            return httpx.Response(200, headers=headers)
        seen_if_match.append(request.headers.get("if-match", ""))
        mid = len(body) // 2
        return httpx.Response(200, headers=headers, stream=_ChunkedStream([body[:mid], body[mid:]]))

    base_url = "https://example.test"
    with httpx.Client(
        base_url=base_url,
        headers={"User-Agent": USER_AGENT, "Accept-Encoding": "identity"},
        transport=httpx.MockTransport(respond_ok),
    ) as client:
        desc = build_descriptor(data_dir, data_dir / "odcs", base_url=base_url, client=client)

    assert seen_if_match and all(h == upper_etag.lower() for h in seen_if_match)
    (state_member,) = next(t["members"] for t in desc["tables"] if t["table_name"] == "dim-state")
    assert state_member["etag"] == upper_etag.strip('"').lower()

    # Non-identity content-encoding fails closed.
    def respond_gzip(request: httpx.Request) -> httpx.Response:
        path = data_dir / request.url.path.removeprefix("/data/")
        body = path.read_bytes()
        headers = {"content-length": str(len(body)), "etag": upper_etag}
        if request.method == "HEAD":
            return httpx.Response(200, headers=headers)
        return httpx.Response(
            200,
            headers={**headers, "content-encoding": "gzip"},
            stream=_ChunkedStream([body]),
        )

    with httpx.Client(base_url=base_url, transport=httpx.MockTransport(respond_gzip)) as client:
        with pytest.raises(ValueError, match="unexpected content-encoding"):
            build_descriptor(data_dir, data_dir / "odcs", base_url=base_url, client=client)

    # Overflow stream aborts immediately without consuming trailing chunks.
    chunks_by_url: dict[str, int] = {}

    class _TrackedStream(httpx.SyncByteStream):
        def __init__(self, url: str, chunks: list[bytes]) -> None:
            self._url = url
            self._chunks = chunks

        def __iter__(self):
            for chunk in self._chunks:
                chunks_by_url[self._url] = chunks_by_url.get(self._url, 0) + 1
                yield chunk

    def respond_overflow(request: httpx.Request) -> httpx.Response:
        path = data_dir / request.url.path.removeprefix("/data/")
        body = path.read_bytes()
        if request.method == "HEAD":
            return httpx.Response(
                200, headers={"content-length": str(len(body)), "etag": upper_etag}
            )
        return httpx.Response(
            200,
            headers={"etag": upper_etag},
            stream=_TrackedStream(
                request.url.path, [body + b"EXTRA", b"NEVER_READ_1", b"NEVER_READ_2"]
            ),
        )

    with httpx.Client(base_url=base_url, transport=httpx.MockTransport(respond_overflow)) as client:
        with pytest.raises(ValueError, match="exceeded expected size"):
            build_descriptor(data_dir, data_dir / "odcs", base_url=base_url, client=client)
    assert chunks_by_url and all(count == 1 for count in chunks_by_url.values())


def test_preflight_blocks_corrupt_local_catalog_before_any_http_io(data_dir: Path) -> None:
    http_calls = 0

    def fail_on_http(request: httpx.Request) -> httpx.Response:
        nonlocal http_calls
        http_calls += 1
        raise AssertionError(f"Unexpected HTTP call during failing preflight: {request.url}")

    def _run() -> None:
        with httpx.Client(
            base_url="https://example.test", transport=httpx.MockTransport(fail_on_http)
        ) as client:
            build_descriptor(
                data_dir, data_dir / "odcs", base_url="https://example.test", client=client
            )

    manifest_path = data_dir / "odcs" / "manifest.json"
    orig_manifest = manifest_path.read_text(encoding="utf-8")

    # 1. Tampered contract_sha256
    doc = json.loads(orig_manifest)
    doc["contracts"][0]["contract_sha256"] = "0" * 64
    manifest_path.write_text(json.dumps(doc), encoding="utf-8")
    with pytest.raises(ValueError, match="changed or missing relative to manifest.json"):
        _run()

    # 2. Manifest row_count mismatch vs Parquet metadata
    doc = json.loads(orig_manifest)
    for entry in doc["contracts"]:
        if "partitions" not in entry:
            entry["row_count"] = 999
            break
    manifest_path.write_text(json.dumps(doc), encoding="utf-8")
    with pytest.raises(ValueError, match="row_count mismatch"):
        _run()

    # 3. Partition values mismatch vs path
    doc = json.loads(orig_manifest)
    for entry in doc["contracts"]:
        if "partitions" in entry:
            entry["partitions"][0]["partition_values"] = {"state": "ZZ"}
            break
    manifest_path.write_text(json.dumps(doc), encoding="utf-8")
    with pytest.raises(ValueError, match="partition_values .* != filename label"):
        _run()

    # 4. Duplicate parquet_rel_path in manifest
    doc = json.loads(orig_manifest)
    for entry in doc["contracts"]:
        if "partitions" in entry:
            entry["partitions"].append(dict(entry["partitions"][0]))
            break
    manifest_path.write_text(json.dumps(doc), encoding="utf-8")
    with pytest.raises(ValueError, match="Duplicate or missing member parquet_rel_path"):
        _run()

    # 5. Manifest/project dataset artifact mismatch
    doc = json.loads(orig_manifest)
    doc["contracts"] = doc["contracts"][:-1]
    manifest_path.write_text(json.dumps(doc), encoding="utf-8")
    with pytest.raises(ValueError, match="not 1-to-1"):
        _run()

    assert http_calls == 0


def test_public_only_enforces_pinned_federation_anchors_fail_closed(data_dir: Path) -> None:
    http_calls = 0

    def fail_on_http(request: httpx.Request) -> httpx.Response:
        nonlocal http_calls
        http_calls += 1
        raise AssertionError(f"Unexpected HTTP call: {request.url}")

    with httpx.Client(
        base_url="https://example.test", transport=httpx.MockTransport(fail_on_http)
    ) as client:
        with pytest.raises(ValueError, match="pinned SpicyGov federation anchor"):
            build_descriptor(
                data_dir,
                data_dir / "odcs",
                base_url="https://example.test",
                client=client,
                public_only=True,
            )
    assert http_calls == 0
    assert len(PINNED_FEDERATION_ANCHORS) == 6


def test_public_only_projection_skips_internal_http_severs_fks_and_contracts_lineage(
    tmp_path: Path,
) -> None:
    # Public tables + internal state_rates (bridging state_cvap_1yr -> mart_1) + sentinels.
    tables = {
        "enriched/dim_state.parquet": {"State_Abbr": ["FL"], "state_fips": ["12"]},
        "external/state_cvap_1yr.parquet": {
            "Year": [2024],
            "State_Abbr": ["FL"],
            "cvap_est": [100],
        },
        "cleaned/timeseries.parquet": {
            "eavs_row_id": ["row-1"],
            "Year": [2024],
            "FIPSCode": ["1200100000"],
            "State_Abbr": ["FL"],
        },
        "cleaned/timeseries_sentinels.parquet": {
            "eavs_row_id": ["row-1"],
            "Year": [2024],
            "FIPSCode": ["1200100000"],
            "State_Abbr": ["FL"],
        },
        "processed/state_rates.parquet": {"Year": [2024], "State_Abbr": ["FL"]},
        "enriched/companions_local/marts/mart_1_turnout_residual_votes.parquet": {
            "Year": [2024],
            "State_Abbr": ["FL"],
        },
    }
    for rel, cols in tables.items():
        p = tmp_path / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.table(cols), p)
    emit_catalog_odcs_contracts(tmp_path, out_dir=tmp_path / "odcs")

    seen_urls: list[str] = []

    def respond(request: httpx.Request) -> httpx.Response:
        seen_urls.append(request.url.path)
        p = tmp_path / request.url.path.removeprefix("/data/")
        return httpx.Response(
            200,
            headers={"content-length": str(p.stat().st_size), "etag": f'"{_md5(p)}"'},
        )

    with httpx.Client(
        base_url="https://example.test",
        headers={"User-Agent": USER_AGENT, "Accept-Encoding": "identity"},
        transport=httpx.MockTransport(respond),
    ) as client:
        desc = build_descriptor(
            tmp_path,
            tmp_path / "odcs",
            base_url="https://example.test",
            client=client,
            public_only=True,
            require_federation_anchors=False,
            reviewed_on="2026-04-17",
        )

    # Internal tables excluded from tables, HTTP calls, relationships, and products.
    table_names = {t["table_name"] for t in desc["tables"]}
    assert table_names == {
        "dim-state",
        "mart-1-turnout-residual-votes",
        "state-cvap-1yr",
        "timeseries",
    }
    assert not any("state_rates" in u or "timeseries_sentinels" in u for u in seen_urls)
    assert all(
        r["source"]["dataset"] in table_names and r["target"]["dataset"] in table_names
        for r in desc["relationships"]
    )
    # Mart 1 contract had a pub->int FK to state_rates scrubbed inline.
    mart1_entry = next(
        t for t in desc["tables"] if t["table_name"] == "mart-1-turnout-residual-votes"
    )
    assert isinstance(mart1_entry["contract"], dict)
    assert mart1_entry["layer"] == "answers"
    assert all(
        "state_rates" not in json.dumps(rel)
        for rel in mart1_entry["contract"]["schema"][0].get("relationships", [])
    )
    # Hidden intermediate state-rates contracted state-cvap-1yr -> mart-1-turnout-residual-votes.
    assert {
        "upstream": "state-cvap-1yr",
        "downstream": "mart-1-turnout-residual-votes",
    } in desc["derivations"]
    # Hidden external_upstream from timeseries-sentinels propagated into mart-1 discovery history.
    disc = desc["extensions"][PUBLISHER_DISCOVERY_EXT]
    assert len(disc["guides"]) == 1 and disc["guides"][0]["id"] == "guide-turnout-benchmarks"
    mart1_rec = next(
        r
        for r in disc["records"]
        if r["target"]["datasetId"] == "urn:eavs-clc:dataset:mart-1-turnout-residual-votes"
    )
    assert any("timeseries-sentinels" in h["description"] for h in mart1_rec.get("history", []))


def test_hidden_plus_multi_hop_lineage_contraction_and_tarjan_cycle_guard() -> None:
    alias_by_id = {
        "p_a": "pub-a",
        "h_1": "hid-1",
        "h_2": "hid-2",
        "p_b": "pub-b",
    }
    lineage_doc = {
        "edges": [
            {"from_kind": "local_dataset", "from_id": "p_a", "to_dataset_id": "h_1"},
            {"from_kind": "local_dataset", "from_id": "h_1", "to_dataset_id": "h_2"},
            {"from_kind": "local_dataset", "from_id": "h_2", "to_dataset_id": "p_b"},
            {
                "from_kind": "external_upstream",
                "from_id": "External Archive X",
                "from_origin": "publisher",
                "to_dataset_id": "h_1",
            },
        ]
    }
    derivs, prop_ext = _project_public_lineage(
        lineage_doc,
        alias_by_id,
        frozenset({"pub-a", "pub-b"}),
        frozenset({"hid-1", "hid-2"}),
    )
    assert derivs == [{"upstream": "pub-a", "downstream": "pub-b"}]
    assert prop_ext == {"pub-b": [("External Archive X", "publisher", "hid-1")]}

    with pytest.raises(ValueError, match="self-loop"):
        _assert_dag_tarjan({("a", "a")}, valid_nodes=frozenset({"a"}))
    with pytest.raises(ValueError, match="cycle"):
        _assert_dag_tarjan({("a", "b"), ("b", "a")}, valid_nodes=frozenset({"a", "b"}))
