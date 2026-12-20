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
        "enriched/dim_county_2022.parquet": {
            "county_fips_2022": ["12001", "13001"],
            "State_Abbr": ["FL", "GA"],
        },
        "external/vra_sec203.parquet": {
            "S203_GEOID": ["12001"],
            "LANGUAGE": ["Spanish"],
            "ST": ["12"],
            "determination_year": [2021],
        },
        **{
            f"{PRECINCTS}/state={state}.parquet": {
                "election_year": [2024],
                "State_Abbr": [state],
                "county_fips_2022": ["12001" if state == "FL" else "13001"],
                "precinct_raw": ["1"],
                "qa_status": ["PASS"],
            }
            for state in ("FL", "GA")
        },
    }
    for rel, columns in tables.items():
        path = tmp_path / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.table(columns), path)
    emit_catalog_odcs_contracts(tmp_path, out_dir=tmp_path / "odcs", strict_lineage=True)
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
    # P1-3: All contracts are inlined cleanly with zero host paths in serialized descriptor JSON.
    raw_json = json.dumps(descriptor)
    assert "/Users/" not in raw_json and "/private/tmp/" not in raw_json
    assert all(isinstance(t["contract"], dict) for t in descriptor["tables"])

    tables = {t["table_name"]: t for t in descriptor["tables"]}
    assert set(tables) == {"dim-county-2022", "dim-state", "precinct-crosswalk-2024", "vra-sec203"}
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
        ("dim-county-2022", "dim-state"),
        ("precinct-crosswalk-2024", "dim-county-2022"),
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
    assert all_out_ports == {"dim-county-2022", "dim-state", "precinct-crosswalk-2024"}
    # Alternate unique-key identities are forwarded from project.ddk.json.
    dim_id_fields = {
        tuple(f["path"][0]["field"] for f in ident["fields"])
        for ident in descriptor["identities"]
        if ident["dataset"] == "dim-state"
    }
    assert dim_id_fields == {("State_Abbr",), ("state_fips",)}
    # Publisher discovery binds all selected datasets with observed ground-truth coverage.
    disc = descriptor["extensions"][PUBLISHER_DISCOVERY_EXT]
    assert disc["schemaVersion"] == 1
    recs = {r["target"]["datasetId"]: r for r in disc["records"]}
    assert set(recs) == {
        "urn:eavs-clc:dataset:dim-county-2022",
        "urn:eavs-clc:dataset:dim-state",
        "urn:eavs-clc:dataset:precinct-crosswalk-2024",
        "urn:eavs-clc:dataset:vra-sec203",
    }
    # P2-1: Ground-truth observed period & geography from actual Parquet values.
    assert recs["urn:eavs-clc:dataset:vra-sec203"]["coverage"] == {
        "geography": "Florida (FL)",
        "period": {"start": "2021-01-01", "end": "2021-12-31"},
    }
    assert recs["urn:eavs-clc:dataset:precinct-crosswalk-2024"]["coverage"] == {
        "geography": "2 states (FL, GA)",
        "period": {"start": "2024-01-01", "end": "2024-12-31"},
    }
    assert "period" not in recs["urn:eavs-clc:dataset:dim-state"]["coverage"]


def test_lineage_runs_from_the_source_to_the_table_built_from_it(data_dir: Path) -> None:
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

    assert len(descriptor["tables"]) == 4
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
    # Closed lineage subgraph with public tables + internal intermediates (state_rates, sentinels,
    # eavs_medsl_presidential).
    tables = {
        "enriched/dim_state.parquet": {"State_Abbr": ["FL"], "state_fips": ["12"]},
        "enriched/dim_county_2020.parquet": {"county_fips_2020": ["12001"], "State_Abbr": ["FL"]},
        "enriched/dim_county_2022.parquet": {"county_fips_2022": ["12001"], "State_Abbr": ["FL"]},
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
        "cleaned/eavs_geo_bridge.parquet": {
            "eavs_row_id": ["row-1"],
            "Year": [2024],
            "FIPSCode": ["1200100000"],
            "State_Abbr": ["FL"],
        },
        "external/medsl_countypres_clean.parquet": {
            "year": [2024],
            "medsl_join_fips": ["12001"],
            "state_po": ["FL"],
        },
        "enriched/eavs_medsl_presidential.parquet": {
            "Year": [2024],
            "medsl_join_fips": ["12001"],
            "State_Abbr": ["FL"],
            "medsl_matched": [True],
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
    emit_catalog_odcs_contracts(tmp_path, out_dir=tmp_path / "odcs", strict_lineage=True)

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
        "dim-county-2020",
        "dim-county-2022",
        "dim-state",
        "eavs-geo-bridge",
        "mart-1-turnout-residual-votes",
        "medsl-countypres-clean",
        "state-cvap-1yr",
        "timeseries",
    }
    assert not any(
        bad in u
        for u in seen_urls
        for bad in ("state_rates", "timeseries_sentinels", "eavs_medsl_presidential")
    )
    assert all(
        r["source"]["dataset"] in table_names and r["target"]["dataset"] in table_names
        for r in desc["relationships"]
    )
    # P1-3: Zero host paths anywhere in serialized public descriptor JSON.
    raw_json = json.dumps(desc)
    assert "/Users/" not in raw_json and "/private/tmp/" not in raw_json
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
    # Hidden intermediates contracted state-cvap-1yr & medsl-countypres-clean -> mart-1.
    assert {
        "upstream": "state-cvap-1yr",
        "downstream": "mart-1-turnout-residual-votes",
    } in desc["derivations"]
    assert {
        "upstream": "medsl-countypres-clean",
        "downstream": "mart-1-turnout-residual-votes",
    } in desc["derivations"]
    # P2-2: Propagated hidden external_upstream uses generic wording, NEVER withheld internal slugs.
    disc = desc["extensions"][PUBLISHER_DISCOVERY_EXT]
    assert len(disc["guides"]) == 1 and disc["guides"][0]["id"] == "guide-turnout-benchmarks"
    mart1_rec = next(
        r
        for r in disc["records"]
        if r["target"]["datasetId"] == "urn:eavs-clc:dataset:mart-1-turnout-residual-votes"
    )
    hist_descs = [h["description"] for h in mart1_rec.get("history", [])]
    assert any("internal pipeline staging intermediates" in d for d in hist_descs)
    assert all("timeseries-sentinels" not in d for d in hist_descs)


def test_hidden_plus_multi_hop_lineage_contraction_and_tarjan_cycle_guard() -> None:
    alias_by_id = {
        "p_a": "pub-a",
        "h_1": "hid-1",
        "h_2": "hid-2",
        "p_b": "pub-b",
    }
    pub_set = frozenset({"pub-a", "pub-b"})
    hid_set = frozenset({"hid-1", "hid-2"})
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
    derivs, prop_ext = _project_public_lineage(lineage_doc, alias_by_id, pub_set, hid_set)
    assert derivs == [{"upstream": "pub-a", "downstream": "pub-b"}]
    assert prop_ext == {"pub-b": [("External Archive X", "publisher", "hid-1")]}

    # P1-2: Self-loops, pub->hid->pub cycles, hidden-only cycles, & unknown from_id fail closed!
    with pytest.raises(ValueError, match="self-loop"):
        _assert_dag_tarjan({("a", "a")}, valid_nodes=frozenset({"a"}))
    with pytest.raises(ValueError, match="cycle"):
        _assert_dag_tarjan({("a", "b"), ("b", "a")}, valid_nodes=frozenset({"a", "b"}))

    pub_hid_pub_cycle = {
        "edges": [
            {"from_kind": "local_dataset", "from_id": "p_a", "to_dataset_id": "h_1"},
            {"from_kind": "local_dataset", "from_id": "h_1", "to_dataset_id": "p_a"},
        ]
    }
    with pytest.raises(ValueError, match="cycle"):
        _project_public_lineage(pub_hid_pub_cycle, alias_by_id, pub_set, hid_set)

    hidden_only_cycle = {
        "edges": [
            {"from_kind": "local_dataset", "from_id": "h_1", "to_dataset_id": "h_2"},
            {"from_kind": "local_dataset", "from_id": "h_2", "to_dataset_id": "h_1"},
        ]
    }
    with pytest.raises(ValueError, match="cycle"):
        _project_public_lineage(hidden_only_cycle, alias_by_id, pub_set, hid_set)

    unknown_from = {
        "edges": [
            {"from_kind": "local_dataset", "from_id": "missing_parent", "to_dataset_id": "p_b"},
        ]
    }
    with pytest.raises(ValueError, match="unknown from_id"):
        _project_public_lineage(unknown_from, alias_by_id, pub_set, hid_set)


def test_url_overrides_verify_overridden_keys_and_reject_unknown_keys(
    data_dir: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """P1-1: url_overrides verifies overridden remote keys/URLs and fails closed on stale keys."""
    dim_rel = "enriched/dim_state.parquet"
    vra_rel = "external/vra_sec203.parquet"
    dim_sha = file_sha256(data_dir / dim_rel)
    vra_sha = file_sha256(data_dir / vra_rel)
    rel_key_override = f"data/objects/{dim_sha}/dim_state.parquet"
    full_url_override = f"https://example.test/data/objects/{vra_sha}/vra_sec203.parquet"

    seen_paths: list[str] = []
    override_to_local = {
        f"/{rel_key_override}": data_dir / dim_rel,
        f"/data/objects/{vra_sha}/vra_sec203.parquet": data_dir / vra_rel,
    }

    def respond(request: httpx.Request) -> httpx.Response:
        seen_paths.append(request.url.path)
        local_p = override_to_local.get(request.url.path)
        if local_p is None:
            local_p = data_dir / request.url.path.removeprefix("/data/")
        return httpx.Response(
            200,
            headers={"content-length": str(local_p.stat().st_size), "etag": f'"{_md5(local_p)}"'},
        )

    # 1. Valid relative key + full https:// URL overrides succeed via CLI --url-overrides.
    overrides_file = tmp_path / "overrides.json"
    overrides_file.write_text(
        json.dumps({dim_rel: rel_key_override, vra_rel: full_url_override}),
        encoding="utf-8",
    )
    out_file = tmp_path / "desc_overridden.json"
    real_client = httpx.Client

    def _patched_client(*args, **kwargs):
        kwargs["transport"] = httpx.MockTransport(respond)
        return real_client(*args, **kwargs)

    monkeypatch.setattr("companions.ddk_descriptor.httpx.Client", _patched_client)
    main(
        [
            "--data-dir",
            str(data_dir),
            "--odcs-dir",
            str(data_dir / "odcs"),
            "--base-url",
            "https://example.test",
            "--url-overrides",
            str(overrides_file),
            "--out",
            str(out_file),
        ]
    )
    desc = json.loads(out_file.read_text(encoding="utf-8"))
    by_name = {t["table_name"]: t for t in desc["tables"]}
    assert by_name["dim-state"]["members"][0]["remote_key"] == rel_key_override
    assert (
        by_name["vra-sec203"]["members"][0]["remote_key"]
        == f"data/objects/{vra_sha}/vra_sec203.parquet"
    )
    assert f"/{rel_key_override}" in seen_paths
    assert f"/data/objects/{vra_sha}/vra_sec203.parquet" in seen_paths
    assert "/data/enriched/dim_state.parquet" not in seen_paths

    # 2. Unknown / stale override key fails closed BEFORE any HTTP I/O!
    http_calls = 0

    def fail_on_http(request: httpx.Request) -> httpx.Response:
        nonlocal http_calls
        http_calls += 1
        raise AssertionError(f"Unexpected HTTP call: {request.url}")

    with httpx.Client(
        base_url="https://example.test", transport=httpx.MockTransport(fail_on_http)
    ) as client:
        with pytest.raises(ValueError, match="unknown or non-selected parquet_rel_path"):
            build_descriptor(
                data_dir,
                data_dir / "odcs",
                base_url="https://example.test",
                client=client,
                url_overrides={"nonexistent/stale_table.parquet": "data/objects/abc/stale.parquet"},
            )
    assert http_calls == 0
