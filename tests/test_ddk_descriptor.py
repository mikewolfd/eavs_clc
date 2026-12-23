"""Tests for the descriptor that `ddk publish-external` reads."""

from __future__ import annotations

from copy import deepcopy
import hashlib
import json
from pathlib import Path
from typing import Any

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from companions.ddk_descriptor import (
    PINNED_FEDERATION_ANCHORS,
    PUBLISHER_DISCOVERY_EXT,
    USER_AGENT,
    _assert_dag_tarjan,
    _extract_years_from_value,
    _infer_coverage,
    _observe_table_coverage,
    _project_public_lineage,
    _resolve_url_overrides,
    _scrub_hidden_contract_relationships,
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
                "is_geographic_precinct": [True],
                "qa_status": ["PASS"],
            }
            for state in ("FL", "GA")
        },
    }
    for rel, columns in tables.items():
        path = tmp_path / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.table(columns), path)
    emit_catalog_odcs_contracts(
        tmp_path,
        out_dir=tmp_path / "odcs",
        strict_lineage=True,
        strict_quality_columns=False,
    )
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

    emit_catalog_odcs_contracts(data_dir, out_dir=data_dir / "odcs", strict_quality_columns=False)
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

    # Wave 7 fail-closed guard: clearing lineage edges while leaving derived_from & updating
    # manifest lineage_sha256 must STILL fail preflight via verify_lineage_sidecar!
    emit_catalog_odcs_contracts(data_dir, out_dir=data_dir / "odcs", strict_quality_columns=False)
    lineage = json.loads(lineage_path.read_text(encoding="utf-8"))
    assert lineage["edges"], "Fixture must produce non-empty edges"
    lineage["edges"] = []
    lineage_path.write_text(json.dumps(lineage), encoding="utf-8")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["lineage_sha256"] = file_sha256(lineage_path)
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(ValueError, match="sidecar verification"):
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
    assert len(PINNED_FEDERATION_ANCHORS) == 7
    assert {"dim-cd-119", "dim-cd-120"} <= PINNED_FEDERATION_ANCHORS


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
        "processed/state_rates.parquet": {"Year": [2024], "State_Abbr": ["FL"], "has_cvap": [True]},
        "enriched/companions_local/marts/mart_1_turnout_residual_votes.parquet": {
            "Year": [2024],
            "State_Abbr": ["FL"],
            "has_state_rates": [True],
        },
    }
    for rel, cols in tables.items():
        p = tmp_path / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.table(cols), p)
    emit_catalog_odcs_contracts(
        tmp_path,
        out_dir=tmp_path / "odcs",
        strict_lineage=True,
        strict_quality_columns=False,
    )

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


def test_multi_year_coverage_lookaround_avoids_hyphen_truncation(tmp_path: Path) -> None:
    """ss-ykq3 #1: hyphenated/range years emit full bounds rather than truncating to start year."""
    assert _extract_years_from_value("2020-2024") == [2020, 2024]
    assert _extract_years_from_value("2019-2023") == [2019, 2023]
    assert _extract_years_from_value("2016-2020 / 2020/2024, 2018,2022") == [
        2016,
        2020,
        2020,
        2024,
        2018,
        2022,
    ]
    assert _extract_years_from_value("rucc-2023") == [2023]
    assert _extract_years_from_value("20202024") == []
    assert _extract_years_from_value("census-s1810") == []
    assert _extract_years_from_value(float("nan")) == []
    assert _extract_years_from_value(2020.5) == []

    # Fallback alias coverage on hyphenated ranges + single-year + YYYYMM vintages.
    cov_grants = _infer_coverage(
        "irs-990-election-grants-2021-2025",
        "irs_990_election_grants_2021_2025",
        {},
    )
    assert cov_grants["period"] == {"start": "2021-01-01", "end": "2025-12-31"}

    cov_rucc = _infer_coverage("rucc-2023", "rucc_2023", {})
    assert cov_rucc["period"] == {"start": "2023-01-01", "end": "2023-12-31"}

    cov_ym = _infer_coverage(
        "usps-3d-base-service-standards-202611",
        "usps_3d_base_service_standards_202611",
        {},
    )
    assert cov_ym["period"] == {"start": "2026-01-01", "end": "2026-12-31"}

    # Observed Parquet string vintage range emits full span in publisher discovery.
    cvap_rel = "external/tribal_aiannh_cvap.parquet"
    cvap_path = tmp_path / cvap_rel
    cvap_path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(
        pa.table(
            {
                "cvap_5yr_vintage": ["2019-2023", "2020-2024"],
                "State_Abbr": ["FL", "FL"],
            }
        ),
        cvap_path,
    )
    yr_bounds, states, _cols = _observe_table_coverage(tmp_path, [{"parquet_rel_path": cvap_rel}])
    assert yr_bounds == (2019, 2024)
    assert states == frozenset({"FL"})
    cov_obs = _infer_coverage(
        "tribal-aiannh-cvap",
        "tribal_aiannh_cvap",
        {},
        observed=(yr_bounds, states, frozenset({"cvap_5yr_vintage", "State_Abbr"})),
    )
    assert cov_obs["period"] == {"start": "2019-01-01", "end": "2024-12-31"}

    # End-to-end build_descriptor coverage emission for a hyphenated vintage table.
    e2e_dir = tmp_path / "e2e_cov"
    (e2e_dir / "enriched").mkdir(parents=True, exist_ok=True)
    (e2e_dir / "external").mkdir(parents=True, exist_ok=True)
    pq.write_table(
        pa.table({"State_Abbr": ["FL"], "state_fips": ["12"]}),
        e2e_dir / "enriched/dim_state.parquet",
    )
    pq.write_table(
        pa.table(
            {
                "S203_GEOID": ["12001", "12001"],
                "LANGUAGE": ["Spanish", "Haitian"],
                "ST": ["12", "12"],
                "cvap_5yr_vintage": ["2019-2023", "2020-2024"],
            }
        ),
        e2e_dir / "external/vra_sec203.parquet",
    )
    emit_catalog_odcs_contracts(e2e_dir, out_dir=e2e_dir / "odcs", strict_quality_columns=False)
    desc = _describe(e2e_dir)
    disc_recs = {
        r["target"]["datasetId"]: r for r in desc["extensions"][PUBLISHER_DISCOVERY_EXT]["records"]
    }
    assert disc_recs["urn:eavs-clc:dataset:vra-sec203"]["coverage"]["period"] == {
        "start": "2019-01-01",
        "end": "2024-12-31",
    }


def test_scrub_hidden_relationships_multischema_multiformat_and_bad_odps_sha(
    data_dir: Path,
) -> None:
    """ss-ykq3 #2: scrub multi-object schemas & all FK formats; fail closed on bad odps_products."""
    contract_doc: dict[str, Any] = {
        "id": "urn:eavs-clc:odcs:pub_a",
        "schema": [
            {
                "name": "pub_a",
                "properties": [
                    {"name": "id", "logicalType": "string"},
                    {"name": "b_id", "logicalType": "string"},
                    {"name": "h_id", "logicalType": "string"},
                ],
                "relationships": [
                    {"type": "foreignKey", "from": "pub_a.b_id", "to": "pub_b.id"},
                    {
                        "type": "foreignKey",
                        "from": "pub_a.b_id",
                        "to": "schema/pub_b/properties/id",
                    },
                    {"type": "foreignKey", "from": "pub_a.b_id", "to": "pub_b/id"},
                    {"type": "foreignKey", "from": "pub_a.h_id", "to": "hid_t.id"},
                    {
                        "type": "foreignKey",
                        "from": "pub_a.h_id",
                        "to": "schema/hid_t/properties/id",
                    },
                    {
                        "type": "foreignKey",
                        "from": "pub_a.h_id",
                        "to": "/schema/hid_t/properties/id",
                    },
                    {
                        "type": "foreignKey",
                        "from": "pub_a.h_id",
                        "to": "contracts/hid_t.odcs.json#hid_t.id",
                    },
                    {"type": "foreignKey", "from": "pub_a.h_id", "to": "hid_t/id"},
                    {"type": "foreignKey", "from": "pub_a.h_id", "to": ["pub_b.id", "hid_t.id"]},
                    {"type": "foreignKey", "from": "pub_a.h_id", "to": {"table": "hid_t"}},
                    {"type": "foreignKey", "from": "pub_a.h_id", "to": ["pub_b.id", 123]},
                    {"type": "foreignKey", "from": "pub_a.h_id", "to": []},
                    {"type": "foreignKey", "from": "pub_a.h_id", "to": None},
                ],
            },
            {
                "name": "pub_a_aux",
                "properties": [{"name": "h_ref", "logicalType": "string"}],
                "relationships": [
                    {"type": "foreignKey", "from": "h_ref", "to": "schema/hid_t/properties/id"},
                    {"type": "foreignKey", "from": "h_ref", "to": "hid_t/id"},
                ],
            },
        ],
    }
    original = deepcopy(contract_doc)
    res = _scrub_hidden_contract_relationships(contract_doc, frozenset({"hid_t"}))
    assert contract_doc == original
    assert res is not None
    scrubbed, _sha = res
    assert scrubbed["schema"][0]["relationships"] == [
        {"type": "foreignKey", "from": "pub_a.b_id", "to": "pub_b.id"},
        {"type": "foreignKey", "from": "pub_a.b_id", "to": "schema/pub_b/properties/id"},
        {"type": "foreignKey", "from": "pub_a.b_id", "to": "pub_b/id"},
    ]
    assert "relationships" not in scrubbed["schema"][1]

    # When only schema[1] (not schema[0]) carries a hidden link, scrubbing still triggers!
    schema1_only = {
        "id": "urn:eavs-clc:odcs:pub_s1",
        "schema": [
            {"name": "pub_s1", "properties": [{"name": "id", "logicalType": "string"}]},
            {
                "name": "pub_s1_extra",
                "properties": [{"name": "h_ref", "logicalType": "string"}],
                "relationships": [{"type": "foreignKey", "from": "h_ref", "to": "hid_t/id"}],
            },
        ],
    }
    res_s1 = _scrub_hidden_contract_relationships(schema1_only, frozenset({"hid_t"}))
    assert res_s1 is not None
    assert "relationships" not in res_s1[0]["schema"][1]

    # End-to-end build_descriptor(public_only=True) scrubs schema[1] hidden FKs & rebinds SHA.
    e2e_fk = data_dir / "e2e_fk"
    for rel, cols in {
        "enriched/dim_state.parquet": {"State_Abbr": ["FL"], "state_fips": ["12"]},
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
        "processed/state_rates.parquet": {"Year": [2024], "State_Abbr": ["FL"], "has_cvap": [True]},
    }.items():
        p = e2e_fk / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.table(cols), p)
    emit_catalog_odcs_contracts(
        e2e_fk,
        out_dir=e2e_fk / "odcs",
        strict_lineage=True,
        strict_quality_columns=False,
    )
    dim_c_path = e2e_fk / "odcs" / "enriched" / "dim_county_2022.odcs.json"
    dim_c_doc = json.loads(dim_c_path.read_text(encoding="utf-8"))
    dim_c_doc["schema"].append(
        {
            "name": "dim_county_aux",
            "properties": [{"name": "sr_ref", "logicalType": "string"}],
            "relationships": [
                {
                    "type": "foreignKey",
                    "from": "sr_ref",
                    "to": "schema/state_rates/properties/State_Abbr",
                },
                {"type": "foreignKey", "from": "sr_ref", "to": "dim_state/State_Abbr"},
            ],
        }
    )
    dim_c_path.write_text(json.dumps(dim_c_doc, indent=2) + "\n", encoding="utf-8")
    fk_manifest_path = e2e_fk / "odcs" / "manifest.json"
    fk_manifest = json.loads(fk_manifest_path.read_text(encoding="utf-8"))
    for entry in fk_manifest["contracts"]:
        if entry["contract_rel_path"] == "enriched/dim_county_2022.odcs.json":
            entry["contract_sha256"] = file_sha256(dim_c_path)
    fk_manifest_path.write_text(json.dumps(fk_manifest, indent=2) + "\n", encoding="utf-8")

    def respond_fk(request: httpx.Request) -> httpx.Response:
        p = e2e_fk / request.url.path.removeprefix("/data/")
        return httpx.Response(
            200,
            headers={"content-length": str(p.stat().st_size), "etag": f'"{_md5(p)}"'},
        )

    with httpx.Client(
        base_url="https://example.test",
        headers={"User-Agent": USER_AGENT},
        transport=httpx.MockTransport(respond_fk),
    ) as client:
        fk_desc = build_descriptor(
            e2e_fk,
            e2e_fk / "odcs",
            base_url="https://example.test",
            client=client,
            public_only=True,
            require_federation_anchors=False,
        )
    dim_c_tbl = next(t for t in fk_desc["tables"] if t["table_name"] == "dim-county-2022")
    assert dim_c_tbl["contract"]["schema"][1]["relationships"] == [
        {"type": "foreignKey", "from": "sr_ref", "to": "dim_state/State_Abbr"}
    ]
    dim_c_rec = next(
        r
        for r in fk_desc["extensions"][PUBLISHER_DISCOVERY_EXT]["records"]
        if r["target"]["datasetId"] == "urn:eavs-clc:dataset:dim-county-2022"
    )
    assert dim_c_rec["target"]["definition"]["sourceSha256"] != file_sha256(dim_c_path)

    # Falsy / missing / malformed manifest["odps_products"] fails closed pre-HTTP!
    manifest_path = data_dir / "odcs" / "manifest.json"
    orig_manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    prod_alias = orig_manifest["odps_products"][0]["alias"]
    http_calls = 0

    def fail_on_http(request: httpx.Request) -> httpx.Response:
        nonlocal http_calls
        http_calls += 1
        raise AssertionError(f"Unexpected HTTP call: {request.url}")

    bad_odps_cases: list[Any] = [
        [{"alias": prod_alias, "sha256": ""}],
        [{"alias": prod_alias, "sha256": None}],
        [{"alias": prod_alias}],
        [{"alias": prod_alias, "sha256": "not-a-hex-sha256"}],
        [{"alias": "", "sha256": "a" * 64}],
        [
            {"alias": prod_alias, "sha256": orig_manifest["odps_products"][0]["sha256"]},
            {"alias": prod_alias, "sha256": orig_manifest["odps_products"][0]["sha256"]},
        ],
        [],
        None,
        "not-a-list",
    ]
    with httpx.Client(
        base_url="https://example.test", transport=httpx.MockTransport(fail_on_http)
    ) as client:
        for bad_odps in bad_odps_cases:
            tampered = deepcopy(orig_manifest)
            tampered["odps_products"] = bad_odps
            manifest_path.write_text(json.dumps(tampered), encoding="utf-8")
            with pytest.raises(ValueError, match="odps_products"):
                build_descriptor(
                    data_dir,
                    data_dir / "odcs",
                    base_url="https://example.test",
                    client=client,
                )
    assert http_calls == 0


def test_observe_table_coverage_parquet_leaf_index_and_nested_pc_unique(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """ss-ykq3 #3: resolve Parquet leaf index via path_in_schema and guard nested pc.unique."""
    # 1. Preceding struct (2 leaves) + list<string> (1 leaf) shift Year from Arrow idx 2 -> leaf 3.
    p_nested = tmp_path / "preceding_nested.parquet"
    pq.write_table(
        pa.table(
            {
                "meta": pa.array(
                    [{"a": 1901, "b": "ZZ"}, {"a": 2099, "b": "YY"}],
                    type=pa.struct([("a", pa.int64()), ("b", pa.string())]),
                ),
                "tags": pa.array([["t1", "t2"], ["t3"]], type=pa.list_(pa.string())),
                "Year": pa.array([2016, 2024], type=pa.int64()),
                "State_Abbr": pa.array(["CA", "CA"], type=pa.string()),
            }
        ),
        p_nested,
    )

    orig_read_table = pq.read_table
    read_cols: list[list[str]] = []

    def spy_read_table(source: Any, *args: Any, **kwargs: Any) -> pa.Table:
        read_cols.append(list(kwargs.get("columns") or ()))
        return orig_read_table(source, *args, **kwargs)

    monkeypatch.setattr(pq, "read_table", spy_read_table)
    yr_bounds, states, _cols = _observe_table_coverage(
        tmp_path,
        [{"parquet_rel_path": "preceding_nested.parquet", "partition_values": {"state": "CA"}}],
    )
    assert yr_bounds == (2016, 2024)
    assert states == frozenset({"CA"})
    assert read_cols == []  # Year solved strictly from Parquet leaf row-group stats!

    # 2. Sentinel 0 in numeric row-group min falls back to exact column scan.
    p_sentinel = tmp_path / "sentinel.parquet"
    pq.write_table(
        pa.table({"Year": pa.array([0, 2020, 2024], type=pa.int64())}),
        p_sentinel,
    )
    yr_sent, _st_sent, _ = _observe_table_coverage(
        tmp_path, [{"parquet_rel_path": "sentinel.parquet"}]
    )
    assert yr_sent == (2020, 2024)

    # 3. Nested struct "state" does not shadow primitive "state_abbr".
    p_shadow = tmp_path / "shadow_state.parquet"
    pq.write_table(
        pa.table(
            {
                "state": pa.array([{"code": "XX"}], type=pa.struct([("code", pa.string())])),
                "state_abbr": pa.array(["NY"], type=pa.string()),
                "year": pa.array([2022], type=pa.int64()),
            }
        ),
        p_shadow,
    )
    yr_sh, st_sh, _ = _observe_table_coverage(
        tmp_path, [{"parquet_rel_path": "shadow_state.parquet"}]
    )
    assert yr_sh == (2022, 2022)
    assert st_sh == frozenset({"NY"})

    # 4. Map/struct-only candidate columns trigger ArrowNotImplementedError on pc.unique.
    p_map = tmp_path / "map_only.parquet"
    pq.write_table(
        pa.table(
            {
                "state": pa.array([[("abbr", "TX")]], type=pa.map_(pa.string(), pa.string())),
                "term": pa.array([{"label": "2024"}], type=pa.struct([("label", pa.string())])),
            }
        ),
        p_map,
    )
    yr_map, st_map, _ = _observe_table_coverage(
        tmp_path, [{"parquet_rel_path": "map_only.parquet"}]
    )
    assert yr_map is None
    assert st_map == frozenset()


def test_url_overrides_hardening_dedup_leading_slash_query_fragment_and_http(
    data_dir: Path,
) -> None:
    """ss-ykq3 #4: fail-closed URL dedup, slash ambiguity, query/fragment, and http:// checks."""
    known = frozenset({"a.parquet", "b.parquet", "c.parquet"})
    base = "https://example.test"

    # Valid https:// overrides (same-origin port normalized; cross-origin mirror preserved).
    ok = _resolve_url_overrides(
        {
            "a.parquet": "data/objects/a.parquet",
            "b.parquet": "https://EXAMPLE.TEST:443/data/objects/b.parquet",
            "c.parquet": "https://mirror.example.org/objects/c.parquet",
        },
        base_url=base,
        valid_rel_paths=known,
    )
    assert ok["a.parquet"] == ("data/objects/a.parquet", "/data/objects/a.parquet", None)
    assert ok["b.parquet"] == ("data/objects/b.parquet", "/data/objects/b.parquet", None)
    assert ok["c.parquet"] == (
        "objects/c.parquet",
        "https://mirror.example.org/objects/c.parquet",
        "https://mirror.example.org/objects/c.parquet",
    )

    bad_overrides: list[dict[str, str]] = [
        {"a.parquet": "http://example.test/data/a.parquet"},
        {"a.parquet": "HTTP://example.test/data/a.parquet"},
        {"a.parquet": "https://example.test/data/a.parquet?sig=1"},
        {"a.parquet": "https://example.test/data/a.parquet#frag"},
        {"a.parquet": "data/a.parquet?sig=1"},
        {"a.parquet": "data/a.parquet#frag"},
        {"a.parquet": "/data/a.parquet"},
        {"a.parquet": "//data/a.parquet"},
        {"a.parquet": "https://example.test///data/a.parquet"},
        {"a.parquet": "https://mirror.example.org///objects/a.parquet"},
        {"a.parquet": "data/./a.parquet"},
        {"a.parquet": "data/../a.parquet"},
        {"a.parquet": " data/a.parquet"},
        {"a.parquet": "https://user:pass@example.test/data/a.parquet"},
        {"a.parquet": "s3://bucket/data/a.parquet"},
        {"a.parquet": "https://example.test/"},
        # Collisions within url_overrides:
        {"a.parquet": "data/dup.parquet", "b.parquet": "data/dup.parquet"},
        {"a.parquet": "data/same.parquet", "b.parquet": "https://example.test/data/same.parquet"},
        {
            "a.parquet": "https://example.test/data/x.parquet",
            "b.parquet": "https://EXAMPLE.TEST:443/data/x.parquet",
        },
        {
            "a.parquet": "https://host1.example.com/objects/x.parquet",
            "b.parquet": "https://host2.example.com/objects/x.parquet",
        },
        {
            "a.parquet": "objects/x.parquet",
            "b.parquet": "https://mirror.example.org/objects/x.parquet",
        },
    ]
    for bad in bad_overrides:
        with pytest.raises(ValueError):
            _resolve_url_overrides(bad, base_url=base, valid_rel_paths=known)

    # Global override-vs-default remote_key / URL collision fails closed BEFORE any HTTP I/O!
    http_calls = 0

    def fail_on_http(request: httpx.Request) -> httpx.Response:
        nonlocal http_calls
        http_calls += 1
        raise AssertionError(f"Unexpected HTTP call: {request.url}")

    with httpx.Client(base_url=base, transport=httpx.MockTransport(fail_on_http)) as client:
        with pytest.raises(ValueError, match="Duplicate resolved remote_key"):
            build_descriptor(
                data_dir,
                data_dir / "odcs",
                base_url=base,
                client=client,
                url_overrides={"external/vra_sec203.parquet": "data/enriched/dim_state.parquet"},
            )
        with pytest.raises(ValueError, match="Duplicate resolved remote_key"):
            build_descriptor(
                data_dir,
                data_dir / "odcs",
                base_url=base,
                client=client,
                url_overrides={
                    "external/vra_sec203.parquet": (
                        "https://EXAMPLE.TEST:443/data/enriched/dim_state.parquet"
                    )
                },
            )
        with pytest.raises(ValueError, match="Duplicate resolved remote_key"):
            build_descriptor(
                data_dir,
                data_dir / "odcs",
                base_url=base,
                client=client,
                url_overrides={
                    "external/vra_sec203.parquet": (
                        "https://mirror.example.org/data/enriched/dim_state.parquet"
                    )
                },
            )
        with pytest.raises(ValueError, match="insecure http://"):
            build_descriptor(
                data_dir,
                data_dir / "odcs",
                base_url="http://example.test",
                client=client,
            )
    assert http_calls == 0


def test_build_descriptor_include_join_metrics_defaults_true_and_cli_no_flag(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """build_descriptor defaults include_join_metrics=True; CLI supports negation."""
    from companions import ddk_descriptor

    captured: list[dict[str, object]] = []
    monkeypatch.setattr(
        ddk_descriptor,
        "build_descriptor",
        lambda *_a, **kw: captured.append(kw) or {"tables": [], "relationships": []},
    )
    out_file = tmp_path / "desc.json"

    ddk_descriptor.main(
        [
            "--data-dir",
            str(tmp_path),
            "--odcs-dir",
            str(tmp_path),
            "--out",
            str(out_file),
            "--run-quality-gates",
        ]
    )
    assert captured[-1]["run_quality_gates"] is True
    assert captured[-1]["include_join_metrics"] is True

    ddk_descriptor.main(
        [
            "--data-dir",
            str(tmp_path),
            "--odcs-dir",
            str(tmp_path),
            "--out",
            str(out_file),
            "--run-quality-gates",
            "--no-include-join-metrics",
        ]
    )
    assert captured[-1]["run_quality_gates"] is True
    assert captured[-1]["include_join_metrics"] is False


def test_tier_a_offline_descriptor_preflight_and_cli_federation_anchor_flag(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Offline Tier-A descriptor passes with require_federation_anchors=False and hints CLI flag."""
    import pandas as pd

    from companions import ddk_descriptor
    from companions.dimensions import build_all_dimensions
    from companions.mart import MART_1_SCHEMA
    from companions.odcs import emit_catalog_odcs_contracts
    from eavs.io import apply_arrow_schema, write_parquet_atomic

    stage_dir = tmp_path / "tier_a_stage"
    odcs_dir = stage_dir / "odcs"
    write_parquet_atomic(
        pd.DataFrame(
            {
                "Year": [2024],
                "State_Abbr": ["VA"],
                "eavs_row_id": ["2024:VA:51013"],
                "county_fips": ["51013"],
            }
        ),
        stage_dir / "cleaned" / "timeseries.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame(
            {
                "eavs_row_id": ["2024:VA:51013"],
                "Year": [2024],
                "State_Abbr": ["VA"],
                "FIPSCode": ["5101300000"],
                "Jurisdiction_Name": ["ARLINGTON"],
            }
        ),
        stage_dir / "cleaned" / "timeseries_sentinels.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame(
            {
                "eavs_row_id": ["2024:VA:51013"],
                "Year": [2024],
                "State_Abbr": ["VA"],
                "county_fips_2022": ["51013"],
                "county_fips_2020": ["51013"],
            }
        ),
        stage_dir / "cleaned" / "eavs_geo_bridge.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame({"Year": [2024], "State_Abbr": ["VA"], "cvap_est": [6_000_000]}),
        stage_dir / "external" / "state_cvap_1yr.parquet",
    )
    write_parquet_atomic(
        pd.DataFrame(
            {
                "Year": [2024],
                "State_Abbr": ["VA"],
                "turnout_rate": [0.72],
                "has_cvap": [True],
                "has_large_missing_jurisdiction_flag": [False],
            }
        ),
        stage_dir / "processed" / "state_rates.parquet",
    )
    build_all_dimensions(stage_dir, verify_odcs=False)
    write_parquet_atomic(
        apply_arrow_schema(
            pd.DataFrame(
                [
                    {
                        "Year": 2024,
                        "State_Abbr": "VA",
                        "eavs_turnout_tot": 100.0,
                        "eavs_is_pre2020_ungated_sum": False,
                        "has_state_rates": True,
                    }
                ]
            ),
            MART_1_SCHEMA,
        ),
        stage_dir / "enriched" / "companions" / "marts" / "mart_1_turnout_residual_votes.parquet",
    )

    emit_catalog_odcs_contracts(
        stage_dir,
        out_dir=odcs_dir,
        strict_lineage=True,
        strict_quality_columns=False,
    )

    def _respond(request: httpx.Request) -> httpx.Response:
        rel = request.url.path.removeprefix("/data/")
        local_p = stage_dir / rel
        return httpx.Response(
            200,
            headers={"content-length": str(local_p.stat().st_size), "etag": f'"{_md5(local_p)}"'},
        )

    with httpx.Client(
        base_url="https://example.test",
        transport=httpx.MockTransport(_respond),
    ) as client:
        # require_federation_anchors=True still fails closed and hints flag.
        with pytest.raises(ValueError, match="--no-require-federation-anchors"):
            build_descriptor(
                stage_dir,
                odcs_dir,
                base_url="https://example.test",
                client=client,
                public_only=True,
                require_federation_anchors=True,
            )

        # require_federation_anchors=False succeeds cleanly for both public_only=True and False!
        for pub_flag in (True, False):
            desc = build_descriptor(
                stage_dir,
                odcs_dir,
                base_url="https://example.test",
                client=client,
                public_only=pub_flag,
                require_federation_anchors=False,
            )
            names = {t["table_name"] for t in desc["tables"]}
            assert "mart-1-turnout-residual-votes" in names
            assert "dim-cd-118" in names
            assert "dim-vcu-jurisdiction" in names

    # CLI flag wiring test
    captured: list[dict[str, object]] = []
    monkeypatch.setattr(
        ddk_descriptor,
        "build_descriptor",
        lambda *_a, **kw: captured.append(kw) or {"tables": [], "relationships": []},
    )
    out_file = tmp_path / "desc_flag.json"
    ddk_descriptor.main(
        [
            "--data-dir",
            str(stage_dir),
            "--odcs-dir",
            str(odcs_dir),
            "--out",
            str(out_file),
            "--public-only",
            "--no-require-federation-anchors",
        ]
    )
    assert captured[-1]["require_federation_anchors"] is False
