"""Write the descriptor that ``ddk publish-external`` turns into the public catalog.

The Parquet files must already be public at ``<base-url>/data/<path>``. Each must be the very file
that the emitted catalog describes: before any HTTP I/O, local manifest, contract, lineage,
Parquet SHA-256, row-count, and partition-label invariants are preflighted; then public copies are
verified for matching size and strong ETag (single-part MD5, or ``If-Match`` streamed raw SHA-256
readback when R2/S3 returns a multipart ``hex-N`` ETag). Nothing is uploaded here.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from concurrent.futures import Future, ThreadPoolExecutor, as_completed
import hashlib
import json
from pathlib import Path
import re
import threading
import time
from types import MappingProxyType
from typing import Any

import httpx
from loguru import logger
import pyarrow as pa
import pyarrow.parquet as pq

from companions.odcs import PARTITION_COLUMNS, default_odcs_dir, partition_values_for_path
from eavs.config import resolve_data_dir
from eavs.io import file_sha256, write_text_atomic

PUBLIC_BASE_URL = "https://dad.spicygov.ai"
KEY_PREFIX = "data/"
USER_AGENT = "eavs-clc-ddk-descriptor/1.0"
DEFAULT_HEADERS: Mapping[str, str] = MappingProxyType(
    {
        "User-Agent": USER_AGENT,
        "Accept-Encoding": "identity",
    }
)
DEFAULT_TIMEOUT = httpx.Timeout(connect=10.0, read=60.0, write=10.0, pool=30.0)
_HASH_CHUNK_BYTES = 1024 * 1024
_MAX_HTTP_ATTEMPTS = 3
_RETRY_BACKOFF_SECONDS = 0.5
_RETRYABLE_STATUS_CODES: frozenset[int] = frozenset({429, 500, 502, 503, 504})
_SINGLE_PART_ETAG_RE = re.compile(r"^[0-9a-f]{32}$")
_MULTIPART_ETAG_RE = re.compile(r"^[0-9a-f]{32}-[1-9]\d*$")
_DIGEST_SHA256_RE = re.compile(r"^[a-f0-9]{64}$")


def _read(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def _stream_hash_file(path: Path) -> tuple[int, str, str]:
    """Return ``(size_bytes, sha256_hex, md5_hex)`` via 1 MiB chunked reads."""
    sha = hashlib.sha256()
    md5 = hashlib.md5(usedforsecurity=False)
    size = 0
    with path.open("rb") as fh:
        while chunk := fh.read(_HASH_CHUNK_BYTES):
            size += len(chunk)
            sha.update(chunk)
            md5.update(chunk)
    return size, sha.hexdigest(), md5.hexdigest()


def _normalize_strong_etag(raw_etag: str | None) -> str | None:
    """Return normalized strong ETag token (lowercase for hex/multipart), or ``None`` if invalid."""
    if not isinstance(raw_etag, str):
        return None
    token = raw_etag.strip(" \t")
    if not token or token == "*" or token.startswith(("W/", "w/")):
        return None
    if token.startswith('"') and token.endswith('"'):
        token = token[1:-1]
    if not token:
        return None
    low = token.lower()
    if _SINGLE_PART_ETAG_RE.fullmatch(low) or _MULTIPART_ETAG_RE.fullmatch(low):
        return low
    return token


def _head_with_retry(client: httpx.Client, path: str) -> httpx.Response:
    """Issue a bounded-retry ``HEAD`` request on transient ``429``/``5xx``/transport errors."""
    last_exc: Exception | None = None
    for attempt in range(1, _MAX_HTTP_ATTEMPTS + 1):
        try:
            response = client.head(path, headers={"Accept-Encoding": "identity"})
        except httpx.TransportError as exc:
            last_exc = exc
            if attempt == _MAX_HTTP_ATTEMPTS:
                raise
            time.sleep(_RETRY_BACKOFF_SECONDS * (2 ** (attempt - 1)))
            continue
        if response.status_code in _RETRYABLE_STATUS_CODES and attempt < _MAX_HTTP_ATTEMPTS:
            time.sleep(_RETRY_BACKOFF_SECONDS * (2 ** (attempt - 1)))
            continue
        response.raise_for_status()
        return response
    assert last_exc is not None  # pragma: no cover
    raise last_exc


def _verify_multipart_remote_sha256(
    client: httpx.Client,
    key: str,
    *,
    expected_size: int,
    expected_sha256: str,
    expected_etag: str,
    multipart_semaphore: threading.Semaphore,
) -> None:
    """Stream-verify raw public bytes with ``If-Match`` when R2/S3 returns a multipart ETag."""
    req_headers = {
        "If-Match": f'"{expected_etag}"',
        "Accept-Encoding": "identity",
    }
    with multipart_semaphore:
        for attempt in range(1, _MAX_HTTP_ATTEMPTS + 1):
            sha = hashlib.sha256()
            seen_bytes = 0
            try:
                with client.stream("GET", f"/{key}", headers=req_headers) as response:
                    if (
                        response.status_code in _RETRYABLE_STATUS_CODES
                        and attempt < _MAX_HTTP_ATTEMPTS
                    ):
                        time.sleep(_RETRY_BACKOFF_SECONDS * (2 ** (attempt - 1)))
                        continue
                    response.raise_for_status()
                    content_encoding = (response.headers.get("content-encoding") or "").strip()
                    if content_encoding and content_encoding.lower() != "identity":
                        raise ValueError(
                            f"{key} multipart GET returned unexpected content-encoding "
                            f"{content_encoding!r}; expected identity."
                        )
                    get_len = response.headers.get("content-length")
                    if get_len is not None and get_len != str(expected_size):
                        raise ValueError(
                            f"{key} multipart GET content-length {get_len!r} != {expected_size}."
                        )
                    get_etag = _normalize_strong_etag(response.headers.get("etag"))
                    if get_etag != expected_etag:
                        raise ValueError(
                            f"{key} changed ETag between HEAD ({expected_etag!r}) and "
                            f"GET ({get_etag!r})."
                        )
                    chunks = (
                        response.iter_bytes(chunk_size=_HASH_CHUNK_BYTES)
                        if response.is_stream_consumed
                        else response.iter_raw()
                    )
                    for chunk in chunks:
                        seen_bytes += len(chunk)
                        if seen_bytes > expected_size:
                            raise ValueError(
                                f"{key} multipart public content mismatch: streamed bytes "
                                f"exceeded expected size={expected_size}."
                            )
                        sha.update(chunk)
            except httpx.TransportError:
                if attempt == _MAX_HTTP_ATTEMPTS:
                    raise
                time.sleep(_RETRY_BACKOFF_SECONDS * (2 ** (attempt - 1)))
                continue

            actual_sha = sha.hexdigest()
            if seen_bytes != expected_size or actual_sha != expected_sha256:
                raise ValueError(
                    f"{key} multipart public content mismatch: got size={seen_bytes}, "
                    f"sha256={actual_sha} in public but size={expected_size}, "
                    f"sha256={expected_sha256} here."
                )
            return


def _preflight_local_catalog(
    data_dir: Path,
    odcs_dir: Path,
) -> tuple[
    dict[str, Any],
    dict[str, Any],
    dict[str, Any],
    dict[str, Mapping[str, Any]],
    dict[str, Mapping[str, Any]],
    list[tuple[Mapping[str, Any], int, str, str]],
    list[dict[str, str]],
]:
    """Validate local manifest, contract, lineage, SHA-256, and Parquet invariants before HTTP."""
    manifest = _read(odcs_dir / "manifest.json")
    project = _read(odcs_dir / "project.ddk.json")
    product = _read(odcs_dir / "product.odps.json")
    lineage_rel = str(manifest.get("lineage_rel_path") or "lineage.json")
    lineage_path = odcs_dir / lineage_rel
    expected_lineage_sha = manifest.get("lineage_sha256")
    if not isinstance(expected_lineage_sha, str) or not _DIGEST_SHA256_RE.fullmatch(
        expected_lineage_sha
    ):
        raise ValueError("manifest.json missing valid lineage_sha256.")
    if not lineage_path.is_file() or file_sha256(lineage_path) != expected_lineage_sha:
        raise ValueError(f"{lineage_rel} changed or missing relative to manifest.json.")
    lineage_doc = _read(lineage_path)

    entries: dict[str, Mapping[str, Any]] = {}
    seen_pq_rels: set[str] = set()
    for entry in manifest["contracts"]:
        c_rel = str(entry.get("contract_rel_path") or "")
        p_rel = str(entry.get("parquet_rel_path") or "")
        if not c_rel or not p_rel:
            raise ValueError("manifest.json contains an entry missing contract/parquet rel path.")
        if c_rel in entries:
            raise ValueError(f"Duplicate contract_rel_path in manifest.json: {c_rel!r}.")
        if p_rel in seen_pq_rels:
            raise ValueError(f"Duplicate parquet_rel_path in manifest.json: {p_rel!r}.")
        seen_pq_rels.add(p_rel)
        c_path = odcs_dir / c_rel
        expected_c_sha = entry.get("contract_sha256")
        if (
            not c_path.is_file()
            or not isinstance(expected_c_sha, str)
            or file_sha256(c_path) != expected_c_sha
        ):
            raise ValueError(f"Contract {c_rel} changed or missing relative to manifest.json.")
        entries[c_rel] = entry

    datasets = {a: v for a, v in project["artifacts"].items() if v.get("kind") == "dataset"}
    dataset_contract_paths = {str(v["path"]) for v in datasets.values()}
    if len(dataset_contract_paths) != len(datasets) or dataset_contract_paths != set(entries):
        missing_in_proj = sorted(set(entries) - dataset_contract_paths)
        extra_in_proj = sorted(dataset_contract_paths - set(entries))
        raise ValueError(
            "manifest.json contracts and project.ddk.json dataset artifacts are not 1-to-1 "
            f"(missing_in_project={missing_in_proj[:5]}, extra_in_project={extra_in_proj[:5]})."
        )

    alias_by_id = {entries[v["path"]]["dataset_id"]: a for a, v in datasets.items()}
    lineage_pairs: set[tuple[str, str]] = set()
    for edge in lineage_doc.get("edges") or ():
        from_id = edge.get("from_id")
        to_id = edge.get("to_dataset_id")
        if from_id not in alias_by_id:
            continue
        if to_id not in alias_by_id:
            raise ValueError(
                f"lineage.json edge {from_id!r} -> {to_id!r} targets unknown dataset_id."
            )
        lineage_pairs.add((alias_by_id[from_id], alias_by_id[to_id]))
    derivations = [{"upstream": u, "downstream": d} for u, d in sorted(lineage_pairs)]

    preflight_files: list[tuple[Mapping[str, Any], int, str, str]] = []
    seen_member_rels: set[str] = set()
    for entry in entries.values():
        is_partitioned = "partitions" in entry
        if is_partitioned:
            parts = entry["partitions"]
            if not isinstance(parts, list) or not parts:
                raise ValueError(
                    f"Manifest entry {entry.get('table_name')!r} has empty 'partitions'."
                )
            table_files: Sequence[Mapping[str, Any]] = parts
        else:
            table_files = (entry,)

        expected_part_keys: list[str] | None = None
        for file in table_files:
            rel_path = str(file.get("parquet_rel_path") or "")
            if not rel_path or rel_path in seen_member_rels:
                raise ValueError(f"Duplicate or missing member parquet_rel_path: {rel_path!r}.")
            seen_member_rels.add(rel_path)
            key = KEY_PREFIX + rel_path
            local_path = data_dir / rel_path
            if not local_path.is_file():
                raise ValueError(f"{key} is missing locally at {local_path.name}.")
            size, local_sha256, local_md5 = _stream_hash_file(local_path)
            if local_sha256 != file.get("parquet_sha256"):
                raise ValueError(f"{key} changed after the catalog was emitted. Emit it again.")
            try:
                actual_rows = int(pq.read_metadata(local_path).num_rows)
            except (pa.ArrowInvalid, OSError) as exc:
                raise ValueError(f"{key} has unreadable Parquet metadata: {exc}") from exc
            if actual_rows != file.get("row_count"):
                raise ValueError(
                    f"{key} row_count mismatch: manifest={file.get('row_count')!r} "
                    f"vs local={actual_rows}."
                )
            raw_pvals = file.get("partition_values") or {}
            if is_partitioned:
                derived_pvals = partition_values_for_path(Path(rel_path))
                if raw_pvals != derived_pvals:
                    raise ValueError(
                        f"{key} partition_values {raw_pvals!r} != filename label {derived_pvals!r}."
                    )
                for part_key in raw_pvals:
                    if part_key not in PARTITION_COLUMNS:
                        raise ValueError(
                            f"{key} declares unknown partition key {part_key!r} "
                            f"(known: {sorted(PARTITION_COLUMNS)})."
                        )
            elif raw_pvals:
                raise ValueError(f"{key} is unpartitioned but declares partition_values.")
            pkeys_sorted = sorted(PARTITION_COLUMNS[k] for k in raw_pvals)
            if expected_part_keys is None:
                expected_part_keys = pkeys_sorted
            elif pkeys_sorted != expected_part_keys:
                raise ValueError(
                    f"Table {entry.get('table_name')!r} has inconsistent partition_keys across "
                    f"members: {pkeys_sorted} != {expected_part_keys}."
                )
            preflight_files.append((file, size, local_sha256, local_md5))

    return manifest, project, product, entries, datasets, preflight_files, derivations


def _checked_file(
    client: httpx.Client,
    file: Mapping[str, Any],
    *,
    size: int,
    local_sha256: str,
    local_md5: str,
    multipart_semaphore: threading.Semaphore,
) -> dict[str, Any]:
    """Return a file's public address and identity, after proving remote agrees with preflight."""
    key = KEY_PREFIX + file["parquet_rel_path"]
    response = _head_with_retry(client, f"/{key}")
    here = (str(size), f'"{local_md5}"')
    public_len = response.headers.get("content-length")
    raw_etag = response.headers.get("etag")
    public = (public_len, raw_etag)
    norm_etag = _normalize_strong_etag(raw_etag)
    if public_len != str(size) or norm_etag is None:
        raise ValueError(f"{key} has size and ETag {public} in public but {here} here.")
    if _SINGLE_PART_ETAG_RE.fullmatch(norm_etag):
        if norm_etag != local_md5:
            raise ValueError(f"{key} has size and ETag {public} in public but {here} here.")
    elif _MULTIPART_ETAG_RE.fullmatch(norm_etag):
        _verify_multipart_remote_sha256(
            client,
            key,
            expected_size=size,
            expected_sha256=local_sha256,
            expected_etag=norm_etag,
            multipart_semaphore=multipart_semaphore,
        )
    else:
        raise ValueError(f"{key} has size and ETag {public} in public but {here} here.")

    labels = {PARTITION_COLUMNS[k]: v for k, v in (file.get("partition_values") or {}).items()}
    return {
        "remote_key": key,
        "sha256": file["parquet_sha256"],
        "size": size,
        "etag": norm_etag,
        "rows": file["row_count"],
        **({"partition_values": labels} if labels else {}),
    }


def build_descriptor(
    data_dir: Path, odcs_dir: Path, *, base_url: str, client: httpx.Client
) -> dict[str, Any]:
    """Describe every table of an emitted catalog, with its public files, links and lineage."""
    _manifest, project, product, entries, datasets, preflight_files, derivations = (
        _preflight_local_catalog(data_dir, odcs_dir)
    )

    multipart_semaphore = threading.Semaphore(2)
    checked: dict[str, dict[str, Any]] = {}
    pool = ThreadPoolExecutor(max_workers=8)
    try:
        future_map: dict[Future[dict[str, Any]], str] = {
            pool.submit(
                _checked_file,
                client,
                file,
                size=size,
                local_sha256=local_sha256,
                local_md5=local_md5,
                multipart_semaphore=multipart_semaphore,
            ): str(file["parquet_rel_path"])
            for file, size, local_sha256, local_md5 in preflight_files
        }
        for fut in as_completed(future_map):
            rel_path = future_map[fut]
            checked[rel_path] = fut.result()
    except BaseException:
        pool.shutdown(wait=False, cancel_futures=True)
        raise
    else:
        pool.shutdown(wait=True)

    tables = []
    for alias, dataset in sorted(datasets.items()):
        entry = entries[dataset["path"]]
        raw_members = entry["partitions"] if "partitions" in entry else (entry,)
        if not raw_members:
            raise ValueError(f"Table {alias!r} has no Parquet members in manifest.")
        members = [checked[f["parquet_rel_path"]] for f in raw_members]
        part_keys = sorted(members[0].get("partition_values", {}))
        for member in members[1:]:
            if sorted(member.get("partition_values", {})) != part_keys:
                raise ValueError(f"Table {alias!r} has inconsistent partition_keys across members.")
        tables.append(
            {
                "table_name": alias,
                "contract": str((odcs_dir / dataset["path"]).resolve()),
                "contract_object": entry["table_name"],
                "catalog_id": dataset["catalogId"],
                "members": members,
                "partition_keys": part_keys,
                **{k: dataset[k] for k in ("role", "origin", "model") if k in dataset},
            }
        )

    identities = project["catalog"].get("identities") or []
    return {
        "base_url": base_url,
        "catalog_id": project["catalog"]["id"],
        "project_id": project["id"],
        "version": project["version"],
        "authority": "urn:eavs-clc:authority",
        "audience": "public",
        "purpose": "public-release",
        "dataset": "eavs-clc",
        "product": product,
        "tables": tables,
        **({"identities": identities} if identities else {}),
        "relationships": project["catalog"]["relationships"],
        "derivations": derivations,
    }


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--data-dir", type=Path, help="Default: resolve_data_dir().")
    parser.add_argument("--odcs-dir", type=Path, help="Default: the emitted catalog in data-dir.")
    parser.add_argument("--base-url", default=PUBLIC_BASE_URL)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    data_dir = (args.data_dir or resolve_data_dir()).resolve()
    odcs_dir = (args.odcs_dir or default_odcs_dir(data_dir)).resolve()
    with httpx.Client(
        base_url=args.base_url,
        headers=dict(DEFAULT_HEADERS),
        timeout=DEFAULT_TIMEOUT,
    ) as client:
        descriptor = build_descriptor(data_dir, odcs_dir, base_url=args.base_url, client=client)
    write_text_atomic(json.dumps(descriptor, indent=2) + "\n", args.out, encoding="utf-8")
    logger.success(
        f"Described {len(descriptor['tables'])} tables and "
        f"{len(descriptor['relationships'])} links -> {args.out}"
    )


if __name__ == "__main__":
    main()
