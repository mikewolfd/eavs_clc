"""Write the descriptor that ``ddk publish-external`` turns into the public catalog.

The Parquet files must already be public at ``<base-url>/data/<path>``. Each must be the very file
that the emitted catalog describes: the local file must have the catalog's SHA-256, and the public
file must have the local file's size and matching strong ETag (single-part MD5, or streamed SHA-256
verification when R2/S3 returns a multipart ``hex-N`` ETag). Nothing is uploaded here.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
from pathlib import Path
import re
from typing import Any

import httpx
from loguru import logger

from companions.odcs import PARTITION_COLUMNS, default_odcs_dir
from eavs.config import resolve_data_dir
from eavs.io import write_text_atomic

PUBLIC_BASE_URL = "https://dad.spicygov.ai"
KEY_PREFIX = "data/"
USER_AGENT = "eavs-clc-ddk-descriptor/1.0"
_HASH_CHUNK_BYTES = 1024 * 1024
_SINGLE_PART_ETAG_RE = re.compile(r"^[0-9a-f]{32}$")
_MULTIPART_ETAG_RE = re.compile(r"^[0-9a-f]{32}-[1-9]\d*$")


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
    """Return normalized strong ETag token (without quotes), or ``None`` if weak/empty/missing."""
    if not isinstance(raw_etag, str):
        return None
    token = raw_etag.strip(" \t")
    if not token or token == "*" or token.startswith(("W/", "w/")):
        return None
    if token.startswith('"') and token.endswith('"'):
        token = token[1:-1]
    return token if token else None


def _verify_multipart_remote_sha256(
    client: httpx.Client,
    key: str,
    *,
    expected_size: int,
    expected_sha256: str,
    expected_etag: str,
) -> None:
    """Stream-verify public bytes when R2/S3 returns a multipart ``hex-N`` ETag."""
    sha = hashlib.sha256()
    seen_bytes = 0
    with client.stream("GET", f"/{key}") as response:
        response.raise_for_status()
        get_etag = _normalize_strong_etag(response.headers.get("etag"))
        if get_etag != expected_etag:
            raise ValueError(
                f"{key} changed ETag between HEAD ({expected_etag!r}) and GET ({get_etag!r})."
            )
        for chunk in response.iter_bytes(chunk_size=_HASH_CHUNK_BYTES):
            seen_bytes += len(chunk)
            sha.update(chunk)
    actual_sha = sha.hexdigest()
    if seen_bytes != expected_size or actual_sha != expected_sha256:
        raise ValueError(
            f"{key} multipart public content mismatch: got size={seen_bytes}, sha256={actual_sha} "
            f"in public but size={expected_size}, sha256={expected_sha256} here."
        )


def _checked_file(client: httpx.Client, data_dir: Path, file: Mapping[str, Any]) -> dict[str, Any]:
    """Return a file's public address and identity, after proving that all three copies agree."""
    key = KEY_PREFIX + file["parquet_rel_path"]
    local_path = data_dir / file["parquet_rel_path"]
    size, local_sha256, local_md5 = _stream_hash_file(local_path)
    if local_sha256 != file["parquet_sha256"]:
        raise ValueError(f"{key} changed after the catalog was emitted. Emit it again.")
    response = client.head(f"/{key}")
    response.raise_for_status()
    here = (str(size), f'"{local_md5}"')
    public_len = response.headers.get("content-length")
    raw_etag = response.headers.get("etag")
    public = (public_len, raw_etag)
    norm_etag = _normalize_strong_etag(raw_etag)
    if public_len != str(size) or norm_etag is None:
        raise ValueError(f"{key} has size and ETag {public} in public but {here} here.")
    norm_etag_lower = norm_etag.lower()
    if _SINGLE_PART_ETAG_RE.fullmatch(norm_etag_lower):
        if norm_etag_lower != local_md5:
            raise ValueError(f"{key} has size and ETag {public} in public but {here} here.")
    elif _MULTIPART_ETAG_RE.fullmatch(norm_etag_lower):
        _verify_multipart_remote_sha256(
            client,
            key,
            expected_size=size,
            expected_sha256=local_sha256,
            expected_etag=norm_etag,
        )
    else:
        raise ValueError(f"{key} has size and ETag {public} in public but {here} here.")

    labels: dict[str, Any] = {}
    for part_key, part_val in file.get("partition_values", {}).items():
        if part_key not in PARTITION_COLUMNS:
            raise ValueError(
                f"{key} declares unknown partition key {part_key!r} "
                f"(known: {sorted(PARTITION_COLUMNS)})."
            )
        labels[PARTITION_COLUMNS[part_key]] = part_val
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
    manifest = _read(odcs_dir / "manifest.json")
    project = _read(odcs_dir / "project.ddk.json")
    product = _read(odcs_dir / "product.odps.json")
    entries = {e["contract_rel_path"]: e for e in manifest["contracts"]}
    datasets = {a: v for a, v in project["artifacts"].items() if v["kind"] == "dataset"}
    alias_by_id = {entries[v["path"]]["dataset_id"]: a for a, v in datasets.items()}

    files: list[Mapping[str, Any]] = []
    for entry in entries.values():
        if "partitions" in entry:
            parts = entry["partitions"]
            if not isinstance(parts, list) or not parts:
                raise ValueError(
                    f"Manifest entry {entry.get('table_name')!r} has empty 'partitions'."
                )
            files.extend(parts)
        else:
            files.append(entry)
    with ThreadPoolExecutor(8) as pool:
        checked = {
            file["parquet_rel_path"]: member
            for file, member in zip(
                files, pool.map(lambda f: _checked_file(client, data_dir, f), files), strict=True
            )
        }

    tables = []
    for alias, dataset in sorted(datasets.items()):
        entry = entries[dataset["path"]]
        raw_members = entry["partitions"] if "partitions" in entry else (entry,)
        if not raw_members:
            raise ValueError(f"Table {alias!r} has no Parquet members in manifest.")
        members = [checked[f["parquet_rel_path"]] for f in raw_members]
        tables.append(
            {
                "table_name": alias,
                "contract": str((odcs_dir / dataset["path"]).resolve()),
                "contract_object": entry["table_name"],
                "catalog_id": dataset["catalogId"],
                "members": members,
                "partition_keys": sorted(members[0].get("partition_values", {})),
                **{k: dataset[k] for k in ("role", "origin", "model") if k in dataset},
            }
        )
    lineage: set[tuple[str, str]] = set()
    for edge in _read(odcs_dir / "lineage.json")["edges"]:
        from_id = edge.get("from_id")
        to_id = edge.get("to_dataset_id")
        if from_id not in alias_by_id:
            continue
        if to_id not in alias_by_id:
            raise ValueError(
                f"lineage.json edge {from_id!r} -> {to_id!r} targets unknown dataset_id."
            )
        lineage.add((alias_by_id[from_id], alias_by_id[to_id]))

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
        "derivations": [{"upstream": u, "downstream": d} for u, d in sorted(lineage)],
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
        headers={"User-Agent": USER_AGENT},
        timeout=30,
    ) as client:
        descriptor = build_descriptor(data_dir, odcs_dir, base_url=args.base_url, client=client)
    write_text_atomic(json.dumps(descriptor, indent=2) + "\n", args.out, encoding="utf-8")
    logger.success(
        f"Described {len(descriptor['tables'])} tables and "
        f"{len(descriptor['relationships'])} links -> {args.out}"
    )


if __name__ == "__main__":
    main()
