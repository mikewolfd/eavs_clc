"""Write the descriptor that ``ddk publish-external`` turns into the public catalog.

The Parquet files must already be public at ``<base-url>/data/<path>``. Each must be the very file
that the emitted catalog describes: the local file must have the catalog's SHA-256, and the public
file must have the local file's size and MD5 (its ETag in R2). Nothing is uploaded here.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
from pathlib import Path
from typing import Any

import httpx
from loguru import logger

from companions.odcs import _PARTITION_COLUMNS, default_odcs_dir
from eavs.config import resolve_data_dir
from eavs.io import write_text_atomic

PUBLIC_BASE_URL = "https://dad.spicygov.ai"
KEY_PREFIX = "data/"


def _read(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def _checked_file(client: httpx.Client, data_dir: Path, file: Mapping[str, Any]) -> dict[str, Any]:
    """Return a file's public address and identity, after proving that all three copies agree."""
    key = KEY_PREFIX + file["parquet_rel_path"]
    content = (data_dir / file["parquet_rel_path"]).read_bytes()
    if hashlib.sha256(content).hexdigest() != file["parquet_sha256"]:
        raise ValueError(f"{key} changed after the catalog was emitted. Emit it again.")
    response = client.head(f"/{key}")
    response.raise_for_status()
    here = (str(len(content)), f'"{hashlib.md5(content, usedforsecurity=False).hexdigest()}"')
    public = (response.headers.get("content-length"), response.headers.get("etag"))
    if public != here:
        raise ValueError(f"{key} has size and ETag {public} in public but {here} here.")
    labels = {_PARTITION_COLUMNS[k]: v for k, v in file.get("partition_values", {}).items()}
    return {
        "remote_key": key,
        "sha256": file["parquet_sha256"],
        "size": len(content),
        "etag": here[1].strip('"'),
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

    files = [f for e in entries.values() for f in e.get("partitions", (e,))]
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
        members = [checked[f["parquet_rel_path"]] for f in entry.get("partitions", (entry,))]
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
    lineage = {
        (alias_by_id[e["from_id"]], alias_by_id[e["to_dataset_id"]])
        for e in _read(odcs_dir / "lineage.json")["edges"]
        if e["from_id"] in alias_by_id
    }
    # The public catalog offers every table as an output of the product.
    ports = [*product.pop("inputPorts", ()), *product.get("outputPorts", ())]
    return {
        "base_url": base_url,
        "catalog_id": project["catalog"]["id"],
        "project_id": project["id"],
        "version": project["version"],
        "authority": "urn:eavs-clc:authority",
        "audience": "public",
        "purpose": "public-release",
        "dataset": "eavs-clc",
        "product": product | {"outputPorts": sorted(ports, key=lambda p: p["name"])},
        "tables": tables,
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
    with httpx.Client(base_url=args.base_url, timeout=30) as client:
        descriptor = build_descriptor(data_dir, odcs_dir, base_url=args.base_url, client=client)
    write_text_atomic(json.dumps(descriptor, indent=2) + "\n", args.out, encoding="utf-8")
    logger.success(
        f"Described {len(descriptor['tables'])} tables and "
        f"{len(descriptor['relationships'])} links -> {args.out}"
    )


if __name__ == "__main__":
    main()
