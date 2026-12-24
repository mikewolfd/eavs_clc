#!/usr/bin/env python3
"""Bounded 64 KiB R2 archive schema probe CLI delegating to ``companions.intake.schema_probe``."""

from __future__ import annotations

import argparse
from collections.abc import Sequence
import json
from pathlib import Path
from typing import Any

import httpx

from companions.intake.schema_probe import probe_manifest_entries
from scripts.provenance import R2Client, load_r2_token


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Bounded 64 KiB schema profiler for R2 archives.")
    p.add_argument("--manifest", type=Path, required=True, help="JSON manifest or tier list file.")
    p.add_argument("--out", type=Path, required=True, help="Output schema_catalog.parquet path.")
    p.add_argument("--unmapped-json", type=Path, default=None, help="Optional cluster summary.")
    p.add_argument("--env-file", type=Path, default=None, help="Optional .env holding R2 token.")
    p.add_argument("--limit", type=int, default=0, help="0 = all entries.")
    return p


def _fetch_r2_prefix_stream(client: Any, r2_key: str, max_bytes: int) -> bytes:
    """Read at most ``max_bytes`` from a private R2 object without downloading the full payload."""
    url = client._object_url(r2_key)
    headers = client._headers()
    buf = bytearray()
    with httpx.stream("GET", url, headers=headers, timeout=30.0) as resp:
        resp.raise_for_status()
        for chunk in resp.iter_bytes(chunk_size=16_384):
            buf.extend(chunk)
            if len(buf) >= max_bytes:
                break
    return bytes(buf[:max_bytes])


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    raw = json.loads(args.manifest.read_text(encoding="utf-8"))
    entries = (
        raw
        if isinstance(raw, list)
        else (raw.get("objects") or raw.get("files") or raw.get("entries") or [])
    )
    if args.limit > 0:
        entries = entries[: args.limit]
    token = load_r2_token(env_file=args.env_file)
    client = R2Client(token=token)

    def _fetch_prefix(r2_key: str, nbytes: int) -> bytes:
        return _fetch_r2_prefix_stream(client, r2_key, max_bytes=nbytes)

    _, counts = probe_manifest_entries(
        entries,
        fetch_sample_fn=_fetch_prefix,
        out_parquet=args.out,
        unmapped_json=args.unmapped_json,
    )
    print(json.dumps({"out": str(args.out), "route_counts": counts}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
