#!/usr/bin/env python3
"""Reconcile raw_archive_manifest.v1.json and raw_fetch_report.json 100% against live R2."""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
from typing import Any

from scripts.provenance import (
    DEFAULT_ACCOUNT_ID,
    DEFAULT_RAW_BUCKET,
    DEFAULT_USER_AGENT,
    HEX_MD5_RE,
    HEX_SHA256_RE,
    R2Client,
    R2ObjectInfo,
    StreamVerificationResult,
    assert_no_private_leaks,
    classify_license,
    derive_category_and_source_group,
    extract_receipt_shas,
    is_control_plane_key,
    iter_unique_preserve_order,
    load_r2_token,
    sha256_and_md5_file,
    verify_etag_and_size,
)

EXCLUDED_SCRATCH_JSONS = frozenset(
    {
        "raw_archive_manifest.v1.json",
        "raw_fetch_report.json",
        "parquet_to_raw_lineage.v1.json",
        "votedatabase_mirror_audit.json",
    }
)

REPORT_SUCCESS_STATUSES = frozenset(
    {
        "uploaded",
        "uploaded_chunked",
        "uploaded_local_reuse",
    }
)


def _status_priority(status: str | None) -> int:
    if status in {"uploaded", "uploaded_chunked", "uploaded_local_reuse"}:
        return 3
    if status == "already_in_r2_skip_redownload":
        return 1
    if status == "pruned_absent_from_r2":
        return 0
    return 2


def _utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _extract_scratch_items(payload: Any) -> list[dict[str, Any]]:
    """Collect fetch item dicts that reference an R2 key or URL from arbitrary scratch JSON."""
    items: list[dict[str, Any]] = []
    stack: list[Any] = [payload]
    while stack:
        cur = stack.pop()
        if isinstance(cur, dict):
            if "r2_key" in cur or ("url" in cur and "status" in cur):
                items.append(cur)
                if isinstance(cur.get("parts"), list):
                    for part in cur["parts"]:
                        if isinstance(part, dict) and part.get("r2_key"):
                            child = dict(part)
                            for inherited in (
                                "url",
                                "sanitized_url",
                                "license_class",
                                "source_slug",
                                "source_group",
                                "parquet_artifact",
                                "lineage_keys",
                                "receipt_sha256_match",
                            ):
                                if not child.get(inherited) and cur.get(inherited) is not None:
                                    child[inherited] = cur[inherited]
                            child.setdefault("status", "uploaded")
                            items.append(child)
                continue
            for val in cur.values():
                if isinstance(val, (dict, list)):
                    stack.append(val)
        elif isinstance(cur, list):
            for val in cur:
                if isinstance(val, (dict, list)):
                    stack.append(val)
    return items


def _report_dict_key(item: dict[str, Any]) -> str:
    r2_key = str(item.get("r2_key") or "").strip()
    if r2_key:
        return r2_key
    url = str(item.get("url") or "").strip()
    if url:
        return url if url.startswith("unfetched:") else f"unfetched:{url}"
    slug = str(item.get("source_slug") or item.get("parquet_artifact") or "unknown")
    return f"unfetched:{slug}"


def _merge_report_entry(
    existing: dict[str, Any] | None, incoming: dict[str, Any]
) -> dict[str, Any]:
    """Merge two fetch report items for the same r2_key without dropping lineage or URLs."""
    if existing is None:
        merged = dict(incoming)
        merged["lineage_keys"] = iter_unique_preserve_order(
            [str(k) for k in (merged.get("lineage_keys") or []) if k]
        )
        return merged

    cur_prio = _status_priority(existing.get("status"))
    new_prio = _status_priority(incoming.get("status"))
    primary = dict(incoming if new_prio > cur_prio else existing)
    secondary = existing if new_prio > cur_prio else incoming

    for field in (
        "url",
        "sanitized_url",
        "sha256",
        "original_sha256",
        "etag",
        "md5",
        "license_class",
        "parquet_artifact",
        "source_slug",
        "source_group",
        "bytes",
        "logical_bytes",
        "part_count",
        "chunked_manifest",
        "record_count",
        "raw_bytes",
        "extra",
    ):
        if not primary.get(field) and secondary.get(field):
            primary[field] = secondary[field]

    combined_lkeys = list(existing.get("lineage_keys") or []) + list(
        incoming.get("lineage_keys") or []
    )
    primary["lineage_keys"] = iter_unique_preserve_order([str(k) for k in combined_lkeys if k])
    if existing.get("receipt_sha256_match") or incoming.get("receipt_sha256_match"):
        primary["receipt_sha256_match"] = True
    return primary


def load_fetch_report_items(
    existing_report_path: Path | None,
    scratch_dir: Path | None,
) -> tuple[dict[str, Any], dict[str, dict[str, Any]]]:
    """Load existing raw_fetch_report.json plus scratch result files, keyed strictly by r2_key."""
    base_doc: dict[str, Any] = {}
    items_by_key: dict[str, dict[str, Any]] = {}

    if existing_report_path and existing_report_path.is_file():
        base_doc = json.loads(existing_report_path.read_text(encoding="utf-8"))
        raw_items = base_doc.get("items") or {}
        if isinstance(raw_items, dict):
            for map_key, entry in raw_items.items():
                if not isinstance(entry, dict):
                    continue
                rec = dict(entry)
                if not rec.get("url") and not str(map_key).startswith(
                    ("raw/", "companions-cache/")
                ):
                    rec["url"] = str(map_key).removeprefix("unfetched:")
                k = _report_dict_key(rec)
                items_by_key[k] = _merge_report_entry(items_by_key.get(k), rec)

    if scratch_dir and scratch_dir.is_dir():
        for jp in sorted(scratch_dir.glob("*.json")):
            if jp.name in EXCLUDED_SCRATCH_JSONS:
                continue
            try:
                payload = json.loads(jp.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                continue
            for raw_item in _extract_scratch_items(payload):
                rec = dict(raw_item)
                if not rec.get("url") and rec.get("sanitized_url"):
                    rec["url"] = rec["sanitized_url"]
                k = _report_dict_key(rec)
                items_by_key[k] = _merge_report_entry(items_by_key.get(k), rec)

    return base_doc, items_by_key


def _scan_local_assets(
    *,
    eavs_data_dir: Path | None,
    corpora_root: Path | None,
    live_by_key: dict[str, R2ObjectInfo],
) -> tuple[dict[str, dict[str, Any]], set[str]]:
    """Index local files matching archived R2 keys and collect local receipt raw_sha256 values."""
    local_verified: dict[str, dict[str, Any]] = {}
    receipt_raw_shas: set[str] = set()

    roots: list[tuple[Path, str]] = []
    if eavs_data_dir and eavs_data_dir.is_dir():
        if (eavs_data_dir / "raw").is_dir():
            roots.append((eavs_data_dir / "raw", "raw/core-and-tier-a/raw"))
        usda = eavs_data_dir / "external" / "usda_ers" / "raw"
        if usda.is_dir():
            roots.append((usda, "raw/core-and-tier-a/external/usda_ers/raw"))
    if corpora_root and corpora_root.is_dir():
        big_h = corpora_root / "eavs_big_harvests"
        if big_h.is_dir():
            roots.append((big_h, "LOCAL_HARVEST"))
        hud = corpora_root / "hud-usps-crosswalks-2026q3"
        if hud.is_dir():
            roots.append((hud, "companions-cache/hud-usps-crosswalks-2026q3"))

    for root, prefix in roots:
        for fp in sorted(root.rglob("*")):
            if not fp.is_file() or fp.name in {".DS_Store", ".gitkeep"}:
                continue
            rel = fp.relative_to(root).as_posix()
            if prefix == "LOCAL_HARVEST":
                is_pq = fp.name.endswith((".parquet", ".parquet.sha256.json"))
                r2_prefix = (
                    "companions-cache/eavs_big_harvests" if is_pq else "raw/tier-bc-harvests"
                )
                r2_key = f"{r2_prefix}/{rel}"
            else:
                r2_key = f"{prefix}/{rel}"

            if fp.name.endswith(".sha256.json"):
                try:
                    rdata = json.loads(fp.read_text(encoding="utf-8"))
                except (OSError, json.JSONDecodeError):
                    rdata = {}
                if isinstance(rdata, dict):
                    receipt_raw_shas.update(extract_receipt_shas(rdata).values())

            live_obj = live_by_key.get(r2_key)
            if live_obj is None:
                continue
            sha_hex, md5_hex, size_bytes = sha256_and_md5_file(fp)
            if size_bytes == live_obj.size and (
                not HEX_MD5_RE.match(live_obj.etag) or md5_hex == live_obj.etag
            ):
                local_verified[r2_key] = {
                    "bytes": size_bytes,
                    "sha256": sha_hex,
                    "md5": md5_hex,
                    "etag": live_obj.etag,
                    "etag_verified": True,
                    "verification_method": "local_disk_verified",
                }
    return local_verified, receipt_raw_shas


def _infer_fetched_lineage_fallback(r2_key: str) -> list[str]:
    """Derive deterministic companion Parquet lineage_key for known p2/w7 fetched prefixes."""
    p2_map = {
        "raw/fetched-tier-bc/p2/w7a_law_in_force/law_in_force_context/": (
            "eavs_big_harvests:w7_zero_reinvention/w7a_law_in_force/law_in_force_context.parquet"
        ),
        "raw/fetched-tier-bc/p2/w7a_law_in_force/law_in_force_elections/": (
            "eavs_big_harvests:w7_zero_reinvention/w7a_law_in_force/law_in_force_elections.parquet"
        ),
        "raw/fetched-tier-bc/p2/w7a_law_in_force/law_in_force_events/": (
            "eavs_big_harvests:w7_zero_reinvention/w7a_law_in_force/law_in_force_events.parquet"
        ),
        "raw/fetched-tier-bc/p2/w7a_law_in_force/verified_voting_audit_recount_laws/": (
            "eavs_big_harvests:w7_zero_reinvention/w7a_law_in_force/verified_voting_audit_recount_laws.parquet"
        ),
        "raw/fetched-tier-bc/p2/w7b_precinct_rdh/das_ppmf_replicate_canary/": (
            "eavs_big_harvests:w7_zero_reinvention/w7b_precinct_rdh/das_ppmf_replicate_canary.parquet"
        ),
        "raw/fetched-tier-bc/p2/w7b_precinct_rdh/census_rdo_2027_bef_cd120_sld26/": (
            "eavs_big_harvests:w7_zero_reinvention/w7b_precinct_rdh/census_rdo_2027_bef_cd120_sld26.parquet"
        ),
    }
    for prefix, target in p2_map.items():
        if r2_key.startswith(prefix):
            return [target]
    return []


def verify_reconciliation(
    *,
    manifest: dict[str, Any],
    live_objects: list[R2ObjectInfo],
    require_exact_control_plane_bytes: bool = True,
) -> dict[str, Any]:
    """Fail-closed verification that manifest + control plane account for 100% of live R2."""
    live_by_key = {obj.key: obj for obj in live_objects}
    summary = manifest.get("summary") or {}
    excluded_keys = set(summary.get("excluded_control_plane_keys") or [])
    excluded_map = summary.get("excluded_control_plane_objects") or {}

    live_control_keys = {k for k in live_by_key if is_control_plane_key(k)}
    live_data_keys = set(live_by_key) - live_control_keys

    if excluded_keys != live_control_keys:
        missing_ctrl = sorted(live_control_keys - excluded_keys)
        orphan_ctrl = sorted(excluded_keys - live_control_keys)
        raise ValueError(f"Control plane mismatch: missing={missing_ctrl}, orphan={orphan_ctrl}")

    manifest_objs = manifest.get("objects") or []
    manifest_by_key: dict[str, dict[str, Any]] = {}
    for entry in manifest_objs:
        rk = str(entry.get("r2_key") or "")
        if not rk:
            raise ValueError(f"Manifest entry missing r2_key: {entry}")
        if rk in manifest_by_key:
            raise ValueError(f"Duplicate r2_key in manifest: {rk}")
        manifest_by_key[rk] = entry

    missing_keys = sorted(live_data_keys - set(manifest_by_key))
    orphan_keys = sorted(set(manifest_by_key) - live_data_keys)
    if missing_keys or orphan_keys:
        raise ValueError(
            f"Manifest key set mismatch: missing={len(missing_keys)} ({missing_keys[:5]}), "
            f"orphan={len(orphan_keys)} ({orphan_keys[:5]})"
        )

    total_manifest_bytes = 0
    for rk, live in live_by_key.items():
        if rk in live_control_keys:
            continue
        entry = manifest_by_key[rk]
        sz = int(entry.get("bytes", -1))
        if sz != live.size:
            raise ValueError(f"Byte mismatch for {rk}: manifest={sz}, live={live.size}")
        etag = str(entry.get("etag") or "").lower()
        if etag != live.etag:
            raise ValueError(f"ETag mismatch for {rk}: manifest={etag!r}, live={live.etag!r}")
        sha = str(entry.get("sha256") or "").lower()
        if not HEX_SHA256_RE.match(sha):
            raise ValueError(f"Invalid sha256 for {rk}: {sha!r}")
        md5_val = str(entry.get("md5") or "").lower()
        if md5_val:
            verify_etag_and_size(
                key=rk,
                expected_size=live.size,
                actual_size=sz,
                expected_etag=live.etag,
                actual_md5=md5_val,
            )
        total_manifest_bytes += sz

    live_data_bytes = sum(live_by_key[k].size for k in live_data_keys)
    if total_manifest_bytes != live_data_bytes:
        raise ValueError(
            f"Data bytes mismatch: manifest={total_manifest_bytes}, live={live_data_bytes}"
        )

    excluded_bytes = sum(int(excluded_map.get(k, {}).get("bytes", 0)) for k in excluded_keys)
    live_total_bytes = sum(obj.size for obj in live_objects)
    if require_exact_control_plane_bytes and (
        total_manifest_bytes + excluded_bytes != live_total_bytes
    ):
        raise ValueError(
            "Total bucket bytes mismatch: "
            f"manifest({total_manifest_bytes}) + excluded({excluded_bytes}) "
            f"!= live({live_total_bytes})"
        )

    assert_no_private_leaks(manifest, label="raw_archive_manifest.v1.json")
    return {
        "live_total_objects": len(live_objects),
        "live_total_bytes": live_total_bytes,
        "manifest_data_objects": len(manifest_objs),
        "manifest_data_bytes": total_manifest_bytes,
        "excluded_control_plane_count": len(excluded_keys),
        "excluded_control_plane_bytes": excluded_bytes,
        "missing_keys": 0,
        "orphan_keys": 0,
    }


def reconcile_raw_archive(
    *,
    live_objects: list[R2ObjectInfo],
    stream_fetcher: Callable[[str, int | None, str | None, int], StreamVerificationResult],
    existing_manifest_path: Path | None = None,
    existing_report_path: Path | None = None,
    scratch_dir: Path | None = None,
    eavs_data_dir: Path | None = None,
    corpora_root: Path | None = None,
    bucket: str = DEFAULT_RAW_BUCKET,
    max_workers: int = 8,
    verify_all_objects: bool = False,
) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    """Reconcile raw_archive_manifest.v1.json and raw_fetch_report.json against live R2 objects."""
    live_by_key = {obj.key: obj for obj in live_objects}
    control_objects = {k: obj for k, obj in live_by_key.items() if is_control_plane_key(k)}
    data_objects = {k: obj for k, obj in live_by_key.items() if k not in control_objects}

    existing_manifest_by_key: dict[str, dict[str, Any]] = {}
    if existing_manifest_path and existing_manifest_path.is_file():
        old_manifest = json.loads(existing_manifest_path.read_text(encoding="utf-8"))
        for entry in old_manifest.get("objects") or []:
            rk = str(entry.get("r2_key") or "")
            if rk:
                existing_manifest_by_key[rk] = entry

    base_report_doc, report_items = load_fetch_report_items(existing_report_path, scratch_dir)

    # Mark absent R2 keys (e.g., deleted bea_cainc30_total_employment_county.json.gz) as pruned.
    pruned_keys: list[str] = []
    for map_key, entry in list(report_items.items()):
        rk = str(entry.get("r2_key") or "").strip()
        if rk and rk not in live_by_key:
            entry["status"] = "pruned_absent_from_r2"
            entry["pruned_from_manifest"] = True
            entry["pruned_at_utc"] = _utc_now()
            pruned_keys.append(rk)

    local_verified, receipt_raw_shas = _scan_local_assets(
        eavs_data_dir=eavs_data_dir,
        corpora_root=corpora_root,
        live_by_key=data_objects,
    )

    # Expand and verify all .parts.json or sibling chunked manifests from R2.
    parts_meta_by_key: dict[str, dict[str, Any]] = {}
    parts_slice_info: dict[str, dict[str, Any]] = {}
    parts_keys = sorted(
        k
        for k, obj in data_objects.items()
        if k.endswith(".parts.json")
        or (
            obj.size < 256 * 1024
            and (f"{k}.part000" in data_objects or f"{k}.part00" in data_objects)
        )
    )
    if parts_keys:
        with ThreadPoolExecutor(max_workers=max(1, min(max_workers, len(parts_keys)))) as pool:
            futs = {
                pool.submit(
                    stream_fetcher,
                    k,
                    data_objects[k].size,
                    data_objects[k].etag,
                    max(data_objects[k].size, 1 << 20),
                ): k
                for k in parts_keys
            }
            for fut in as_completed(futs):
                k = futs[fut]
                res = fut.result()
                if res.body is None:
                    raise RuntimeError(f"Expected JSON body when fetching parts manifest {k}")
                parts_doc = json.loads(res.body.decode("utf-8"))
                orig_sha = str(
                    parts_doc.get("original_sha256") or parts_doc.get("sha256") or ""
                ).lower()
                orig_bytes = int(
                    parts_doc.get("original_bytes") or parts_doc.get("logical_bytes") or 0
                )
                part_count = int(parts_doc.get("part_count") or len(parts_doc.get("parts") or []))
                parts_meta_by_key[k] = {
                    "bytes": res.size,
                    "sha256": res.sha256,
                    "md5": res.md5,
                    "etag": data_objects[k].etag,
                    "etag_verified": True,
                    "chunked_manifest": True,
                    "logical_bytes": orig_bytes,
                    "part_count": part_count,
                    "original_sha256": orig_sha,
                    "parts_doc": parts_doc,
                }
                parent_report = report_items.get(k)
                parent_lkeys = list((parent_report or {}).get("lineage_keys") or [])
                if not parent_lkeys:
                    parent_lkeys = _infer_fetched_lineage_fallback(k)
                parent_url = str((parent_report or {}).get("url") or "")
                parent_artifact = str((parent_report or {}).get("parquet_artifact") or "")
                parent_slug = str((parent_report or {}).get("source_slug") or "")
                parent_lic = str((parent_report or {}).get("license_class") or classify_license(k))
                for part in parts_doc.get("parts") or []:
                    prk = str(part.get("r2_key") or "")
                    if not prk:
                        continue
                    live_part = data_objects.get(prk)
                    if live_part is None:
                        continue
                    pbytes = int(part.get("bytes") or 0)
                    if pbytes != live_part.size:
                        raise ValueError(
                            f"Slice byte mismatch in {k} for {prk}: {pbytes} != {live_part.size}"
                        )
                    psha = str(part.get("sha256") or "").lower()
                    parts_slice_info[prk] = {
                        "bytes": live_part.size,
                        "sha256": psha,
                        "etag": live_part.etag,
                        "parent_parts_key": k,
                        "license_class": parent_lic,
                        "lineage_keys": parent_lkeys,
                        "url": parent_url,
                        "parquet_artifact": parent_artifact,
                        "source_slug": parent_slug,
                    }

    # Resolve trusted SHA-256 or mark live keys needing R2 GET stream verification.
    resolved: dict[str, dict[str, Any]] = {}
    keys_to_stream: list[str] = []

    for rk in sorted(data_objects):
        live = data_objects[rk]
        if rk in parts_meta_by_key:
            pmeta = parts_meta_by_key[rk]
            resolved[rk] = {
                "bytes": pmeta["bytes"],
                "sha256": pmeta["sha256"],
                "md5": pmeta["md5"],
                "etag": live.etag,
                "etag_verified": True,
                "chunked_manifest": True,
                "logical_bytes": pmeta["logical_bytes"],
                "part_count": pmeta["part_count"],
                "original_sha256": pmeta["original_sha256"],
                "verification_method": "r2_parts_manifest_verified",
            }
            continue

        if rk in local_verified:
            resolved[rk] = dict(local_verified[rk])
            continue

        if verify_all_objects:
            keys_to_stream.append(rk)
            continue

        if rk in parts_slice_info:
            sinfo = parts_slice_info[rk]
            if HEX_SHA256_RE.match(str(sinfo.get("sha256") or "")):
                resolved[rk] = {
                    "bytes": sinfo["bytes"],
                    "sha256": sinfo["sha256"],
                    "etag": live.etag,
                    "etag_verified": bool(
                        existing_manifest_by_key.get(rk, {}).get("etag_verified")
                    ),
                    "verification_method": "parts_manifest_slice",
                }
                continue

        old_obj = existing_manifest_by_key.get(rk)
        if (
            old_obj
            and int(old_obj.get("bytes", -1)) == live.size
            and (not old_obj.get("etag") or str(old_obj["etag"]).lower() == live.etag)
            and HEX_SHA256_RE.match(str(old_obj.get("sha256") or "").lower())
        ):
            rec = {
                "bytes": live.size,
                "sha256": str(old_obj["sha256"]).lower(),
                "etag": live.etag,
                "etag_verified": bool(old_obj.get("etag_verified")),
                "verification_method": "existing_manifest_size_match",
            }
            if old_obj.get("md5"):
                rec["md5"] = str(old_obj["md5"]).lower()
            resolved[rk] = rec
            continue

        rep_obj = report_items.get(rk)
        if (
            rep_obj
            and rep_obj.get("status") in REPORT_SUCCESS_STATUSES
            and int(rep_obj.get("bytes", -1)) == live.size
            and (not rep_obj.get("etag") or str(rep_obj["etag"]).lower() == live.etag)
            and HEX_SHA256_RE.match(str(rep_obj.get("sha256") or "").lower())
        ):
            resolved[rk] = {
                "bytes": live.size,
                "sha256": str(rep_obj["sha256"]).lower(),
                "etag": live.etag,
                "etag_verified": False,
                "verification_method": "scratch_fetch_report_match",
            }
            continue

        keys_to_stream.append(rk)

    if keys_to_stream:
        with ThreadPoolExecutor(max_workers=max(1, min(max_workers, len(keys_to_stream)))) as pool:
            futs = {
                pool.submit(
                    stream_fetcher,
                    k,
                    data_objects[k].size,
                    data_objects[k].etag,
                    0,
                ): k
                for k in keys_to_stream
            }
            for fut in as_completed(futs):
                res = fut.result()
                resolved[res.key] = {
                    "bytes": res.size,
                    "sha256": res.sha256,
                    "md5": res.md5,
                    "etag": data_objects[res.key].etag,
                    "etag_verified": True,
                    "verification_method": "r2_stream_verified",
                }

    # Verify control-plane object sizes/ETags via ListObjects metadata cleanly.
    excluded_control_plane_objects = {
        k: {
            "bytes": control_objects[k].size,
            "etag": control_objects[k].etag,
        }
        for k in sorted(control_objects)
    }

    # Build final manifest object entries and synchronize raw_fetch_report items.
    records: list[dict[str, Any]] = []
    sha_counts: Counter[str] = Counter(resolved[k]["sha256"] for k in data_objects)

    for rk in sorted(data_objects):
        old_obj = existing_manifest_by_key.get(rk)
        rep_obj = report_items.get(rk)
        sinfo = parts_slice_info.get(rk)
        res = resolved[rk]
        category, source_group = derive_category_and_source_group(rk, old_obj)

        lic = (
            (old_obj or {}).get("license_class")
            or (rep_obj or {}).get("license_class")
            or (sinfo or {}).get("license_class")
            or classify_license(rk)
        )

        rec: dict[str, Any] = {
            "r2_key": rk,
            "category": category,
            "source_group": source_group,
            "license_class": lic,
            "bytes": int(res["bytes"]),
            "sha256": str(res["sha256"]),
            "etag": str(res["etag"]),
            "etag_verified": bool(res.get("etag_verified")),
            "duplicate_group_size": sha_counts[res["sha256"]],
        }
        if res.get("md5"):
            rec["md5"] = str(res["md5"])

        if res.get("chunked_manifest"):
            rec["chunked_manifest"] = True
            rec["logical_bytes"] = int(res["logical_bytes"])
            rec["part_count"] = int(res["part_count"])
            if res.get("original_sha256"):
                rec["original_sha256"] = str(res["original_sha256"])
        elif old_obj and old_obj.get("chunked_manifest"):
            rec["chunked_manifest"] = True
            if old_obj.get("logical_bytes") is not None:
                rec["logical_bytes"] = int(old_obj["logical_bytes"])
            if old_obj.get("part_count") is not None:
                rec["part_count"] = int(old_obj["part_count"])

        if category == "raw_tier_bc_fetched":
            expected_shas = set(
                str(s).lower() for s in ((rep_obj or {}).get("expected_shas") or [])
            )
            cand_shas = {rec["sha256"]}
            if rec.get("original_sha256"):
                cand_shas.add(str(rec["original_sha256"]).lower())
            receipt_match = bool(
                (rep_obj and rep_obj.get("receipt_sha256_match"))
                or bool(cand_shas & receipt_raw_shas)
                or bool(cand_shas & expected_shas)
            )
            rec["receipt_sha256_match"] = receipt_match

            # Ensure raw_fetch_report has a clean r2_key entry for every fetched R2 object.
            updated_rep = dict(rep_obj or {})
            updated_rep["r2_key"] = rk
            updated_rep["bytes"] = rec["bytes"]
            updated_rep["sha256"] = rec["sha256"]
            updated_rep["etag"] = rec["etag"]
            updated_rep["license_class"] = lic
            updated_rep["source_group"] = source_group
            updated_rep["receipt_sha256_match"] = receipt_match
            if res.get("md5"):
                updated_rep["md5"] = str(res["md5"])
            if rec.get("chunked_manifest"):
                updated_rep["status"] = "uploaded_chunked"
                updated_rep["chunked_manifest"] = True
                updated_rep["logical_bytes"] = rec["logical_bytes"]
                updated_rep["part_count"] = rec["part_count"]
                if rec.get("original_sha256"):
                    updated_rep["original_sha256"] = rec["original_sha256"]
            elif (
                not updated_rep.get("status")
                or updated_rep.get("status") == "already_in_r2_skip_redownload"
            ):
                updated_rep["status"] = "uploaded"

            if sinfo:
                if not updated_rep.get("url") and sinfo.get("url"):
                    updated_rep["url"] = sinfo["url"]
                if not updated_rep.get("parquet_artifact") and sinfo.get("parquet_artifact"):
                    updated_rep["parquet_artifact"] = sinfo["parquet_artifact"]
                if not updated_rep.get("source_slug") and sinfo.get("source_slug"):
                    updated_rep["source_slug"] = sinfo["source_slug"]
                merged_lkeys = list(updated_rep.get("lineage_keys") or []) + list(
                    sinfo.get("lineage_keys") or []
                )
                updated_rep["lineage_keys"] = iter_unique_preserve_order(
                    [str(k) for k in merged_lkeys if k]
                )
            elif not updated_rep.get("lineage_keys"):
                fallback_lkeys = _infer_fetched_lineage_fallback(rk)
                if fallback_lkeys:
                    updated_rep["lineage_keys"] = fallback_lkeys

            report_items[rk] = updated_rep

        records.append(rec)

    by_category: dict[str, dict[str, int]] = defaultdict(lambda: {"files": 0, "bytes": 0})
    by_license: dict[str, dict[str, int]] = defaultdict(lambda: {"files": 0, "bytes": 0})
    seen_sha: set[str] = set()
    dup_files = 0
    dup_bytes = 0
    total_bytes = 0

    for rec in records:
        sz = rec["bytes"]
        total_bytes += sz
        by_category[rec["category"]]["files"] += 1
        by_category[rec["category"]]["bytes"] += sz
        by_license[rec["license_class"]]["files"] += 1
        by_license[rec["license_class"]]["bytes"] += sz
        if rec["sha256"] in seen_sha:
            dup_files += 1
            dup_bytes += sz
        else:
            seen_sha.add(rec["sha256"])

    excluded_bytes = sum(v["bytes"] for v in excluded_control_plane_objects.values())
    manifest = {
        "summary": {
            "schema_version": "eavs_raw_archive_manifest.v1",
            "bucket": bucket,
            "generated_at_utc": _utc_now(),
            "total_files": len(records),
            "total_bytes": total_bytes,
            "unique_sha256_count": len(seen_sha),
            "duplicate_file_copies": dup_files,
            "duplicate_bytes": dup_bytes,
            "by_category": dict(sorted(by_category.items())),
            "by_license_class": dict(sorted(by_license.items())),
            "excluded_control_plane_keys": sorted(excluded_control_plane_objects),
            "excluded_control_plane_objects": excluded_control_plane_objects,
            "excluded_control_plane_bytes": excluded_bytes,
            "live_bucket_total_objects": len(live_objects),
            "live_bucket_total_bytes": total_bytes + excluded_bytes,
            "reconciled_missing_keys": 0,
            "reconciled_orphan_keys": 0,
            "pruned_absent_keys": sorted(pruned_keys),
        },
        "objects": records,
    }

    report_status_counts = Counter(str(v.get("status") or "unknown") for v in report_items.values())
    uploaded_bytes_objects = sum(
        int(v.get("bytes") or 0)
        for v in report_items.values()
        if str(v.get("status") or "") in REPORT_SUCCESS_STATUSES
    )
    fetch_report = {
        "schema_version": str(base_report_doc.get("schema_version") or "raw_fetch_report.v1"),
        "bucket": bucket,
        "generated_at_utc": _utc_now(),
        "keyed_by": "r2_key",
        "max_file_bytes": int(base_report_doc.get("max_file_bytes") or 1610612736),
        "academic_catalog_targets": base_report_doc.get("academic_catalog_targets", []),
        "summary": {
            "total_entries": len(report_items),
            "by_status": dict(sorted(report_status_counts.items())),
            "uploaded_bytes_objects": uploaded_bytes_objects,
            "pruned_absent_count": len(pruned_keys),
            "r2_stream_verified_count": len(keys_to_stream),
        },
        "items": {k: report_items[k] for k in sorted(report_items)},
    }

    stats = verify_reconciliation(
        manifest=manifest,
        live_objects=live_objects,
        require_exact_control_plane_bytes=True,
    )
    assert_no_private_leaks(fetch_report, label="raw_fetch_report.json")
    stats["r2_stream_verified_count"] = len(keys_to_stream)
    stats["parts_manifests_expanded"] = len(parts_meta_by_key)
    stats["pruned_absent_keys"] = sorted(pruned_keys)
    return manifest, fetch_report, stats


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--account-id", default=DEFAULT_ACCOUNT_ID)
    parser.add_argument("--bucket", default=DEFAULT_RAW_BUCKET)
    parser.add_argument("--env-file", type=Path, default=None)
    parser.add_argument("--user-agent", default=DEFAULT_USER_AGENT)
    parser.add_argument("--existing-manifest", type=Path, default=None)
    parser.add_argument("--existing-report", type=Path, default=None)
    parser.add_argument("--scratch-dir", type=Path, default=None)
    parser.add_argument("--eavs-data-dir", type=Path, default=None)
    parser.add_argument("--corpora-root", type=Path, default=None)
    parser.add_argument(
        "--output-manifest",
        type=Path,
        default=Path("manifests/raw_archive_manifest.v1.json"),
    )
    parser.add_argument(
        "--output-report",
        type=Path,
        default=Path("manifests/raw_fetch_report.json"),
    )
    parser.add_argument("--max-workers", type=int, default=8)
    parser.add_argument("--verify-all-objects", action="store_true")
    parser.add_argument("--upload", action="store_true")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    token = load_r2_token(env_file=args.env_file)
    client = R2Client(
        account_id=args.account_id,
        bucket=args.bucket,
        token=token,
        user_agent=args.user_agent,
    )
    live_objects = client.list_objects()
    manifest, fetch_report, stats = reconcile_raw_archive(
        live_objects=live_objects,
        stream_fetcher=lambda key, sz, etag, cap: client.stream_verify_object(
            key,
            expected_size=sz,
            expected_etag=etag,
            capture_max_bytes=cap,
        ),
        existing_manifest_path=args.existing_manifest,
        existing_report_path=args.existing_report,
        scratch_dir=args.scratch_dir,
        eavs_data_dir=args.eavs_data_dir,
        corpora_root=args.corpora_root,
        bucket=args.bucket,
        max_workers=args.max_workers,
        verify_all_objects=args.verify_all_objects,
    )

    args.output_manifest.parent.mkdir(parents=True, exist_ok=True)
    args.output_report.parent.mkdir(parents=True, exist_ok=True)
    args.output_manifest.write_text(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    args.output_report.write_text(
        json.dumps(fetch_report, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )

    if args.upload:
        rep_bytes = client.put_json("manifests/raw_fetch_report.json", fetch_report)
        man_bytes = client.put_json("manifests/raw_archive_manifest.v1.json", manifest)
        post_live = client.list_objects()
        verify_reconciliation(
            manifest=manifest,
            live_objects=post_live,
            require_exact_control_plane_bytes=False,
        )
        post_map = {obj.key: obj for obj in post_live}
        rep_md5 = hashlib.md5(rep_bytes).hexdigest()
        man_md5 = hashlib.md5(man_bytes).hexdigest()
        verify_etag_and_size(
            key="manifests/raw_fetch_report.json",
            expected_size=len(rep_bytes),
            actual_size=post_map["manifests/raw_fetch_report.json"].size,
            expected_etag=post_map["manifests/raw_fetch_report.json"].etag,
            actual_md5=rep_md5,
        )
        verify_etag_and_size(
            key="manifests/raw_archive_manifest.v1.json",
            expected_size=len(man_bytes),
            actual_size=post_map["manifests/raw_archive_manifest.v1.json"].size,
            expected_etag=post_map["manifests/raw_archive_manifest.v1.json"].etag,
            actual_md5=man_md5,
        )
        stats["uploaded_manifests"] = [
            "manifests/raw_fetch_report.json",
            "manifests/raw_archive_manifest.v1.json",
        ]
        stats["post_upload_live_objects"] = len(post_live)
        stats["post_upload_live_bytes"] = sum(obj.size for obj in post_live)

    print(json.dumps(stats, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
