#!/usr/bin/env python3
"""Rebuild parquet_to_raw_lineage.v1.json for active DDK release + companion caches offline."""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict, deque
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re
from typing import Any

from companions.crosswalks.precinct_block_spine import (
    UNIFIED_2024_W6_STATES,
    UNIFIED_2024_W7B_STATES,
)
from companions.odcs import (
    DDK_LAYER_REGISTRY,
    DatasetSpec,
    DDKLayerEntry,
    _apply_ddk_layer_override,
    discover_registered_dataset_specs,
)
from scripts.provenance import (
    DEFAULT_ACCOUNT_ID,
    DEFAULT_CATALOG_DATASET,
    DEFAULT_PUBLIC_BASE_URL,
    DEFAULT_RAW_BUCKET,
    DEFAULT_USER_AGENT,
    HEX_SHA256_RE,
    R2Client,
    assert_no_private_leaks,
    extract_receipt_shas,
    fetch_json_url,
    load_r2_token,
)

STATUS_PRIORITY = {
    "archived_in_r2": 6,
    "archived_refetched_in_r2": 5,
    "raw_parquet_self": 4,
    "url_plus_sha256_only": 3,
    "url_only": 2,
    "derived_statutory_or_embedded": 1,
    "untraced": 0,
}

# Match state abbreviations inside raw filenames or directories without confusing short words.
STATE_PATH_RE = re.compile(
    r"(?:state=|(?:^|[/_.-]))([a-z]{2})(?:$|[/_.-])",
    re.IGNORECASE,
)

STATE_ABBR_TO_NAME = {
    "AL": "alabama",
    "AK": "alaska",
    "AZ": "arizona",
    "AR": "arkansas",
    "CA": "california",
    "CO": "colorado",
    "CT": "connecticut",
    "DE": "delaware",
    "DC": "district_of_columbia",
    "FL": "florida",
    "GA": "georgia",
    "HI": "hawaii",
    "ID": "idaho",
    "IL": "illinois",
    "IN": "indiana",
    "IA": "iowa",
    "KS": "kansas",
    "KY": "kentucky",
    "LA": "louisiana",
    "ME": "maine",
    "MD": "maryland",
    "MA": "massachusetts",
    "MI": "michigan",
    "MN": "minnesota",
    "MS": "mississippi",
    "MO": "missouri",
    "MT": "montana",
    "NE": "nebraska",
    "NV": "nevada",
    "NH": "new_hampshire",
    "NJ": "new_jersey",
    "NM": "new_mexico",
    "NY": "new_york",
    "NC": "north_carolina",
    "ND": "north_dakota",
    "OH": "ohio",
    "OK": "oklahoma",
    "OR": "oregon",
    "PA": "pennsylvania",
    "RI": "rhode_island",
    "SC": "south_carolina",
    "SD": "south_dakota",
    "TN": "tennessee",
    "TX": "texas",
    "UT": "utah",
    "VT": "vermont",
    "VA": "virginia",
    "WA": "washington",
    "WV": "west_virginia",
    "WI": "wisconsin",
    "WY": "wyoming",
}

STATE_FIPS_BY_ABBR = {
    "AL": "01",
    "AK": "02",
    "AZ": "04",
    "AR": "05",
    "CA": "06",
    "CO": "08",
    "CT": "09",
    "DE": "10",
    "DC": "11",
    "FL": "12",
    "GA": "13",
    "HI": "15",
    "ID": "16",
    "IL": "17",
    "IN": "18",
    "IA": "19",
    "KS": "20",
    "KY": "21",
    "LA": "22",
    "ME": "23",
    "MD": "24",
    "MA": "25",
    "MI": "26",
    "MN": "27",
    "MS": "28",
    "MO": "29",
    "MT": "30",
    "NE": "31",
    "NV": "32",
    "NH": "33",
    "NJ": "34",
    "NM": "35",
    "NY": "36",
    "NC": "37",
    "ND": "38",
    "OH": "39",
    "OK": "40",
    "OR": "41",
    "PA": "42",
    "RI": "44",
    "SC": "45",
    "SD": "46",
    "TN": "47",
    "TX": "48",
    "UT": "49",
    "VT": "50",
    "VA": "51",
    "WA": "53",
    "WV": "54",
    "WI": "55",
    "WY": "56",
}


def _utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _norm_key_token(val: str) -> str:
    return val.strip().lower().replace("-", "_").removesuffix(".parquet")


def _parent_and_filename(path_like: str) -> tuple[str, str]:
    clean = path_like.split(":", 1)[-1].strip("/")
    parts = clean.split("/")
    filename = _norm_key_token(parts[-1]) if parts else ""
    parent = _norm_key_token(parts[-2]) if len(parts) >= 2 else ""
    return parent, filename


@dataclass(frozen=True)
class ODCSSpecGraph:
    """Indexed DatasetSpec and DDK_LAYER_REGISTRY lookup structure."""

    by_dsid: dict[str, Any]
    by_table: dict[str, Any]
    by_norm_table: dict[str, Any]
    by_alias: dict[str, Any]


@dataclass
class _SyntheticSpec:
    dataset_id: str
    table_name: str
    origin: str
    derived_from: tuple[dict[str, Any] | str, ...]
    visibility: str = "internal"


def build_odcs_graph(
    specs_map: dict[str, DatasetSpec] | None = None,
    layer_registry: dict[str, DDKLayerEntry] | None = None,
) -> ODCSSpecGraph:
    """Build complete DatasetSpec lookup graph including DDK_LAYER_REGISTRY-only internal specs."""
    raw_specs = discover_registered_dataset_specs() if specs_map is None else specs_map
    registry = DDK_LAYER_REGISTRY if layer_registry is None else layer_registry

    by_dsid: dict[str, Any] = {}
    by_table: dict[str, Any] = {}
    by_norm_table: dict[str, Any] = {}
    by_alias: dict[str, Any] = {}

    for spec in raw_specs.values():
        resolved = _apply_ddk_layer_override(spec) if specs_map is None else spec
        by_dsid[resolved.dataset_id] = resolved
        by_table[resolved.table_name] = resolved
        by_norm_table[resolved.table_name.replace("_", "-")] = resolved

    for reg_key, entry in registry.items():
        target = by_table.get(reg_key) or by_dsid.get(entry.dataset_id_override or reg_key)
        if target is None:
            dsid = entry.dataset_id_override or reg_key
            target = _SyntheticSpec(
                dataset_id=dsid,
                table_name=reg_key,
                origin=entry.origin,
                derived_from=tuple(entry.derived_from or ()),
                visibility=entry.visibility,
            )
            by_dsid[dsid] = target
            by_table[reg_key] = target
            by_norm_table[reg_key.replace("_", "-")] = target
        if entry.product_alias:
            by_alias[entry.product_alias.replace("_", "-")] = target
        by_alias[reg_key.replace("_", "-")] = target

    return ODCSSpecGraph(
        by_dsid=by_dsid,
        by_table=by_table,
        by_norm_table=by_norm_table,
        by_alias=by_alias,
    )


def lookup_spec_for_table(graph: ODCSSpecGraph, table_name: str) -> Any | None:
    """Resolve a DDK release table_name (e.g. 'dim-vcu-jurisdiction') to its DatasetSpec."""
    norm_hyphen = table_name.replace("_", "-")
    return (
        graph.by_table.get(table_name)
        or graph.by_norm_table.get(norm_hyphen)
        or graph.by_alias.get(norm_hyphen)
    )


@dataclass
class ArchiveIndex:
    """Lookup tables over raw_archive_manifest.v1.json, raw_fetch_report.json, and receipts."""

    bucket: str
    manifest_by_key: dict[str, dict[str, Any]]
    manifest_by_sha: dict[str, list[dict[str, Any]]]
    companion_parquets: dict[str, dict[str, Any]]
    companion_by_sha: dict[str, list[str]]
    companion_by_parent_file: dict[tuple[str, str], list[str]]
    companion_by_stem: dict[str, list[str]]
    companion_count_by_dir: Counter[str]
    raw_parquet_by_basename: dict[str, list[str]]
    raw_harvest_by_dir: dict[str, list[dict[str, Any]]]
    tier_a_by_sha: dict[str, dict[str, Any]]
    tier_a_by_rel: dict[str, dict[str, Any]]
    parts_sibling_shards: set[str]
    parts_by_shard: dict[str, dict[str, Any]]
    report_by_r2_key: dict[str, dict[str, Any]]
    report_by_url: dict[str, list[dict[str, Any]]]
    report_by_lineage_key: dict[str, list[dict[str, Any]]]
    report_by_parent_artifact: dict[tuple[str, str], list[dict[str, Any]]]
    report_by_artifact: dict[str, list[dict[str, Any]]]
    receipts_by_sha: dict[str, dict[str, Any]]
    receipts_by_rel: dict[str, dict[str, Any]]
    build_inputs_by_rel: dict[str, dict[str, Any]]
    build_outputs_by_rel: dict[str, dict[str, Any]]
    repo_assets_sha: dict[str, str]


def _load_receipts_from_dirs(
    dirs: Iterable[Path],
) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    by_sha: dict[str, dict[str, Any]] = {}
    by_rel: dict[str, dict[str, Any]] = {}
    for root in dirs:
        if not root or not root.is_dir():
            continue
        for rp in sorted(root.rglob("*.parquet.sha256.json")):
            try:
                data = json.loads(rp.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                continue
            if not isinstance(data, dict):
                continue
            rel_pq = rp.relative_to(root).as_posix().removesuffix(".sha256.json")
            entry = {
                "scope": root.name,
                "rel_path": rel_pq,
                "data": data,
            }
            by_rel[f"{root.name}:{rel_pq}"] = entry
            p_sha = str(data.get("parquet_sha256") or "").lower()
            if HEX_SHA256_RE.match(p_sha) and p_sha not in by_sha:
                by_sha[p_sha] = entry
    return by_sha, by_rel


def build_archive_index(
    *,
    raw_manifest: dict[str, Any],
    fetch_report: dict[str, Any],
    build_manifest: dict[str, Any] | None = None,
    corpora_root: Path | None = None,
    eavs_data_dir: Path | None = None,
    repo_root: Path | None = None,
    bucket: str = DEFAULT_RAW_BUCKET,
) -> ArchiveIndex:
    """Build cross-referenced lookup maps across manifest, fetch report, and receipts."""
    manifest_by_key: dict[str, dict[str, Any]] = {}
    manifest_by_sha: dict[str, list[dict[str, Any]]] = defaultdict(list)
    companion_parquets: dict[str, dict[str, Any]] = {}
    companion_by_sha: dict[str, list[str]] = defaultdict(list)
    companion_by_parent_file: dict[tuple[str, str], list[str]] = defaultdict(list)
    companion_by_stem: dict[str, list[str]] = defaultdict(list)
    companion_count_by_dir: Counter[str] = Counter()
    raw_parquet_by_basename: dict[str, list[str]] = defaultdict(list)
    raw_harvest_by_dir: dict[str, list[dict[str, Any]]] = defaultdict(list)
    tier_a_by_sha: dict[str, dict[str, Any]] = {}
    tier_a_by_rel: dict[str, dict[str, Any]] = {}
    parts_sibling_shards: set[str] = set()
    parts_by_shard: dict[str, dict[str, Any]] = {}

    objects = raw_manifest.get("objects") or []
    parts_manifest_bases: dict[str, dict[str, Any]] = {}
    for obj in objects:
        rk = str(obj.get("r2_key") or "")
        if not rk:
            continue
        manifest_by_key[rk] = obj
        sha = str(obj.get("sha256") or "").lower()
        if sha:
            manifest_by_sha[sha].append(obj)
        orig_sha = str(obj.get("original_sha256") or "").lower()
        if orig_sha:
            manifest_by_sha[orig_sha].append(obj)
        if rk.endswith(".parts.json") or obj.get("chunked_manifest"):
            base = rk.removesuffix(".parts.json")
            parts_manifest_bases[base] = obj

    for obj in objects:
        rk = str(obj.get("r2_key") or "")
        if not rk:
            continue
        match = re.match(r"^(.*)\.part\d+$", rk)
        if match and match.group(1) in parts_manifest_bases:
            parts_sibling_shards.add(rk)
            parts_by_shard[rk] = parts_manifest_bases[match.group(1)]

        if rk.startswith("companions-cache/") and rk.endswith(".parquet"):
            if rk.startswith("companions-cache/eavs_big_harvests/"):
                rel = rk.removeprefix("companions-cache/eavs_big_harvests/")
                ds_key = f"eavs_big_harvests:{rel}"
                scope = "eavs_big_harvests"
            elif rk.startswith("companions-cache/hud-usps-crosswalks-2026q3/"):
                rel = rk.removeprefix("companions-cache/hud-usps-crosswalks-2026q3/")
                ds_key = f"hud_usps_crosswalks_2026q3:{rel}"
                scope = "hud_usps_crosswalks_2026q3"
            else:
                rel = rk.removeprefix("companions-cache/")
                ds_key = f"companions_cache:{rel}"
                scope = "companions_cache"
            companion_parquets[ds_key] = {
                "dataset_key": ds_key,
                "scope": scope,
                "rel_path": rel,
                "manifest": obj,
            }
            sha = str(obj.get("sha256") or "").lower()
            if sha:
                companion_by_sha[sha].append(ds_key)
            pf = _parent_and_filename(rel)
            companion_by_parent_file[pf].append(ds_key)
            companion_by_stem[pf[1]].append(ds_key)
            companion_count_by_dir[f"{scope}:{rel.rsplit('/', 1)[0] if '/' in rel else ''}"] += 1
            if "/raw/" in f"/{rel}":
                raw_parquet_by_basename[Path(rel).name.lower()].append(ds_key)
        elif rk.startswith("raw/tier-bc-harvests/") and not rk.endswith(
            (".sha256.json", ".odcs.json")
        ):
            rel_dir = rk.removeprefix("raw/tier-bc-harvests/").rsplit("/", 1)[0]
            raw_harvest_by_dir[rel_dir].append(obj)
        elif rk.startswith("raw/core-and-tier-a/") and not rk.endswith(".sha256.json"):
            sha = str(obj.get("sha256") or "").lower()
            if sha:
                tier_a_by_sha[sha] = obj
            rel_a = rk.removeprefix("raw/core-and-tier-a/")
            tier_a_by_rel[rel_a] = obj

    report_by_r2_key: dict[str, dict[str, Any]] = {}
    report_by_url: dict[str, list[dict[str, Any]]] = defaultdict(list)
    report_by_lineage_key: dict[str, list[dict[str, Any]]] = defaultdict(list)
    report_by_parent_artifact: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    report_by_artifact: dict[str, list[dict[str, Any]]] = defaultdict(list)

    raw_items = fetch_report.get("items") or {}
    if isinstance(raw_items, dict):
        for map_k, entry in raw_items.items():
            if not isinstance(entry, dict):
                continue
            rk = str(entry.get("r2_key") or "").strip()
            if rk in parts_sibling_shards:
                # Fold shard items onto canonical .parts.json rather than duplicating shards.
                continue
            if rk:
                report_by_r2_key[rk] = entry
            url = str(entry.get("url") or entry.get("sanitized_url") or "").strip()
            if not url and not str(map_k).startswith(("raw/", "companions-cache/", "unfetched:")):
                url = str(map_k)
            if url:
                report_by_url[url].append(entry)
            for lk in entry.get("lineage_keys") or []:
                lk_str = str(lk).strip()
                if lk_str:
                    report_by_lineage_key[lk_str].append(entry)
                    report_by_parent_artifact[_parent_and_filename(lk_str)].append(entry)
            pq_art = str(entry.get("parquet_artifact") or "").strip()
            slug = str(entry.get("source_slug") or "").strip()
            if pq_art:
                art_norm = _norm_key_token(pq_art)
                report_by_artifact[art_norm].append(entry)
                if slug:
                    parent_tok = _norm_key_token(slug.split("/")[-1])
                    report_by_parent_artifact[(parent_tok, art_norm)].append(entry)
            if rk:
                parts = rk.split("/")
                if len(parts) >= 2:
                    report_by_parent_artifact[
                        (
                            _norm_key_token(parts[-3]) if len(parts) >= 3 else "",
                            _norm_key_token(parts[-2]),
                        )
                    ].append(entry)

    receipt_dirs: list[Path] = []
    if corpora_root and corpora_root.is_dir():
        for sub in (
            corpora_root / "eavs_big_harvests",
            corpora_root / "hud-usps-crosswalks-2026q3",
            corpora_root / "eavs_marts_and_odcs_2026" / "data_workspace",
        ):
            if sub.is_dir():
                receipt_dirs.append(sub)
    if eavs_data_dir and eavs_data_dir.is_dir():
        receipt_dirs.append(eavs_data_dir)
    receipts_by_sha, receipts_by_rel = _load_receipts_from_dirs(receipt_dirs)

    build_inputs_by_rel: dict[str, dict[str, Any]] = {}
    build_outputs_by_rel: dict[str, dict[str, Any]] = {}
    if build_manifest:
        for item in build_manifest.get("inputs") or []:
            rel = str(item.get("path") or "").removeprefix("data/")
            if rel:
                build_inputs_by_rel[rel] = item
        for item in build_manifest.get("outputs") or []:
            rel = str(item.get("path") or "").removeprefix("data/")
            if rel:
                build_outputs_by_rel[rel] = item

    repo_assets_sha: dict[str, str] = {}
    if repo_root and (repo_root / "eavs" / "assets").is_dir():
        for ap in sorted((repo_root / "eavs" / "assets").glob("*")):
            if ap.is_file():
                rel = ap.relative_to(repo_root).as_posix()
                repo_assets_sha[rel] = hashlib.sha256(ap.read_bytes()).hexdigest()

    return ArchiveIndex(
        bucket=bucket,
        manifest_by_key=manifest_by_key,
        manifest_by_sha=manifest_by_sha,
        companion_parquets=companion_parquets,
        companion_by_sha=companion_by_sha,
        companion_by_parent_file=companion_by_parent_file,
        companion_by_stem=companion_by_stem,
        companion_count_by_dir=companion_count_by_dir,
        raw_parquet_by_basename=raw_parquet_by_basename,
        raw_harvest_by_dir=raw_harvest_by_dir,
        tier_a_by_sha=tier_a_by_sha,
        tier_a_by_rel=tier_a_by_rel,
        parts_sibling_shards=parts_sibling_shards,
        parts_by_shard=parts_by_shard,
        report_by_r2_key=report_by_r2_key,
        report_by_url=report_by_url,
        report_by_lineage_key=report_by_lineage_key,
        report_by_parent_artifact=report_by_parent_artifact,
        report_by_artifact=report_by_artifact,
        receipts_by_sha=receipts_by_sha,
        receipts_by_rel=receipts_by_rel,
        build_inputs_by_rel=build_inputs_by_rel,
        build_outputs_by_rel=build_outputs_by_rel,
        repo_assets_sha=repo_assets_sha,
    )


def _extract_state_tag(text: str) -> str | None:
    """Detect whether a filename/path belongs specifically to a single US state/DC."""
    low = text.lower()
    m_part = re.search(r"state=([a-z]{2})\b", low)
    if m_part:
        st = m_part.group(1).upper()
        if st in STATE_ABBR_TO_NAME:
            return st
    for st, full in STATE_ABBR_TO_NAME.items():
        if re.search(rf"(?:^|[/_-]){full}(?:$|[/_.-])", low):
            return st
    m_fips = re.search(r"tl_2020_(\d{2})_tabblock20", low)
    if m_fips:
        for st, fips in STATE_FIPS_BY_ABBR.items():
            if fips == m_fips.group(1):
                return st
    m_pl = re.search(r"(?:^|/)([a-z]{2})2020\.pl\.zip\b", low)
    if m_pl:
        st = m_pl.group(1).upper()
        if st in STATE_ABBR_TO_NAME:
            return st
    m_st = re.search(r"(?:^|/)([a-z]{2})_(?:2024|2026)_(?:gen|pri)_prec", low)
    if m_st:
        st = m_st.group(1).upper()
        if st in STATE_ABBR_TO_NAME:
            return st
    return None


def _make_r2_leaf(
    idx: ArchiveIndex,
    obj: dict[str, Any],
    *,
    source_url: str | None = None,
    status_override: str | None = None,
) -> dict[str, Any]:
    """Build a standardized OpenLineage leaf record, expanding .parts.json metadata cleanly."""
    rk = str(obj["r2_key"])
    canonical_obj = idx.parts_by_shard.get(rk, obj)
    rk = str(canonical_obj["r2_key"])
    rep = idx.report_by_r2_key.get(rk)

    url = source_url or (rep or {}).get("url") or (rep or {}).get("sanitized_url")
    if rk.startswith("raw/fetched-tier-bc/"):
        default_status = (
            "archived_in_r2"
            if canonical_obj.get("receipt_sha256_match") or (rep or {}).get("receipt_sha256_match")
            else "archived_refetched_in_r2"
        )
    elif rk.endswith(".parquet") and "/raw/" in rk:
        default_status = "raw_parquet_self"
    else:
        default_status = "archived_in_r2"

    status = status_override or default_status
    lic = str(canonical_obj.get("license_class") or "")
    visibility = "private" if lic == "private_browser_or_terms_restricted" else "public"
    leaf: dict[str, Any] = {
        "datasetVersion": f"sha256:{canonical_obj['sha256']}",
        "name": rk,
        "namespace": f"r2://{idx.bucket}",
        "status": status,
        "visibility": visibility,
    }
    if url:
        leaf["sourceUrl"] = str(url)
    if canonical_obj.get("chunked_manifest") or rk.endswith(".parts.json"):
        leaf["partsManifest"] = rk
        if canonical_obj.get("original_sha256"):
            leaf["originalDatasetVersion"] = f"sha256:{canonical_obj['original_sha256']}"
        if canonical_obj.get("logical_bytes") is not None:
            leaf["logicalBytes"] = int(canonical_obj["logical_bytes"])
        if canonical_obj.get("part_count") is not None:
            leaf["partCount"] = int(canonical_obj["part_count"])
    return leaf


def _leaf_dedupe_key(leaf: dict[str, Any]) -> tuple[str, str, str]:
    return (
        str(leaf.get("namespace") or ""),
        str(leaf.get("name") or ""),
        str(leaf.get("sourceUrl") or ""),
    )


def _merge_leaves(
    existing: list[dict[str, Any]], incoming: Iterable[dict[str, Any]]
) -> list[dict[str, Any]]:
    by_key: dict[tuple[str, str, str], dict[str, Any]] = {}
    for leaf in list(existing) + list(incoming):
        dk = _leaf_dedupe_key(leaf)
        prev = by_key.get(dk)
        if prev is None:
            by_key[dk] = dict(leaf)
            continue
        if STATUS_PRIORITY.get(leaf.get("status", "untraced"), 0) > STATUS_PRIORITY.get(
            prev.get("status", "untraced"), 0
        ):
            merged = dict(leaf)
            for opt_k in (
                "sourceUrl",
                "datasetVersion",
                "originalDatasetVersion",
                "logicalBytes",
                "partCount",
                "partsManifest",
            ):
                if not merged.get(opt_k) and prev.get(opt_k):
                    merged[opt_k] = prev[opt_k]
            by_key[dk] = merged
        else:
            for opt_k in (
                "sourceUrl",
                "datasetVersion",
                "originalDatasetVersion",
                "logicalBytes",
                "partCount",
                "partsManifest",
            ):
                if not prev.get(opt_k) and leaf.get(opt_k):
                    prev[opt_k] = leaf[opt_k]
    return sorted(
        by_key.values(),
        key=lambda x: (str(x.get("namespace")), str(x.get("name")), str(x.get("sourceUrl") or "")),
    )


def _format_dataset_raw_sources(
    leaves: list[dict[str, Any]],
    *,
    truncate_threshold: int = 25,
    sample_size: int = 5,
) -> dict[str, Any]:
    """Always emit raw_sources as a list; store sample + status counts cleanly on truncation."""
    by_status = dict(
        sorted(Counter(str(leaf.get("status") or "untraced") for leaf in leaves).items())
    )
    prefixes: set[str] = set()
    for leaf in leaves:
        ns = str(leaf.get("namespace") or "external")
        nm = str(leaf.get("name") or "")
        if ns.startswith("r2://") and "/" in nm:
            parts = nm.split("/")
            prefixes.add(f"{ns}/{'/'.join(parts[:3])}/")
        else:
            prefixes.add(ns)

    is_truncated = len(leaves) > truncate_threshold
    return {
        "raw_source_count": len(leaves),
        "is_truncated": is_truncated,
        "raw_sources": [] if is_truncated else leaves,
        "raw_sources_sample": leaves[:sample_size],
        "raw_sources_by_status": by_status,
        "raw_sources_namespace_prefixes": sorted(prefixes),
    }


def _overall_trace_status(leaves: list[dict[str, Any]]) -> str:
    if not leaves:
        return "untraced"
    best = max(leaves, key=lambda x: STATUS_PRIORITY.get(str(x.get("status") or "untraced"), 0))
    return str(best.get("status") or "untraced")


def _build_report_leaf(idx: ArchiveIndex, rep: dict[str, Any]) -> dict[str, Any] | None:
    rk = str(rep.get("r2_key") or "").strip()
    if rk and rk in idx.parts_by_shard:
        rk = str(idx.parts_by_shard[rk]["r2_key"])
    if rk and rk in idx.manifest_by_key:
        return _make_r2_leaf(
            idx,
            idx.manifest_by_key[rk],
            source_url=str(rep.get("url") or rep.get("sanitized_url") or "") or None,
        )
    url = str(rep.get("url") or rep.get("sanitized_url") or "").strip()
    expected_shas = [
        str(s).lower()
        for s in (rep.get("expected_shas") or [])
        if HEX_SHA256_RE.match(str(s).lower())
    ]
    rep_sha = str(rep.get("sha256") or "").lower()
    if not HEX_SHA256_RE.match(rep_sha) and expected_shas:
        rep_sha = expected_shas[0]
    if url:
        name = str(
            rep.get("filename") or url.rsplit("/", 1)[-1] or rep.get("parquet_artifact") or url
        )
        leaf: dict[str, Any] = {
            "name": name,
            "namespace": "external",
            "sourceUrl": url,
            "status": "url_plus_sha256_only" if HEX_SHA256_RE.match(rep_sha) else "url_only",
            "visibility": "public",
        }
        if HEX_SHA256_RE.match(rep_sha):
            leaf["datasetVersion"] = f"sha256:{rep_sha}"
        return leaf
    return None


def _resolve_companion_leaf_and_inputs(
    idx: ArchiveIndex,
    ds_key: str,
    info: dict[str, Any],
    graph: ODCSSpecGraph,
) -> tuple[list[str], list[dict[str, Any]]]:
    """Trace a companions-cache harvest Parquet to direct_inputs and raw_sources leaves."""
    rel_path = info["rel_path"]
    manifest_obj = info["manifest"]
    pq_sha = str(manifest_obj.get("sha256") or "").lower()
    state_filter = _extract_state_tag(rel_path)

    direct_inputs: list[str] = []
    leaves: list[dict[str, Any]] = []

    receipt_entry = (
        idx.receipts_by_rel.get(f"{info['scope']}:{rel_path}")
        or idx.receipts_by_rel.get(ds_key)
        or idx.receipts_by_sha.get(pq_sha)
    )
    receipt = (receipt_entry or {}).get("data") or {}

    # 1. Exact/normalized lineage_keys lookup from raw_fetch_report.
    pf = _parent_and_filename(ds_key)
    rep_candidates = list(idx.report_by_lineage_key.get(ds_key) or [])
    if not rep_candidates:
        rep_candidates = list(idx.report_by_parent_artifact.get(pf) or [])
    if not rep_candidates and pf[1] and not state_filter:
        rep_candidates = list(idx.report_by_artifact.get(pf[1]) or [])

    for rep in rep_candidates:
        rk = str(rep.get("r2_key") or "")
        if state_filter and rk:
            cand_st = _extract_state_tag(rk)
            if cand_st and cand_st != state_filter:
                continue
        leaf = _build_report_leaf(idx, rep)
        if leaf:
            leaves.append(leaf)

    # 2. Extract raw SHA-256 values and parquet dependencies from receipt.
    r_shas = extract_receipt_shas(receipt)
    receipt_urls = [str(u).strip() for u in (receipt.get("source_urls") or []) if str(u).strip()]
    unresolved_r_shas: list[tuple[str, str]] = []
    for name_hint, sha_val in r_shas.items():
        if sha_val in idx.companion_by_sha:
            for dep_key in idx.companion_by_sha[sha_val]:
                if dep_key != ds_key:
                    direct_inputs.append(dep_key)
            continue
        matched_objs = idx.manifest_by_sha.get(sha_val) or []
        non_pq = [o for o in matched_objs if not o["r2_key"].endswith((".parquet", ".sha256.json"))]
        if non_pq:
            for raw_obj in non_pq:
                leaves.append(_make_r2_leaf(idx, raw_obj, status_override="archived_in_r2"))
            continue
        unresolved_r_shas.append((name_hint, sha_val))

    # 3. Check raw/tier-bc-harvests sibling raw files matching the folder (guard shared dirs).
    stem = _norm_key_token(rel_path.rsplit("/", 1)[-1])
    dir_key = f"{info['scope']}:{rel_path.rsplit('/', 1)[0] if '/' in rel_path else ''}"
    sib_count = idx.companion_count_by_dir.get(dir_key, 1)
    url_basenames = {
        Path(u.split("?", 1)[0]).name.lower()
        for u in receipt_urls
        if u.startswith(("http://", "https://")) and "/" in u
    }
    cand_dirs: list[str] = []
    if info["scope"] == "eavs_big_harvests":
        for repl in ("/external/", "/processed/"):
            if repl in f"/{rel_path}":
                cand_dirs.append(rel_path.replace(repl.strip("/"), "raw", 1).rsplit("/", 1)[0])
        cand_dirs.append(rel_path.rsplit("/", 1)[0])
        cand_dirs.append(rel_path.removesuffix(".parquet"))
    for d in cand_dirs:
        for raw_obj in idx.raw_harvest_by_dir.get(d, []):
            rk_raw = str(raw_obj["r2_key"])
            if state_filter:
                cand_st = _extract_state_tag(rk_raw)
                if cand_st and cand_st != state_filter:
                    continue
            if sib_count > 1:
                raw_name = Path(rk_raw).name.lower()
                raw_stem = _norm_key_token(raw_name.split(".", 1)[0])
                if raw_stem != stem and raw_name not in url_basenames:
                    continue
            leaves.append(_make_r2_leaf(idx, raw_obj, status_override="archived_in_r2"))

    # 4. Resolve source_urls via raw_fetch_report, companion parquets, or fallback.
    wave = rel_path.split("/", 1)[0] if "/" in rel_path else ""
    matched_raw_pq_urls: set[str] = set()
    deferred_scheme_refs: list[str] = []
    for url in receipt_urls:
        if state_filter:
            url_st = _extract_state_tag(url)
            if url_st and url_st != state_filter:
                continue
        if url.startswith(("tier_c://", "mart://", "eavs://")):
            ref_tail = url.split("://", 1)[1]
            ref_stem = _norm_key_token(ref_tail.rsplit("/", 1)[-1])
            cands = idx.companion_by_stem.get(ref_stem) or []
            picked = next((c for c in cands if c != ds_key), None)
            if picked:
                direct_inputs.append(picked)
            else:
                deferred_scheme_refs.append(ref_stem)
            continue
        if url.endswith(".parquet") and not url.startswith(("http://", "https://")):
            norm_u = url.replace("\\", "/")
            dep_matched = None
            for marker in ("eavs_big_harvests/", "hud-usps-crosswalks-2026q3/"):
                if marker in norm_u:
                    rel_part = norm_u.split(marker, 1)[1].lstrip("/")
                    scope_prefix = marker.rstrip("/").replace("-", "_")
                    cand_ds = f"{scope_prefix}:{rel_part}"
                    if cand_ds in idx.companion_parquets:
                        dep_matched = cand_ds
                        break
            if dep_matched is None:
                cands = idx.companion_by_parent_file.get(_parent_and_filename(norm_u), [])
                if cands:
                    dep_matched = cands[0]
            if dep_matched and dep_matched != ds_key:
                direct_inputs.append(dep_matched)
            continue
        url_reps = idx.report_by_url.get(url) or []
        if url_reps:
            for rep in url_reps:
                leaf = _build_report_leaf(idx, rep)
                if leaf:
                    leaves.append(leaf)
            continue
        url_bname = Path(url.split("?", 1)[0]).name.lower() if "/" in url else ""
        if url_bname.endswith(".parquet") and url_bname in idx.raw_parquet_by_basename:
            raw_pq_cands = idx.raw_parquet_by_basename[url_bname]
            same_wave = [c for c in raw_pq_cands if f":{wave}/" in c]
            chosen = same_wave[0] if same_wave else raw_pq_cands[0]
            if chosen != ds_key:
                direct_inputs.append(chosen)
                matched_raw_pq_urls.add(url.split("?", 1)[0].rstrip("/"))

    # Dedupe unresolved receipt raw_sha256 / source_urls against archived leaves & direct_inputs.
    archived_urls = {
        str(leaf.get("sourceUrl") or "").split("?", 1)[0].rstrip("/")
        for leaf in leaves
        if str(leaf.get("status") or "").startswith("archived_") and leaf.get("sourceUrl")
    } | matched_raw_pq_urls
    archived_names = {
        Path(str(leaf.get("name") or "")).name.lower()
        for leaf in leaves
        if str(leaf.get("status") or "").startswith("archived_")
    }

    for name_hint, sha_val in unresolved_r_shas:
        low_hint = Path(name_hint).name.lower()
        if any(
            an == low_hint or low_hint.endswith(f"_{an}") or an.endswith(f"_{low_hint}")
            for an in archived_names
        ):
            continue
        fallback_url = next((u for u in receipt_urls if not u.startswith("local://")), None)
        leaf: dict[str, Any] = {
            "datasetVersion": f"sha256:{sha_val}",
            "name": name_hint,
            "namespace": "external",
            "status": "url_plus_sha256_only",
            "visibility": "public",
        }
        if fallback_url:
            leaf["sourceUrl"] = fallback_url
        leaves.append(leaf)

    for url in receipt_urls:
        if state_filter:
            url_st = _extract_state_tag(url)
            if url_st and url_st != state_filter:
                continue
        clean_u = url.split("?", 1)[0].rstrip("/")
        if clean_u in archived_urls or url in idx.report_by_url:
            continue
        url_bname = Path(clean_u).name.lower() if "/" in clean_u else ""
        if url_bname and url_bname in archived_names:
            for leaf in leaves:
                if (
                    str(leaf.get("status") or "").startswith("archived_")
                    and Path(str(leaf.get("name") or "")).name.lower() == url_bname
                    and not leaf.get("sourceUrl")
                ):
                    leaf["sourceUrl"] = url
            continue
        if url.startswith(("http://", "https://", "doi:")):
            norm_url = (
                f"https://dataverse.harvard.edu/dataset.xhtml?persistentId={url}"
                if url.startswith("doi:")
                else url
            )
            leaves.append(
                {
                    "name": rel_path.rsplit("/", 1)[-1],
                    "namespace": "external",
                    "sourceUrl": norm_url,
                    "status": "url_only",
                    "visibility": "public",
                }
            )

    # 5. For /raw/ inside a harvest cache without separate raw dump, mark raw_parquet_self.
    if (
        not leaves
        and not direct_inputs
        and ("/raw/" in f"/{rel_path}" or info["scope"] == "hud_usps_crosswalks_2026q3")
    ):
        if info["scope"] == "hud_usps_crosswalks_2026q3":
            for url in receipt_urls or [
                "https://www.huduser.gov/portal/datasets/usps_crosswalk.html"
            ]:
                leaves.append(
                    {
                        "datasetVersion": f"sha256:{pq_sha}",
                        "name": manifest_obj["r2_key"],
                        "namespace": f"r2://{idx.bucket}",
                        "sourceUrl": url,
                        "status": "raw_parquet_self" if receipt_urls else "archived_in_r2",
                        "visibility": "public",
                    }
                )
        else:
            leaves.append(_make_r2_leaf(idx, manifest_obj, status_override="raw_parquet_self"))

    # 6. Check DatasetSpec inputs if companion is an enriched/harmonized table registered in odcs.
    spec = lookup_spec_for_table(graph, stem)
    if spec is not None and not leaves and not direct_inputs and not deferred_scheme_refs:
        for dep in getattr(spec, "derived_from", ()) or ():
            if isinstance(dep, dict) and dep.get("kind") == "external_upstream":
                leaves.append(
                    {
                        "name": str(dep.get("source") or stem),
                        "namespace": "external",
                        "status": "derived_statutory_or_embedded",
                        "visibility": "public",
                    }
                )

    return sorted(set(direct_inputs)), _merge_leaves([], leaves), sorted(set(deferred_scheme_refs))


def _match_tier_a_raw_for_table(idx: ArchiveIndex, table_norm: str) -> list[dict[str, Any]]:
    """Map Tier-A DDK release tables to raw/core-and-tier-a files via build_manifest inputs."""
    prefix_rules: dict[str, tuple[str, ...]] = {
        "timeseries": ("raw/timeseries/",),
        "timeseries-missingness": ("raw/timeseries/",),
        "timeseries-negative-anomalies": ("raw/timeseries/",),
        "timeseries-sentinels": ("raw/timeseries/",),
        "policy-survey": ("raw/policy_survey/",),
        "policy-survey-sentinels": ("raw/policy_survey/",),
        "eavs-geo-bridge": ("raw/timeseries/",),
        "usda-ers-ersct-2025": ("external/usda_ers/raw/ERSCT/",),
        "usda-ers-rucc-2023": ("external/usda_ers/raw/RUCC/",),
        "usda-ers-uic-2024": ("external/usda_ers/raw/UIC/",),
        "county-cvap-5yr": ("raw/census_cvap/", "raw/census_context/acs5_b29001/"),
        "state-cvap-1yr": ("raw/census_cvap/", "raw/census_context/acs5_b29001/"),
        "openfema-disasters": ("raw/census_context/openfema/",),
        "vra-sec203": ("raw/census_context/vra_sec203/",),
        "medsl-countypres-clean": ("raw/medsl/",),
        "verified-voting-2024": ("raw/verified_voting/",),
    }
    prefixes = prefix_rules.get(table_norm, ())
    if not prefixes:
        return []

    leaves: list[dict[str, Any]] = []
    for rel_path, item in idx.build_inputs_by_rel.items():
        if not any(rel_path.startswith(p) for p in prefixes):
            continue
        sha = str(item.get("sha256") or "").lower()
        r2_obj = idx.tier_a_by_sha.get(sha) or idx.tier_a_by_rel.get(rel_path)
        if r2_obj:
            leaves.append(_make_r2_leaf(idx, r2_obj, status_override="archived_in_r2"))
    # Fallback directly to raw/core-and-tier-a if build_manifest wasn't supplied.
    if not leaves:
        for rel_a, r2_obj in idx.tier_a_by_rel.items():
            if any(rel_a.startswith(p) for p in prefixes):
                leaves.append(_make_r2_leaf(idx, r2_obj, status_override="archived_in_r2"))
    return leaves


def _external_upstream_to_leaves(idx: ArchiveIndex, source_text: str) -> list[dict[str, Any]]:
    """Map ODCS external_upstream descriptions to repo assets, statutory refs, or R2 records."""
    low = source_text.lower()
    for rel_asset, asset_sha in idx.repo_assets_sha.items():
        if rel_asset.lower() in low or Path(rel_asset).name.lower() in low:
            return [
                {
                    "datasetVersion": f"sha256:{asset_sha}",
                    "name": rel_asset,
                    "namespace": "repo://eavs_clc",
                    "status": "derived_statutory_or_embedded",
                    "visibility": "public",
                }
            ]

    if any(
        tok in low
        for tok in (
            "gazetteer",
            "fips",
            "apportionment",
            "congressional district reference",
            "statutory",
        )
    ):
        return [
            {
                "name": source_text,
                "namespace": "statutory://us-census",
                "status": "derived_statutory_or_embedded",
                "visibility": "public",
            }
        ]

    if "eavs" in low and ("2004-2024" in low or "policy survey" in low):
        prefix = "raw/policy_survey/" if "policy" in low else "raw/timeseries/"
        hits = [
            _make_r2_leaf(idx, o, status_override="archived_in_r2")
            for r, o in idx.tier_a_by_rel.items()
            if r.startswith(prefix)
        ]
        if hits:
            return hits

    # Match dataset slug markers in parentheses like "(medsl_2024_official_precinct)".
    paren = re.search(r"\(([a-z0-9_]+)\)", source_text)
    if paren:
        slug_tok = _norm_key_token(paren.group(1))
        for ds_key in idx.companion_by_stem.get(slug_tok, []):
            obj = idx.companion_parquets[ds_key]["manifest"]
            return [_make_r2_leaf(idx, obj, status_override="archived_in_r2")]
        for rep in idx.report_by_artifact.get(slug_tok, []):
            leaf = _build_report_leaf(idx, rep)
            if leaf:
                return [leaf]

    return [
        {
            "name": source_text,
            "namespace": "external",
            "status": "derived_statutory_or_embedded" if "eavs" in low else "url_only",
            "visibility": "public",
        }
    ]


def build_parquet_to_raw_lineage(
    *,
    raw_manifest: dict[str, Any],
    fetch_report: dict[str, Any],
    release_manifest: dict[str, Any],
    catalog_ddk: dict[str, Any] | None = None,
    build_manifest: dict[str, Any] | None = None,
    corpora_root: Path | None = None,
    eavs_data_dir: Path | None = None,
    repo_root: Path | None = None,
    specs_map: dict[str, DatasetSpec] | None = None,
    layer_registry: dict[str, DDKLayerEntry] | None = None,
    public_base_url: str = DEFAULT_PUBLIC_BASE_URL,
    bucket: str = DEFAULT_RAW_BUCKET,
    truncate_threshold: int = 25,
    sample_size: int = 5,
) -> dict[str, Any]:
    """Construct complete parquet_to_raw_lineage.v1.json across release members and caches."""
    graph = build_odcs_graph(specs_map=specs_map, layer_registry=layer_registry)
    idx = build_archive_index(
        raw_manifest=raw_manifest,
        fetch_report=fetch_report,
        build_manifest=build_manifest,
        corpora_root=corpora_root,
        eavs_data_dir=eavs_data_dir,
        repo_root=repo_root,
        bucket=bucket,
    )

    # Validate table inventory alignment if catalog.ddk.json is supplied.
    logical_tables = release_manifest.get("logical_tables") or []
    release_id = str(release_manifest.get("release_id") or "")
    if catalog_ddk and isinstance(catalog_ddk.get("datasets"), dict):
        cat_tables = {str(k).split(":")[-1] for k in catalog_ddk["datasets"]}
        rel_tables = {str(t.get("table_name") or "") for t in logical_tables}
        missing_in_cat = sorted(rel_tables - cat_tables)
        if missing_in_cat:
            raise ValueError(f"release tables missing from catalog.ddk.json: {missing_in_cat}")

    # Phase 1: Resolve all companions-cache harvest Parquets and map active release members.
    release_members: list[tuple[str, dict[str, Any], str]] = []
    table_to_member_keys: dict[str, list[str]] = defaultdict(list)
    table_state_member_key: dict[tuple[str, str], str] = {}

    for tbl in logical_tables:
        tname = str(tbl["table_name"])
        for member in tbl.get("members") or []:
            remote_key = str(member["remote_key"])
            rel_no_data = remote_key.removeprefix("data/")
            ds_key = f"tier_c_catalog:{rel_no_data}"
            release_members.append((tname, member, ds_key))
            table_to_member_keys[tname].append(ds_key)
            pvals = member.get("partition_values") or {}
            st = str(pvals.get("State_Abbr") or "").upper()
            if st:
                table_state_member_key[(tname, st)] = ds_key

    comp_direct: dict[str, list[str]] = {}
    comp_direct_leaves: dict[str, list[dict[str, Any]]] = {}
    comp_deferred_refs: dict[str, list[str]] = {}
    for ds_key, info in sorted(idx.companion_parquets.items()):
        d_in, d_leaves, d_refs = _resolve_companion_leaf_and_inputs(idx, ds_key, info, graph)
        for ref_stem in d_refs:
            m_keys = table_to_member_keys.get(ref_stem.replace("_", "-"), [])
            d_in.extend(k for k in m_keys if k != ds_key)
        comp_direct[ds_key] = sorted(set(d_in))
        comp_direct_leaves[ds_key] = d_leaves
        comp_deferred_refs[ds_key] = d_refs

    # Phase 2: Build direct edges and direct raw leaves for every release member + companion.
    dsid_to_release_table: dict[str, str] = {}
    for tbl in logical_tables:
        tname = str(tbl["table_name"])
        spec = lookup_spec_for_table(graph, tname)
        if spec is None:
            raise ValueError(
                f"Release table {tname!r} has no matching DatasetSpec in companions.odcs"
            )
        dsid_to_release_table[spec.dataset_id] = tname
        dsid_to_release_table[spec.table_name] = tname
        dsid_to_release_table[tname] = tname

    def _find_companion_for_spec(spec: Any, state_abbr: str | None = None) -> str | None:
        if state_abbr:
            cand_st = f"state={state_abbr.upper()}"
            for dk in idx.companion_parquets:
                if _norm_key_token(spec.table_name) in _norm_key_token(dk) and cand_st in dk:
                    return dk
        for stem in (_norm_key_token(spec.table_name), _norm_key_token(spec.dataset_id)):
            cands = idx.companion_by_stem.get(stem) or []
            if len(cands) == 1:
                return cands[0]
            if len(cands) > 1:
                sorted_cands = sorted(
                    cands,
                    key=lambda c: (0 if c.startswith("eavs_big_harvests:") else 1, len(c), c),
                )
                return sorted_cands[0]
        return None

    def resolve_spec_direct(
        spec: Any,
        *,
        state_abbr: str | None = None,
        visiting: set[str] | None = None,
    ) -> tuple[list[str], list[dict[str, Any]]]:
        """Resolve an ODCS DatasetSpec directly to upstream dataset keys and direct raw leaves."""
        vis = set(visiting or set())
        visit_tok = f"{spec.dataset_id}:{state_abbr or '*'}"
        if visit_tok in vis:
            return [], []
        vis.add(visit_tok)

        direct_in: list[str] = []
        leaves: list[dict[str, Any]] = []
        tname_hyphen = spec.table_name.replace("_", "-")

        # Tier-A direct raw inputs matched via build_manifest.json / raw/core-and-tier-a.
        leaves.extend(_match_tier_a_raw_for_table(idx, tname_hyphen))

        # Partition-aware unification rules for 2024 precinct spine tables.
        if (
            spec.table_name in {"precinct_crosswalk_2024", "precinct_block_weights_2024"}
            and state_abbr
        ):
            st = state_abbr.upper()
            if st in UNIFIED_2024_W6_STATES:
                src_sub = (
                    "precinct_canonical_crosswalk"
                    if spec.table_name == "precinct_crosswalk_2024"
                    else "precinct_block_weights_2020"
                )
                dk = f"eavs_big_harvests:w6_dreams/d3_precinct_spine/{src_sub}/state={st}.parquet"
                if dk in idx.companion_parquets:
                    direct_in.append(dk)
            elif st in UNIFIED_2024_W7B_STATES:
                src_sub = (
                    "precinct_2024_expansion"
                    if spec.table_name == "precinct_crosswalk_2024"
                    else "precinct_2024_block_weights"
                )
                dk = (
                    f"eavs_big_harvests:w7_zero_reinvention/w7b_precinct_rdh/"
                    f"{src_sub}/state={st}.parquet"
                )
                if dk in idx.companion_parquets:
                    direct_in.append(dk)

            direct_in.extend(table_to_member_keys.get("census-rdo-2027-bef-cd120-sld26", []))
            if spec.table_name == "precinct_block_weights_2024":
                cw_key = table_state_member_key.get(("precinct-crosswalk-2024", st))
                if cw_key:
                    direct_in.append(cw_key)
            direct_in.extend(table_to_member_keys.get("dim-county-2022", []))
            return sorted(set(direct_in)), _merge_leaves([], leaves)

        for dep in getattr(spec, "derived_from", ()) or ():
            if isinstance(dep, dict) and dep.get("kind") == "external_upstream":
                leaves.extend(_external_upstream_to_leaves(idx, str(dep.get("source") or "")))
                continue

            dep_id = str(dep.get("dataset_id") if isinstance(dep, dict) else dep)
            rel_t = dsid_to_release_table.get(dep_id)
            if rel_t and rel_t in table_to_member_keys:
                if state_abbr and (rel_t, state_abbr.upper()) in table_state_member_key:
                    direct_in.append(table_state_member_key[(rel_t, state_abbr.upper())])
                else:
                    direct_in.extend(table_to_member_keys[rel_t])
                continue

            dep_spec = graph.by_dsid.get(dep_id) or graph.by_table.get(dep_id)
            comp_key = _find_companion_for_spec(dep_spec, state_abbr) if dep_spec else None
            if comp_key:
                direct_in.append(comp_key)
                continue

            if dep_spec is not None:
                sub_in, sub_leaves = resolve_spec_direct(
                    dep_spec, state_abbr=state_abbr, visiting=vis
                )
                direct_in.extend(sub_in)
                leaves.extend(sub_leaves)
            elif not isinstance(dep, dict) or not dep.get("optional"):
                raise ValueError(
                    f"Unresolved non-optional local_dataset dependency {dep_id!r} "
                    f"for {spec.dataset_id}"
                )

        return sorted(set(direct_in)), _merge_leaves([], leaves)

    direct_edges: dict[str, list[str]] = dict(comp_direct)
    direct_leaves: dict[str, list[dict[str, Any]]] = dict(comp_direct_leaves)
    rel_direct_cache: dict[str, list[str]] = {}

    for tname, member, ds_key in release_members:
        sha = str(member["sha256"]).lower()
        pvals = member.get("partition_values") or {}
        st = str(pvals.get("State_Abbr") or "").upper() or None

        if sha in idx.companion_by_sha:
            comp_key = sorted(idx.companion_by_sha[sha])[0]
            direct_edges[ds_key] = [comp_key]
            direct_leaves[ds_key] = []
            rel_direct_cache[ds_key] = [comp_key]
            continue

        spec = lookup_spec_for_table(graph, tname)
        assert spec is not None
        direct_in, d_leaves = resolve_spec_direct(spec, state_abbr=st)

        comp_mirror = _find_companion_for_spec(spec, state_abbr=st)
        if comp_mirror and comp_mirror not in direct_in:
            if comp_direct.get(comp_mirror) or comp_direct_leaves.get(comp_mirror):
                direct_in = sorted(set(direct_in + [comp_mirror]))

        rel_no_data = str(member["remote_key"]).removeprefix("data/")
        ws_receipt = idx.receipts_by_rel.get(
            f"data_workspace:{rel_no_data}"
        ) or idx.receipts_by_sha.get(sha)
        if ws_receipt and not d_leaves and not direct_in:
            for u in ws_receipt["data"].get("source_urls") or []:
                u_str = str(u).strip()
                if u_str.startswith(("http://", "https://")):
                    d_leaves = _merge_leaves(
                        d_leaves,
                        [
                            {
                                "name": Path(rel_no_data).name,
                                "namespace": "external",
                                "sourceUrl": u_str,
                                "status": "url_only",
                                "visibility": "public",
                            }
                        ],
                    )

        direct_in = [k for k in direct_in if k != ds_key]
        direct_edges[ds_key] = direct_in
        direct_leaves[ds_key] = d_leaves
        rel_direct_cache[ds_key] = direct_in

    # Phase 2b: Iterative BFS transitive closure across all release + companion nodes (cycle-safe).
    def _collect_closure(start_key: str) -> list[dict[str, Any]]:
        seen = {start_key}
        queue = deque([start_key])
        acc: list[dict[str, Any]] = []
        while queue:
            cur = queue.popleft()
            acc.extend(direct_leaves.get(cur, []))
            for nxt in direct_edges.get(cur, []):
                if nxt not in seen:
                    seen.add(nxt)
                    queue.append(nxt)
        return _merge_leaves([], acc)

    comp_closure_cache: dict[str, list[dict[str, Any]]] = {
        ds_key: _collect_closure(ds_key) for ds_key in idx.companion_parquets
    }
    rel_closure_cache: dict[str, list[dict[str, Any]]] = {
        ds_key: _collect_closure(ds_key) for _, _, ds_key in release_members
    }

    # Phase 3: Assemble normalized uniform datasets dict and derivations edges.
    datasets: dict[str, dict[str, Any]] = {}
    derivations: list[dict[str, Any]] = []
    by_trace_status: Counter[str] = Counter()
    untraced_keys: list[str] = []
    release_untraced: list[str] = []

    for ds_key in sorted(idx.companion_parquets):
        info = idx.companion_parquets[ds_key]
        obj = info["manifest"]
        leaves = comp_closure_cache.get(ds_key, [])
        status = _overall_trace_status(leaves)
        by_trace_status[status] += 1
        if status == "untraced":
            untraced_keys.append(ds_key)
        d_inputs = sorted(set(comp_direct.get(ds_key, [])))
        formatted = _format_dataset_raw_sources(
            leaves,
            truncate_threshold=truncate_threshold,
            sample_size=sample_size,
        )
        datasets[ds_key] = {
            "scope": info["scope"],
            "artifact": Path(info["rel_path"]).name,
            "datasetVersion": f"sha256:{obj['sha256']}",
            "parquet_pointer": f"r2://{bucket}/{obj['r2_key']}",
            "in_active_release": False,
            "direct_inputs": d_inputs,
            **formatted,
            "trace_status": status,
        }
        for inp in d_inputs:
            derivations.append({"input_dataset": inp, "output_dataset": ds_key})

    base_clean = public_base_url.rstrip("/")
    for tname, member, ds_key in sorted(release_members, key=lambda item: item[2]):
        leaves = rel_closure_cache.get(ds_key, [])
        status = _overall_trace_status(leaves)
        by_trace_status[status] += 1
        if status == "untraced":
            untraced_keys.append(ds_key)
            release_untraced.append(ds_key)
        d_inputs = sorted(set(rel_direct_cache.get(ds_key, [])))
        formatted = _format_dataset_raw_sources(
            leaves,
            truncate_threshold=truncate_threshold,
            sample_size=sample_size,
        )
        remote_key = str(member["remote_key"])
        comp_match = idx.companion_by_sha.get(str(member["sha256"]).lower())
        pq_ptr = (
            f"r2://{bucket}/{idx.companion_parquets[comp_match[0]]['manifest']['r2_key']}"
            if comp_match
            else f"{base_clean}/{remote_key}"
        )
        datasets[ds_key] = {
            "scope": "tier_c_catalog",
            "artifact": Path(remote_key).name,
            "datasetVersion": f"sha256:{member['sha256']}",
            "parquet_pointer": pq_ptr,
            "public_url": f"{base_clean}/{remote_key}",
            "in_active_release": True,
            "ddk_release_id": release_id,
            "ddk_table_name": tname,
            "partition_values": member.get("partition_values") or {},
            "direct_inputs": d_inputs,
            **formatted,
            "trace_status": status,
        }
        for inp in d_inputs:
            derivations.append({"input_dataset": inp, "output_dataset": ds_key})

    derivations.sort(key=lambda edge: (edge["output_dataset"], edge["input_dataset"]))
    result = {
        "summary": {
            "schema_version": "parquet_to_raw_lineage.v1",
            "bucket": bucket,
            "generated_at_utc": _utc_now(),
            "release_id": release_id,
            "release_table_count": len(logical_tables),
            "release_member_count": len(release_members),
            "release_untraced_count": len(release_untraced),
            "release_untraced_keys": release_untraced,
            "total_parquets": len(datasets),
            "by_trace_status": dict(sorted(by_trace_status.items())),
            "untraced_count": len(untraced_keys),
            "untraced_keys": untraced_keys,
            "derivation_edge_count": len(derivations),
            "raw_sources_uniform_list": all(
                isinstance(v["raw_sources"], list) for v in datasets.values()
            ),
            "compatible_with": [
                "ddk.publication.derivations",
                "openlineage:1.55.0:DatasetVersionDatasetFacet",
            ],
        },
        "derivations": derivations,
        "datasets": datasets,
    }
    assert_no_private_leaks(result, label="parquet_to_raw_lineage.v1.json")
    return result


def _load_release_artifacts(
    *,
    release_manifest_path: Path | None,
    catalog_ddk_path: Path | None,
    public_base_url: str,
    catalog_dataset: str,
    user_agent: str,
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    if release_manifest_path and release_manifest_path.is_file():
        rel_doc = json.loads(release_manifest_path.read_text(encoding="utf-8"))
        cat_doc = (
            json.loads(catalog_ddk_path.read_text(encoding="utf-8"))
            if catalog_ddk_path and catalog_ddk_path.is_file()
            else None
        )
        return rel_doc, cat_doc

    base = public_base_url.rstrip("/")
    cur_url = f"{base}/ddk-catalogs/{catalog_dataset}/current.json"
    current = fetch_json_url(cur_url, user_agent=user_agent)
    rel_key = (current.get("release_manifest") or {}).get("remote_key")
    if not rel_key:
        rel_id = current["release_id"]
        rel_key = f"ddk-catalogs/{catalog_dataset}/releases/{rel_id}/catalog/release.manifest.json"
    rel_doc = fetch_json_url(f"{base}/{rel_key.lstrip('/')}", user_agent=user_agent)

    if catalog_ddk_path and catalog_ddk_path.is_file():
        cat_doc = json.loads(catalog_ddk_path.read_text(encoding="utf-8"))
    else:
        cat_key = (current.get("catalog") or {}).get("remote_key")
        if not cat_key:
            rel_id = current["release_id"]
            cat_key = f"ddk-catalogs/{catalog_dataset}/releases/{rel_id}/catalog/catalog.ddk.json"
        cat_doc = fetch_json_url(f"{base}/{cat_key.lstrip('/')}", user_agent=user_agent)
    return rel_doc, cat_doc


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw-manifest", type=Path, required=True)
    parser.add_argument("--fetch-report", type=Path, required=True)
    parser.add_argument("--release-manifest", type=Path, default=None)
    parser.add_argument("--catalog-ddk", type=Path, default=None)
    parser.add_argument("--public-base-url", default=DEFAULT_PUBLIC_BASE_URL)
    parser.add_argument("--catalog-dataset", default=DEFAULT_CATALOG_DATASET)
    parser.add_argument("--user-agent", default=DEFAULT_USER_AGENT)
    parser.add_argument("--build-manifest", type=Path, default=None)
    parser.add_argument("--eavs-data-dir", type=Path, default=None)
    parser.add_argument("--corpora-root", type=Path, default=None)
    parser.add_argument("--repo-root", type=Path, default=None)
    parser.add_argument("--truncate-threshold", type=int, default=25)
    parser.add_argument("--sample-size", type=int, default=5)
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("manifests/parquet_to_raw_lineage.v1.json"),
    )
    parser.add_argument("--fail-on-untraced", action="store_true", default=True)
    parser.add_argument("--upload", action="store_true")
    parser.add_argument("--account-id", default=DEFAULT_ACCOUNT_ID)
    parser.add_argument("--bucket", default=DEFAULT_RAW_BUCKET)
    parser.add_argument("--env-file", type=Path, default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    raw_manifest = json.loads(args.raw_manifest.read_text(encoding="utf-8"))
    fetch_report = json.loads(args.fetch_report.read_text(encoding="utf-8"))
    rel_manifest, cat_ddk = _load_release_artifacts(
        release_manifest_path=args.release_manifest,
        catalog_ddk_path=args.catalog_ddk,
        public_base_url=args.public_base_url,
        catalog_dataset=args.catalog_dataset,
        user_agent=args.user_agent,
    )

    data_dir = args.eavs_data_dir
    build_manifest_path = args.build_manifest
    if build_manifest_path is None and data_dir is not None:
        cand = data_dir / "processed" / "build_manifest.json"
        if cand.is_file():
            build_manifest_path = cand
    build_manifest = (
        json.loads(build_manifest_path.read_text(encoding="utf-8"))
        if build_manifest_path and build_manifest_path.is_file()
        else None
    )

    lineage = build_parquet_to_raw_lineage(
        raw_manifest=raw_manifest,
        fetch_report=fetch_report,
        release_manifest=rel_manifest,
        catalog_ddk=cat_ddk,
        build_manifest=build_manifest,
        corpora_root=args.corpora_root,
        eavs_data_dir=data_dir,
        repo_root=args.repo_root or Path.cwd(),
        public_base_url=args.public_base_url,
        bucket=args.bucket,
        truncate_threshold=args.truncate_threshold,
        sample_size=args.sample_size,
    )

    summary = lineage["summary"]
    if args.fail_on_untraced and summary["untraced_count"] > 0:
        raise RuntimeError(
            f"Untraced datasets remain ({summary['untraced_count']}): "
            f"{summary['untraced_keys'][:10]}"
        )
    if not summary["raw_sources_uniform_list"]:
        raise RuntimeError("Invariant failure: non-list raw_sources emitted")

    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(
        json.dumps(lineage, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )

    if args.upload:
        token = load_r2_token(env_file=args.env_file)
        client = R2Client(
            account_id=args.account_id,
            bucket=args.bucket,
            token=token,
            user_agent=args.user_agent,
        )
        client.put_json("manifests/parquet_to_raw_lineage.v1.json", lineage)

    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
