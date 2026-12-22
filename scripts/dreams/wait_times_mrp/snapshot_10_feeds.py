"""Read-only live 10-feed ArcGIS wait-time canary snapshot builder.

Reads the declarative feed registry from ``workers/wait_time_poller/feeds.json``,
queries all 10 live-verified Esri FeatureServer endpoints with minimal allowlisted
``outFields`` projections, applies strict edge-matching positive allowlist projection
(`project_allowlist_columns` + `assert_entity_grain_pii_clean`), filters empty null-name
null-geometry placeholder shell rows (logging counts explicitly), writes
``live_10_feeds_canary_snapshot.parquet`` + sibling ``.sha256.json`` receipt, and
verifies the written Parquet via `verify_parquet_receipt`.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
import json
from pathlib import Path
import re
import time
from typing import Any

import httpx
from loguru import logger
import pandas as pd

from companions.common import (
    MIN_FREE_DISK_GIB,
    assert_disk_headroom,
    assert_entity_grain_pii_clean,
    fetch_arcgis_paginated,
    project_allowlist_columns,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.shocks_polls.wait_times_ingest import (
    WAIT_TIMES_TELEMETRY_ALLOWLIST,
    normalize_wait_times_telemetry,
)
from eavs.io import write_text_atomic

DEFAULT_FEEDS_JSON: Path = (
    Path(__file__).resolve().parents[3] / "workers" / "wait_time_poller" / "feeds.json"
)
SNAPSHOT_PARQUET_NAME: str = "live_10_feeds_canary_snapshot.parquet"
SNAPSHOT_SUMMARY_NAME: str = "live_10_feeds_canary_summary.json"
SNAPSHOT_USER_AGENT: str = (
    "eavs-clc-wait-time-canary/0.1 (+https://github.com/civictechdc/eavs_clc)"
)

_SINGLE_MINUTES_RE = re.compile(r"^\s*(\d+(?:\.\d+)?)\s*(?:min|mins|minute|minutes)?\s*$", re.I)
_NO_WAIT_RE = re.compile(r"^\s*(?:no\s*wait(?:\s*time)?|none)\s*$", re.I)
_MIN_EPOCH_MS = 946_684_800_000  # 2000-01-01T00:00:00Z
_MAX_EPOCH_MS = 4_102_444_800_000  # 2100-01-01T00:00:00Z


def _get_attr(attrs: Mapping[str, Any], key: str) -> Any:
    if key in attrs:
        return attrs[key]
    low = key.lower()
    for k, v in attrs.items():
        if str(k).lower() == low:
            return v
    return None


def _pick_first(attrs: Mapping[str, Any], candidates: Sequence[str]) -> Any:
    for key in candidates:
        val = _get_attr(attrs, key)
        if val is None:
            continue
        if isinstance(val, str) and not val.strip():
            continue
        return val
    return None


def _build_site_token(
    attrs: Mapping[str, Any],
    fmap: Mapping[str, Sequence[str]],
    fallback_idx: int,
) -> str:
    composite = fmap.get("site_id_composite")
    if composite:
        parts: list[str] = []
        for key in composite:
            val = _get_attr(attrs, key)
            if val is not None:
                text = str(val).strip()
                if text:
                    parts.append(text)
        if parts:
            return ":".join(parts)
    raw_site_id = _pick_first(attrs, fmap.get("site_id", ()))
    return str(raw_site_id).strip() if raw_site_id is not None else f"row_{fallback_idx}"


def _parse_wait_minutes(raw: Any) -> float | None:
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, (int, float)):
        val = float(raw)
        if 0.0 <= val <= 1440.0:
            return round(val, 2)
        return None
    if isinstance(raw, str):
        text = raw.strip()
        if not text:
            return None
        if _NO_WAIT_RE.match(text):
            return 0.0
        match = _SINGLE_MINUTES_RE.match(text)
        if match:
            val = float(match.group(1))
            if 0.0 <= val <= 1440.0:
                return round(val, 2)
    return None


def _parse_wait_category(
    raw: Any,
    wait_code_labels: Mapping[str, str] | None = None,
) -> str | None:
    if raw is None:
        return None
    text = str(raw).strip()
    if not text:
        return None
    if wait_code_labels and text in wait_code_labels:
        return str(wait_code_labels[text]).strip() or None
    if isinstance(raw, str):
        if _SINGLE_MINUTES_RE.match(text):
            return None
        return text[:120]
    return None


def _parse_people(raw: Any) -> int | None:
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, (int, float)):
        val = int(round(float(raw)))
        return val if 0 <= val <= 100_000 else None
    if isinstance(raw, str) and raw.strip().isdigit():
        val = int(raw.strip())
        return val if 0 <= val <= 100_000 else None
    return None


def _parse_status(
    raw: Any,
    status_code_labels: Mapping[str, str] | None = None,
) -> str | None:
    if raw is None:
        return None
    text = str(raw).strip()
    if not text:
        return None
    if status_code_labels and text in status_code_labels:
        return str(status_code_labels[text]).strip() or None
    return text[:120]


def _parse_edit_utc(raw: Any) -> str | None:
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, (int, float)):
        num = float(raw)
        ms = num if num > 1e11 else num * 1000.0
        if _MIN_EPOCH_MS <= ms <= _MAX_EPOCH_MS:
            return datetime.fromtimestamp(ms / 1000.0, tz=UTC).isoformat().replace("+00:00", "Z")
        return None
    if isinstance(raw, str):
        text = raw.strip()
        if not text:
            return None
        if text.isdigit() and 10 <= len(text) <= 13:
            num = int(text)
            ms = float(num if len(text) >= 12 else num * 1000)
            if _MIN_EPOCH_MS <= ms <= _MAX_EPOCH_MS:
                return (
                    datetime.fromtimestamp(ms / 1000.0, tz=UTC).isoformat().replace("+00:00", "Z")
                )
            return None
        try:
            dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=UTC)
            return dt.astimezone(UTC).isoformat().replace("+00:00", "Z")
        except ValueError:
            return None
    return None


def _extract_lat_lon(geom: Mapping[str, Any] | None) -> tuple[float | None, float | None]:
    if not isinstance(geom, Mapping):
        return (None, None)
    x = geom.get("x")
    y = geom.get("y")
    if not isinstance(x, (int, float)) or not isinstance(y, (int, float)):
        return (None, None)
    lon = float(x)
    lat = float(y)
    if not (-90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0):
        return (None, None)
    if abs(lat) < 1e-6 and abs(lon) < 1e-6:
        return (None, None)
    return (round(lat, 6), round(lon, 6))


def is_empty_shell_record(rec: Mapping[str, Any]) -> bool:
    """Return True for empty upstream shell rows lacking name, coordinates, and telemetry."""
    return (
        rec.get("facility_name") is None
        and rec.get("lat") is None
        and rec.get("lon") is None
        and rec.get("wait_minutes") is None
        and rec.get("wait_category") is None
        and rec.get("people_in_line") is None
    )


def normalize_arcgis_feature(
    feature: Mapping[str, Any],
    feed: Mapping[str, Any],
    polled_utc: str,
    fallback_idx: int,
) -> dict[str, Any]:
    """Normalize one ArcGIS feature into the strict 13-field allowlisted telemetry record."""
    attrs = feature.get("attributes")
    attr_map: Mapping[str, Any] = attrs if isinstance(attrs, Mapping) else {}
    fmap: Mapping[str, Sequence[str]] = feed["field_map"]

    site_token = _build_site_token(attr_map, fmap, fallback_idx)
    raw_name = _pick_first(attr_map, fmap.get("facility_name", ()))
    raw_wait_min = _pick_first(attr_map, fmap.get("wait_minutes", ()))
    raw_wait_cat = _pick_first(attr_map, fmap.get("wait_category", ()))
    raw_people = _pick_first(attr_map, fmap.get("people_in_line", ()))
    raw_status = _pick_first(attr_map, fmap.get("site_status", ()))
    raw_edit = _pick_first(attr_map, fmap.get("source_edit_utc", ()))
    lat, lon = _extract_lat_lon(feature.get("geometry"))

    return {
        "site_id": f"{feed['feed_id']}:{site_token}",
        "facility_name": str(raw_name).strip()[:200] if raw_name is not None else None,
        "county_fips_2022": str(feed["county_fips_2022"]),
        "state_abbr": str(feed["state_abbr"]).upper(),
        "lat": lat,
        "lon": lon,
        "wait_minutes": _parse_wait_minutes(raw_wait_min),
        "wait_category": _parse_wait_category(raw_wait_cat, feed.get("wait_code_labels")),
        "wait_measurement_type": str(feed["wait_measurement_type"]),
        "people_in_line": _parse_people(raw_people),
        "site_status": _parse_status(raw_status, feed.get("status_code_labels")),
        "source_edit_utc": _parse_edit_utc(raw_edit),
        "polled_utc": polled_utc,
    }


def run_snapshot(
    output_dir: Path,
    *,
    feeds_json: Path = DEFAULT_FEEDS_JSON,
    timeout_s: float = 10.0,
    transport: httpx.BaseTransport | None = None,
) -> dict[str, Any]:
    """Fetch all 10 verified ArcGIS feeds read-only and emit receipt-backed Parquet."""
    out_dir = Path(output_dir).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    assert_disk_headroom(out_dir, min_free_gib=MIN_FREE_DISK_GIB)

    registry = json.loads(Path(feeds_json).read_text(encoding="utf-8"))
    feeds: list[dict[str, Any]] = list(registry["feeds"])
    polled_utc = datetime.now(UTC).isoformat().replace("+00:00", "Z")

    rows: list[dict[str, Any]] = []
    feed_reports: list[dict[str, Any]] = []
    source_urls: list[str] = []
    total_raw_features = 0
    total_empty_shells_dropped = 0

    with httpx.Client(
        headers={"User-Agent": SNAPSHOT_USER_AGENT, "Accept": "application/json"},
        follow_redirects=True,
        timeout=timeout_s,
        transport=transport,
    ) as client:
        for feed in feeds:
            fid = str(feed["feed_id"])
            url = str(feed["layer_url"])
            out_fields = ",".join(feed["out_fields"])
            source_urls.append(url)
            t0 = time.monotonic()
            try:
                features = fetch_arcgis_paginated(
                    url,
                    client=client,
                    where=str(feed.get("where") or "1=1"),
                    out_fields=out_fields,
                    out_sr=4326,
                    page_size=1000,
                    max_pages=5,
                    timeout=timeout_s,
                )
                latency_ms = int((time.monotonic() - t0) * 1000)
                total_raw_features += len(features)
                feed_rows: list[dict[str, Any]] = []
                empty_shell_ids: list[str] = []
                for idx, feat in enumerate(features):
                    rec = normalize_arcgis_feature(feat, feed, polled_utc, idx)
                    if is_empty_shell_record(rec):
                        empty_shell_ids.append(rec["site_id"])
                        continue
                    feed_rows.append(rec)
                total_empty_shells_dropped += len(empty_shell_ids)
                rows.extend(feed_rows)
                wait_nn = sum(1 for r in feed_rows if r["wait_minutes"] is not None)
                ppl_nn = sum(1 for r in feed_rows if r["people_in_line"] is not None)
                feed_reports.append(
                    {
                        "feed_id": fid,
                        "county_fips_2022": feed["county_fips_2022"],
                        "state_abbr": feed["state_abbr"],
                        "wait_measurement_type": feed["wait_measurement_type"],
                        "ok": True,
                        "latency_ms": latency_ms,
                        "raw_feature_count": len(features),
                        "empty_shell_rows_dropped": len(empty_shell_ids),
                        "empty_shell_site_ids": empty_shell_ids,
                        "row_count": len(feed_rows),
                        "wait_minutes_non_null": wait_nn,
                        "people_in_line_non_null": ppl_nn,
                        "error": None,
                    }
                )
                logger.info(
                    f"Canary feed {fid}: {len(feed_rows)}/{len(features)} sites "
                    f"(dropped {len(empty_shell_ids)} empty shells, {wait_nn} wait_minutes, "
                    f"{ppl_nn} people_in_line) in {latency_ms}ms"
                )
            except Exception as exc:
                latency_ms = int((time.monotonic() - t0) * 1000)
                logger.warning(f"Canary feed {fid} failed in {latency_ms}ms: {exc}")
                feed_reports.append(
                    {
                        "feed_id": fid,
                        "county_fips_2022": feed["county_fips_2022"],
                        "state_abbr": feed["state_abbr"],
                        "wait_measurement_type": feed["wait_measurement_type"],
                        "ok": False,
                        "latency_ms": latency_ms,
                        "raw_feature_count": 0,
                        "empty_shell_rows_dropped": 0,
                        "empty_shell_site_ids": [],
                        "row_count": 0,
                        "wait_minutes_non_null": 0,
                        "people_in_line_non_null": 0,
                        "error": str(exc)[:300],
                    }
                )

    raw_df = pd.DataFrame(rows, columns=list(WAIT_TIMES_TELEMETRY_ALLOWLIST))
    projected = project_allowlist_columns(raw_df, WAIT_TIMES_TELEMETRY_ALLOWLIST, strict=True)
    normalized = normalize_wait_times_telemetry(projected)
    assert_entity_grain_pii_clean(
        normalized,
        entity_grain="public_facility",
        context=SNAPSHOT_PARQUET_NAME,
    )

    out_parquet = out_dir / SNAPSHOT_PARQUET_NAME
    pq_path, rec_path = write_parquet_with_receipt(
        normalized,
        out_parquet,
        source_urls=source_urls,
        entity_grain="public_facility",
        tier="C",
        extra_meta={
            "polled_utc": polled_utc,
            "feeds_attempted": len(feeds),
            "feeds_succeeded": sum(1 for r in feed_reports if r["ok"]),
            "feeds_failed": sum(1 for r in feed_reports if not r["ok"]),
            "raw_feature_count": total_raw_features,
            "empty_shell_rows_dropped": total_empty_shells_dropped,
            "wait_minutes_non_null": int(normalized["wait_minutes"].notna().sum()),
            "people_in_line_non_null": int(normalized["people_in_line"].notna().sum()),
        },
    )
    verified_receipt = verify_parquet_receipt(pq_path)

    summary = {
        "polled_utc": polled_utc,
        "parquet_name": pq_path.name,
        "receipt_name": rec_path.name,
        "parquet_sha256": verified_receipt["parquet_sha256"],
        "raw_feature_count": total_raw_features,
        "empty_shell_rows_dropped": total_empty_shells_dropped,
        "row_count": int(len(normalized)),
        "feeds_attempted": len(feeds),
        "feeds_succeeded": sum(1 for r in feed_reports if r["ok"]),
        "feeds_failed": sum(1 for r in feed_reports if not r["ok"]),
        "feeds": feed_reports,
    }
    write_text_atomic(
        json.dumps(summary, indent=2, sort_keys=True) + "\n",
        out_dir / SNAPSHOT_SUMMARY_NAME,
    )
    return summary


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run read-only 10-feed live ArcGIS wait-time canary snapshot."
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        required=True,
        help="Destination directory for live_10_feeds_canary_snapshot.parquet and receipts.",
    )
    parser.add_argument(
        "--feeds-json",
        type=Path,
        default=DEFAULT_FEEDS_JSON,
        help="Path to declarative feeds.json registry.",
    )
    parser.add_argument(
        "--timeout-seconds",
        type=float,
        default=10.0,
        help="Per-feed HTTP timeout in seconds.",
    )
    args = parser.parse_args(argv)
    summary = run_snapshot(
        args.output_dir,
        feeds_json=args.feeds_json,
        timeout_s=args.timeout_seconds,
    )
    logger.info(
        f"Wrote {summary['row_count']} rows from {summary['feeds_succeeded']}/"
        f"{summary['feeds_attempted']} feeds (dropped {summary['empty_shell_rows_dropped']} "
        f"empty shell row(s), sha256={summary['parquet_sha256'][:12]}...)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
