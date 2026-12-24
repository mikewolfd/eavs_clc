"""Pure Python/PyArrow Wave 2C GeoJSON adapter (zero DuckDB spatial extension needed)."""

from __future__ import annotations

import json
from typing import Any

import pandas as pd
import pyarrow as pa

GEOJSON_FEATURES_COLUMNS: tuple[str, ...] = (
    "source_r2_key",
    "source_sha256",
    "feature_index",
    "feature_id",
    "geometry_type",
    "lon_min",
    "lat_min",
    "lon_max",
    "lat_max",
    "centroid_lon",
    "centroid_lat",
    "coords_valid",
    "properties_json",
    "geometry_json",
)

GEOJSON_FEATURES_ARROW_SCHEMA: pa.Schema = pa.schema(
    [
        ("source_r2_key", pa.string()),
        ("source_sha256", pa.string()),
        ("feature_index", pa.int64()),
        ("feature_id", pa.string()),
        ("geometry_type", pa.string()),
        ("lon_min", pa.float64()),
        ("lat_min", pa.float64()),
        ("lon_max", pa.float64()),
        ("lat_max", pa.float64()),
        ("centroid_lon", pa.float64()),
        ("centroid_lat", pa.float64()),
        ("coords_valid", pa.bool_()),
        ("properties_json", pa.string()),
        ("geometry_json", pa.string()),
    ]
)


def _iter_coords(node: Any) -> list[tuple[float, float]]:
    if not isinstance(node, (list, tuple)):
        return []
    if len(node) >= 2 and isinstance(node[0], (int, float)) and isinstance(node[1], (int, float)):
        return [(float(node[0]), float(node[1]))]
    pts: list[tuple[float, float]] = []
    for child in node:
        pts.extend(_iter_coords(child))
    return pts


def parse_geojson_features(
    payload: bytes | dict[str, Any],
    *,
    source_r2_key: str,
    source_sha256: str = "",
) -> pd.DataFrame:
    """Flatten a GeoJSON FeatureCollection into a typed bounding-box + centroid Parquet frame."""
    obj = json.loads(payload) if isinstance(payload, (bytes, bytearray, str)) else payload
    if not isinstance(obj, dict) or obj.get("type") != "FeatureCollection":
        return pd.DataFrame(columns=list(GEOJSON_FEATURES_COLUMNS))

    rows: list[dict[str, Any]] = []
    for idx, feat in enumerate(obj.get("features") or []):
        if not isinstance(feat, dict):
            continue
        geom = feat.get("geometry") or {}
        gtype = str(geom.get("type") or "") if isinstance(geom, dict) else ""
        coords = _iter_coords(geom.get("coordinates")) if isinstance(geom, dict) else []
        if coords:
            lons = [p[0] for p in coords]
            lats = [p[1] for p in coords]
            lon_min, lon_max = min(lons), max(lons)
            lat_min, lat_max = min(lats), max(lats)
            c_lon = sum(lons) / len(lons)
            c_lat = sum(lats) / len(lats)
            valid = (
                (-180.0 <= lon_min <= 180.0)
                and (-180.0 <= lon_max <= 180.0)
                and (-90.0 <= lat_min <= 90.0)
                and (-90.0 <= lat_max <= 90.0)
            )
        else:
            lon_min = lat_min = lon_max = lat_max = c_lon = c_lat = None
            valid = False
        rows.append(
            {
                "source_r2_key": source_r2_key,
                "source_sha256": source_sha256,
                "feature_index": idx,
                "feature_id": str(feat.get("id") or ""),
                "geometry_type": gtype,
                "lon_min": lon_min,
                "lat_min": lat_min,
                "lon_max": lon_max,
                "lat_max": lat_max,
                "centroid_lon": c_lon,
                "centroid_lat": c_lat,
                "coords_valid": valid,
                "properties_json": json.dumps(feat.get("properties") or {}),
                "geometry_json": json.dumps(geom),
            }
        )
    if not rows:
        return pd.DataFrame(columns=list(GEOJSON_FEATURES_COLUMNS))
    return pd.DataFrame(rows, columns=list(GEOJSON_FEATURES_COLUMNS))
