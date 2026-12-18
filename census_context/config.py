"""Paths, manifest loader, and shared helpers for census_context."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
import json
from pathlib import Path

import httpx

from eavs.config import (
    CLEANED_DATA_DIR as CLEANED_DATA_DIR,
)
from eavs.config import (
    DATA_DIR as _DATA_DIR,
)
from eavs.config import (
    ENRICHED_DATA_DIR as ENRICHED_DATA_DIR,
)
from eavs.config import (
    EXTERNAL_DATA_DIR as EXTERNAL_DATA_DIR,
)
from eavs.config import DataLayout
from eavs.download import (
    blocked_network_transport,
    build_http_client,
    download_verified_file,
    url_filename,
)

MANIFEST_PATH: Path = Path(__file__).parent / "assets" / "manifest.json"


@dataclass(frozen=True)
class CensusContextPaths:
    """Canonical ``census_context`` connector paths rooted at a single ``data_dir``."""

    raw_dir: Path
    external_dir: Path
    out_dir: Path
    county_cvap_parquet: Path
    sec203_parquet: Path
    openfema_parquet: Path


def paths_for(data_dir: Path) -> CensusContextPaths:
    """Return canonical ``census_context`` paths rooted under ``data_dir``."""
    layout = DataLayout.from_root(data_dir)
    return CensusContextPaths(
        raw_dir=layout.raw_dir / "census_context",
        external_dir=layout.external_dir,
        out_dir=layout.enriched_dir / "census_context",
        county_cvap_parquet=layout.external_dir / "county_cvap_5yr.parquet",
        sec203_parquet=layout.external_dir / "vra_sec203.parquet",
        openfema_parquet=layout.external_dir / "openfema_disasters.parquet",
    )


_DEFAULT_PATHS: CensusContextPaths = paths_for(_DATA_DIR)
CENSUS_CONTEXT_RAW_DIR: Path = _DEFAULT_PATHS.raw_dir
COUNTY_CVAP_PARQUET_PATH: Path = _DEFAULT_PATHS.county_cvap_parquet
SEC203_PARQUET_PATH: Path = _DEFAULT_PATHS.sec203_parquet
OPENFEMA_PARQUET_PATH: Path = _DEFAULT_PATHS.openfema_parquet


def load_manifest(manifest_path: Path = MANIFEST_PATH) -> dict[str, dict[str, object]]:
    """Load and validate the pinned census_context source manifest JSON."""
    data = json.loads(Path(manifest_path).read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError(
            f"Invalid census_context manifest in {manifest_path}: expected JSON object."
        )
    return data


def _resolve_manifest_entry(
    manifest_key: str,
    *,
    manifest_path: Path = MANIFEST_PATH,
    manifest: Mapping[str, Mapping[str, object]] | None = None,
    key_prefix: str | None = None,
) -> Mapping[str, object]:
    loaded = load_manifest(manifest_path) if manifest is None else manifest
    if manifest_key not in loaded:
        available = sorted(k for k in loaded if key_prefix is None or str(k).startswith(key_prefix))
        raise ValueError(
            f"Manifest key {manifest_key!r} not found in {manifest_path}; available: {available}."
        )
    return loaded[manifest_key]


def _manifest_entry_filename(entry: Mapping[str, object], *, manifest_key: str) -> str:
    url = str(entry.get("url") or "")
    if not url:
        raise ValueError(f"Manifest key {manifest_key!r} does not define a downloadable 'url'.")
    return url_filename(url)


def _infer_asset_subdirs(
    asset_key: str,
    entry: Mapping[str, object],
) -> tuple[str, str | None]:
    if asset_key.startswith("acs5_b29001_"):
        ver = str(entry.get("acs_end_year") or asset_key.removeprefix("acs5_b29001_"))
        return "acs5_b29001", ver
    if asset_key.startswith("vra_sec203_"):
        ver = str(entry.get("determination_year") or asset_key.removeprefix("vra_sec203_"))
        return "vra_sec203", ver
    raise ValueError(
        f"Cannot infer raw cache subdirectory for manifest key {asset_key!r}; "
        "expected prefix 'acs5_b29001_' or 'vra_sec203_'."
    )


def manifest_asset_raw_path(
    asset_key: str,
    raw_dir: Path | None = None,
    *,
    subdir: str | None = None,
    version_subdir: str | None = None,
    manifest_path: Path = MANIFEST_PATH,
    manifest: Mapping[str, Mapping[str, object]] | None = None,
    key_prefix: str | None = None,
) -> Path:
    """Return canonical local raw cache path for a pinned static manifest asset."""
    entry = _resolve_manifest_entry(
        asset_key,
        manifest_path=manifest_path,
        manifest=manifest,
        key_prefix=key_prefix,
    )
    filename = _manifest_entry_filename(entry, manifest_key=asset_key)
    resolved_subdir = subdir
    resolved_version = version_subdir
    if resolved_subdir is None:
        resolved_subdir, inferred_version = _infer_asset_subdirs(asset_key, entry)
        if resolved_version is None:
            resolved_version = inferred_version
    dest_dir = Path(CENSUS_CONTEXT_RAW_DIR if raw_dir is None else raw_dir) / resolved_subdir
    if resolved_version is not None:
        dest_dir = dest_dir / resolved_version
    return dest_dir / filename


def download_manifest_asset(
    *,
    manifest_key: str,
    subdir: str | None = None,
    version_subdir: str | None = None,
    raw_dir: Path = CENSUS_CONTEXT_RAW_DIR,
    manifest_path: Path = MANIFEST_PATH,
    manifest: Mapping[str, Mapping[str, object]] | None = None,
    key_prefix: str | None = None,
    label: str = "",
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> tuple[Path, Mapping[str, object]]:
    """Download and SHA-256-verify a pinned manifest asset, returning `(dest_path, entry)`."""
    entry = _resolve_manifest_entry(
        manifest_key,
        manifest_path=manifest_path,
        manifest=manifest,
        key_prefix=key_prefix,
    )
    url = str(entry["url"])
    expected_sha = str(entry.get("sha256sum") or "")
    dest = manifest_asset_raw_path(
        manifest_key,
        raw_dir=raw_dir,
        subdir=subdir,
        version_subdir=version_subdir,
        manifest_path=manifest_path,
        manifest={manifest_key: entry},
        key_prefix=key_prefix,
    )

    effective_transport = blocked_network_transport() if offline else transport
    with build_http_client(transport=effective_transport) as client:
        verified = download_verified_file(
            url,
            dest,
            expected_sha,
            client=client,
            label=label or manifest_key,
            offline=offline,
        )
    return verified, entry
