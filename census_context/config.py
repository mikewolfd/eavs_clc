"""Paths, manifest loader, and shared helpers for census_context."""

from __future__ import annotations

from collections.abc import Mapping
import json
from pathlib import Path
from urllib import parse

import httpx

from eavs.config import (
    CLEANED_DATA_DIR as CLEANED_DATA_DIR,
)
from eavs.config import (
    ENRICHED_DATA_DIR as ENRICHED_DATA_DIR,
)
from eavs.config import (
    EXTERNAL_DATA_DIR as EXTERNAL_DATA_DIR,
)
from eavs.config import (
    RAW_DATA_DIR as RAW_DATA_DIR,
)
from eavs.download import build_http_client, download_verified_file

MANIFEST_PATH: Path = Path(__file__).parent / "assets" / "manifest.json"

CENSUS_CONTEXT_RAW_DIR: Path = RAW_DATA_DIR / "census_context"
COUNTY_CVAP_PARQUET_PATH: Path = EXTERNAL_DATA_DIR / "county_cvap_5yr.parquet"
SEC203_PARQUET_PATH: Path = EXTERNAL_DATA_DIR / "vra_sec203.parquet"
OPENFEMA_PARQUET_PATH: Path = EXTERNAL_DATA_DIR / "openfema_disasters.parquet"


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
    filename = parse.urlparse(url).path.split("/")[-1]
    if not filename:
        raise ValueError(f"Unable to derive filename from manifest URL {url!r}.")
    return filename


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


def ensure_cached_raw(
    *,
    year: int = 2024,
    days_before: int = 95,
    acs_end_year: int | None = None,
    sec203_year: int = 2021,
    raw_dir: Path | None = None,
    manifest_path: Path = MANIFEST_PATH,
) -> dict[str, Path]:
    """Verify all three cached raw census_context inputs exist locally; fail closed if absent."""
    if isinstance(year, bool):
        raise ValueError(f"year must be an integer, got bool {year!r}.")
    if isinstance(days_before, bool) or int(days_before) < 0:
        raise ValueError(f"days_before must be a non-negative integer, got {days_before!r}.")
    if acs_end_year is not None and isinstance(acs_end_year, bool):
        raise ValueError(f"acs_end_year must be an integer, got bool {acs_end_year!r}.")
    if isinstance(sec203_year, bool):
        raise ValueError(f"sec203_year must be an integer, got bool {sec203_year!r}.")

    from census_context.cvap_county import DEFAULT_ACS5_END_YEAR
    from census_context.openfema import default_openfema_raw_path

    raw_root = Path(CENSUS_CONTEXT_RAW_DIR if raw_dir is None else raw_dir)
    manifest = load_manifest(manifest_path)
    acs_yr = int(DEFAULT_ACS5_END_YEAR if acs_end_year is None else acs_end_year)
    sec_yr = int(sec203_year)

    paths = {
        "acs5_b29001": manifest_asset_raw_path(
            f"acs5_b29001_{acs_yr}",
            raw_dir=raw_root,
            manifest_path=manifest_path,
            manifest=manifest,
            key_prefix="acs5_b29001_",
        ),
        "vra_sec203": manifest_asset_raw_path(
            f"vra_sec203_{sec_yr}",
            raw_dir=raw_root,
            manifest_path=manifest_path,
            manifest=manifest,
            key_prefix="vra_sec203_",
        ),
        "openfema": default_openfema_raw_path(int(year), int(days_before), raw_dir=raw_root),
    }
    missing = [str(path) for path in paths.values() if not path.is_file()]
    if missing:
        raise FileNotFoundError(
            "Missing cached census_context raw file(s) required for --skip-downloads: "
            f"{missing}. Run without --skip-downloads (or `just census-context`) first."
        )
    return paths


def download_manifest_asset(
    *,
    manifest_key: str,
    subdir: str,
    version_subdir: str | None = None,
    raw_dir: Path = CENSUS_CONTEXT_RAW_DIR,
    manifest_path: Path = MANIFEST_PATH,
    manifest: Mapping[str, Mapping[str, object]] | None = None,
    key_prefix: str | None = None,
    label: str = "",
    transport: httpx.BaseTransport | None = None,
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

    with build_http_client(transport=transport) as client:
        verified = download_verified_file(
            url,
            dest,
            expected_sha,
            client=client,
            label=label or manifest_key,
        )
    return verified, entry
