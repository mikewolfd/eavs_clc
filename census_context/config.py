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
from eavs.fips import (
    STATE_ABBR_TO_FIPS as STATE_ABBR_TO_FIPS,
)
from eavs.fips import (
    STATE_FIPS_TO_ABBR as STATE_FIPS_TO_ABBR,
)
from eavs.geo_bridge import align_eavs_geo_bridge as align_eavs_geo_bridge
from eavs.io import (
    PARQUET_KWARGS as PARQUET_KWARGS,
)
from eavs.io import (
    apply_arrow_schema as apply_arrow_schema,
)
from eavs.io import (
    clean_opt_str as clean_opt_str,
)
from eavs.io import (
    clean_opt_str_scalar as clean_opt_str_scalar,
)
from eavs.io import (
    write_parquet_atomic as write_parquet_atomic,
)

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
    loaded = load_manifest(manifest_path) if manifest is None else manifest
    if manifest_key not in loaded:
        available = sorted(k for k in loaded if key_prefix is None or str(k).startswith(key_prefix))
        raise ValueError(
            f"Manifest key {manifest_key!r} not found in {manifest_path}; available: {available}."
        )
    entry = loaded[manifest_key]
    url = str(entry["url"])
    expected_sha = str(entry.get("sha256sum") or "")
    filename = parse.urlparse(url).path.split("/")[-1]
    if not filename:
        raise ValueError(f"Unable to derive filename from manifest URL {url!r}.")

    dest_dir = Path(raw_dir) / subdir
    if version_subdir is not None:
        dest_dir = dest_dir / version_subdir
    dest = dest_dir / filename

    with build_http_client(transport=transport) as client:
        verified = download_verified_file(
            url,
            dest,
            expected_sha,
            client=client,
            label=label or manifest_key,
        )
    return verified, entry
