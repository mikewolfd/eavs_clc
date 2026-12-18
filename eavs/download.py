from __future__ import annotations

import argparse
from collections.abc import Callable, Sequence
from hashlib import sha256
import json
import os
from pathlib import Path
import tempfile
from urllib import parse

import httpx
from loguru import logger
import pandas as pd

from eavs.config import RAW_DATA_DIR
from eavs.io import apply_default_file_mode, file_sha256

MANIFEST_PATH = Path(__file__).parent / "assets" / "manifest.jsonl"
DEFAULT_USER_AGENT = "civictechdc-eavs-clc/1.0 (+https://github.com/civictechdc/eavs_clc)"
DEFAULT_TIMEOUT = 60.0
LATEST_TIMESERIES_VERSION = "2.0"


def url_filename(url: str) -> str:
    """Extract a safe single-segment filename from `url`'s path, failing closed if invalid."""
    path = parse.urlparse(str(url).strip()).path
    filename = path.rsplit("/", 1)[-1]
    if not filename or not filename.strip() or filename in {".", ".."} or "\\" in filename:
        raise ValueError(f"Unable to derive filename from URL {url!r}.")
    return filename


def _blocked_network_handler(request: httpx.Request) -> httpx.Response:
    raise RuntimeError(
        f"Offline mode (--skip-downloads) blocked unexpected HTTP request to {request.url}"
    )


def blocked_network_transport() -> httpx.MockTransport:
    """Return an httpx transport that fails closed if any HTTP request is attempted."""
    return httpx.MockTransport(_blocked_network_handler)


def build_http_client(transport: httpx.BaseTransport | None = None) -> httpx.Client:
    """Create a hardened HTTP client with explicit User-Agent, redirects, and timeout."""
    return httpx.Client(
        headers={"User-Agent": DEFAULT_USER_AGENT},
        follow_redirects=True,
        timeout=DEFAULT_TIMEOUT,
        transport=transport,
    )


def stream_to_file_atomic(
    url: str,
    dest: Path,
    *,
    client: httpx.Client,
    label: str = "",
    validator: Callable[[Path, str], None] | None = None,
) -> tuple[Path, str]:
    """Stream HTTP GET to a sibling temp file, hash + validate, then `os.replace` atomically."""
    target = Path(dest)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Path | None = None
    context = f" ({label})" if label else ""
    logger.info(f"Downloading {url}{context} to {target}.")
    try:
        hasher = sha256()
        with client.stream("GET", url) as resp:
            resp.raise_for_status()
            with tempfile.NamedTemporaryFile(
                dir=target.parent,
                prefix=f".{target.name}.",
                suffix=".tmp",
                delete=False,
            ) as tmp_file:
                tmp_path = Path(tmp_file.name)
                for chunk in resp.iter_bytes():
                    tmp_file.write(chunk)
                    hasher.update(chunk)
        assert tmp_path is not None
        actual_sha256 = hasher.hexdigest()
        if validator is not None:
            validator(tmp_path, actual_sha256)
        apply_default_file_mode(tmp_path)
        os.replace(tmp_path, target)
        tmp_path = None
    except BaseException:
        if tmp_path is not None:
            tmp_path.unlink(missing_ok=True)
        raise
    return target, actual_sha256


def download_verified_file(
    url: str,
    dest: Path,
    expected_sha256: str,
    *,
    client: httpx.Client | None = None,
    label: str = "",
    offline: bool = False,
) -> Path:
    """Download `url` to `dest` via a `.tmp` file (or verify offline), checking SHA-256."""
    expected = expected_sha256.strip() if isinstance(expected_sha256, str) else ""
    if not expected:
        raise ValueError(f"Missing expected_sha256 for {dest}.")

    target = Path(dest)
    if target.exists():
        logger.info(f"{target} already exists, verifying checksum.")
        actual = file_sha256(target)
        if actual.lower() != expected.lower():
            raise ValueError(
                f"Existing file checksum mismatch for {target}: "
                f"expected {expected}, got {actual}; "
                "delete the file and re-run to re-download."
            )
        return target

    if offline:
        context = f" ({label})" if label else ""
        raise FileNotFoundError(
            f"Offline mode (--skip-downloads): missing cached raw file {target}{context}."
        )

    if client is None:
        raise ValueError("HTTP client is required when offline=False.")

    def _verify_sha256(_tmp_path: Path, actual: str) -> None:
        if actual.lower() != expected.lower():
            raise ValueError(f"Checksum mismatch for {target}: expected {expected}, got {actual}.")

    verified_path, _ = stream_to_file_atomic(
        url,
        target,
        client=client,
        label=label,
        validator=_verify_sha256,
    )
    return verified_path


def load_manifest(manifest_path: Path | None = None) -> pd.DataFrame:
    target = MANIFEST_PATH if manifest_path is None else Path(manifest_path)
    records = [
        json.loads(line) for line in target.read_text(encoding="utf-8").splitlines() if line.strip()
    ]
    return pd.DataFrame(records)


def select_manifest_entries(
    df: pd.DataFrame,
    *,
    dataset: str = "timeseries",
    version: str | None = LATEST_TIMESERIES_VERSION,
) -> pd.DataFrame:
    """Select manifest rows for `dataset` and optional `version` (defaults to timeseries v2.0)."""
    mask = df["year"].astype(str) == str(dataset)
    if version is not None:
        mask &= df["version"].astype(str) == str(version)
    selected = df[mask]
    if selected.empty:
        raise ValueError(f"No manifest entries matched dataset={dataset!r}, version={version!r}.")
    return selected.reset_index(drop=True)


def download_data(
    dataset: str = "timeseries",
    *,
    version: str | None = LATEST_TIMESERIES_VERSION,
    raw_data_dir: Path | None = None,
    manifest_path: Path | None = None,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> list[Path]:
    target_root = Path(raw_data_dir) if raw_data_dir is not None else RAW_DATA_DIR
    df = select_manifest_entries(
        load_manifest(manifest_path),
        dataset=dataset,
        version=version,
    )
    downloaded: list[Path] = []
    effective_transport = blocked_network_transport() if offline else transport
    with build_http_client(transport=effective_transport) as client:
        for row in df.itertuples():
            url = str(row.url)
            filename = url_filename(url)
            dest = target_root / str(row.year) / str(row.version) / filename
            manifest_sha = getattr(row, "sha256sum", None)
            if not manifest_sha or pd.isna(manifest_sha):
                raise ValueError(f"Missing sha256sum in manifest for {row.year} v{row.version}.")
            downloaded.append(
                download_verified_file(
                    url,
                    dest,
                    str(manifest_sha),
                    client=client,
                    label=f"EAVS {row.year} v{row.version}",
                    offline=offline,
                )
            )
    logger.success(
        f"{'Offline verification' if offline else 'Data download'} complete "
        f"({len(downloaded)} file(s))."
    )
    return downloaded


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Download verified EAVS raw timeseries dataset.")
    parser.add_argument(
        "--dataset",
        default="timeseries",
        help='Manifest dataset key to download (default: "timeseries").',
    )
    parser.add_argument(
        "--version",
        default=LATEST_TIMESERIES_VERSION,
        help=f'Manifest dataset version to download (default: "{LATEST_TIMESERIES_VERSION}").',
    )
    parser.add_argument(
        "--raw-dir",
        type=Path,
        default=None,
        help=f"Root raw data directory (default: {RAW_DATA_DIR}).",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Verify cached raw file SHA-256 offline with zero HTTP requests.",
    )
    args = parser.parse_args(argv)
    download_data(
        dataset=args.dataset,
        version=args.version,
        raw_data_dir=args.raw_dir,
        offline=args.skip_downloads,
    )


if __name__ == "__main__":
    main()
