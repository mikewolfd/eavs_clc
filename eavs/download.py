from __future__ import annotations

import argparse
from collections.abc import Sequence
from hashlib import sha256
import json
from pathlib import Path
from urllib import parse

import httpx
from loguru import logger
import pandas as pd

from eavs.config import RAW_DATA_DIR

MANIFEST_PATH = Path(__file__).parent / "assets" / "manifest.jsonl"
DEFAULT_USER_AGENT = "civictechdc-eavs-clc/1.0 (+https://github.com/civictechdc/eavs_clc)"
DEFAULT_TIMEOUT = 60.0
LATEST_TIMESERIES_VERSION = "2.0"


def build_http_client(transport: httpx.BaseTransport | None = None) -> httpx.Client:
    """Create a hardened HTTP client with explicit User-Agent, redirects, and timeout."""
    return httpx.Client(
        headers={"User-Agent": DEFAULT_USER_AGENT},
        follow_redirects=True,
        timeout=DEFAULT_TIMEOUT,
        transport=transport,
    )


def _file_sha256(path: Path) -> str:
    hasher = sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65_536), b""):
            hasher.update(chunk)
    return hasher.hexdigest()


def download_verified_file(
    url: str,
    dest: Path,
    expected_sha256: str,
    *,
    client: httpx.Client,
    label: str = "",
) -> Path:
    """Download `url` to `dest` via a `.tmp` file, verifying SHA-256 fail-closed."""
    expected = expected_sha256.strip() if isinstance(expected_sha256, str) else ""
    if not expected:
        raise ValueError(f"Missing expected_sha256 for {dest}.")

    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.exists():
        logger.info(f"{dest} already exists, verifying checksum.")
        actual = _file_sha256(dest)
        if actual.lower() != expected.lower():
            raise ValueError(
                f"Existing file checksum mismatch for {dest}: "
                f"expected {expected}, got {actual}; "
                "delete the file and re-run to re-download."
            )
        return dest

    tmp_path = dest.with_suffix(f"{dest.suffix}.tmp")
    context = f" ({label})" if label else ""
    logger.info(f"Downloading {url}{context} to {dest}.")
    try:
        hasher = sha256()
        with client.stream("GET", url) as resp:
            resp.raise_for_status()
            with tmp_path.open("wb") as out_f:
                for chunk in resp.iter_bytes():
                    out_f.write(chunk)
                    hasher.update(chunk)
        actual = hasher.hexdigest()
        if actual.lower() != expected.lower():
            raise ValueError(f"Checksum mismatch for {dest}: expected {expected}, got {actual}.")
        tmp_path.replace(dest)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise
    return dest


def load_manifest(manifest_path: Path = MANIFEST_PATH) -> pd.DataFrame:
    records = [
        json.loads(line)
        for line in Path(manifest_path).read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    return pd.DataFrame(records)


def select_manifest_entries(
    df: pd.DataFrame,
    *,
    dataset: str = "timeseries",
    download_all: bool = False,
) -> pd.DataFrame:
    """Select manifest rows for `--dataset` (defaults to latest timeseries v2.0)."""
    if download_all or dataset == "all":
        return df.reset_index(drop=True)

    years = df["year"].astype(str)
    versions = df["version"].astype(str)
    if dataset == "timeseries":
        selected = df[(years == "timeseries") & (versions == LATEST_TIMESERIES_VERSION)]
    else:
        selected = df[years == str(dataset)]

    if selected.empty:
        raise ValueError(f"No manifest entries matched dataset={dataset!r}.")
    return selected.reset_index(drop=True)


def download_data(
    dataset: str = "timeseries",
    *,
    download_all: bool = False,
    raw_data_dir: Path | None = None,
    manifest_path: Path = MANIFEST_PATH,
    transport: httpx.BaseTransport | None = None,
) -> list[Path]:
    target_root = Path(raw_data_dir) if raw_data_dir is not None else RAW_DATA_DIR
    df = select_manifest_entries(
        load_manifest(manifest_path), dataset=dataset, download_all=download_all
    )
    downloaded: list[Path] = []
    with build_http_client(transport=transport) as client:
        for row in df.itertuples():
            url = str(row.url)
            filename = parse.urlparse(url).path.split("/")[-1]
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
                )
            )
    logger.success(f"Data download complete ({len(downloaded)} file(s)).")
    return downloaded


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Download verified EAVS raw datasets.")
    parser.add_argument(
        "--dataset",
        default="timeseries",
        help='Dataset to download: "timeseries" (latest v2.0, default), "all", or a year.',
    )
    parser.add_argument(
        "--all",
        dest="download_all",
        action="store_true",
        help="Download every entry in the manifest (legacy years + all timeseries versions).",
    )
    args = parser.parse_args(argv)
    download_data(dataset=args.dataset, download_all=args.download_all)


if __name__ == "__main__":
    main()
