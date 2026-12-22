from __future__ import annotations

import argparse
from collections.abc import Sequence
import json
from pathlib import Path

import httpx
from loguru import logger
import pandas as pd

from eavs.download import (
    blocked_network_transport,
    build_http_client,
    download_verified_file,
    url_filename,
)
from usda_ers.config import RAW_DATA_DIR

MANIFEST_PATH = Path(__file__).parent / "assets" / "manifest.json"


def load_manifest(manifest_path: Path | None = None) -> pd.DataFrame:
    target = MANIFEST_PATH if manifest_path is None else Path(manifest_path)
    records = json.loads(target.read_text(encoding="utf-8"))
    return pd.DataFrame(records)


def download_data(
    *,
    measure: str | None = None,
    raw_data_dir: Path | None = None,
    manifest_path: Path | None = None,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> list[Path]:
    target_root = Path(raw_data_dir) if raw_data_dir is not None else RAW_DATA_DIR
    df = load_manifest(manifest_path)
    if measure is not None:
        df = df[df["measure"].astype(str).str.upper() == measure.upper()]
        if df.empty:
            raise ValueError(f"No USDA ERS manifest entries matched measure={measure!r}.")

    downloaded: list[Path] = []
    effective_transport = blocked_network_transport() if offline else transport
    with build_http_client(transport=effective_transport) as client:
        for row in df.itertuples():
            url = str(row.url)
            filename = url_filename(url)
            dest = target_root / str(row.measure) / str(row.year) / str(row.version) / filename
            manifest_sha = getattr(row, "sha256sum", None)
            if not manifest_sha or pd.isna(manifest_sha):
                raise ValueError(
                    f"Missing sha256sum in manifest for {row.measure} {row.year} v{row.version}."
                )
            downloaded.append(
                download_verified_file(
                    url,
                    dest,
                    str(manifest_sha),
                    client=client,
                    label=f"USDA-ERS {row.measure} {row.year} v{row.version}",
                    offline=offline,
                )
            )
    logger.success(
        f"USDA-ERS {'offline verification' if offline else 'data download'} complete "
        f"({len(downloaded)} file(s))."
    )
    return downloaded


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Download verified USDA ERS raw datasets.")
    parser.add_argument(
        "--measure",
        default=None,
        help="Optional measure filter (RUCC, UIC, or ERSCT). Downloads all measures by default.",
    )
    parser.add_argument(
        "--raw-dir",
        type=Path,
        default=None,
        help=f"Root raw directory for USDA ERS downloads (default: {RAW_DATA_DIR}).",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Verify cached raw file SHA-256 offline with zero HTTP requests.",
    )
    args = parser.parse_args(argv)
    download_data(measure=args.measure, raw_data_dir=args.raw_dir, offline=args.skip_downloads)


if __name__ == "__main__":
    main()
