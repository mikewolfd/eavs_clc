from __future__ import annotations

import argparse
from collections.abc import Sequence
import json
from pathlib import Path
from urllib import parse

import httpx
from loguru import logger
import pandas as pd

from eavs.download import build_http_client, download_verified_file
from usda_ers.config import RAW_DATA_DIR

MANIFEST_PATH = Path(__file__).parent / "assets" / "manifest.json"


def load_manifest(manifest_path: Path = MANIFEST_PATH) -> pd.DataFrame:
    records = json.loads(Path(manifest_path).read_text(encoding="utf-8"))
    return pd.DataFrame(records)


def download_data(
    *,
    measure: str | None = None,
    raw_data_dir: Path | None = None,
    manifest_path: Path = MANIFEST_PATH,
    transport: httpx.BaseTransport | None = None,
) -> list[Path]:
    target_root = Path(raw_data_dir) if raw_data_dir is not None else RAW_DATA_DIR
    df = load_manifest(manifest_path)
    if measure is not None:
        df = df[df["measure"].astype(str).str.upper() == measure.upper()]
        if df.empty:
            raise ValueError(f"No USDA ERS manifest entries matched measure={measure!r}.")

    downloaded: list[Path] = []
    with build_http_client(transport=transport) as client:
        for row in df.itertuples():
            url = str(row.url)
            filename = parse.urlparse(url).path.split("/")[-1]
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
                )
            )
    logger.success(f"USDA-ERS data download complete ({len(downloaded)} file(s)).")
    return downloaded


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Download verified USDA ERS raw datasets.")
    parser.add_argument(
        "--measure",
        default=None,
        help="Optional measure filter (RUCC, UIC, or ERSCT). Downloads all measures by default.",
    )
    args = parser.parse_args(argv)
    download_data(measure=args.measure)


if __name__ == "__main__":
    main()
