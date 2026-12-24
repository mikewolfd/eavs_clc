from pathlib import Path

from loguru import logger
import pandas as pd

from eavs.download import build_http_client, download_verified_file, url_filename
from usda_ers.config import RAW_DATA_DIR

MANIFEST_PATH = Path(__file__).parent / "assets" / "manifest.json"


def load_manifest() -> pd.DataFrame:
    df = pd.read_json(MANIFEST_PATH, lines=False)
    return df


def download_data() -> None:
    with build_http_client() as client:
        for row in load_manifest().itertuples():
            version_dir = RAW_DATA_DIR / str(row.measure) / str(row.year) / str(row.version)
            download_verified_file(
                row.url, version_dir / url_filename(row.url), row.sha256sum, client=client
            )
    logger.success("Data download complete.")


if __name__ == "__main__":
    download_data()
