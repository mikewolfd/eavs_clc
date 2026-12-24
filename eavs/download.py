from __future__ import annotations

from hashlib import sha256
from pathlib import Path
from urllib import parse

import httpx
from loguru import logger
import pandas as pd

from eavs.config import RAW_DATA_DIR
from eavs.io import file_sha256, make_temp_sibling, replace_file

MANIFEST_PATH = Path(__file__).parent / "assets" / "manifest.jsonl"
USER_AGENT = "civictechdc-eavs-clc/1.0 (+https://github.com/civictechdc/eavs_clc)"
TIMEOUT_SECONDS = 60.0


def build_http_client(transport: httpx.BaseTransport | None = None) -> httpx.Client:
    """HTTP client that follows redirects and says which project is asking."""
    return httpx.Client(
        headers={"User-Agent": USER_AGENT},
        follow_redirects=True,
        timeout=TIMEOUT_SECONDS,
        transport=transport,
    )


def url_filename(url: str) -> str:
    """Return the file name in a URL, without its query string."""
    filename = parse.urlparse(url).path.rsplit("/", 1)[-1].strip()
    if not filename or filename in {".", ".."} or "\\" in filename:
        raise ValueError(f"No file name in URL {url!r}.")
    return filename


def download_verified_file(
    url: str, dest: Path, expected_sha256: str, *, client: httpx.Client
) -> Path:
    """Download `url` to `dest`, which only appears once its SHA-256 is right.

    A file already at `dest` is checked instead of downloaded. A wrong one stops the run
    and is left in place, because it may be a newer version someone put there on purpose.
    """
    if not isinstance(expected_sha256, str) or not expected_sha256.strip():
        raise ValueError(f"No sha256sum in the manifest for {url}.")
    expected = expected_sha256.strip().lower()

    if dest.exists():
        actual = file_sha256(dest)
        if actual != expected:
            raise ValueError(
                f"Checksum mismatch for existing file {dest}: expected {expected}, got {actual}. "
                "Delete the file and run again to download it."
            )
        logger.info(f"{dest} already exists and its checksum is right, skipping download.")
        return dest

    logger.info(f"Downloading {url} to {dest}.")
    tmp_path = make_temp_sibling(dest)
    try:
        hasher = sha256()
        with client.stream("GET", url) as response, tmp_path.open("wb") as handle:
            response.raise_for_status()
            for chunk in response.iter_bytes():
                handle.write(chunk)
                hasher.update(chunk)
        if hasher.hexdigest() != expected:
            raise ValueError(
                f"Checksum mismatch for {url}: expected {expected}, got {hasher.hexdigest()}."
            )
        replace_file(tmp_path, dest)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise
    return dest


def load_manifest() -> pd.DataFrame:
    df = pd.read_json(MANIFEST_PATH, lines=True, dtype={"version": str})
    return df


def download_data() -> None:
    with build_http_client() as client:
        for row in load_manifest().itertuples():
            dest = RAW_DATA_DIR / str(row.year) / row.version / url_filename(row.url)
            download_verified_file(row.url, dest, row.sha256sum, client=client)
    logger.success("Data download complete.")


if __name__ == "__main__":
    download_data()
