"""Configuration constants and paths for the Verified Voting Verifier connector."""

from __future__ import annotations

from pathlib import Path

from dotenv import load_dotenv

# Load environment variables from .env file if present.
load_dotenv()

PROJ_ROOT: Path = Path(__file__).resolve().parents[1]

DATA_DIR: Path = PROJ_ROOT / "data"
RAW_DATA_DIR: Path = DATA_DIR / "raw"
CLEANED_DATA_DIR: Path = DATA_DIR / "cleaned"
ENRICHED_DATA_DIR: Path = DATA_DIR / "enriched"

VV_RAW_DIR: Path = RAW_DATA_DIR / "verified_voting"
VV_CLEANED_DIR: Path = CLEANED_DATA_DIR

PARQUET_KWARGS: dict[str, object] = {
    "index": False,
    "engine": "pyarrow",
    "compression": "zstd",
    "compression_level": 3,
    "write_statistics": True,
}
