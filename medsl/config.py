"""Path configuration and Parquet settings for the opt-in MIT MEDSL connector."""

from __future__ import annotations

from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

PROJ_ROOT = Path(__file__).resolve().parents[1]

DATA_DIR = PROJ_ROOT / "data"
PROJ_CLEANED_DATA_DIR = DATA_DIR / "cleaned"
PROJ_ENRICHED_DATA_DIR = DATA_DIR / "enriched"

MEDSL_RAW_DIR = DATA_DIR / "raw" / "medsl"
MEDSL_CLEANED_DIR = DATA_DIR / "external" / "medsl"
MEDSL_CLEANED_PARQUET_PATH = MEDSL_CLEANED_DIR / "medsl_countypres_clean.parquet"
EAVS_MEDSL_PARQUET_PATH = PROJ_ENRICHED_DATA_DIR / "eavs_medsl_presidential.parquet"

PARQUET_KWARGS: dict[str, object] = {
    "index": False,
    "engine": "pyarrow",
    "compression": "zstd",
    "compression_level": 3,
    "write_statistics": True,
}
