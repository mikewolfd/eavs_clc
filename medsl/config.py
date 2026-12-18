"""Path configuration for the opt-in MIT MEDSL connector."""

from __future__ import annotations

from pathlib import Path

from eavs.config import (
    CLEANED_DATA_DIR,
    ENRICHED_DATA_DIR,
    EXTERNAL_DATA_DIR,
    RAW_DATA_DIR,
)

MEDSL_RAW_DIR: Path = RAW_DATA_DIR / "medsl"
MEDSL_CLEANED_DIR: Path = EXTERNAL_DATA_DIR / "medsl"
MEDSL_CLEANED_PARQUET_PATH: Path = MEDSL_CLEANED_DIR / "medsl_countypres_clean.parquet"
EAVS_MEDSL_PARQUET_PATH: Path = ENRICHED_DATA_DIR / "eavs_medsl_presidential.parquet"

__all__ = [
    "RAW_DATA_DIR",
    "CLEANED_DATA_DIR",
    "EXTERNAL_DATA_DIR",
    "ENRICHED_DATA_DIR",
    "MEDSL_RAW_DIR",
    "MEDSL_CLEANED_DIR",
    "MEDSL_CLEANED_PARQUET_PATH",
    "EAVS_MEDSL_PARQUET_PATH",
]
