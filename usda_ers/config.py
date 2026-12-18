"""Path configuration for the USDA ERS RUCC/UIC/ERSCT connector."""

from __future__ import annotations

from pathlib import Path

from eavs.config import (
    CLEANED_DATA_DIR,
    ENRICHED_DATA_DIR,
    EXTERNAL_DATA_DIR,
)

# Module data directory for USDA ERS
USDA_ERS_DIR: Path = EXTERNAL_DATA_DIR / "usda_ers"
RAW_DATA_DIR: Path = USDA_ERS_DIR / "raw"
PROC_DATA_DIR: Path = USDA_ERS_DIR / "processed"

__all__ = [
    "CLEANED_DATA_DIR",
    "ENRICHED_DATA_DIR",
    "EXTERNAL_DATA_DIR",
    "USDA_ERS_DIR",
    "RAW_DATA_DIR",
    "PROC_DATA_DIR",
]
