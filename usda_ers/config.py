"""Path configuration for the USDA ERS RUCC/UIC/ERSCT connector."""

from __future__ import annotations

from pathlib import Path

from eavs.config import (
    CLEANED_DATA_DIR,
    DATA_DIR,
    ENRICHED_DATA_DIR,
    EXTERNAL_DATA_DIR,
    PROJ_ROOT,
)
from eavs.config import RAW_DATA_DIR as PROJ_RAW_DATA_DIR

PROJ_CLEANED_DATA_DIR: Path = CLEANED_DATA_DIR
PROJ_ENRICHED_DATA_DIR: Path = ENRICHED_DATA_DIR

# Module data directory for USDA ERS
USDA_ERS_DIR: Path = EXTERNAL_DATA_DIR / "usda_ers"
MOD_DATA_DIR: Path = USDA_ERS_DIR
RAW_DATA_DIR: Path = USDA_ERS_DIR / "raw"
PROC_DATA_DIR: Path = USDA_ERS_DIR / "processed"

__all__ = [
    "PROJ_ROOT",
    "DATA_DIR",
    "PROJ_RAW_DATA_DIR",
    "CLEANED_DATA_DIR",
    "EXTERNAL_DATA_DIR",
    "ENRICHED_DATA_DIR",
    "PROJ_CLEANED_DATA_DIR",
    "PROJ_ENRICHED_DATA_DIR",
    "USDA_ERS_DIR",
    "MOD_DATA_DIR",
    "RAW_DATA_DIR",
    "PROC_DATA_DIR",
]
