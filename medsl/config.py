"""Path configuration for the opt-in MIT MEDSL connector."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from eavs.config import (
    CLEANED_DATA_DIR,
    ENRICHED_DATA_DIR,
    EXTERNAL_DATA_DIR,
    RAW_DATA_DIR,
    DataLayout,
)
from eavs.config import (
    DATA_DIR as _DATA_DIR,
)


@dataclass(frozen=True)
class MedslPaths:
    """Canonical MIT MEDSL connector paths rooted at a single ``data_dir``."""

    raw_dir: Path
    cleaned_dir: Path
    cleaned_parquet: Path
    enriched_parquet: Path

    def raw_file(self, version: str, filename: str) -> Path:
        """Return canonical raw Dataverse file path for ``(version, filename)``."""
        return self.raw_dir / str(version) / str(filename)


def paths_for(data_dir: Path) -> MedslPaths:
    """Return canonical MIT MEDSL paths rooted under ``data_dir``."""
    layout = DataLayout.from_root(data_dir)
    cleaned_dir = layout.external_dir / "medsl"
    return MedslPaths(
        raw_dir=layout.raw_dir / "medsl",
        cleaned_dir=cleaned_dir,
        cleaned_parquet=cleaned_dir / "medsl_countypres_clean.parquet",
        enriched_parquet=layout.enriched_dir / "eavs_medsl_presidential.parquet",
    )


_DEFAULT_PATHS: MedslPaths = paths_for(_DATA_DIR)
MEDSL_RAW_DIR: Path = _DEFAULT_PATHS.raw_dir
MEDSL_CLEANED_DIR: Path = _DEFAULT_PATHS.cleaned_dir
MEDSL_CLEANED_PARQUET_PATH: Path = _DEFAULT_PATHS.cleaned_parquet
EAVS_MEDSL_PARQUET_PATH: Path = _DEFAULT_PATHS.enriched_parquet

__all__ = [
    "RAW_DATA_DIR",
    "CLEANED_DATA_DIR",
    "EXTERNAL_DATA_DIR",
    "ENRICHED_DATA_DIR",
    "MEDSL_RAW_DIR",
    "MEDSL_CLEANED_DIR",
    "MEDSL_CLEANED_PARQUET_PATH",
    "EAVS_MEDSL_PARQUET_PATH",
    "MedslPaths",
    "paths_for",
]
