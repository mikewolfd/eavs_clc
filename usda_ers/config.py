"""Path configuration for the USDA ERS RUCC/UIC/ERSCT connector."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from eavs.config import (
    DATA_DIR as _DATA_DIR,
)
from eavs.config import (
    EXTERNAL_DATA_DIR,
    DataLayout,
)


@dataclass(frozen=True)
class UsdaErsPaths:
    """Canonical USDA ERS connector paths rooted at a single ``data_dir``."""

    ers_dir: Path
    raw_dir: Path
    proc_dir: Path


def paths_for(data_dir: Path) -> UsdaErsPaths:
    """Return canonical USDA ERS paths rooted under ``data_dir``."""
    layout = DataLayout.from_root(data_dir)
    ers_dir = layout.external_dir / "usda_ers"
    return UsdaErsPaths(
        ers_dir=ers_dir,
        raw_dir=ers_dir / "raw",
        proc_dir=ers_dir / "processed",
    )


_DEFAULT_PATHS: UsdaErsPaths = paths_for(_DATA_DIR)
USDA_ERS_DIR: Path = _DEFAULT_PATHS.ers_dir
RAW_DATA_DIR: Path = _DEFAULT_PATHS.raw_dir
PROC_DATA_DIR: Path = _DEFAULT_PATHS.proc_dir

__all__ = [
    "EXTERNAL_DATA_DIR",
    "USDA_ERS_DIR",
    "RAW_DATA_DIR",
    "PROC_DATA_DIR",
    "UsdaErsPaths",
    "paths_for",
]
