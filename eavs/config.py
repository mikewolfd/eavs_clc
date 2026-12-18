"""Canonical project directory paths for the EAVS pipeline."""

from __future__ import annotations

import os
from pathlib import Path

PROJ_ROOT: Path = Path(__file__).resolve().parents[1]


def resolve_data_dir(
    *,
    proj_root: Path = PROJ_ROOT,
    cwd: Path | None = None,
) -> Path:
    """Resolve writable data directory safely for repo checkouts and wheel installs."""
    env_override = os.environ.get("EAVS_DATA_DIR", "").strip()
    if env_override:
        return Path(env_override).expanduser().resolve()
    root = Path(proj_root)
    if (root / "pyproject.toml").is_file():
        return root / "data"
    return (Path.cwd() if cwd is None else Path(cwd)) / "data"


DATA_DIR: Path = resolve_data_dir()
RAW_DATA_DIR: Path = DATA_DIR / "raw"
CLEANED_DATA_DIR: Path = DATA_DIR / "cleaned"
ENRICHED_DATA_DIR: Path = DATA_DIR / "enriched"
PROCESSED_DATA_DIR: Path = DATA_DIR / "processed"
EXTERNAL_DATA_DIR: Path = DATA_DIR / "external"
