"""Configuration paths for the Verified Voting Verifier connector."""

from __future__ import annotations

from pathlib import Path

from eavs.config import (
    CLEANED_DATA_DIR,
    ENRICHED_DATA_DIR,
    EXTERNAL_DATA_DIR,
    RAW_DATA_DIR,
)

VV_RAW_DIR: Path = RAW_DATA_DIR / "verified_voting"
VV_CLEANED_DIR: Path = EXTERNAL_DATA_DIR / "verified_voting"


def verifier_parquet_path(year: int) -> Path:
    """Return canonical cleaned Verifier Parquet path under `data/external/verified_voting/`."""
    return VV_CLEANED_DIR / f"verified_voting_{int(year)}.parquet"


def dre_audit_paths(year: int, *, out_dir: Path = ENRICHED_DATA_DIR) -> tuple[Path, Path]:
    """Return year-scoped `(jurisdiction_path, state_path)` for DRE cross-audit Parquets."""
    target_dir = Path(out_dir)
    year_int = int(year)
    return (
        target_dir / f"verified_voting_dre_audit_{year_int}_jurisdiction.parquet",
        target_dir / f"verified_voting_dre_audit_{year_int}_state.parquet",
    )


__all__ = [
    "CLEANED_DATA_DIR",
    "ENRICHED_DATA_DIR",
    "EXTERNAL_DATA_DIR",
    "RAW_DATA_DIR",
    "VV_RAW_DIR",
    "VV_CLEANED_DIR",
    "verifier_parquet_path",
    "dre_audit_paths",
]
