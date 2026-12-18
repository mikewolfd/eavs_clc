"""Configuration paths for the Verified Voting Verifier connector."""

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
class VerifiedVotingPaths:
    """Canonical Verified Voting connector paths rooted at a single ``data_dir``."""

    raw_dir: Path
    cleaned_dir: Path
    enriched_dir: Path

    def raw_zip(self, year: int) -> Path:
        """Return canonical raw Verifier ZIP path for ``year``."""
        year_int = int(year)
        return self.raw_dir / str(year_int) / f"verifier_{year_int}.zip"

    def verifier_parquet(self, year: int) -> Path:
        """Return canonical cleaned Verifier Parquet path for ``year``."""
        return self.cleaned_dir / f"verified_voting_{int(year)}.parquet"

    def dre_audit_paths(self, year: int) -> tuple[Path, Path]:
        """Return year-scoped ``(jurisdiction_path, state_path)`` under ``enriched_dir``."""
        return dre_audit_paths(year, out_dir=self.enriched_dir)


def paths_for(data_dir: Path) -> VerifiedVotingPaths:
    """Return canonical Verified Voting paths rooted under ``data_dir``."""
    layout = DataLayout.from_root(data_dir)
    return VerifiedVotingPaths(
        raw_dir=layout.raw_dir / "verified_voting",
        cleaned_dir=layout.external_dir / "verified_voting",
        enriched_dir=layout.enriched_dir,
    )


_DEFAULT_PATHS: VerifiedVotingPaths = paths_for(_DATA_DIR)
VV_RAW_DIR: Path = _DEFAULT_PATHS.raw_dir
VV_CLEANED_DIR: Path = _DEFAULT_PATHS.cleaned_dir


def verifier_parquet_path(year: int) -> Path:
    """Return canonical cleaned Verifier Parquet path under `data/external/verified_voting/`."""
    return _DEFAULT_PATHS.verifier_parquet(year)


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
    "VerifiedVotingPaths",
    "paths_for",
    "verifier_parquet_path",
    "dre_audit_paths",
]
