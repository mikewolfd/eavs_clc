"""Canonical project directory paths for the EAVS pipeline."""

from __future__ import annotations

from dataclasses import dataclass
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


@dataclass(frozen=True)
class DataLayout:
    """Canonical core EAVS directory and artifact paths rooted at a single ``data_dir``."""

    data_dir: Path
    raw_dir: Path
    cleaned_dir: Path
    enriched_dir: Path
    processed_dir: Path
    external_dir: Path
    timeseries_parquet: Path
    geo_bridge_parquet: Path
    policy_survey_parquet: Path
    state_cvap_raw_dir: Path
    state_cvap_parquet: Path
    state_rates_parquet: Path
    tableau_dir: Path
    modules_dir: Path
    build_manifest_json: Path

    @classmethod
    def from_root(cls, data_dir: Path) -> DataLayout:
        """Build a canonical :class:`DataLayout` rooted at ``Path(data_dir).resolve()``."""
        root = Path(data_dir).resolve()
        raw_dir = root / "raw"
        cleaned_dir = root / "cleaned"
        enriched_dir = root / "enriched"
        processed_dir = root / "processed"
        external_dir = root / "external"
        return cls(
            data_dir=root,
            raw_dir=raw_dir,
            cleaned_dir=cleaned_dir,
            enriched_dir=enriched_dir,
            processed_dir=processed_dir,
            external_dir=external_dir,
            timeseries_parquet=cleaned_dir / "timeseries.parquet",
            geo_bridge_parquet=cleaned_dir / "eavs_geo_bridge.parquet",
            policy_survey_parquet=cleaned_dir / "policy_survey.parquet",
            state_cvap_raw_dir=raw_dir / "census_cvap",
            state_cvap_parquet=external_dir / "state_cvap_1yr.parquet",
            state_rates_parquet=processed_dir / "state_rates.parquet",
            tableau_dir=processed_dir / "tableau",
            modules_dir=processed_dir / "modules",
            build_manifest_json=processed_dir / "build_manifest.json",
        )


_DEFAULT_LAYOUT: DataLayout = DataLayout.from_root(resolve_data_dir())
DATA_DIR: Path = _DEFAULT_LAYOUT.data_dir
RAW_DATA_DIR: Path = _DEFAULT_LAYOUT.raw_dir
CLEANED_DATA_DIR: Path = _DEFAULT_LAYOUT.cleaned_dir
ENRICHED_DATA_DIR: Path = _DEFAULT_LAYOUT.enriched_dir
PROCESSED_DATA_DIR: Path = _DEFAULT_LAYOUT.processed_dir
EXTERNAL_DATA_DIR: Path = _DEFAULT_LAYOUT.external_dir
