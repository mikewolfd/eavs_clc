"""Opt-in zero-key substate Census 5-yr CVAP, VRA §203, and OpenFEMA v2 connectors.

Note: County-to-CD119 congressional district allocation is intentionally deferred until
vintage-matched block-level 18+ VAP weights and MCD crosswalks exist (county-level pop20
splits fail closed on WI/CT/MA municipal boundaries and omit VAP demographic skew).
"""

from __future__ import annotations

import importlib
from typing import Any

_EXPORTS: dict[str, tuple[str, str | None]] = {
    "config": ("census_context.config", None),
    "CENSUS_CONTEXT_RAW_DIR": ("census_context.config", "CENSUS_CONTEXT_RAW_DIR"),
    "COUNTY_CVAP_PARQUET_PATH": ("census_context.config", "COUNTY_CVAP_PARQUET_PATH"),
    "MANIFEST_PATH": ("census_context.config", "MANIFEST_PATH"),
    "OPENFEMA_PARQUET_PATH": ("census_context.config", "OPENFEMA_PARQUET_PATH"),
    "SEC203_PARQUET_PATH": ("census_context.config", "SEC203_PARQUET_PATH"),
    "load_manifest": ("census_context.config", "load_manifest"),
    "manifest_asset_raw_path": ("census_context.config", "manifest_asset_raw_path"),
    "ensure_cached_raw": ("census_context.pipeline", "ensure_cached_raw"),
    "run_census_context_pipeline": ("census_context.pipeline", "run_census_context_pipeline"),
    "CVAP_5YR_METHODOLOGY_NOTE": ("census_context.cvap_county", "CVAP_5YR_METHODOLOGY_NOTE"),
    "build_county_cvap_5yr": ("census_context.cvap_county", "build_county_cvap_5yr"),
    "download_acs5_b29001": ("census_context.cvap_county", "download_acs5_b29001"),
    "join_county_cvap_to_eavs": ("census_context.cvap_county", "join_county_cvap_to_eavs"),
    "parse_acs5_county_b29001": ("census_context.cvap_county", "parse_acs5_county_b29001"),
    "DEFAULT_PRE_ELECTION_DAYS": ("census_context.openfema", "DEFAULT_PRE_ELECTION_DAYS"),
    "default_openfema_raw_path": ("census_context.openfema", "default_openfema_raw_path"),
    "fetch_openfema_disasters": ("census_context.openfema", "fetch_openfema_disasters"),
    "fetch_pre_election_disasters": ("census_context.openfema", "fetch_pre_election_disasters"),
    "join_openfema_to_eavs": ("census_context.openfema", "join_openfema_to_eavs"),
    "pre_election_window": ("census_context.openfema", "pre_election_window"),
    "MI_SEC203_MCD_TO_COUNTY": ("census_context.sec203", "MI_SEC203_MCD_TO_COUNTY"),
    "SEC203_COVERAGE_LEVELS": ("census_context.sec203", "SEC203_COVERAGE_LEVELS"),
    "build_sec203_table": ("census_context.sec203", "build_sec203_table"),
    "download_sec203_zip": ("census_context.sec203", "download_sec203_zip"),
    "join_sec203_to_eavs": ("census_context.sec203", "join_sec203_to_eavs"),
    "parse_sec203_zip": ("census_context.sec203", "parse_sec203_zip"),
}

__all__ = sorted(_EXPORTS)


def __getattr__(name: str) -> Any:
    if name not in _EXPORTS:
        raise AttributeError(f"module 'census_context' has no attribute {name!r}")
    mod_name, attr_name = _EXPORTS[name]
    mod = importlib.import_module(mod_name)
    return mod if attr_name is None else getattr(mod, attr_name)
