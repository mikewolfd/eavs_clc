"""Tier-isolated election companion connectors, provenance guards, and analytical marts."""

from __future__ import annotations

from companions.common import (
    CompanionPaths,
    ConnectorTier,
    EntityGrain,
    assert_disk_headroom,
    assert_entity_grain_pii_clean,
    assert_tier_a_url_safe,
    fetch_arcgis_paginated,
    fetch_socrata_paginated,
    fetch_with_content_guard,
    load_env_key,
    normalize_county_fips,
    normalize_state_abbr,
    paths_for,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)

__all__ = [
    "CompanionPaths",
    "ConnectorTier",
    "EntityGrain",
    "assert_disk_headroom",
    "assert_entity_grain_pii_clean",
    "assert_tier_a_url_safe",
    "fetch_arcgis_paginated",
    "fetch_socrata_paginated",
    "fetch_with_content_guard",
    "load_env_key",
    "normalize_county_fips",
    "normalize_state_abbr",
    "paths_for",
    "verify_parquet_receipt",
    "write_parquet_with_receipt",
]
