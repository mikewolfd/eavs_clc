"""Companion connectors for authenticated Census/IPUMS equity APIs."""

from __future__ import annotations

PILLAR_MODULES: tuple[str, ...] = (
    "companions.equity_api.census_mobility_bb",
    "companions.equity_api.census_s1810",
    "companions.equity_api.cps_disability",
    "companions.equity_api.ipums_crosscheck",
)

__all__ = ["PILLAR_MODULES"]
