"""Companion connectors for election administration finance and grant datasets."""

from __future__ import annotations

PILLAR_MODULES: tuple[str, ...] = (
    "companions.finance.alfin_state_api",
    "companions.finance.alfin_units",
    "companions.finance.budget_harmonizer",
    "companions.finance.ca_sco",
    "companions.finance.ctcl",
    "companions.finance.hava_usaspending",
    "companions.finance.mohr",
    "companions.finance.state_comptrollers",
    "companions.finance.vendor_checkbooks",
)

__all__ = ["PILLAR_MODULES"]
