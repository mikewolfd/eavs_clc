"""Companion connectors for election administration finance and grant datasets."""

from __future__ import annotations

PILLAR_MODULES: tuple[str, ...] = (
    "companions.finance.ca_sco",
    "companions.finance.ctcl",
    "companions.finance.hava_usaspending",
    "companions.finance.mohr",
)

__all__ = ["PILLAR_MODULES"]
