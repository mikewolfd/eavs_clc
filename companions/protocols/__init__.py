"""Companion connectors for standardized election-results & redistricting protocols."""

from __future__ import annotations

PILLAR_MODULES: tuple[str, ...] = (
    "companions.protocols.civera",
    "companions.protocols.clarity",
    "companions.protocols.enhanced_voting",
    "companions.protocols.rdh_api",
    "companions.protocols.tx_tlc_ckan",
)

__all__ = ["PILLAR_MODULES"]
