"""Companion connectors for Voting Rights Act and election-law litigation."""

from __future__ import annotations

PILLAR_MODULES: tuple[str, ...] = (
    "companions.litigation.courtlistener",
    "companions.litigation.purcell_shadow_docket",
    "companions.litigation.umich_vra",
)

__all__ = ["PILLAR_MODULES"]
