"""Companion connectors for election governance, workforce, and ideology datasets."""

from __future__ import annotations

PILLAR_MODULES: tuple[str, ...] = (
    "companions.governance.bpc",
    "companions.governance.ferrer",
    "companions.governance.hall_vbm",
    "companions.governance.lde",
    "companions.governance.voteview",
)

__all__ = ["PILLAR_MODULES"]
