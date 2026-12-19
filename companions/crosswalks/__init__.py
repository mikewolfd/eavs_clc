"""Companion connectors for geographic crosswalks and Manski bounds."""

from __future__ import annotations

PILLAR_MODULES: tuple[str, ...] = (
    "companions.crosswalks.cd_sld_manski",
    "companions.crosswalks.hud_zip",
    "companions.crosswalks.precinct_block_spine",
)

__all__ = ["PILLAR_MODULES"]
