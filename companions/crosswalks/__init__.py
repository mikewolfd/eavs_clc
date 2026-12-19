"""Companion connectors for geographic crosswalks and Manski bounds."""

from __future__ import annotations

PILLAR_MODULES: tuple[str, ...] = (
    "companions.crosswalks.cd_sld_manski",
    "companions.crosswalks.das_bluedown_crosswalk",
    "companions.crosswalks.hud_zip",
    "companions.crosswalks.precinct_block_spine",
    "companions.crosswalks.rdh_precinct_expansion",
)

__all__ = ["PILLAR_MODULES"]
