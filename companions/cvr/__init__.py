"""Companion connectors for Open Cast Vote Record (CVR) ballot forensics."""

from __future__ import annotations

PILLAR_MODULES: tuple[str, ...] = (
    "companions.cvr.stream_ak",
    "companions.cvr.stream_clark_nv",
    "companions.cvr.stream_ga",
    "companions.cvr.stream_kuriwaki",
    "companions.cvr.stream_nyc",
)

__all__ = ["PILLAR_MODULES"]
