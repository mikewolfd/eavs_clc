"""Companion connectors for federal EAC, Federal Register, and FVAP datasets."""

from __future__ import annotations

PILLAR_MODULES: tuple[str, ...] = (
    "companions.federal.eac_jsonapi",
    "companions.federal.fedreg",
    "companions.federal.fvap_xml",
)

__all__ = ["PILLAR_MODULES"]
