"""Companion connectors for state election policy indices and legislation."""

from __future__ import annotations

PILLAR_MODULES: tuple[str, ...] = (
    "companions.policy.covi",
    "companions.policy.jloffredo",
    "companions.policy.law_in_force",
    "companions.policy.legiscan",
    "companions.policy.map_scores",
    "companions.policy.openstates",
    "companions.policy.sdi",
)

__all__ = ["PILLAR_MODULES"]
