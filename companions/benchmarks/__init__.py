"""Companion connectors for turnout benchmarks and voter experience surveys."""

from __future__ import annotations

PILLAR_MODULES: tuple[str, ...] = (
    "companions.benchmarks.survey_ces_stream",
    "companions.benchmarks.survey_spae_hud",
    "companions.benchmarks.turnout_fec",
    "companions.benchmarks.turnout_medsl_state",
    "companions.benchmarks.turnout_mit_epi",
    "companions.benchmarks.turnout_uf_vep",
)

__all__ = ["PILLAR_MODULES"]
