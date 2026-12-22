"""Companion connectors for public equity, disability, tribal, and churn datasets."""

from __future__ import annotations

PILLAR_MODULES: tuple[str, ...] = (
    "companions.equity_public.acs_b18101",
    "companions.equity_public.bls_laus",
    "companions.equity_public.cdc_svi",
    "companions.equity_public.expected_churn",
    "companions.equity_public.pdb_county",
    "companions.equity_public.tribal_aiannh",
)

__all__ = ["PILLAR_MODULES"]
