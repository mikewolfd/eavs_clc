"""Companion connectors for weather shocks, polling places, and USPS Election Mail."""

from __future__ import annotations

PILLAR_MODULES: tuple[str, ...] = (
    "companions.shocks_polls.noaa_storms",
    "companions.shocks_polls.polling_registry_30",
    "companions.shocks_polls.publici_polling",
    "companions.shocks_polls.tenex_electionlink",
    "companions.shocks_polls.wait_calibration_archives",
    "companions.shocks_polls.wait_times_ingest",
    "companions.shocks_polls.wait_times_mrp_ingest",
)

__all__ = ["PILLAR_MODULES"]
