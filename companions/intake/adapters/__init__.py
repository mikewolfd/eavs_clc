"""Reusable format-family adapters mapping raw archives into canonical Silver tables."""

from companions.intake.adapters.enr import (
    ELECTION_RESULTS_ARROW_SCHEMA,
    ELECTION_RESULTS_COLUMNS,
    parse_az_cdn_json,
    parse_clarity_detail_xml,
    parse_enhancedvoting_json,
    reconcile_vote_type_totals,
)

__all__ = [
    "ELECTION_RESULTS_ARROW_SCHEMA",
    "ELECTION_RESULTS_COLUMNS",
    "parse_az_cdn_json",
    "parse_clarity_detail_xml",
    "parse_enhancedvoting_json",
    "reconcile_vote_type_totals",
]
