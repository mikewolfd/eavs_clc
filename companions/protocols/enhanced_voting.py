"""Reusable Enhanced Voting JSON, CSV, and XLSX protocol engine (Tier A).

Covers five state election-night-reporting (ENR) deployments on the Enhanced Voting
platform using zero API keys and strictly pinned runtime dependencies:

- **AZ** (``2026``): Full JSON export blob
  (``https://app.enhancedvoting.com/cdn/results/Arizona/export-110326GeneralElection.json``)
  including nested ``localResults[].ballotItems[].ballotOptions[].precinctResults[]`` with
  5 mode splits (``Election Day``, ``Early Voting``, ``Provisional``,
  ``Early A.R.S. 16-579``, ``Late Early*``).
- **RI** (``2026``): Public API election summary + ``/ballot-items`` (453 items with
  ``countGroups`` mode resolution and ``underVoteCount``/``overVoteCount``) plus optional
  ES&S 2-row wide CSV parser (``Gen26_EXPORT.CSV``).
- **UT** (``2026``): Public API election summary + ``/ballot-items`` PLUS discovery and
  ``calamine`` parsing of all 29 county ``Canvass - Standardized Statistics (.xlsx)`` and
  ``Public Cast Vote Record`` (``.xlsx``) workbooks served under
  ``/cdn/results/{jurisdictionId}/{blobName}``.
- **VA** (``2026``): Public API summary + ``/stats`` (daily absentee, provisional, and
  curbside turnouts across 133 localities) + ``/vr`` (active/inactive/total registration).
- **WA** (``2026`` JSON + ``2024`` CSV): Public API summary + ``/stats`` + ``/vr`` (39
  counties) plus 2024G precinct CSV (``20241105_allstateprecincts.csv``) with mandatory
  filtering of synthetic summary sentinel rows (``PrecinctCode != '-1'``) so statewide and
  county totals never double-count.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
import csv
from dataclasses import dataclass
import json
from pathlib import Path
import re
from typing import Any, Literal
from urllib import parse

import httpx
from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa

from companions.common import (
    ConnectorTier,
    EntityGrain,
    assert_tier_a_url_safe,
    fetch_with_content_guard,
    normalize_state_abbr,
    paths_for,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from companions.state_admin._helpers import (
    build_state_admin_spec,
    detect_text_encoding,
    load_eavs_county_lookup,
    normalize_county_name,
    parse_int_or_redacted,
    read_excel_calamine,
)
from eavs.download import blocked_network_transport, build_http_client
from eavs.io import apply_arrow_schema, clean_opt_str_scalar, file_sha256

CONNECTOR_NAME: str = "protocols_enhanced_voting"
CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "protocols/enhanced_voting"

DEFAULT_TIMEOUT: float = 60.0

UTReportKind = Literal["canvass_stats", "public_cvr"]


@dataclass(frozen=True)
class EnhancedVotingTarget:
    """Configuration descriptor for one Enhanced Voting state/cycle endpoint bundle."""

    key: str
    state_abbr: str
    year: int
    election_id: str
    summary_url: str | None = None
    ballot_items_url: str | None = None
    stats_url: str | None = None
    vr_url: str | None = None
    export_json_url: str | None = None
    precinct_csv_url: str | None = None
    cdn_base_url: str | None = None


ENHANCED_VOTING_TARGETS: dict[str, EnhancedVotingTarget] = {
    "az_2026": EnhancedVotingTarget(
        key="az_2026",
        state_abbr="AZ",
        year=2026,
        election_id="110326GeneralElection",
        export_json_url=(
            "https://app.enhancedvoting.com/cdn/results/Arizona/export-110326GeneralElection.json"
        ),
        cdn_base_url="https://app.enhancedvoting.com/cdn/results",
    ),
    "ri_2026": EnhancedVotingTarget(
        key="ri_2026",
        state_abbr="RI",
        year=2026,
        election_id="2026StatewideGeneralElection",
        summary_url=(
            "https://electionresults.ri.gov/results/public/api/elections/"
            "rhodeisland/2026StatewideGeneralElection"
        ),
        ballot_items_url=(
            "https://electionresults.ri.gov/results/public/api/elections/"
            "rhodeisland/2026StatewideGeneralElection/ballot-items"
        ),
        cdn_base_url="https://electionresults.ri.gov/cdn/results",
    ),
    "ut_2026": EnhancedVotingTarget(
        key="ut_2026",
        state_abbr="UT",
        year=2026,
        election_id="General11032026",
        summary_url=(
            "https://electionresults.utah.gov/results/public/api/elections/Utah/General11032026"
        ),
        ballot_items_url=(
            "https://electionresults.utah.gov/results/public/api/elections/"
            "Utah/General11032026/ballot-items"
        ),
        cdn_base_url="https://electionresults.utah.gov/cdn/results",
    ),
    "va_2026": EnhancedVotingTarget(
        key="va_2026",
        state_abbr="VA",
        year=2026,
        election_id="2026-November-General",
        summary_url=(
            "https://enr.elections.virginia.gov/results/public/api/elections/"
            "virginia/2026-November-General"
        ),
        ballot_items_url=(
            "https://enr.elections.virginia.gov/results/public/api/elections/"
            "virginia/2026-November-General/ballot-items"
        ),
        stats_url=(
            "https://enr.elections.virginia.gov/results/public/api/elections/"
            "virginia/2026-November-General/stats"
        ),
        vr_url=(
            "https://enr.elections.virginia.gov/results/public/api/elections/"
            "virginia/2026-November-General/vr"
        ),
        cdn_base_url="https://enr.elections.virginia.gov/cdn/results",
    ),
    "wa_2026": EnhancedVotingTarget(
        key="wa_2026",
        state_abbr="WA",
        year=2026,
        election_id="20261103",
        summary_url=("https://results.votewa.gov/results/public/api/elections/washington/20261103"),
        ballot_items_url=(
            "https://results.votewa.gov/results/public/api/elections/"
            "washington/20261103/ballot-items"
        ),
        stats_url=(
            "https://results.votewa.gov/results/public/api/elections/washington/20261103/stats"
        ),
        vr_url=("https://results.votewa.gov/results/public/api/elections/washington/20261103/vr"),
        cdn_base_url="https://results.votewa.gov/cdn/results",
    ),
    "wa_2024": EnhancedVotingTarget(
        key="wa_2024",
        state_abbr="WA",
        year=2024,
        election_id="20241105",
        precinct_csv_url=(
            "https://results.vote.wa.gov/results/20241105/export/20241105_allstateprecincts.csv"
        ),
    ),
}

# Official 39 Washington Secretary of State 2-letter county codes -> (County Name, 5-digit FIPS).
WA_COUNTY_CODE_MAP: dict[str, tuple[str, str]] = {
    "AD": ("Adams County", "53001"),
    "AS": ("Asotin County", "53003"),
    "BE": ("Benton County", "53005"),
    "CH": ("Chelan County", "53007"),
    "CM": ("Clallam County", "53009"),
    "CR": ("Clark County", "53011"),
    "CU": ("Columbia County", "53013"),
    "CZ": ("Cowlitz County", "53015"),
    "DG": ("Douglas County", "53017"),
    "FE": ("Ferry County", "53019"),
    "FR": ("Franklin County", "53021"),
    "GA": ("Garfield County", "53023"),
    "GR": ("Grant County", "53025"),
    "GY": ("Grays Harbor County", "53027"),
    "IS": ("Island County", "53029"),
    "JE": ("Jefferson County", "53031"),
    "KI": ("King County", "53033"),
    "KP": ("Kitsap County", "53035"),
    "KS": ("Kittitas County", "53037"),
    "KT": ("Klickitat County", "53039"),
    "LE": ("Lewis County", "53041"),
    "LI": ("Lincoln County", "53043"),
    "MA": ("Mason County", "53045"),
    "OK": ("Okanogan County", "53047"),
    "PA": ("Pacific County", "53049"),
    "PE": ("Pend Oreille County", "53051"),
    "PI": ("Pierce County", "53053"),
    "SJ": ("San Juan County", "53055"),
    "SK": ("Skagit County", "53057"),
    "SM": ("Skamania County", "53059"),
    "SN": ("Snohomish County", "53061"),
    "SP": ("Spokane County", "53063"),
    "ST": ("Stevens County", "53065"),
    "TH": ("Thurston County", "53067"),
    "WK": ("Wahkiakum County", "53069"),
    "WL": ("Walla Walla County", "53071"),
    "WM": ("Whatcom County", "53073"),
    "WT": ("Whitman County", "53075"),
    "YA": ("Yakima County", "53077"),
}

# Built-in fallback county FIPS lookups for AZ (15) and UT (29) when eavs_geo_bridge is absent.
_BUILTIN_COUNTY_FIPS: dict[tuple[str, str], str] = {
    ("AZ", "APACHE"): "04001",
    ("AZ", "COCHISE"): "04003",
    ("AZ", "COCONINO"): "04005",
    ("AZ", "GILA"): "04007",
    ("AZ", "GRAHAM"): "04009",
    ("AZ", "GREENLEE"): "04011",
    ("AZ", "LA PAZ"): "04012",
    ("AZ", "MARICOPA"): "04013",
    ("AZ", "MOHAVE"): "04015",
    ("AZ", "NAVAJO"): "04017",
    ("AZ", "PIMA"): "04019",
    ("AZ", "PINAL"): "04021",
    ("AZ", "SANTA CRUZ"): "04023",
    ("AZ", "YAVAPAI"): "04025",
    ("AZ", "YUMA"): "04027",
    ("UT", "BEAVER"): "49001",
    ("UT", "BOX ELDER"): "49003",
    ("UT", "CACHE"): "49005",
    ("UT", "CARBON"): "49007",
    ("UT", "DAGGETT"): "49009",
    ("UT", "DAVIS"): "49011",
    ("UT", "DUCHESNE"): "49013",
    ("UT", "EMERY"): "49015",
    ("UT", "GARFIELD"): "49017",
    ("UT", "GRAND"): "49019",
    ("UT", "IRON"): "49021",
    ("UT", "JUAB"): "49023",
    ("UT", "KANE"): "49025",
    ("UT", "MILLARD"): "49027",
    ("UT", "MORGAN"): "49029",
    ("UT", "PIUTE"): "49031",
    ("UT", "RICH"): "49033",
    ("UT", "SALT LAKE"): "49035",
    ("UT", "SAN JUAN"): "49037",
    ("UT", "SANPETE"): "49039",
    ("UT", "SEVIER"): "49041",
    ("UT", "SUMMIT"): "49043",
    ("UT", "TOOELE"): "49045",
    ("UT", "UINTAH"): "49047",
    ("UT", "UTAH"): "49049",
    ("UT", "WASATCH"): "49051",
    ("UT", "WASHINGTON"): "49053",
    ("UT", "WAYNE"): "49055",
    ("UT", "WEBER"): "49057",
    **{
        ("WA", normalize_county_name(name, state_abbr="WA")): fips
        for name, fips in WA_COUNTY_CODE_MAP.values()
    },
}

_SECTION_PREFIX_RE = re.compile(r"^section\s+\d+\s*:", re.IGNORECASE)
_CVR_ID_COL_RE = re.compile(
    r"^(cvr\s*id|ballot\s*id|record\s*id|tabulator|batch|precinct|ballot\s*style|"
    r"counting\s*group|sheet|session|cast\s*vote\s*record)",
    re.IGNORECASE,
)

ENHANCED_VOTING_RESULTS_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("election_id", pa.string()),
        ("granularity", pa.string()),
        ("jurisdiction_name", pa.string()),
        ("county_fips_2022", pa.string()),
        ("precinct_id", pa.string()),
        ("precinct_name", pa.string()),
        ("contest_id", pa.string()),
        ("contest_name", pa.string()),
        ("candidate_name", pa.string()),
        ("party", pa.string()),
        ("vote_mode", pa.string()),
        ("vote_mode_raw", pa.string()),
        ("votes", pa.int64()),
        ("contest_vote_total", pa.int64()),
        ("undervotes", pa.int64()),
        ("overvotes", pa.int64()),
        ("is_virtual_precinct", pa.bool_()),
        ("source_format", pa.string()),
    ]
)

ENHANCED_VOTING_VR_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("election_id", pa.string()),
        ("locality_id", pa.string()),
        ("jurisdiction_name", pa.string()),
        ("county_fips_2022", pa.string()),
        ("active_voters", pa.int64()),
        ("inactive_voters", pa.int64()),
        ("total_voters", pa.int64()),
    ]
)

ENHANCED_VOTING_STATS_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("election_id", pa.string()),
        ("stat_category", pa.string()),
        ("group_name", pa.string()),
        ("item_name", pa.string()),
        ("jurisdiction_name", pa.string()),
        ("county_fips_2022", pa.string()),
        ("metric_value", pa.float64()),
        ("last_updated", pa.string()),
    ]
)

UT_CANVASS_STATS_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("jurisdiction_name", pa.string()),
        ("county_fips_2022", pa.string()),
        ("section_name", pa.string()),
        ("sort_order", pa.int64()),
        ("field_id", pa.string()),
        ("statistic_name", pa.string()),
        ("reported_value_num", pa.float64()),
        ("reported_value_raw", pa.string()),
        ("is_redacted", pa.bool_()),
        ("source_blob", pa.string()),
    ]
)

UT_CVR_SUMMARY_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("jurisdiction_name", pa.string()),
        ("county_fips_2022", pa.string()),
        ("contest_name", pa.string()),
        ("ballots_evaluated", pa.int64()),
        ("valid_votes", pa.int64()),
        ("undervotes", pa.int64()),
        ("overvotes", pa.int64()),
        ("writeins", pa.int64()),
        ("blank_or_na", pa.int64()),
        ("residual_vote_rate", pa.float64()),
        ("source_blob", pa.string()),
    ]
)

_GEO_REL = (
    RelationshipSpec(
        from_columns=("county_fips_2022",),
        to_dataset="dim_county_2022",
        to_columns=("county_fips_2022",),
        relationship_type="foreignKey",
        cardinality="many_to_one",
        description="Bitemporal county/locality foreign key to single-PK dim_county_2022.",
    ),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "enhanced_voting_results": build_state_admin_spec(
        dataset_id="protocols_enhanced_voting_results",
        table_name="enhanced_voting_results",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=(
            "Year",
            "State_Abbr",
            "election_id",
            "granularity",
            "jurisdiction_name",
            "precinct_id",
            "contest_id",
            "candidate_name",
            "vote_mode_raw",
        ),
        relationships=_GEO_REL,
        concept_tags={
            "Year": "election-year",
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
        },
        caveats=(
            "WA 2024G precinct CSV excludes synthetic county total sentinel rows "
            "(PrecinctCode == '-1') to prevent 2x double-counting.",
            "AZ export JSON separates statewide ('state'), county ('county'), and "
            "precinct ('precinct') granularities explicitly; filter granularity before summing.",
        ),
        description=(
            "Normalized election returns with voting-mode splits from Enhanced Voting ENR "
            "deployments across AZ, RI, UT, VA, and WA."
        ),
    ),
    "enhanced_voting_vr": build_state_admin_spec(
        dataset_id="protocols_enhanced_voting_vr",
        table_name="enhanced_voting_vr",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr", "election_id", "locality_id"),
        relationships=_GEO_REL,
        concept_tags={
            "Year": "election-year",
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
        },
        caveats=(
            "WA /vr reports total registered voters while leaving activeVoters and "
            "inactiveVoters at 0; VA /vr populates all three counts across 133 localities.",
        ),
        description="Locality-level voter registration counts from Enhanced Voting /vr endpoints.",
    ),
    "enhanced_voting_stats": build_state_admin_spec(
        dataset_id="protocols_enhanced_voting_stats",
        table_name="enhanced_voting_stats",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=(
            "Year",
            "State_Abbr",
            "election_id",
            "stat_category",
            "group_name",
            "item_name",
        ),
        relationships=_GEO_REL,
        concept_tags={
            "Year": "election-year",
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
        },
        description=(
            "Operational absentee, provisional, curbside, and ballots-left-to-count "
            "statistics from Enhanced Voting /stats endpoints (VA, WA)."
        ),
    ),
    "enhanced_voting_ut_canvass": build_state_admin_spec(
        dataset_id="protocols_enhanced_voting_ut_canvass",
        table_name="enhanced_voting_ut_canvass",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr", "jurisdiction_name", "statistic_name"),
        relationships=_GEO_REL,
        concept_tags={
            "Year": "election-year",
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
        },
        description=(
            "Utah 29-county Standardized Canvass Statistics parsed from Enhanced Voting "
            "publicReportCategories Excel workbooks via calamine."
        ),
    ),
    "enhanced_voting_ut_cvr_summary": build_state_admin_spec(
        dataset_id="protocols_enhanced_voting_ut_cvr_summary",
        table_name="enhanced_voting_ut_cvr_summary",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "State_Abbr", "jurisdiction_name", "contest_name"),
        relationships=_GEO_REL,
        concept_tags={
            "Year": "election-year",
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
            "residual_vote_rate": "residual-vote-rate",
        },
        caveats=(
            "Aggregated strictly to county x contest counts from disclosure-controlled "
            "public CVR workbooks; individual ballot rows are never persisted.",
        ),
        description=(
            "County x contest residual-vote and ballot summary aggregated from Utah "
            "Enhanced Voting Public Cast Vote Record (.xlsx) workbooks."
        ),
    ),
}


@dataclass(frozen=True)
class UTPublicReport:
    """Downloadable Excel report descriptor extracted from UT publicReportCategories."""

    report_kind: UTReportKind
    category_name: str
    county_name: str
    report_name: str
    blob_name: str
    download_url: str


def extract_localized_text(value: Any, *, language_id: str = "en") -> str | None:
    """Extract English (or first non-empty) string from Enhanced Voting multilingual arrays."""
    if value is None:
        return None
    if isinstance(value, str):
        return clean_opt_str_scalar(value)
    if isinstance(value, list):
        fallback: str | None = None
        for entry in value:
            if not isinstance(entry, Mapping):
                continue
            txt = clean_opt_str_scalar(entry.get("text"))
            if not txt:
                continue
            lang = str(entry.get("languageId") or "").strip().lower()
            if lang == language_id.lower():
                return txt
            if fallback is None:
                fallback = txt
        return fallback
    return clean_opt_str_scalar(value)


def normalize_vote_mode(raw_mode: str | None) -> str:
    """Map raw Enhanced Voting group/channel labels into canonical voting-mode tokens."""
    text = (raw_mode or "").strip()
    if not text:
        return "total"
    low = text.lower()
    if "16-579" in low or "a.r.s" in low:
        return "early_ars_16_579"
    if "late early" in low:
        return "late_early"
    if "provisional" in low:
        return "provisional"
    if "mail" in low or "absentee" in low or "vbm" in low:
        return "mail_absentee"
    if "early" in low or "advance" in low:
        return "early_voting"
    if "election day" in low or "in-person" in low or "polls" in low:
        return "election_day"
    if "total" in low:
        return "total"
    return "other"


def _resolve_county_fips(
    state_abbr: str,
    jurisdiction_name: str | None,
    county_lookup: Mapping[tuple[str, str], str] | None = None,
) -> str | None:
    if not jurisdiction_name:
        return None
    st = state_abbr.strip().upper()
    norm = normalize_county_name(jurisdiction_name, state_abbr=st)
    if not norm:
        return None
    if county_lookup:
        found = county_lookup.get((st, norm))
        if found:
            return found
    return _BUILTIN_COUNTY_FIPS.get((st, norm))


def _coerce_opt_int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, np.integer)):
        return int(value)
    if isinstance(value, (float, np.floating)):
        if not np.isfinite(value):
            return None
        return int(round(float(value)))
    text = str(value).strip().replace(",", "")
    if not text:
        return None
    try:
        return int(text)
    except ValueError:
        try:
            fval = float(text)
            return int(round(fval)) if np.isfinite(fval) else None
        except ValueError:
            return None


def _coerce_opt_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float, np.integer, np.floating)):
        fval = float(value)
        return fval if np.isfinite(fval) else None
    text = str(value).strip().replace(",", "")
    if not text:
        return None
    is_pct = text.endswith("%")
    if is_pct:
        text = text[:-1].strip()
    try:
        fval = float(text)
    except ValueError:
        return None
    if not np.isfinite(fval):
        return None
    return fval / 100.0 if is_pct else fval


def extract_count_group_map(summary_payload: Mapping[str, Any] | None) -> dict[str, str]:
    """Build ``groupId -> English groupName`` lookup from an Enhanced Voting summary payload."""
    if not isinstance(summary_payload, Mapping):
        return {}
    mapping: dict[str, str] = {}
    for entry in summary_payload.get("countGroups") or []:
        if not isinstance(entry, Mapping):
            continue
        gid = clean_opt_str_scalar(entry.get("groupId") or entry.get("id"))
        gname = extract_localized_text(entry.get("groupName") or entry.get("name"))
        if gid and gname:
            mapping[gid] = gname
    return mapping


def parse_ballot_items_json(
    payload: Mapping[str, Any] | Sequence[Mapping[str, Any]],
    *,
    state_abbr: str,
    year: int,
    election_id: str,
    summary_payload: Mapping[str, Any] | None = None,
    county_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Parse Enhanced Voting ``/ballot-items`` JSON (RI, UT, VA, WA) into normalized rows."""
    st = state_abbr.strip().upper()
    group_map = extract_count_group_map(summary_payload)
    items = payload.get("data", []) if isinstance(payload, Mapping) else list(payload)
    rows: list[dict[str, Any]] = []

    for item in items or []:
        if not isinstance(item, Mapping):
            continue
        contest_id = clean_opt_str_scalar(item.get("id")) or ""
        contest_name = extract_localized_text(item.get("name")) or contest_id
        parent_jur = clean_opt_str_scalar(item.get("parentJurisdictionName"))
        granularity = "county" if parent_jur else "state"
        jur_name = parent_jur or st
        county_fips = _resolve_county_fips(st, parent_jur, county_lookup) if parent_jur else None
        contest_total = _coerce_opt_int(item.get("voteTotal"))
        undervotes = _coerce_opt_int(item.get("underVoteCount"))
        overvotes = _coerce_opt_int(item.get("overVoteCount"))

        summary_res = item.get("summaryResults")
        options = (
            summary_res.get("ballotOptions", [])
            if isinstance(summary_res, Mapping)
            else item.get("ballotOptions", [])
        )
        for opt in options or []:
            if not isinstance(opt, Mapping):
                continue
            cand_name = extract_localized_text(opt.get("name")) or ""
            party_obj = opt.get("party")
            if isinstance(party_obj, Mapping):
                party = clean_opt_str_scalar(party_obj.get("abbreviation")) or (
                    extract_localized_text(party_obj.get("name"))
                )
            else:
                party = clean_opt_str_scalar(opt.get("politicalParty"))

            group_results = opt.get("groupResults") or []
            if group_results:
                for grp in group_results:
                    if not isinstance(grp, Mapping):
                        continue
                    gid = clean_opt_str_scalar(grp.get("groupId"))
                    raw_mode = (
                        extract_localized_text(grp.get("groupName"))
                        or (group_map.get(gid) if gid else None)
                        or gid
                        or "Total"
                    )
                    votes = _coerce_opt_int(grp.get("voteCount"))
                    rows.append(
                        {
                            "Year": int(year),
                            "State_Abbr": st,
                            "election_id": election_id,
                            "granularity": granularity,
                            "jurisdiction_name": jur_name,
                            "county_fips_2022": county_fips,
                            "precinct_id": "",
                            "precinct_name": None,
                            "contest_id": contest_id,
                            "contest_name": contest_name,
                            "candidate_name": cand_name,
                            "party": party,
                            "vote_mode": normalize_vote_mode(raw_mode),
                            "vote_mode_raw": raw_mode,
                            "votes": votes,
                            "contest_vote_total": contest_total,
                            "undervotes": undervotes,
                            "overvotes": overvotes,
                            "is_virtual_precinct": bool(grp.get("isFromVirtualPrecinct", False)),
                            "source_format": "ev_ballot_items_json",
                        }
                    )
            else:
                rows.append(
                    {
                        "Year": int(year),
                        "State_Abbr": st,
                        "election_id": election_id,
                        "granularity": granularity,
                        "jurisdiction_name": jur_name,
                        "county_fips_2022": county_fips,
                        "precinct_id": "",
                        "precinct_name": None,
                        "contest_id": contest_id,
                        "contest_name": contest_name,
                        "candidate_name": cand_name,
                        "party": party,
                        "vote_mode": "total",
                        "vote_mode_raw": "Total",
                        "votes": _coerce_opt_int(opt.get("voteCount")),
                        "contest_vote_total": contest_total,
                        "undervotes": undervotes,
                        "overvotes": overvotes,
                        "is_virtual_precinct": False,
                        "source_format": "ev_ballot_items_json",
                    }
                )

    return _finalize_results_frame(rows)


def parse_az_export_json(
    payload: Mapping[str, Any],
    *,
    state_abbr: str = "AZ",
    year: int | None = None,
    election_id: str | None = None,
    include_statewide: bool = False,
    county_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Parse Enhanced Voting AZ CDN export JSON with nested 5-mode precinct splits.

    By default emits precinct-level rows from ``localResults`` (falling back to county rows
    when ``precinctResults`` is empty/null, and statewide rows only when ``localResults`` is
    absent or ``include_statewide=True``) so statewide totals never double-count precincts.
    """
    st = state_abbr.strip().upper()
    inferred_year = year
    if inferred_year is None:
        edate = str(payload.get("electionDate") or "")
        m = re.match(r"^(\d{4})", edate)
        inferred_year = int(m.group(1)) if m else 2026
    eid = (
        election_id or clean_opt_str_scalar(payload.get("electionName")) or f"{st}_{inferred_year}"
    )

    rows: list[dict[str, Any]] = []

    def _emit_ballot_items(
        ballot_items: Sequence[Mapping[str, Any]],
        *,
        default_granularity: str,
        jur_name: str,
        county_fips: str | None,
    ) -> None:
        for bi in ballot_items:
            if not isinstance(bi, Mapping):
                continue
            contest_id = clean_opt_str_scalar(bi.get("id")) or ""
            contest_name = extract_localized_text(bi.get("name")) or contest_id
            undervotes = _coerce_opt_int(bi.get("underVoteCount"))
            overvotes = _coerce_opt_int(bi.get("overVoteCount"))
            contest_total = _coerce_opt_int(bi.get("voteTotal"))

            for opt in bi.get("ballotOptions") or []:
                if not isinstance(opt, Mapping):
                    continue
                cand_name = extract_localized_text(opt.get("name")) or ""
                party = clean_opt_str_scalar(opt.get("politicalParty"))
                precincts = opt.get("precinctResults") or []

                if precincts:
                    for pr in precincts:
                        if not isinstance(pr, Mapping):
                            continue
                        pid = clean_opt_str_scalar(pr.get("id")) or ""
                        pname = clean_opt_str_scalar(pr.get("name"))
                        is_virt = bool(pr.get("isVirtual", False))
                        groups = pr.get("groupResults") or []
                        if groups:
                            for grp in groups:
                                if not isinstance(grp, Mapping):
                                    continue
                                raw_mode = extract_localized_text(grp.get("groupName")) or "Total"
                                rows.append(
                                    {
                                        "Year": int(inferred_year),
                                        "State_Abbr": st,
                                        "election_id": eid,
                                        "granularity": "precinct",
                                        "jurisdiction_name": jur_name,
                                        "county_fips_2022": county_fips,
                                        "precinct_id": pid,
                                        "precinct_name": pname,
                                        "contest_id": contest_id,
                                        "contest_name": contest_name,
                                        "candidate_name": cand_name,
                                        "party": party,
                                        "vote_mode": normalize_vote_mode(raw_mode),
                                        "vote_mode_raw": raw_mode,
                                        "votes": _coerce_opt_int(grp.get("voteCount")),
                                        "contest_vote_total": contest_total,
                                        "undervotes": undervotes,
                                        "overvotes": overvotes,
                                        "is_virtual_precinct": is_virt
                                        or bool(grp.get("isFromVirtualPrecinct", False)),
                                        "source_format": "ev_export_json",
                                    }
                                )
                        else:
                            rows.append(
                                {
                                    "Year": int(inferred_year),
                                    "State_Abbr": st,
                                    "election_id": eid,
                                    "granularity": "precinct",
                                    "jurisdiction_name": jur_name,
                                    "county_fips_2022": county_fips,
                                    "precinct_id": pid,
                                    "precinct_name": pname,
                                    "contest_id": contest_id,
                                    "contest_name": contest_name,
                                    "candidate_name": cand_name,
                                    "party": party,
                                    "vote_mode": "total",
                                    "vote_mode_raw": "Total",
                                    "votes": _coerce_opt_int(pr.get("voteCount")),
                                    "contest_vote_total": contest_total,
                                    "undervotes": undervotes,
                                    "overvotes": overvotes,
                                    "is_virtual_precinct": is_virt,
                                    "source_format": "ev_export_json",
                                }
                            )
                    continue

                groups = opt.get("groupResults") or []
                if groups:
                    for grp in groups:
                        if not isinstance(grp, Mapping):
                            continue
                        raw_mode = extract_localized_text(grp.get("groupName")) or "Total"
                        rows.append(
                            {
                                "Year": int(inferred_year),
                                "State_Abbr": st,
                                "election_id": eid,
                                "granularity": default_granularity,
                                "jurisdiction_name": jur_name,
                                "county_fips_2022": county_fips,
                                "precinct_id": "",
                                "precinct_name": None,
                                "contest_id": contest_id,
                                "contest_name": contest_name,
                                "candidate_name": cand_name,
                                "party": party,
                                "vote_mode": normalize_vote_mode(raw_mode),
                                "vote_mode_raw": raw_mode,
                                "votes": _coerce_opt_int(grp.get("voteCount")),
                                "contest_vote_total": contest_total,
                                "undervotes": undervotes,
                                "overvotes": overvotes,
                                "is_virtual_precinct": bool(
                                    grp.get("isFromVirtualPrecinct", False)
                                ),
                                "source_format": "ev_export_json",
                            }
                        )
                else:
                    rows.append(
                        {
                            "Year": int(inferred_year),
                            "State_Abbr": st,
                            "election_id": eid,
                            "granularity": default_granularity,
                            "jurisdiction_name": jur_name,
                            "county_fips_2022": county_fips,
                            "precinct_id": "",
                            "precinct_name": None,
                            "contest_id": contest_id,
                            "contest_name": contest_name,
                            "candidate_name": cand_name,
                            "party": party,
                            "vote_mode": "total",
                            "vote_mode_raw": "Total",
                            "votes": _coerce_opt_int(opt.get("voteCount")),
                            "contest_vote_total": contest_total,
                            "undervotes": undervotes,
                            "overvotes": overvotes,
                            "is_virtual_precinct": False,
                            "source_format": "ev_export_json",
                        }
                    )

    local_results = payload.get("localResults") or []
    for local in local_results:
        if not isinstance(local, Mapping):
            continue
        cname = clean_opt_str_scalar(local.get("name")) or ""
        cfips = _resolve_county_fips(st, cname, county_lookup)
        _emit_ballot_items(
            local.get("ballotItems") or [],
            default_granularity="county",
            jur_name=cname,
            county_fips=cfips,
        )

    top_results = payload.get("results")
    if isinstance(top_results, Mapping) and (include_statewide or not local_results):
        _emit_ballot_items(
            top_results.get("ballotItems") or [],
            default_granularity="state",
            jur_name=clean_opt_str_scalar(top_results.get("name")) or st,
            county_fips=None,
        )

    return _finalize_results_frame(rows)


def parse_wa_precinct_csv(
    csv_path: Path,
    *,
    year: int = 2024,
    election_id: str = "20241105",
    county_lookup: Mapping[tuple[str, str], str] | None = None,
) -> tuple[pd.DataFrame, int]:
    """Parse WA precinct CSV filtering synthetic county-total sentinels (`PrecinctCode == '-1'`).

    Returns ``(normalized_df, dropped_sentinel_count)``.
    """
    enc = detect_text_encoding(csv_path)
    raw = pd.read_csv(csv_path, dtype=str, encoding=enc, keep_default_na=False)
    col_map = {str(c).strip().lower(): str(c) for c in raw.columns}
    required = ("race", "countycode", "candidate", "precinctname", "precinctcode", "votes")
    missing = [c for c in required if c not in col_map]
    if missing:
        raise ValueError(f"WA precinct CSV {csv_path} missing required columns: {missing}")

    pcode_col = col_map["precinctcode"]
    pname_col = col_map["precinctname"]
    pcode_clean = raw[pcode_col].astype("string").str.strip()
    pname_upper = raw[pname_col].astype("string").str.strip().str.upper()

    # CRITICAL: WA 2024G interleaves synthetic county summary rows (PrecinctCode='-1',
    # PrecinctName='Total') inside precinct rows. Always drop them before aggregating.
    sentinel_mask = (pcode_clean == "-1") | ((pcode_clean == "") & (pname_upper == "TOTAL"))
    dropped_sentinels = int(sentinel_mask.sum())
    filtered = raw.loc[~sentinel_mask].reset_index(drop=True)

    rows: list[dict[str, Any]] = []
    race_col = col_map["race"]
    ccode_col = col_map["countycode"]
    cand_col = col_map["candidate"]
    votes_col = col_map["votes"]

    for race_val, ccode_val, cand_val, pname_val, pcode_val, votes_val in zip(
        filtered[race_col].tolist(),
        filtered[ccode_col].tolist(),
        filtered[cand_col].tolist(),
        filtered[pname_col].tolist(),
        filtered[pcode_col].tolist(),
        filtered[votes_col].tolist(),
        strict=True,
    ):
        ccode = str(ccode_val).strip().upper()
        if ccode in WA_COUNTY_CODE_MAP:
            jur_name, cfips = WA_COUNTY_CODE_MAP[ccode]
        else:
            jur_name = ccode
            cfips = _resolve_county_fips("WA", ccode, county_lookup)
        contest_name = clean_opt_str_scalar(race_val) or ""
        rows.append(
            {
                "Year": int(year),
                "State_Abbr": "WA",
                "election_id": election_id,
                "granularity": "precinct",
                "jurisdiction_name": jur_name,
                "county_fips_2022": cfips,
                "precinct_id": clean_opt_str_scalar(pcode_val) or "",
                "precinct_name": clean_opt_str_scalar(pname_val),
                "contest_id": contest_name,
                "contest_name": contest_name,
                "candidate_name": clean_opt_str_scalar(cand_val) or "",
                "party": None,
                "vote_mode": "total",
                "vote_mode_raw": "Total",
                "votes": _coerce_opt_int(votes_val),
                "contest_vote_total": None,
                "undervotes": None,
                "overvotes": None,
                "is_virtual_precinct": False,
                "source_format": "wa_precinct_csv",
            }
        )

    return _finalize_results_frame(rows), dropped_sentinels


def parse_vr_json(
    payload: Mapping[str, Any] | Sequence[Mapping[str, Any]],
    *,
    state_abbr: str,
    year: int,
    election_id: str,
    county_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Parse Enhanced Voting ``/vr`` locality voter registration payload (VA, WA)."""
    st = state_abbr.strip().upper()
    items = payload.get("data", []) if isinstance(payload, Mapping) else list(payload)
    rows: list[dict[str, Any]] = []
    for item in items or []:
        if not isinstance(item, Mapping):
            continue
        loc_id = clean_opt_str_scalar(item.get("id")) or ""
        loc_name = extract_localized_text(item.get("localityName") or item.get("name")) or loc_id
        rows.append(
            {
                "Year": int(year),
                "State_Abbr": st,
                "election_id": election_id,
                "locality_id": loc_id,
                "jurisdiction_name": loc_name,
                "county_fips_2022": _resolve_county_fips(st, loc_name, county_lookup),
                "active_voters": _coerce_opt_int(item.get("activeVoters")),
                "inactive_voters": _coerce_opt_int(item.get("inactiveVoters")),
                "total_voters": _coerce_opt_int(item.get("total")),
            }
        )

    if not rows:
        return apply_arrow_schema(pd.DataFrame(), ENHANCED_VOTING_VR_SCHEMA)
    df = pd.DataFrame(rows)
    df["State_Abbr"] = normalize_state_abbr(df["State_Abbr"])
    df = (
        df.drop_duplicates(subset=["Year", "State_Abbr", "election_id", "locality_id"], keep="last")
        .sort_values(["Year", "State_Abbr", "jurisdiction_name"], kind="mergesort")
        .reset_index(drop=True)
    )
    return apply_arrow_schema(df, ENHANCED_VOTING_VR_SCHEMA)


def parse_stats_json(
    payload: Mapping[str, Any] | Sequence[Mapping[str, Any]],
    *,
    state_abbr: str,
    year: int,
    election_id: str,
    county_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Recursively flatten Enhanced Voting ``/stats`` JSON (VA absentee/provisional, WA)."""
    st = state_abbr.strip().upper()
    items = payload.get("data", []) if isinstance(payload, Mapping) else list(payload)
    rows: list[dict[str, Any]] = []

    def _walk_node(
        node: Mapping[str, Any],
        *,
        stat_cat: str,
        group_name: str,
        view_by: int | None,
    ) -> None:
        node_name = extract_localized_text(node.get("name")) or ""
        children = node.get("children") or []
        val = _coerce_opt_float(node.get("value"))
        last_upd = clean_opt_str_scalar(node.get("lastUpdated"))

        if children:
            next_group = node_name if not group_name else f"{group_name} > {node_name}"
            for child in children:
                if isinstance(child, Mapping):
                    _walk_node(
                        child,
                        stat_cat=stat_cat,
                        group_name=next_group,
                        view_by=view_by,
                    )
            return

        cfips = _resolve_county_fips(st, node_name, county_lookup)
        is_locality = view_by == 1 or cfips is not None
        rows.append(
            {
                "Year": int(year),
                "State_Abbr": st,
                "election_id": election_id,
                "stat_category": stat_cat,
                "group_name": group_name or stat_cat,
                "item_name": node_name,
                "jurisdiction_name": node_name if is_locality else st,
                "county_fips_2022": cfips,
                "metric_value": val,
                "last_updated": last_upd,
            }
        )

    for stat in items or []:
        if not isinstance(stat, Mapping):
            continue
        stat_cat = extract_localized_text(stat.get("name")) or clean_opt_str_scalar(stat.get("id"))
        view_by = _coerce_opt_int(stat.get("viewBy"))
        for grp in stat.get("groups") or []:
            if isinstance(grp, Mapping):
                _walk_node(grp, stat_cat=stat_cat or "", group_name="", view_by=view_by)

    if not rows:
        return apply_arrow_schema(pd.DataFrame(), ENHANCED_VOTING_STATS_SCHEMA)
    df = pd.DataFrame(rows)
    df["State_Abbr"] = normalize_state_abbr(df["State_Abbr"])
    df = (
        df.drop_duplicates(
            subset=[
                "Year",
                "State_Abbr",
                "election_id",
                "stat_category",
                "group_name",
                "item_name",
            ],
            keep="last",
        )
        .sort_values(
            ["Year", "State_Abbr", "stat_category", "group_name", "item_name"],
            kind="mergesort",
        )
        .reset_index(drop=True)
    )
    return apply_arrow_schema(df, ENHANCED_VOTING_STATS_SCHEMA)


def extract_ut_public_reports(
    summary_payload: Mapping[str, Any],
    *,
    cdn_base_url: str = "https://electionresults.utah.gov/cdn/results",
    kinds: Sequence[UTReportKind] = ("canvass_stats", "public_cvr"),
) -> list[UTPublicReport]:
    """Extract downloadable UT 29-county Excel report URLs from ``publicReportCategories``."""
    jid = clean_opt_str_scalar(summary_payload.get("jurisdictionId"))
    if not jid:
        raise ValueError("UT Enhanced Voting summary JSON missing 'jurisdictionId'.")
    wanted = set(kinds)
    base = cdn_base_url.rstrip("/")
    reports: list[UTPublicReport] = []

    for cat in summary_payload.get("publicReportCategories") or []:
        if not isinstance(cat, Mapping):
            continue
        cat_name = clean_opt_str_scalar(cat.get("categoryName")) or ""
        cat_low = cat_name.lower()
        kind: UTReportKind | None = None
        if "standardized statistics" in cat_low or "canvass - standardized" in cat_low:
            kind = "canvass_stats"
        elif "cast vote record" in cat_low or "cvr" in cat_low:
            kind = "public_cvr"
        if kind is None or kind not in wanted:
            continue

        for rep in cat.get("reports") or []:
            if not isinstance(rep, Mapping):
                continue
            blob = clean_opt_str_scalar(rep.get("blobName"))
            if not blob or not blob.lower().endswith((".xlsx", ".xls", ".xlsm")):
                continue
            county = clean_opt_str_scalar(rep.get("county")) or ""
            rname = clean_opt_str_scalar(rep.get("reportName")) or blob
            url = f"{base}/{parse.quote(jid, safe='')}/{parse.quote(blob, safe='')}"
            reports.append(
                UTPublicReport(
                    report_kind=kind,
                    category_name=cat_name,
                    county_name=county,
                    report_name=rname,
                    blob_name=blob,
                    download_url=url,
                )
            )
    return reports


def parse_ut_canvass_stats_xlsx(
    xlsx_path: Path,
    *,
    county_name: str,
    year: int = 2026,
    source_blob: str = "",
    county_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Parse one Utah county Standardized Canvass Statistics `.xlsx` via `calamine`."""
    raw = read_excel_calamine(xlsx_path, sheet_name=0, header=None)
    if raw.empty or raw.shape[1] < 4:
        return apply_arrow_schema(pd.DataFrame(), UT_CANVASS_STATS_SCHEMA)

    cfips = _resolve_county_fips("UT", county_name, county_lookup)
    current_section = ""
    rows: list[dict[str, Any]] = []

    for idx in range(len(raw)):
        c0 = clean_opt_str_scalar(raw.iat[idx, 0])
        c1 = clean_opt_str_scalar(raw.iat[idx, 1])
        c2 = clean_opt_str_scalar(raw.iat[idx, 2])
        c3 = clean_opt_str_scalar(raw.iat[idx, 3])

        # Skip header row
        if c3 and c3.lower() == "statistic name":
            continue
        if c2 and _SECTION_PREFIX_RE.match(c2) and not c3:
            current_section = c2
            continue
        if not c3:
            continue

        raw_val_str = c2
        val_num: float | None = None
        is_redacted = False
        if raw_val_str is not None:
            try:
                parsed_ints, red_flags = parse_int_or_redacted(pd.Series([raw_val_str]))
                if bool(red_flags.iloc[0]):
                    is_redacted = True
                elif pd.notna(parsed_ints.iloc[0]):
                    val_num = float(parsed_ints.iloc[0])
            except ValueError:
                val_num = _coerce_opt_float(raw_val_str)

        rows.append(
            {
                "Year": int(year),
                "State_Abbr": "UT",
                "jurisdiction_name": county_name,
                "county_fips_2022": cfips,
                "section_name": current_section or None,
                "sort_order": _coerce_opt_int(c0),
                "field_id": c1,
                "statistic_name": c3,
                "reported_value_num": val_num,
                "reported_value_raw": raw_val_str,
                "is_redacted": is_redacted,
                "source_blob": source_blob or xlsx_path.name,
            }
        )

    if not rows:
        return apply_arrow_schema(pd.DataFrame(), UT_CANVASS_STATS_SCHEMA)
    df = pd.DataFrame(rows)
    df = df.drop_duplicates(
        subset=["Year", "State_Abbr", "jurisdiction_name", "statistic_name"],
        keep="last",
    ).reset_index(drop=True)
    return apply_arrow_schema(df, UT_CANVASS_STATS_SCHEMA)


def parse_ut_public_cvr_xlsx(
    xlsx_path: Path,
    *,
    county_name: str,
    year: int = 2026,
    source_blob: str = "",
    county_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Aggregate one Utah Public CVR `.xlsx` via `calamine` into county x contest counts."""
    raw = read_excel_calamine(xlsx_path, sheet_name=0, header=0, dtype=str)
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), UT_CVR_SUMMARY_SCHEMA)

    cfips = _resolve_county_fips("UT", county_name, county_lookup)
    rows: list[dict[str, Any]] = []

    for col in raw.columns:
        cname = clean_opt_str_scalar(col)
        if not cname or _CVR_ID_COL_RE.match(cname):
            continue
        ser = raw[col].astype("string").str.strip()
        is_blank = ser.isna() | (ser == "") | (ser.str.lower().isin({"nan", "none", "<na>"}))
        non_blank = ser.loc[~is_blank]
        low = non_blank.str.lower()

        undervotes = int(low.str.contains("undervote", regex=False).sum())
        overvotes = int(low.str.contains("overvote", regex=False).sum())
        writeins = int(low.str.contains("write-in", regex=False).sum()) + int(
            low.str.contains("write in", regex=False).sum()
        )
        blank_or_na = int(is_blank.sum())
        ballots_eval = int(len(non_blank))
        valid_votes = max(ballots_eval - undervotes - overvotes, 0)
        residual_rate = (
            float(undervotes + overvotes) / float(ballots_eval) if ballots_eval > 0 else np.nan
        )

        rows.append(
            {
                "Year": int(year),
                "State_Abbr": "UT",
                "jurisdiction_name": county_name,
                "county_fips_2022": cfips,
                "contest_name": cname,
                "ballots_evaluated": ballots_eval,
                "valid_votes": valid_votes,
                "undervotes": undervotes,
                "overvotes": overvotes,
                "writeins": writeins,
                "blank_or_na": blank_or_na,
                "residual_vote_rate": residual_rate,
                "source_blob": source_blob or xlsx_path.name,
            }
        )

    if not rows:
        return apply_arrow_schema(pd.DataFrame(), UT_CVR_SUMMARY_SCHEMA)
    df = pd.DataFrame(rows).sort_values(["jurisdiction_name", "contest_name"], kind="mergesort")
    return apply_arrow_schema(df.reset_index(drop=True), UT_CVR_SUMMARY_SCHEMA)


_ESS_META_HEADER_TOKENS: tuple[str, ...] = (
    "county",
    "precinct",
    "town",
    "city",
    "ward",
    "district",
    "jurisdiction",
    "locality",
    "registered voters",
    "ballots cast",
    "voter turnout",
    "times counted",
    "total voters",
)


def _is_ess_meta_header(label: str) -> bool:
    low = label.strip().lower()
    if not low:
        return False
    return any(tok in low for tok in _ESS_META_HEADER_TOKENS)


def parse_ess_two_row_wide_csv(
    csv_path: Path,
    *,
    state_abbr: str,
    year: int,
    election_id: str,
    county_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Parse ES&S Electionware 2-row wide export CSV (e.g. RI `Gen26_EXPORT.CSV`, Guam).

    Handles both standard ES&S Electionware layout (Row 0 has leading metadata headers
    such as ``COUNTY NUMBER, PRECINCT CODE, PRECINCT NAME, REGISTERED VOTERS, BALLOTS CAST``
    followed by contest titles, while Row 1 is blank under metadata columns and holds
    choice/candidate names under contests) AND the inverted layout where Row 0 is blank
    over leading metadata columns whose headers sit in Row 1.
    """
    st = state_abbr.strip().upper()
    enc = detect_text_encoding(csv_path)
    with csv_path.open("r", encoding=enc, newline="") as fh:
        reader = csv.reader(fh)
        row0 = next(reader, None)
        row1 = next(reader, None)
        if not row0 or not row1:
            return apply_arrow_schema(pd.DataFrame(), ENHANCED_VOTING_RESULTS_SCHEMA)

        ncols = max(len(row0), len(row1))
        r0 = [row0[i].strip() if i < len(row0) else "" for i in range(ncols)]
        r1 = [row1[i].strip() if i < len(row1) else "" for i in range(ncols)]
        low_r0 = [c.lower() for c in r0]
        low_r1 = [c.lower() for c in r1]

        # Identify where contest/choice columns begin: skip leading metadata columns in
        # either Row 0 (standard ES&S: Row 0 meta + Row 1 blank) or Row 1 (Row 0 blank).
        data_start = ncols
        for i in range(ncols):
            h0, h1 = low_r0[i], low_r1[i]
            if not h0:
                continue
            if _is_ess_meta_header(h0) and not h1:
                continue
            if h1 or not _is_ess_meta_header(h0):
                data_start = i
                break

        # Search BOTH Row 0 and Row 1 across the leading metadata prefix for precinct/county cols.
        meta_headers = [(i, low_r0[i] or low_r1[i]) for i in range(data_start)]
        pcode_idx = next(
            (i for i, h in meta_headers if "precinct" in h and "code" in h),
            None,
        )
        precinct_idx = next(
            (i for i, h in meta_headers if "precinct" in h and "code" not in h),
            None,
        )
        if precinct_idx is None:
            precinct_idx = pcode_idx if pcode_idx is not None else 0

        # Prefer county/town/city NAME column over COUNTY NUMBER when both exist.
        jur_idx = next(
            (
                i
                for i, h in meta_headers
                if ("county" in h and "number" not in h and "code" not in h)
                or any(k in h for k in ("town", "city", "jurisdiction", "locality"))
            ),
            None,
        )
        if jur_idx is None:
            jur_idx = next((i for i, h in meta_headers if "county" in h), None)

        # Forward-fill contest titles starting strictly at data_start so metadata labels
        # (e.g. 'BALLOTS CAST - TOTAL') never bleed into contest names.
        contests: list[str] = [""] * ncols
        last_contest = ""
        for i in range(data_start, ncols):
            if r0[i]:
                last_contest = r0[i]
            contests[i] = last_contest

        summary_tokens = {"total", "totals", "statewide total", "county total", "grand total"}
        rows: list[dict[str, Any]] = []
        for data_row in reader:
            if not data_row or not any(c.strip() for c in data_row):
                continue
            pname = data_row[precinct_idx].strip() if precinct_idx < len(data_row) else ""
            pid = (
                data_row[pcode_idx].strip()
                if pcode_idx is not None and pcode_idx < len(data_row)
                else pname
            )
            if pname.lower() in summary_tokens or pid.lower() in summary_tokens:
                continue
            jur = (
                data_row[jur_idx].strip()
                if jur_idx is not None and jur_idx < len(data_row) and data_row[jur_idx].strip()
                else st
            )
            cfips = _resolve_county_fips(st, jur, county_lookup) if jur != st else None

            for col_idx in range(data_start, min(len(data_row), ncols)):
                cand = r1[col_idx]
                contest_name = contests[col_idx]
                if not cand or not contest_name:
                    continue
                votes = _coerce_opt_int(data_row[col_idx])
                if votes is None:
                    continue
                rows.append(
                    {
                        "Year": int(year),
                        "State_Abbr": st,
                        "election_id": election_id,
                        "granularity": "precinct",
                        "jurisdiction_name": jur,
                        "county_fips_2022": cfips,
                        "precinct_id": pid,
                        "precinct_name": pname or None,
                        "contest_id": contest_name,
                        "contest_name": contest_name,
                        "candidate_name": cand,
                        "party": None,
                        "vote_mode": "total",
                        "vote_mode_raw": "Total",
                        "votes": votes,
                        "contest_vote_total": None,
                        "undervotes": None,
                        "overvotes": None,
                        "is_virtual_precinct": False,
                        "source_format": "ess_wide_csv",
                    }
                )
    return _finalize_results_frame(rows)


def _finalize_results_frame(rows: list[dict[str, Any]]) -> pd.DataFrame:
    if not rows:
        return apply_arrow_schema(pd.DataFrame(), ENHANCED_VOTING_RESULTS_SCHEMA)
    df = pd.DataFrame(rows)
    df["State_Abbr"] = normalize_state_abbr(df["State_Abbr"])
    pk = [
        "Year",
        "State_Abbr",
        "election_id",
        "granularity",
        "jurisdiction_name",
        "precinct_id",
        "contest_id",
        "candidate_name",
        "vote_mode_raw",
    ]
    df = (
        df.drop_duplicates(subset=pk, keep="last")
        .sort_values(pk, kind="mergesort")
        .reset_index(drop=True)
    )
    return apply_arrow_schema(df, ENHANCED_VOTING_RESULTS_SCHEMA)


def _load_json_cached(
    url: str,
    dest: Path,
    *,
    client: httpx.Client | None,
    transport: httpx.BaseTransport | None,
    timeout: float,
    offline: bool,
    label: str,
) -> tuple[Any, str]:
    assert_tier_a_url_safe(url)
    path, digest = fetch_with_content_guard(
        url,
        dest,
        tier=CONNECTOR_TIER,
        expected_kind="json",
        client=client,
        transport=transport,
        timeout=timeout,
        offline=offline,
        label=label,
    )
    return json.loads(path.read_text(encoding="utf-8")), digest


def run_enhanced_voting(
    data_dir: Path | None = None,
    *,
    targets: Sequence[str] = ("ri_2026", "ut_2026", "va_2026", "wa_2026"),
    include_ut_canvass_xlsx: bool = False,
    include_ut_cvr_xlsx: bool = False,
    max_ut_counties: int | None = None,
    out_dir: Path | None = None,
    offline: bool = False,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = DEFAULT_TIMEOUT,
) -> dict[str, Path]:
    """Fetch, normalize, and write Enhanced Voting Parquet artifacts + `.sha256.json` receipts."""
    cpaths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    county_lookup = load_eavs_county_lookup(cpaths.data_dir)
    target_dir = Path(out_dir) if out_dir is not None else cpaths.external_dir
    raw_root = cpaths.raw_dir

    eff_transport = blocked_network_transport() if offline else transport
    own_client = client is None
    active_client = build_http_client(transport=eff_transport) if own_client else client
    assert active_client is not None

    results_frames: list[pd.DataFrame] = []
    vr_frames: list[pd.DataFrame] = []
    stats_frames: list[pd.DataFrame] = []
    ut_canvass_frames: list[pd.DataFrame] = []
    ut_cvr_frames: list[pd.DataFrame] = []

    res_urls: list[str] = []
    res_shas: dict[str, str] = {}
    vr_urls: list[str] = []
    vr_shas: dict[str, str] = {}
    stats_urls: list[str] = []
    stats_shas: dict[str, str] = {}
    ut_canvass_urls: list[str] = []
    ut_canvass_shas: dict[str, str] = {}
    ut_cvr_urls: list[str] = []
    ut_cvr_shas: dict[str, str] = {}
    ut_refused_reports: list[dict[str, Any]] = []
    wa_sentinels_dropped = 0

    try:
        for key in targets:
            if key not in ENHANCED_VOTING_TARGETS:
                raise ValueError(
                    f"Unknown Enhanced Voting target {key!r}; "
                    f"expected one of {sorted(ENHANCED_VOTING_TARGETS)}."
                )
            cfg = ENHANCED_VOTING_TARGETS[key]
            t_raw = raw_root / cfg.key
            summary_payload: dict[str, Any] | None = None

            if cfg.summary_url:
                summary_payload, digest = _load_json_cached(
                    cfg.summary_url,
                    t_raw / "summary.json",
                    client=active_client,
                    transport=eff_transport,
                    timeout=timeout,
                    offline=offline,
                    label=f"{cfg.key} summary",
                )
                res_shas[f"{cfg.key}/summary.json"] = digest

            if cfg.export_json_url:
                exp_payload, digest = _load_json_cached(
                    cfg.export_json_url,
                    t_raw / "export.json",
                    client=active_client,
                    transport=eff_transport,
                    timeout=timeout,
                    offline=offline,
                    label=f"{cfg.key} export",
                )
                res_urls.append(cfg.export_json_url)
                res_shas[f"{cfg.key}/export.json"] = digest
                results_frames.append(
                    parse_az_export_json(
                        exp_payload,
                        state_abbr=cfg.state_abbr,
                        year=cfg.year,
                        election_id=cfg.election_id,
                        county_lookup=county_lookup,
                    )
                )

            if cfg.ballot_items_url:
                bi_payload, digest = _load_json_cached(
                    cfg.ballot_items_url,
                    t_raw / "ballot_items.json",
                    client=active_client,
                    transport=eff_transport,
                    timeout=timeout,
                    offline=offline,
                    label=f"{cfg.key} ballot-items",
                )
                res_urls.append(cfg.ballot_items_url)
                res_shas[f"{cfg.key}/ballot_items.json"] = digest
                results_frames.append(
                    parse_ballot_items_json(
                        bi_payload,
                        state_abbr=cfg.state_abbr,
                        year=cfg.year,
                        election_id=cfg.election_id,
                        summary_payload=summary_payload,
                        county_lookup=county_lookup,
                    )
                )

            if cfg.precinct_csv_url:
                assert_tier_a_url_safe(cfg.precinct_csv_url)
                csv_path, digest = fetch_with_content_guard(
                    cfg.precinct_csv_url,
                    t_raw / "precinct_results.csv",
                    tier=CONNECTOR_TIER,
                    expected_kind="csv",
                    client=active_client,
                    transport=eff_transport,
                    timeout=timeout,
                    offline=offline,
                    label=f"{cfg.key} precinct CSV",
                )
                res_urls.append(cfg.precinct_csv_url)
                res_shas[f"{cfg.key}/precinct_results.csv"] = digest
                wa_df, dropped = parse_wa_precinct_csv(
                    csv_path,
                    year=cfg.year,
                    election_id=cfg.election_id,
                    county_lookup=county_lookup,
                )
                wa_sentinels_dropped += dropped
                results_frames.append(wa_df)

            if cfg.vr_url:
                vr_payload, digest = _load_json_cached(
                    cfg.vr_url,
                    t_raw / "vr.json",
                    client=active_client,
                    transport=eff_transport,
                    timeout=timeout,
                    offline=offline,
                    label=f"{cfg.key} vr",
                )
                vr_urls.append(cfg.vr_url)
                vr_shas[f"{cfg.key}/vr.json"] = digest
                vr_frames.append(
                    parse_vr_json(
                        vr_payload,
                        state_abbr=cfg.state_abbr,
                        year=cfg.year,
                        election_id=cfg.election_id,
                        county_lookup=county_lookup,
                    )
                )

            if cfg.stats_url:
                st_payload, digest = _load_json_cached(
                    cfg.stats_url,
                    t_raw / "stats.json",
                    client=active_client,
                    transport=eff_transport,
                    timeout=timeout,
                    offline=offline,
                    label=f"{cfg.key} stats",
                )
                stats_urls.append(cfg.stats_url)
                stats_shas[f"{cfg.key}/stats.json"] = digest
                stats_frames.append(
                    parse_stats_json(
                        st_payload,
                        state_abbr=cfg.state_abbr,
                        year=cfg.year,
                        election_id=cfg.election_id,
                        county_lookup=county_lookup,
                    )
                )

            if (
                cfg.state_abbr == "UT"
                and summary_payload is not None
                and (include_ut_canvass_xlsx or include_ut_cvr_xlsx)
            ):
                wanted_kinds: list[UTReportKind] = []
                if include_ut_canvass_xlsx:
                    wanted_kinds.append("canvass_stats")
                if include_ut_cvr_xlsx:
                    wanted_kinds.append("public_cvr")
                reports = extract_ut_public_reports(
                    summary_payload,
                    cdn_base_url=cfg.cdn_base_url or "https://electionresults.utah.gov/cdn/results",
                    kinds=wanted_kinds,
                )
                per_kind_seen: dict[UTReportKind, int] = {"canvass_stats": 0, "public_cvr": 0}
                for rep in reports:
                    if max_ut_counties is not None and per_kind_seen[rep.report_kind] >= int(
                        max_ut_counties
                    ):
                        continue
                    per_kind_seen[rep.report_kind] += 1
                    safe_slug = re.sub(r"[^A-Za-z0-9._-]+", "_", rep.county_name or rep.blob_name)
                    dest_xlsx = t_raw / rep.report_kind / f"{safe_slug}.xlsx"
                    try:
                        xlsx_path, digest = fetch_with_content_guard(
                            rep.download_url,
                            dest_xlsx,
                            tier=CONNECTOR_TIER,
                            expected_kind="xlsx",
                            client=active_client,
                            transport=eff_transport,
                            timeout=timeout,
                            offline=offline,
                            label=f"UT {rep.report_kind} {rep.county_name}",
                        )
                    except httpx.HTTPStatusError as exc:
                        if exc.response.status_code in {403, 404}:
                            logger.warning(
                                f"UT {rep.report_kind} refused (HTTP {exc.response.status_code}) "
                                f"for {rep.county_name}: {rep.download_url}"
                            )
                            ut_refused_reports.append(
                                {
                                    "report_kind": rep.report_kind,
                                    "county_name": rep.county_name,
                                    "blob_name": rep.blob_name,
                                    "status_code": int(exc.response.status_code),
                                    "url": rep.download_url,
                                }
                            )
                            continue
                        raise
                    if rep.report_kind == "canvass_stats":
                        ut_canvass_urls.append(rep.download_url)
                        ut_canvass_shas[dest_xlsx.name] = digest
                        ut_canvass_frames.append(
                            parse_ut_canvass_stats_xlsx(
                                xlsx_path,
                                county_name=rep.county_name,
                                year=cfg.year,
                                source_blob=rep.blob_name,
                                county_lookup=county_lookup,
                            )
                        )
                    else:
                        ut_cvr_urls.append(rep.download_url)
                        ut_cvr_shas[dest_xlsx.name] = digest
                        ut_cvr_frames.append(
                            parse_ut_public_cvr_xlsx(
                                xlsx_path,
                                county_name=rep.county_name,
                                year=cfg.year,
                                source_blob=rep.blob_name,
                                county_lookup=county_lookup,
                            )
                        )
    finally:
        if own_client:
            active_client.close()

    outputs: dict[str, Path] = {}

    if results_frames:
        combined_res = apply_arrow_schema(
            pd.concat(results_frames, ignore_index=True),
            ENHANCED_VOTING_RESULTS_SCHEMA,
        )
        pq_path, rec_path = write_parquet_with_receipt(
            combined_res,
            target_dir / "enhanced_voting_results.parquet",
            source_urls=res_urls,
            entity_grain=ENTITY_GRAIN,
            tier=CONNECTOR_TIER,
            raw_sha256=res_shas,
            extra_meta={
                "connector": CONNECTOR_NAME,
                "targets": list(targets),
                "wa_sentinels_dropped": wa_sentinels_dropped,
            },
        )
        outputs["results_parquet"] = pq_path
        outputs["results_receipt"] = rec_path

    if vr_frames:
        combined_vr = apply_arrow_schema(
            pd.concat(vr_frames, ignore_index=True),
            ENHANCED_VOTING_VR_SCHEMA,
        )
        pq_path, rec_path = write_parquet_with_receipt(
            combined_vr,
            target_dir / "enhanced_voting_vr.parquet",
            source_urls=vr_urls,
            entity_grain=ENTITY_GRAIN,
            tier=CONNECTOR_TIER,
            raw_sha256=vr_shas,
            extra_meta={"connector": CONNECTOR_NAME, "targets": list(targets)},
        )
        outputs["vr_parquet"] = pq_path
        outputs["vr_receipt"] = rec_path

    if stats_frames:
        combined_st = apply_arrow_schema(
            pd.concat(stats_frames, ignore_index=True),
            ENHANCED_VOTING_STATS_SCHEMA,
        )
        pq_path, rec_path = write_parquet_with_receipt(
            combined_st,
            target_dir / "enhanced_voting_stats.parquet",
            source_urls=stats_urls,
            entity_grain=ENTITY_GRAIN,
            tier=CONNECTOR_TIER,
            raw_sha256=stats_shas,
            extra_meta={"connector": CONNECTOR_NAME, "targets": list(targets)},
        )
        outputs["stats_parquet"] = pq_path
        outputs["stats_receipt"] = rec_path

    if ut_canvass_frames:
        combined_ut = apply_arrow_schema(
            pd.concat(ut_canvass_frames, ignore_index=True),
            UT_CANVASS_STATS_SCHEMA,
        )
        pq_path, rec_path = write_parquet_with_receipt(
            combined_ut,
            target_dir / "enhanced_voting_ut_canvass.parquet",
            source_urls=ut_canvass_urls,
            entity_grain=ENTITY_GRAIN,
            tier=CONNECTOR_TIER,
            raw_sha256=ut_canvass_shas,
            extra_meta={
                "connector": CONNECTOR_NAME,
                "county_count": len(ut_canvass_frames),
                "refused_reports": [
                    r for r in ut_refused_reports if r["report_kind"] == "canvass_stats"
                ],
            },
        )
        outputs["ut_canvass_parquet"] = pq_path
        outputs["ut_canvass_receipt"] = rec_path

    if ut_cvr_frames:
        combined_cvr = apply_arrow_schema(
            pd.concat(ut_cvr_frames, ignore_index=True),
            UT_CVR_SUMMARY_SCHEMA,
        )
        pq_path, rec_path = write_parquet_with_receipt(
            combined_cvr,
            target_dir / "enhanced_voting_ut_cvr_summary.parquet",
            source_urls=ut_cvr_urls,
            entity_grain=ENTITY_GRAIN,
            tier=CONNECTOR_TIER,
            raw_sha256=ut_cvr_shas,
            extra_meta={
                "connector": CONNECTOR_NAME,
                "county_count": len(ut_cvr_frames),
                "refused_reports": [
                    r for r in ut_refused_reports if r["report_kind"] == "public_cvr"
                ],
            },
        )
        outputs["ut_cvr_parquet"] = pq_path
        outputs["ut_cvr_receipt"] = rec_path

    logger.success(f"Enhanced Voting run complete ({len(outputs) // 2} table(s)).")
    return outputs


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Run Enhanced Voting Tier A protocol engine (AZ, RI, UT, VA, WA)."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument("--out-dir", type=Path, default=None, help="Direct output directory.")
    parser.add_argument(
        "--targets",
        nargs="+",
        default=["ri_2026", "ut_2026", "va_2026", "wa_2026"],
        help=f"Target keys from {sorted(ENHANCED_VOTING_TARGETS)}.",
    )
    parser.add_argument(
        "--ut-canvass",
        action="store_true",
        help="Also fetch and parse UT 29-county Standardized Canvass Statistics workbooks.",
    )
    parser.add_argument(
        "--ut-cvr",
        action="store_true",
        help="Also fetch and aggregate UT 29-county Public CVR workbooks.",
    )
    parser.add_argument(
        "--max-ut-counties",
        type=int,
        default=None,
        help="Optional cap on UT county Excel workbooks (for smoke runs).",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Fail-closed offline mode using cached raw files only.",
    )
    args = parser.parse_args(argv)
    out = run_enhanced_voting(
        args.data_dir,
        targets=args.targets,
        include_ut_canvass_xlsx=args.ut_canvass,
        include_ut_cvr_xlsx=args.ut_cvr,
        max_ut_counties=args.max_ut_counties,
        out_dir=args.out_dir,
        offline=args.skip_downloads,
    )
    print(json.dumps({k: str(v) for k, v in out.items()}, indent=2))


__all__ = [
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "ENHANCED_VOTING_RESULTS_SCHEMA",
    "ENHANCED_VOTING_STATS_SCHEMA",
    "ENHANCED_VOTING_TARGETS",
    "ENHANCED_VOTING_VR_SCHEMA",
    "ENTITY_GRAIN",
    "UTPublicReport",
    "UT_CANVASS_STATS_SCHEMA",
    "UT_CVR_SUMMARY_SCHEMA",
    "WA_COUNTY_CODE_MAP",
    "EnhancedVotingTarget",
    "extract_count_group_map",
    "extract_localized_text",
    "extract_ut_public_reports",
    "file_sha256",
    "normalize_vote_mode",
    "parse_az_export_json",
    "parse_ballot_items_json",
    "parse_ess_two_row_wide_csv",
    "parse_stats_json",
    "parse_ut_canvass_stats_xlsx",
    "parse_ut_public_cvr_xlsx",
    "parse_vr_json",
    "parse_wa_precinct_csv",
    "run_enhanced_voting",
]


if __name__ == "__main__":
    main()
