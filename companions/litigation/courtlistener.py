"""CourtListener REST API v4 voting & election litigation connector (Tier B).

Queries Free Law Project's CourtListener REST API v4 ``/search/`` endpoint for federal and
state election-administration / Voting Rights Act opinions, normalizes court geography to
``State_Abbr`` and ``federal_circuit``, and emits BOTH:

1. Opinion-level Parquet (``courtlistener_opinions.parquet``, ``entity_grain="public_official"``)
2. Court/state-year aggregate counts Parquet (``courtlistener_court_state_year.parquet``,
   ``entity_grain="voter_aggregate"``)

Critical CourtListener v4 API rules handled here:
- **Authentication:** Requires ``Authorization: Token {COURTLISTENER_API_TOKEN}`` loaded via
  :func:`companions.common.load_env_key` (never logged or written into receipts/caches).
- **Cursor pagination gotcha:** CourtListener v4 ``/search/`` ignores ``page_size`` (fixed
  20 results/page) and paginates strictly via the ``next`` cursor URL returned in each JSON
  payload. :func:`fetch_courtlistener_search` follows ``next`` verbatim (verifying same-host
  origin before attaching credentials), enforces ``max_pages`` and polite ``sleep_seconds``
  pacing, and fails closed on cursor loops.
- **Court geography mapping:** Maps all 94 US Federal District Courts (plus bankruptcy courts)
  and 56 US state/territorial court systems to ``State_Abbr`` (preserving ``federal_circuit``
  for federal district & appellate courts while leaving ``State_Abbr = <NA>`` on multi-state
  federal appellate circuits and SCOTUS).
- **Offline mode:** ``offline=True`` rebuilds deterministically from cached raw JSON in
  ``data/raw/companions_api/litigation/courtlistener/`` or verifies existing Parquets against
  sibling ``.sha256.json`` receipts via :func:`companions.common.verify_parquet_receipt` with
  zero network access and without requiring ``COURTLISTENER_API_TOKEN``.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
import json
from pathlib import Path
import re
import time
from typing import Any
from urllib import parse

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa

from companions.common import (
    ConnectorTier,
    EntityGrain,
    load_env_key,
    normalize_state_abbr,
    paths_for,
    receipt_path_for,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from eavs.download import DEFAULT_USER_AGENT
from eavs.fips import EAVS_STATE_ABBRS
from eavs.io import (
    apply_arrow_schema,
    clean_opt_str_scalar,
    file_sha256,
    normalize_year_state_keys,
    parse_nonneg_int,
    write_text_atomic,
)

CONNECTOR_TIER: ConnectorTier = "B"
ENTITY_GRAIN: EntityGrain = "public_official"
AGGREGATE_ENTITY_GRAIN: EntityGrain = "voter_aggregate"
SUBDIR: str = "litigation/courtlistener"

COURTLISTENER_SEARCH_URL: str = "https://www.courtlistener.com/api/rest/v4/search/"
API_TOKEN_ENV_VAR: str = "COURTLISTENER_API_TOKEN"
DEFAULT_SEARCH_QUERY: str = '"Voting Rights Act" OR "NVRA" OR "Help America Vote Act"'
DEFAULT_SEARCH_TYPE: str = "o"
DEFAULT_MAX_PAGES: int = 25
DEFAULT_SLEEP_SECONDS: float = 0.25

RAW_JSON_FILENAME: str = "courtlistener_search_raw.json"
OPINIONS_PARQUET_NAME: str = "courtlistener_opinions.parquet"
COURT_STATE_YEAR_PARQUET_NAME: str = "courtlistener_court_state_year.parquet"

# All 94 US Federal District Courts: CourtListener court_id -> (State_Abbr, federal_circuit).
FEDERAL_DISTRICT_COURTS: dict[str, tuple[str, str]] = {
    # 1st Circuit
    "med": ("ME", "1"),
    "mad": ("MA", "1"),
    "nhd": ("NH", "1"),
    "prd": ("PR", "1"),
    "rid": ("RI", "1"),
    # 2nd Circuit
    "ctd": ("CT", "2"),
    "nyed": ("NY", "2"),
    "nynd": ("NY", "2"),
    "nysd": ("NY", "2"),
    "nywd": ("NY", "2"),
    "vtd": ("VT", "2"),
    # 3rd Circuit
    "ded": ("DE", "3"),
    "njd": ("NJ", "3"),
    "paed": ("PA", "3"),
    "pamd": ("PA", "3"),
    "pawd": ("PA", "3"),
    "vid": ("VI", "3"),
    # 4th Circuit
    "mdd": ("MD", "4"),
    "nced": ("NC", "4"),
    "ncmd": ("NC", "4"),
    "ncwd": ("NC", "4"),
    "scd": ("SC", "4"),
    "vaed": ("VA", "4"),
    "vawd": ("VA", "4"),
    "wvnd": ("WV", "4"),
    "wvsd": ("WV", "4"),
    # 5th Circuit
    "laed": ("LA", "5"),
    "lamd": ("LA", "5"),
    "lawd": ("LA", "5"),
    "msnd": ("MS", "5"),
    "mssd": ("MS", "5"),
    "txed": ("TX", "5"),
    "txnd": ("TX", "5"),
    "txsd": ("TX", "5"),
    "txwd": ("TX", "5"),
    # 6th Circuit
    "kyed": ("KY", "6"),
    "kywd": ("KY", "6"),
    "mied": ("MI", "6"),
    "miwd": ("MI", "6"),
    "ohnd": ("OH", "6"),
    "ohsd": ("OH", "6"),
    "tned": ("TN", "6"),
    "tnmd": ("TN", "6"),
    "tnwd": ("TN", "6"),
    # 7th Circuit
    "ilcd": ("IL", "7"),
    "ilnd": ("IL", "7"),
    "ilsd": ("IL", "7"),
    "innd": ("IN", "7"),
    "insd": ("IN", "7"),
    "wied": ("WI", "7"),
    "wiwd": ("WI", "7"),
    # 8th Circuit
    "ared": ("AR", "8"),
    "arwd": ("AR", "8"),
    "iand": ("IA", "8"),
    "iasd": ("IA", "8"),
    "mnd": ("MN", "8"),
    "moed": ("MO", "8"),
    "mowd": ("MO", "8"),
    "ned": ("NE", "8"),
    "ndd": ("ND", "8"),
    "sdd": ("SD", "8"),
    # 9th Circuit
    "akd": ("AK", "9"),
    "azd": ("AZ", "9"),
    "cacd": ("CA", "9"),
    "caed": ("CA", "9"),
    "cand": ("CA", "9"),
    "casd": ("CA", "9"),
    "gud": ("GU", "9"),
    "hid": ("HI", "9"),
    "idd": ("ID", "9"),
    "mtd": ("MT", "9"),
    "nmid": ("MP", "9"),
    "nvd": ("NV", "9"),
    "ord": ("OR", "9"),
    "waed": ("WA", "9"),
    "wawd": ("WA", "9"),
    # 10th Circuit
    "cod": ("CO", "10"),
    "ksd": ("KS", "10"),
    "nmd": ("NM", "10"),
    "oked": ("OK", "10"),
    "oknd": ("OK", "10"),
    "okwd": ("OK", "10"),
    "utd": ("UT", "10"),
    "wyd": ("WY", "10"),
    # 11th Circuit
    "almd": ("AL", "11"),
    "alnd": ("AL", "11"),
    "alsd": ("AL", "11"),
    "flmd": ("FL", "11"),
    "flnd": ("FL", "11"),
    "flsd": ("FL", "11"),
    "gamd": ("GA", "11"),
    "gand": ("GA", "11"),
    "gasd": ("GA", "11"),
    # D.C. Circuit
    "dcd": ("DC", "DC"),
}

FEDERAL_APPELLATE_COURTS: dict[str, str] = {
    "ca1": "1",
    "ca2": "2",
    "ca3": "3",
    "ca4": "4",
    "ca5": "5",
    "ca6": "6",
    "ca7": "7",
    "ca8": "8",
    "ca9": "9",
    "ca10": "10",
    "ca11": "11",
    "cadc": "DC",
    "cafc": "FED",
    "bap1": "1",
    "bap2": "2",
    "bap6": "6",
    "bap8": "8",
    "bap9": "9",
    "bap10": "10",
}

FEDERAL_SPECIAL_COURTS: frozenset[str] = frozenset(
    {
        "acca",
        "afcca",
        "armfor",
        "bva",
        "cavc",
        "ccpa",
        "cgcca",
        "cit",
        "com",
        "cusc",
        "fisc",
        "fiscr",
        "jpml",
        "mspb",
        "nmcca",
        "reglrailreorgct",
        "tax",
        "teca",
        "uscfc",
    }
)

# 3+ char CourtListener state/territorial court_id prefixes (matched longest-first).
_LONG_STATE_COURT_PREFIXES: tuple[tuple[str, str], ...] = tuple(
    sorted(
        (
            ("alaska", "AK"),
            ("amsam", "AS"),
            ("asamoa", "AS"),
            ("idaho", "ID"),
            ("guam", "GU"),
            ("ariz", "AZ"),
            ("colo", "CO"),
            ("conn", "CT"),
            ("iowa", "IA"),
            ("mass", "MA"),
            ("mich", "MI"),
            ("minn", "MN"),
            ("miss", "MS"),
            ("mont", "MT"),
            ("ohio", "OH"),
            ("okla", "OK"),
            ("penn", "PA"),
            ("tenn", "TN"),
            ("utah", "UT"),
            ("wash", "WA"),
            ("ala", "AL"),
            ("ark", "AR"),
            ("cal", "CA"),
            ("del", "DE"),
            ("fla", "FL"),
            ("haw", "HI"),
            ("ill", "IL"),
            ("ind", "IN"),
            ("kan", "KS"),
            ("neb", "NE"),
            ("nev", "NV"),
            ("nmi", "MP"),
            ("tex", "TX"),
            ("wis", "WI"),
            ("wva", "WV"),
            ("wyo", "WY"),
        ),
        key=lambda item: -len(item[0]),
    )
)

# 2-char CourtListener state/territorial court_id prefixes (exact or followed by a court suffix).
_SHORT_STATE_COURT_PREFIXES: dict[str, str] = {
    "dc": "DC",
    "ga": "GA",
    "ky": "KY",
    "la": "LA",
    "md": "MD",
    "me": "ME",
    "mo": "MO",
    "mp": "MP",
    "nc": "NC",
    "nd": "ND",
    "nh": "NH",
    "nj": "NJ",
    "nm": "NM",
    "ny": "NY",
    "or": "OR",
    "pa": "PA",
    "pr": "PR",
    "ri": "RI",
    "sc": "SC",
    "sd": "SD",
    "va": "VA",
    "vi": "VI",
    "vt": "VT",
}

_STATE_COURT_SUFFIX_STARTS: tuple[str, ...] = (
    "ag",
    "app",
    "bank",
    "board",
    "bus",
    "ch",
    "cir",
    "civ",
    "claims",
    "comm",
    "court",
    "crim",
    "ct",
    "dist",
    "fam",
    "just",
    "juv",
    "land",
    "mag",
    "mun",
    "panel",
    "prob",
    "spec",
    "sup",
    "sur",
    "tax",
    "tc",
    "trib",
    "work",
)

# Full state/territory name fallback (sorted longest-first so "West Virginia" precedes "Virginia").
_STATE_FULL_NAME_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = tuple(
    (re.compile(rf"\b{re.escape(name)}\b", re.IGNORECASE), abbr)
    for name, abbr in sorted(
        (
            ("Northern Mariana Islands", "MP"),
            ("District of Columbia", "DC"),
            ("U.S. Virgin Islands", "VI"),
            ("American Samoa", "AS"),
            ("North Carolina", "NC"),
            ("South Carolina", "SC"),
            ("Virgin Islands", "VI"),
            ("New Hampshire", "NH"),
            ("West Virginia", "WV"),
            ("Massachusetts", "MA"),
            ("North Dakota", "ND"),
            ("Pennsylvania", "PA"),
            ("Rhode Island", "RI"),
            ("South Dakota", "SD"),
            ("Connecticut", "CT"),
            ("Mississippi", "MS"),
            ("Puerto Rico", "PR"),
            ("California", "CA"),
            ("New Jersey", "NJ"),
            ("New Mexico", "NM"),
            ("Washington", "WA"),
            ("Louisiana", "LA"),
            ("Minnesota", "MN"),
            ("Tennessee", "TN"),
            ("Wisconsin", "WI"),
            ("Arkansas", "AR"),
            ("Colorado", "CO"),
            ("Delaware", "DE"),
            ("Illinois", "IL"),
            ("Kentucky", "KY"),
            ("Maryland", "MD"),
            ("Michigan", "MI"),
            ("Missouri", "MO"),
            ("Nebraska", "NE"),
            ("New York", "NY"),
            ("Oklahoma", "OK"),
            ("Virginia", "VA"),
            ("Alabama", "AL"),
            ("Arizona", "AZ"),
            ("Florida", "FL"),
            ("Georgia", "GA"),
            ("Indiana", "IN"),
            ("Montana", "MT"),
            ("Vermont", "VT"),
            ("Wyoming", "WY"),
            ("Alaska", "AK"),
            ("Hawaii", "HI"),
            ("Kansas", "KS"),
            ("Nevada", "NV"),
            ("Oregon", "OR"),
            ("Idaho", "ID"),
            ("Maine", "ME"),
            ("Texas", "TX"),
            ("Guam", "GU"),
            ("Iowa", "IA"),
            ("Ohio", "OH"),
            ("Utah", "UT"),
        ),
        key=lambda item: -len(item[0]),
    )
)

_CIRCUIT_NAME_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"\b(?:first|1st)\s+circuit\b", re.IGNORECASE), "1"),
    (re.compile(r"\b(?:second|2nd|2d)\s+circuit\b", re.IGNORECASE), "2"),
    (re.compile(r"\b(?:third|3rd|3d)\s+circuit\b", re.IGNORECASE), "3"),
    (re.compile(r"\b(?:fourth|4th)\s+circuit\b", re.IGNORECASE), "4"),
    (re.compile(r"\b(?:fifth|5th)\s+circuit\b", re.IGNORECASE), "5"),
    (re.compile(r"\b(?:sixth|6th)\s+circuit\b", re.IGNORECASE), "6"),
    (re.compile(r"\b(?:seventh|7th)\s+circuit\b", re.IGNORECASE), "7"),
    (re.compile(r"\b(?:eighth|8th)\s+circuit\b", re.IGNORECASE), "8"),
    (re.compile(r"\b(?:ninth|9th)\s+circuit\b", re.IGNORECASE), "9"),
    (re.compile(r"\b(?:tenth|10th)\s+circuit\b", re.IGNORECASE), "10"),
    (re.compile(r"\b(?:eleventh|11th)\s+circuit\b", re.IGNORECASE), "11"),
    (re.compile(r"\b(?:d\.?\s*c\.?|district of columbia)\s+circuit\b", re.IGNORECASE), "DC"),
    (re.compile(r"\bfederal\s+circuit\b", re.IGNORECASE), "FED"),
)

_JURISDICTION_LEVEL_MAP: dict[str, str] = {
    "F": "federal_appellate",
    "FEDERAL APPELLATE": "federal_appellate",
    "FD": "federal_district",
    "FEDERAL DISTRICT": "federal_district",
    "FB": "federal_bankruptcy",
    "FEDERAL BANKRUPTCY": "federal_bankruptcy",
    "FBP": "federal_appellate",
    "FEDERAL BANKRUPTCY PANEL": "federal_appellate",
    "FS": "federal_special",
    "FEDERAL SPECIAL": "federal_special",
    "S": "state_supreme",
    "STATE SUPREME": "state_supreme",
    "SA": "state_appellate",
    "STATE APPELLATE": "state_appellate",
    "ST": "state_trial",
    "STATE TRIAL": "state_trial",
    "SS": "state_special",
    "STATE SPECIAL": "state_special",
    "SAG": "state_ag",
    "STATE ATTORNEY GENERAL": "state_ag",
    "T": "tribal",
    "TRIBAL": "tribal",
    "TRS": "territorial",
    "TERRITORIAL": "territorial",
}

_ISO_DATE_PREFIX_RE: re.Pattern[str] = re.compile(r"^(\d{4})-(\d{2})-(\d{2})")
_YEAR_PREFIX_RE: re.Pattern[str] = re.compile(r"^(\d{4})\b")

_OPINION_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("cluster_id", pa.string()),
    ("docket_id", pa.int64()),
    ("opinion_id", pa.int64()),
    ("Year", pa.int64()),
    ("date_filed", pa.string()),
    ("State_Abbr", pa.string()),
    ("federal_circuit", pa.string()),
    ("court_id", pa.string()),
    ("court_name", pa.string()),
    ("court_jurisdiction", pa.string()),
    ("court_level", pa.string()),
    ("case_name", pa.string()),
    ("case_name_full", pa.string()),
    ("docket_number", pa.string()),
    ("citation", pa.string()),
    ("citations_all", pa.string()),
    ("cite_count", pa.int64()),
    ("status", pa.string()),
    ("judge", pa.string()),
    ("suit_nature", pa.string()),
    ("absolute_url", pa.string()),
    ("search_query", pa.string()),
)

_COURT_STATE_YEAR_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("federal_circuit", pa.string()),
    ("court_level", pa.string()),
    ("court_id", pa.string()),
    ("opinion_count", pa.int64()),
    ("published_opinion_count", pa.int64()),
    ("unique_docket_count", pa.int64()),
    ("total_cite_count", pa.int64()),
)

_STATE_YEAR_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("opinion_count", pa.int64()),
    ("federal_district_opinion_count", pa.int64()),
    ("state_court_opinion_count", pa.int64()),
    ("published_opinion_count", pa.int64()),
    ("unique_docket_count", pa.int64()),
    ("total_cite_count", pa.int64()),
)

_STATE_DIM_REL = RelationshipSpec(
    from_columns=("State_Abbr",),
    to_dataset="dim_state",
    to_columns=("State_Abbr",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description=(
        "Foreign key to single-PK dim_state (nulls skipped for SCOTUS and multi-state "
        "federal appellate circuits)."
    ),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "courtlistener_opinions": DatasetSpec(
        dataset_id="litigation_courtlistener_opinions",
        table_name="courtlistener_opinions",
        tier=CONNECTOR_TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=("cluster_id",),
        relationships=(_STATE_DIM_REL,),
        concept_tags={"Year": "calendar-year"},
        caveats=(
            "State_Abbr is intentionally null on SCOTUS and multi-state federal appellate circuit "
            "opinions (federal_circuit is populated instead).",
            "cluster_id is emitted as canonical RefSpec Utf8 (^[0-9]{1,12}$).",
        ),
        description=(
            "Opinion-level CourtListener REST API v4 voting and election-administration rulings "
            "(public_official grain) with court geography mapped to State_Abbr and federal_circuit."
        ),
        physical_name=OPINIONS_PARQUET_NAME,
        tags=("litigation", "courtlistener", "opinions", "judicial"),
    ),
    "courtlistener_court_state_year": DatasetSpec(
        dataset_id="litigation_courtlistener_court_state_year",
        table_name="courtlistener_court_state_year",
        tier=CONNECTOR_TIER,
        origin="rule",
        entity_grain=AGGREGATE_ENTITY_GRAIN,
        primary_key=(),
        relationships=(_STATE_DIM_REL,),
        concept_tags={"Year": "calendar-year"},
        caveats=(
            "Derived aggregation of courtlistener_opinions by "
            "(Year, State_Abbr, federal_circuit, court_level, court_id); preserves appellate and "
            "SCOTUS rows with null State_Abbr.",
        ),
        description=(
            "Court- and state-by-calendar-year counts of CourtListener election litigation "
            "opinions, published rulings, unique dockets, and total citations."
        ),
        physical_name=COURT_STATE_YEAR_PARQUET_NAME,
        tags=("litigation", "courtlistener", "aggregate", "judicial"),
    ),
}


@dataclass(frozen=True)
class CourtListenerFetchResult:
    """Raw pagination result returned by :func:`fetch_courtlistener_search`."""

    records: list[dict[str, Any]]
    pages_fetched: int
    total_count_reported: int | None
    truncated_at_max_pages: bool
    query: str
    search_type: str
    endpoint: str


@dataclass(frozen=True)
class CourtListenerOutputs:
    """Artifacts written or verified by :func:`run_courtlistener`."""

    raw_json_path: Path | None
    raw_sha256: str | None
    opinions_parquet_path: Path
    opinions_receipt_path: Path
    court_state_year_parquet_path: Path
    court_state_year_receipt_path: Path
    opinion_row_count: int
    court_state_year_row_count: int
    pages_fetched: int | None
    truncated_at_max_pages: bool | None
    reused_verified_receipts: bool = False


def resolve_court_geography(
    court_id: str | None,
    *,
    court_jurisdiction: str | None = None,
    court_name: str | None = None,
) -> tuple[str | None, str | None, str]:
    """Map CourtListener court metadata to ``(State_Abbr, federal_circuit, court_level)``.

    Rules:
    - SCOTUS (``scotus``): ``(None, None, "scotus")``.
    - Federal appellate circuits (``ca1``..``ca11``, ``cadc``, ``cafc``, ``bap*``):
      ``(None, circuit, "federal_appellate")`` so multi-state circuits never fabricate a state.
    - All 94 US Federal District Courts (e.g. ``almd``, ``txwd``, ``nysd``, ``dcd``, ``prd``,
      ``vid``, ``gud``, ``nmid``): ``(State_Abbr, circuit, "federal_district")``.
    - US Federal Bankruptcy Courts (``{district_stem}b``): ``(State_Abbr, circuit,
      "federal_bankruptcy")``.
    - State & territorial courts: ``(State_Abbr, None, state_level)``.
    """
    cid = (clean_opt_str_scalar(court_id) or "").lower()
    jur_raw = (clean_opt_str_scalar(court_jurisdiction) or "").upper()
    cname = clean_opt_str_scalar(court_name) or ""
    jur_level = _JURISDICTION_LEVEL_MAP.get(jur_raw)

    if cid == "scotus" or "supreme court of the united states" in cname.lower():
        return None, None, "scotus"

    if cid in FEDERAL_APPELLATE_COURTS:
        return None, FEDERAL_APPELLATE_COURTS[cid], "federal_appellate"

    if cid in FEDERAL_DISTRICT_COURTS:
        st, circ = FEDERAL_DISTRICT_COURTS[cid]
        return st, circ, "federal_district"

    if cid == "nebraskab":
        return "NE", "8", "federal_bankruptcy"

    # Federal bankruptcy courts follow the exact district stem + "b" convention
    # (except Nebraska, where CourtListener uses "nebraskab" because "neb" is NE Supreme Court).
    is_state_jur = jur_level is not None and jur_level.startswith("state_")
    if len(cid) >= 3 and cid.endswith("b") and cid != "neb" and not is_state_jur:
        district_candidate = f"{cid[:-1]}d"
        if district_candidate in FEDERAL_DISTRICT_COURTS:
            st, circ = FEDERAL_DISTRICT_COURTS[district_candidate]
            return st, circ, "federal_bankruptcy"

    if cid in FEDERAL_SPECIAL_COURTS:
        return None, None, "federal_special"

    # Respect federal appellate/special jurisdiction codes: never fabricate State_Abbr.
    if jur_level in {"federal_appellate", "federal_special"}:
        circuit = _infer_circuit_from_name(cname)
        return None, circuit, jur_level

    # Match 3+ char state/territorial court_id prefixes first (avoids 2-letter ambiguity).
    state_abbr: str | None = None
    for prefix, abbr in _LONG_STATE_COURT_PREFIXES:
        if cid == prefix or cid.startswith(prefix):
            state_abbr = abbr
            break

    # Match 2-char state/territorial court_id prefixes only when exact, followed by a known
    # court-type suffix, or confirmed by a state jurisdiction code.
    if state_abbr is None and len(cid) >= 2 and cid[:2] in _SHORT_STATE_COURT_PREFIXES:
        rest = cid[2:]
        is_state_jur = jur_level is not None and jur_level.startswith("state_")
        if not rest or is_state_jur or rest.startswith(_STATE_COURT_SUFFIX_STARTS):
            state_abbr = _SHORT_STATE_COURT_PREFIXES[cid[:2]]

    # Fallback: match full state/territory name in human-readable court name.
    if state_abbr is None and cname:
        for pattern, abbr in _STATE_FULL_NAME_PATTERNS:
            if pattern.search(cname):
                state_abbr = abbr
                break

    if state_abbr is not None:
        if jur_level == "federal_district":
            return state_abbr, _infer_circuit_from_name(cname), "federal_district"
        if jur_level == "federal_bankruptcy":
            return state_abbr, _infer_circuit_from_name(cname), "federal_bankruptcy"
        if jur_level is not None and jur_level.startswith("state_"):
            return state_abbr, None, jur_level
        return state_abbr, None, _infer_state_court_level(cid, cname)

    if jur_level is not None:
        return None, _infer_circuit_from_name(cname), jur_level

    circuit = _infer_circuit_from_name(cname)
    if circuit is not None:
        return None, circuit, "federal_appellate"
    return None, None, "other"


def _infer_circuit_from_name(court_name: str) -> str | None:
    for pattern, circuit in _CIRCUIT_NAME_PATTERNS:
        if pattern.search(court_name):
            return circuit
    return None


def _infer_state_court_level(court_id: str, court_name: str) -> str:
    low_id = court_id.lower()
    low_name = court_name.lower()
    if "attorney general" in low_name or low_id.endswith("ag"):
        return "state_ag"
    if (
        "app" in low_id
        or "commw" in low_id
        or "appellate" in low_name
        or "commonwealth court" in low_name
        or ("court of appeals" in low_name and "supreme court of appeals" not in low_name)
    ):
        return "state_appellate"
    if (
        any(tok in low_id for tok in ("super", "dist", "circt", "fam", "sur", "trial", "civ"))
        or "superior court" in low_name
        or "circuit court" in low_name
        or "district court" in low_name
        or "trial court" in low_name
    ):
        return "state_trial"
    if "tax" in low_id or "tax court" in low_name or "chancery" in low_name:
        return "state_special"
    return "state_supreme"


def _parse_date_filed(raw_date: object) -> tuple[str | None, int | None]:
    text = clean_opt_str_scalar(raw_date)
    if text is None:
        return None, None
    match = _ISO_DATE_PREFIX_RE.match(text)
    if match:
        iso_str = f"{match.group(1)}-{match.group(2)}-{match.group(3)}"
        return iso_str, int(match.group(1))
    ymatch = _YEAR_PREFIX_RE.match(text)
    if ymatch:
        return None, int(ymatch.group(1))
    return None, None


def _parse_citations(raw_citation: object) -> tuple[str | None, str | None]:
    if raw_citation is None:
        return None, None
    items: list[str] = []
    if isinstance(raw_citation, (list, tuple)):
        for entry in raw_citation:
            cleaned = clean_opt_str_scalar(entry)
            if cleaned is not None and cleaned not in items:
                items.append(cleaned)
    else:
        cleaned = clean_opt_str_scalar(raw_citation)
        if cleaned is not None:
            items.append(cleaned)
    if not items:
        return None, None
    return items[0], "; ".join(items)


def _extract_opinion_id(rec: Mapping[str, Any]) -> int | None:
    direct = parse_nonneg_int(rec.get("opinion_id"))
    if direct is not None:
        return direct
    opinions = rec.get("opinions")
    if isinstance(opinions, list) and opinions:
        first = opinions[0]
        if isinstance(first, Mapping):
            nested = parse_nonneg_int(first.get("id"))
            if nested is not None:
                return nested
    return parse_nonneg_int(rec.get("id"))


def _validate_next_cursor_url(next_url: str, *, expected_endpoint: str) -> str:
    """Resolve relative ``next`` URLs and fail closed if the host changes (credential guard)."""
    resolved = parse.urljoin(expected_endpoint, next_url.strip())
    exp_parsed = parse.urlparse(expected_endpoint)
    got_parsed = parse.urlparse(resolved)
    if got_parsed.scheme not in {"http", "https"}:
        raise ValueError(f"CourtListener pagination returned invalid URL scheme: {resolved!r}")
    if exp_parsed.scheme == "https" and got_parsed.scheme != "https":
        raise ValueError(
            f"CourtListener pagination 'next' URL downgraded HTTPS to {got_parsed.scheme!r}."
        )
    if got_parsed.username is not None or got_parsed.password is not None:
        raise ValueError("CourtListener pagination 'next' URL must not contain embedded userinfo.")
    if (got_parsed.hostname or "").lower() != (exp_parsed.hostname or "").lower():
        raise ValueError(
            f"CourtListener pagination 'next' URL host mismatch: expected "
            f"{exp_parsed.hostname!r}, got {got_parsed.hostname!r}."
        )
    if got_parsed.port != exp_parsed.port:
        raise ValueError(
            f"CourtListener pagination 'next' URL port mismatch: expected "
            f"{exp_parsed.port!r}, got {got_parsed.port!r}."
        )
    return resolved


def fetch_courtlistener_search(
    *,
    query: str = DEFAULT_SEARCH_QUERY,
    api_token: str | None = None,
    env_file: Path | None = None,
    endpoint: str = COURTLISTENER_SEARCH_URL,
    search_type: str = DEFAULT_SEARCH_TYPE,
    filed_after: str | None = None,
    filed_before: str | None = None,
    court: str | None = None,
    order_by: str | None = None,
    max_pages: int = DEFAULT_MAX_PAGES,
    sleep_seconds: float = DEFAULT_SLEEP_SECONDS,
    sleep_fn: Callable[[float], None] = time.sleep,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = 60.0,
) -> CourtListenerFetchResult:
    """Paginate CourtListener REST v4 ``/search/`` strictly via the ``next`` cursor URL.

    CourtListener v4 ignores ``page_size`` (fixed 20/page) and supplies cursor URLs in
    ``payload["next"]``. Page 1 passes query params; subsequent pages request the exact
    ``next`` URL verbatim with ``Authorization: Token <COURTLISTENER_API_TOKEN>``.
    """
    if max_pages < 1:
        raise ValueError(f"max_pages must be >= 1, got {max_pages!r}.")
    if sleep_seconds < 0:
        raise ValueError(f"sleep_seconds must be >= 0, got {sleep_seconds!r}.")
    clean_query = str(query).strip()
    if not clean_query:
        raise ValueError("CourtListener search query cannot be empty.")

    token = (
        api_token.strip()
        if isinstance(api_token, str) and api_token.strip()
        else load_env_key(API_TOKEN_ENV_VAR, required=True, env_file=env_file)
    )
    assert token is not None

    auth_headers = {
        "Authorization": f"Token {token}",
        "Accept": "application/json",
        "User-Agent": DEFAULT_USER_AGENT,
    }
    first_params: dict[str, str] = {
        "q": clean_query,
        "type": str(search_type).strip() or DEFAULT_SEARCH_TYPE,
    }
    if filed_after:
        first_params["filed_after"] = str(filed_after).strip()
    if filed_before:
        first_params["filed_before"] = str(filed_before).strip()
    if court:
        first_params["court"] = str(court).strip()
    if order_by:
        first_params["order_by"] = str(order_by).strip()

    own_client = client is None
    active_client = (
        httpx.Client(
            headers={"User-Agent": DEFAULT_USER_AGENT},
            follow_redirects=True,
            timeout=timeout,
            transport=transport,
        )
        if own_client
        else client
    )
    assert active_client is not None

    records: list[dict[str, Any]] = []
    seen_urls: set[str] = set()
    next_url: str | None = endpoint
    pages_fetched = 0
    total_count_reported: int | None = None
    truncated = False

    try:
        while next_url is not None and pages_fetched < max_pages:
            if pages_fetched > 0 and sleep_seconds > 0:
                sleep_fn(sleep_seconds)

            is_first = pages_fetched == 0
            req_url = next_url
            if not is_first:
                if req_url in seen_urls:
                    raise RuntimeError(
                        f"CourtListener pagination cursor loop detected on URL: {req_url}"
                    )
                seen_urls.add(req_url)

            resp = active_client.get(
                req_url,
                params=first_params if is_first else None,
                headers=auth_headers,
                timeout=timeout,
            )
            resp.raise_for_status()
            payload = resp.json()
            if not isinstance(payload, dict):
                raise ValueError(
                    f"Expected JSON object from CourtListener search, got {type(payload)}."
                )

            if is_first:
                raw_count = payload.get("count")
                if isinstance(raw_count, int) and not isinstance(raw_count, bool):
                    total_count_reported = raw_count

            batch = payload.get("results", [])
            if not isinstance(batch, list):
                raise ValueError(
                    f"Expected 'results' list from CourtListener search, got {type(batch)}."
                )
            records.extend(item for item in batch if isinstance(item, dict))
            pages_fetched += 1

            raw_next = payload.get("next")
            if not batch or not raw_next:
                next_url = None
                break
            next_url = _validate_next_cursor_url(str(raw_next), expected_endpoint=endpoint)
            if pages_fetched >= max_pages:
                truncated = True
                logger.info(
                    f"CourtListener search reached max_pages={max_pages} cap "
                    f"({len(records)} records fetched; reported count={total_count_reported})."
                )
                break
    finally:
        if own_client:
            active_client.close()

    return CourtListenerFetchResult(
        records=records,
        pages_fetched=pages_fetched,
        total_count_reported=total_count_reported,
        truncated_at_max_pages=truncated,
        query=clean_query,
        search_type=first_params["type"],
        endpoint=endpoint,
    )


def normalize_courtlistener_opinions(
    records: Sequence[Mapping[str, Any]],
    *,
    search_query: str | None = None,
) -> pd.DataFrame:
    """Normalize raw CourtListener v4 ``/search/`` results into an opinion-level DataFrame."""
    if not records:
        return apply_arrow_schema(pd.DataFrame(), _OPINION_SCHEMA)

    rows: list[dict[str, object]] = []
    seen_keys: set[tuple[object, ...]] = set()
    query_val = clean_opt_str_scalar(search_query)

    for rec in records:
        cluster_id_num = parse_nonneg_int(rec.get("cluster_id"))
        cluster_id = str(cluster_id_num) if cluster_id_num is not None else None
        docket_id = parse_nonneg_int(rec.get("docket_id"))
        opinion_id = _extract_opinion_id(rec)

        date_filed, year = _parse_date_filed(rec.get("dateFiled") or rec.get("date_filed"))
        court_id_raw = clean_opt_str_scalar(rec.get("court_id"))
        court_id = court_id_raw.lower() if court_id_raw is not None else None
        court_name = clean_opt_str_scalar(rec.get("court") or rec.get("court_name"))
        court_jurisdiction = clean_opt_str_scalar(
            rec.get("court_jurisdiction") or rec.get("jurisdiction")
        )
        state_abbr, federal_circuit, court_level = resolve_court_geography(
            court_id,
            court_jurisdiction=court_jurisdiction,
            court_name=court_name,
        )

        case_name = clean_opt_str_scalar(rec.get("caseName") or rec.get("case_name"))
        case_name_full = clean_opt_str_scalar(rec.get("caseNameFull") or rec.get("case_name_full"))
        docket_number = clean_opt_str_scalar(rec.get("docketNumber") or rec.get("docket_number"))
        primary_citation, citations_all = _parse_citations(rec.get("citation"))
        cite_count = parse_nonneg_int(
            rec.get("citeCount") if "citeCount" in rec else rec.get("cite_count")
        )
        status = clean_opt_str_scalar(rec.get("status") or rec.get("precedential_status"))
        judge = clean_opt_str_scalar(rec.get("judge"))
        suit_nature = clean_opt_str_scalar(rec.get("suitNature") or rec.get("suit_nature"))
        absolute_url = clean_opt_str_scalar(rec.get("absolute_url"))

        dedup_key: tuple[object, ...] = (
            ("cluster", cluster_id)
            if cluster_id is not None
            else ("fallback", docket_id, opinion_id, date_filed, court_id, case_name)
        )
        if dedup_key in seen_keys:
            continue
        seen_keys.add(dedup_key)

        rows.append(
            {
                "cluster_id": cluster_id,
                "docket_id": docket_id,
                "opinion_id": opinion_id,
                "Year": year,
                "date_filed": date_filed,
                "State_Abbr": state_abbr,
                "federal_circuit": federal_circuit,
                "court_id": court_id,
                "court_name": court_name,
                "court_jurisdiction": court_jurisdiction,
                "court_level": court_level,
                "case_name": case_name,
                "case_name_full": case_name_full,
                "docket_number": docket_number,
                "citation": primary_citation,
                "citations_all": citations_all,
                "cite_count": cite_count,
                "status": status,
                "judge": judge,
                "suit_nature": suit_nature,
                "absolute_url": absolute_url,
                "search_query": query_val,
            }
        )

    out = apply_arrow_schema(pd.DataFrame(rows), _OPINION_SCHEMA)
    if not out.empty:
        out["State_Abbr"] = normalize_state_abbr(out["State_Abbr"])
        non_null_states = set(out["State_Abbr"].dropna().tolist())
        bad_states = sorted(non_null_states - EAVS_STATE_ABBRS)
        if bad_states:
            raise ValueError(f"Unrecognized normalized State_Abbr in CourtListener: {bad_states}")
        out = out.sort_values(
            ["Year", "date_filed", "court_id", "cluster_id", "docket_id"],
            kind="mergesort",
            na_position="last",
        ).reset_index(drop=True)
    return out


def summarize_courtlistener_court_state_year(opinions_df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate normalized CourtListener opinions to court/state-year counts (voter_aggregate).

    Preserves appellate & SCOTUS rows where ``State_Abbr`` is ``<NA>`` alongside state &
    federal-district rows where ``State_Abbr`` is populated.
    """
    if opinions_df.empty:
        return apply_arrow_schema(pd.DataFrame(), _COURT_STATE_YEAR_SCHEMA)

    work = opinions_df[opinions_df["Year"].notna()].copy()
    if work.empty:
        return apply_arrow_schema(pd.DataFrame(), _COURT_STATE_YEAR_SCHEMA)

    work["_is_published"] = (
        work["status"]
        .astype("string")
        .str.strip()
        .str.lower()
        .isin({"published", "precedential"})
        .fillna(False)
        .astype("int64")
    )
    work["_cite_num"] = pd.to_numeric(work["cite_count"], errors="coerce").fillna(0).astype("int64")

    grouped = (
        work.groupby(
            ["Year", "State_Abbr", "federal_circuit", "court_level", "court_id"],
            dropna=False,
            as_index=False,
            sort=True,
        )
        .agg(
            opinion_count=("case_name", "size"),
            published_opinion_count=("_is_published", "sum"),
            unique_docket_count=("docket_id", lambda s: int(s.dropna().nunique())),
            total_cite_count=("_cite_num", "sum"),
        )
        .reset_index(drop=True)
    )
    return apply_arrow_schema(grouped, _COURT_STATE_YEAR_SCHEMA)


def summarize_courtlistener_state_year(opinions_df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate state-attributable CourtListener opinions to unique ``(Year, State_Abbr)`` keys."""
    if opinions_df.empty:
        return apply_arrow_schema(pd.DataFrame(), _STATE_YEAR_SCHEMA)

    work = opinions_df[opinions_df["Year"].notna() & opinions_df["State_Abbr"].notna()].copy()
    if work.empty:
        return apply_arrow_schema(pd.DataFrame(), _STATE_YEAR_SCHEMA)

    work["_is_fed_dist"] = (work["court_level"] == "federal_district").fillna(False).astype("int64")
    work["_is_state_ct"] = (
        work["court_level"].astype("string").str.startswith("state_").fillna(False).astype("int64")
    )
    work["_is_published"] = (
        work["status"]
        .astype("string")
        .str.strip()
        .str.lower()
        .isin({"published", "precedential"})
        .fillna(False)
        .astype("int64")
    )
    work["_cite_num"] = pd.to_numeric(work["cite_count"], errors="coerce").fillna(0).astype("int64")

    grouped = (
        work.groupby(["Year", "State_Abbr"], as_index=False, sort=True)
        .agg(
            opinion_count=("case_name", "size"),
            federal_district_opinion_count=("_is_fed_dist", "sum"),
            state_court_opinion_count=("_is_state_ct", "sum"),
            published_opinion_count=("_is_published", "sum"),
            unique_docket_count=("docket_id", lambda s: int(s.dropna().nunique())),
            total_cite_count=("_cite_num", "sum"),
        )
        .reset_index(drop=True)
    )
    grouped = normalize_year_state_keys(
        grouped,
        context="courtlistener_state_year",
        require_unique=True,
    )
    return apply_arrow_schema(grouped, _STATE_YEAR_SCHEMA)


def _read_raw_json_cache(cache_path: Path) -> tuple[list[dict[str, Any]], dict[str, Any], str]:
    payload = json.loads(cache_path.read_text(encoding="utf-8"))
    if isinstance(payload, list):
        records = [item for item in payload if isinstance(item, dict)]
        meta: dict[str, Any] = {}
    elif isinstance(payload, dict) and isinstance(payload.get("results"), list):
        records = [item for item in payload["results"] if isinstance(item, dict)]
        meta = {k: v for k, v in payload.items() if k != "results"}
    else:
        raise ValueError(f"Malformed CourtListener raw JSON cache at {cache_path}.")
    return records, meta, file_sha256(cache_path)


def _write_raw_json_cache(cache_path: Path, result: CourtListenerFetchResult) -> str:
    payload = {
        "endpoint": result.endpoint,
        "fetched_at_utc": datetime.now(UTC).isoformat(),
        "pages_fetched": result.pages_fetched,
        "query": result.query,
        "results": result.records,
        "search_type": result.search_type,
        "total_count_reported": result.total_count_reported,
        "truncated_at_max_pages": result.truncated_at_max_pages,
    }
    write_text_atomic(json.dumps(payload, indent=2, sort_keys=True) + "\n", cache_path)
    return file_sha256(cache_path)


def run_courtlistener(
    *,
    data_dir: Path | None = None,
    query: str = DEFAULT_SEARCH_QUERY,
    api_token: str | None = None,
    env_file: Path | None = None,
    endpoint: str = COURTLISTENER_SEARCH_URL,
    search_type: str = DEFAULT_SEARCH_TYPE,
    filed_after: str | None = None,
    filed_before: str | None = None,
    court: str | None = None,
    order_by: str | None = None,
    max_pages: int = DEFAULT_MAX_PAGES,
    sleep_seconds: float = DEFAULT_SLEEP_SECONDS,
    sleep_fn: Callable[[float], None] = time.sleep,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = 60.0,
    offline: bool = False,
    force_refresh: bool = False,
) -> CourtListenerOutputs:
    """Fetch (or load offline) CourtListener v4 opinions and write receipt-backed Parquets."""
    layout = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=SUBDIR)
    raw_cache_path = layout.raw_dir / RAW_JSON_FILENAME
    opinions_out = layout.external_dir / OPINIONS_PARQUET_NAME
    counts_out = layout.external_dir / COURT_STATE_YEAR_PARQUET_NAME

    pages_fetched: int | None = None
    truncated: bool | None = None
    total_reported: int | None = None
    effective_query: str = query

    if offline:
        if raw_cache_path.is_file() and raw_cache_path.stat().st_size > 0:
            records, cache_meta, raw_digest = _read_raw_json_cache(raw_cache_path)
            pages_fetched = cache_meta.get("pages_fetched")
            truncated = cache_meta.get("truncated_at_max_pages")
            total_reported = cache_meta.get("total_count_reported")
            effective_query = str(cache_meta.get("query") or query)
        elif opinions_out.is_file() and counts_out.is_file():
            op_rec = verify_parquet_receipt(opinions_out)
            ct_rec = verify_parquet_receipt(counts_out)
            op_extra = op_rec.get("extra_meta") or {}
            logger.success(
                f"CourtListener offline receipt verification passed: "
                f"{op_rec['row_count']} opinions, {ct_rec['row_count']} court/state-year rows."
            )
            return CourtListenerOutputs(
                raw_json_path=None,
                raw_sha256=op_rec.get("raw_sha256"),
                opinions_parquet_path=opinions_out,
                opinions_receipt_path=receipt_path_for(opinions_out),
                court_state_year_parquet_path=counts_out,
                court_state_year_receipt_path=receipt_path_for(counts_out),
                opinion_row_count=int(op_rec["row_count"]),
                court_state_year_row_count=int(ct_rec["row_count"]),
                pages_fetched=op_extra.get("pages_fetched"),
                truncated_at_max_pages=op_extra.get("truncated_at_max_pages"),
                reused_verified_receipts=True,
            )
        else:
            raise FileNotFoundError(
                f"Offline mode (--skip-downloads): missing CourtListener raw JSON cache "
                f"{raw_cache_path} and receipt-backed Parquets ({opinions_out}, {counts_out})."
            )
    else:
        if not force_refresh and raw_cache_path.is_file() and raw_cache_path.stat().st_size > 0:
            records, cache_meta, raw_digest = _read_raw_json_cache(raw_cache_path)
            pages_fetched = cache_meta.get("pages_fetched")
            truncated = cache_meta.get("truncated_at_max_pages")
            total_reported = cache_meta.get("total_count_reported")
            effective_query = str(cache_meta.get("query") or query)
        else:
            fetched = fetch_courtlistener_search(
                query=query,
                api_token=api_token,
                env_file=env_file,
                endpoint=endpoint,
                search_type=search_type,
                filed_after=filed_after,
                filed_before=filed_before,
                court=court,
                order_by=order_by,
                max_pages=max_pages,
                sleep_seconds=sleep_seconds,
                sleep_fn=sleep_fn,
                client=client,
                transport=transport,
                timeout=timeout,
            )
            raw_digest = _write_raw_json_cache(raw_cache_path, fetched)
            records = fetched.records
            pages_fetched = fetched.pages_fetched
            truncated = fetched.truncated_at_max_pages
            total_reported = fetched.total_count_reported
            effective_query = fetched.query

    opinions_df = normalize_courtlistener_opinions(records, search_query=effective_query)
    counts_df = summarize_courtlistener_court_state_year(opinions_df)

    shared_meta: dict[str, Any] = {
        "connector": "courtlistener",
        "pages_fetched": pages_fetched,
        "query": effective_query,
        "search_type": search_type,
        "total_count_reported": total_reported,
        "truncated_at_max_pages": truncated,
    }
    op_pq, op_rec_path = write_parquet_with_receipt(
        opinions_df,
        opinions_out,
        source_urls=[endpoint],
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_digest,
        extra_meta={**shared_meta, "grain": "opinion_level"},
    )
    ct_pq, ct_rec_path = write_parquet_with_receipt(
        counts_df,
        counts_out,
        source_urls=[endpoint],
        entity_grain=AGGREGATE_ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_digest,
        extra_meta={**shared_meta, "grain": "court_state_year"},
    )

    logger.success(
        f"CourtListener v4 complete: {len(opinions_df)} opinions -> {op_pq}, "
        f"{len(counts_df)} court/state-year rows -> {ct_pq}."
    )
    return CourtListenerOutputs(
        raw_json_path=raw_cache_path,
        raw_sha256=raw_digest,
        opinions_parquet_path=op_pq,
        opinions_receipt_path=op_rec_path,
        court_state_year_parquet_path=ct_pq,
        court_state_year_receipt_path=ct_rec_path,
        opinion_row_count=len(opinions_df),
        court_state_year_row_count=len(counts_df),
        pages_fetched=pages_fetched,
        truncated_at_max_pages=truncated,
        reused_verified_receipts=False,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Fetch and normalize CourtListener REST v4 election litigation opinions."
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=None,
        help="Root data directory (defaults to EAVS_DATA_DIR / repo data/).",
    )
    parser.add_argument(
        "--query",
        default=DEFAULT_SEARCH_QUERY,
        help="CourtListener v4 /search/ query string.",
    )
    parser.add_argument(
        "--filed-after",
        default=None,
        help="Optional ISO YYYY-MM-DD lower bound on opinion dateFiled.",
    )
    parser.add_argument(
        "--filed-before",
        default=None,
        help="Optional ISO YYYY-MM-DD upper bound on opinion dateFiled.",
    )
    parser.add_argument(
        "--max-pages",
        type=int,
        default=DEFAULT_MAX_PAGES,
        help=f"Maximum 20-record cursor pages to fetch (default: {DEFAULT_MAX_PAGES}).",
    )
    parser.add_argument(
        "--sleep-seconds",
        type=float,
        default=DEFAULT_SLEEP_SECONDS,
        help=f"Polite delay between cursor pages in seconds (default: {DEFAULT_SLEEP_SECONDS}).",
    )
    parser.add_argument(
        "--force-refresh",
        action="store_true",
        help="Re-query CourtListener API even if cached raw JSON already exists.",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Rebuild from cached raw JSON or verify existing Parquet receipts with zero network.",
    )
    args = parser.parse_args(argv)
    run_courtlistener(
        data_dir=args.data_dir,
        query=args.query,
        filed_after=args.filed_after,
        filed_before=args.filed_before,
        max_pages=args.max_pages,
        sleep_seconds=args.sleep_seconds,
        offline=args.skip_downloads,
        force_refresh=args.force_refresh,
    )


if __name__ == "__main__":
    main()
