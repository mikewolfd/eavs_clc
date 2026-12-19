"""Tier B connector for the LegiScan Bulk Dataset API (``getDatasetList`` + ``getDatasetRaw``).

Fetches LegiScan session CSV ZIP bundles for legislative sessions overlapping ``2025-2026``
(strictly excluding prefiled ``2027+`` sessions), validates ``PK\\x03\\x04`` ZIP magic bytes to
reject HTTP-200 JSON error payloads, extracts all 7 normalized CSV tables in memory
(``bills.csv``, ``history.csv``, ``sponsors.csv``, ``rollcalls.csv``, ``votes.csv``,
``people.csv``, ``documents.csv``), filters election/voting-related bills while retaining a
complete statewide session summary across ALL bills, renames legislator name columns to
``public_official``-safe names (``legislator_name``, ``legislator_first_name``,
``legislator_last_name``), writes compact ZSTD-3 Parquet tables with ``.sha256.json`` receipts,
and immediately shreds any raw ZIP payloads.

Security / secret hygiene:
- ``LEGISCAN_API_KEY`` is loaded exclusively via ``companions.common.load_env_key`` and NEVER
  echoed, logged, or embedded into receipt ``source_urls`` or exception messages.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from hashlib import sha256
import io
import json
from pathlib import Path
import re
import time
from typing import Any
import zipfile

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa

from companions.common import (
    ConnectorTier,
    EntityGrain,
    assert_disk_headroom,
    load_env_key,
    normalize_state_abbr,
    paths_for,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from eavs.download import DEFAULT_USER_AGENT
from eavs.fips import EAVS_STATE_ABBRS
from eavs.io import apply_arrow_schema, clean_opt_str

TIER: ConnectorTier = "B"
ENTITY_GRAIN: EntityGrain = "public_official"
SUBDIR: str = "policy/legiscan"

LEGISCAN_API_URL: str = "https://api.legiscan.com/"
LEGISCAN_ENV_VAR: str = "LEGISCAN_API_KEY"
ZIP_MAGIC: bytes = b"PK\x03\x04"

# LegiScan state_id 1..50 = 50 U.S. states alphabetically by full name, 51 = DC.
# state_id 52 = US Congress (federal scope: jurisdiction_scope="federal", State_Abbr=None so
# State_Abbr strictly stays within the 56 EAVS state/territory units).
LEGISCAN_FEDERAL_STATE_ID: int = 52

LEGISCAN_STATE_ID_TO_ABBR: dict[int, str] = {
    1: "AL",
    2: "AK",
    3: "AZ",
    4: "AR",
    5: "CA",
    6: "CO",
    7: "CT",
    8: "DE",
    9: "FL",
    10: "GA",
    11: "HI",
    12: "ID",
    13: "IL",
    14: "IN",
    15: "IA",
    16: "KS",
    17: "KY",
    18: "LA",
    19: "ME",
    20: "MD",
    21: "MA",
    22: "MI",
    23: "MN",
    24: "MS",
    25: "MO",
    26: "MT",
    27: "NE",
    28: "NV",
    29: "NH",
    30: "NJ",
    31: "NM",
    32: "NY",
    33: "NC",
    34: "ND",
    35: "OH",
    36: "OK",
    37: "OR",
    38: "PA",
    39: "RI",
    40: "SC",
    41: "SD",
    42: "TN",
    43: "TX",
    44: "UT",
    45: "VT",
    46: "VA",
    47: "WA",
    48: "WV",
    49: "WI",
    50: "WY",
    51: "DC",
}

EXPECTED_ZIP_CSVS: tuple[str, ...] = (
    "bills.csv",
    "history.csv",
    "sponsors.csv",
    "rollcalls.csv",
    "votes.csv",
    "people.csv",
    "documents.csv",
)

DEFAULT_ELECTION_KEYWORD_PATTERNS: tuple[str, ...] = (
    r"elections?",
    r"electors?",
    r"electoral",
    r"voters?",
    r"voting",
    r"ballots?",
    r"absentee",
    r"mail[- ]in",
    r"drop ?box(?:es)?",
    r"polling (?:place|location|site|center|station)s?",
    r"poll (?:worker|watcher|observer|book)s?",
    r"precincts?",
    r"redistricting",
    r"reapportionment",
    r"gerrymander(?:ing)?",
    r"ranked[- ]choice",
    r"primary elections?",
    r"general elections?",
    r"special elections?",
    r"runoff elections?",
    r"recall elections?",
    r"provisional ballots?",
    r"early voting",
    r"curbside voting",
    r"same[- ]day registration",
    r"automatic voter",
    r"voter registration",
    r"voter id(?:entification)?",
    r"risk[- ]limiting audit",
    r"post[- ]election",
    r"recounts?",
    r"canvass(?:ing)?",
    r"voting (?:machine|system|equipment)s?",
    r"tabulators?",
    r"optical scan",
    r"electronic poll",
    r"hava",
    r"nvra",
    r"uocava",
    r"suffrage",
    r"disenfranchis(?:e|ement)",
    r"felon voting",
    r"ballot curing",
    r"ballot harvesting",
    r"signature verification",
    r"board of elections?",
    r"election (?:board|official|worker|security|integrity|day|audit|code|law)s?",
    r"voting rights",
    r"campaign finance",
    r"initiative and referendum",
)

DEFAULT_ELECTION_REGEX: re.Pattern[str] = re.compile(
    r"\b(?:" + "|".join(DEFAULT_ELECTION_KEYWORD_PATTERNS) + r")\b",
    re.IGNORECASE,
)

_SECRET_PARAM_RE = re.compile(r"((?:key|api_?key)=)[^&\s'\"]+", re.IGNORECASE)
_RETRYABLE_STATUS_CODES: frozenset[int] = frozenset({429, 500, 502, 503, 504})

SESSION_SUMMARY_PARQUET: str = "legiscan_session_summary.parquet"
ELECTION_BILLS_PARQUET: str = "legiscan_election_bills.parquet"
ELECTION_SPONSORS_PARQUET: str = "legiscan_election_sponsors.parquet"
ELECTION_HISTORY_PARQUET: str = "legiscan_election_history.parquet"
ELECTION_ROLLCALLS_PARQUET: str = "legiscan_election_rollcalls.parquet"
ELECTION_VOTES_PARQUET: str = "legiscan_election_votes.parquet"
ELECTION_DOCUMENTS_PARQUET: str = "legiscan_election_documents.parquet"

_SESSION_SUMMARY_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("session_id", pa.int64()),
    ("state_id", pa.int64()),
    ("State_Abbr", pa.string()),
    ("jurisdiction_scope", pa.string()),
    ("year_start", pa.int64()),
    ("year_end", pa.int64()),
    ("session_tag", pa.string()),
    ("session_title", pa.string()),
    ("session_name", pa.string()),
    ("special", pa.bool_()),
    ("sine_die", pa.bool_()),
    ("prior", pa.bool_()),
    ("prefile", pa.bool_()),
    ("dataset_date", pa.string()),
    ("dataset_hash", pa.string()),
    ("raw_zip_sha256", pa.string()),
    ("raw_zip_bytes", pa.int64()),
    ("total_bills", pa.int64()),
    ("election_bills_count", pa.int64()),
    ("election_bills_share", pa.float64()),
    ("enacted_total_bills", pa.int64()),
    ("enacted_election_bills", pa.int64()),
    ("failed_election_bills", pa.int64()),
    ("pending_election_bills", pa.int64()),
    ("total_rollcalls", pa.int64()),
    ("election_rollcalls_count", pa.int64()),
    ("total_votes", pa.int64()),
    ("election_votes_count", pa.int64()),
    ("total_people", pa.int64()),
    ("election_sponsors_count", pa.int64()),
    ("total_documents", pa.int64()),
    ("election_documents_count", pa.int64()),
)

_ELECTION_BILLS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("bill_id", pa.int64()),
    ("session_id", pa.int64()),
    ("State_Abbr", pa.string()),
    ("jurisdiction_scope", pa.string()),
    ("year_start", pa.int64()),
    ("year_end", pa.int64()),
    ("session_title", pa.string()),
    ("bill_number", pa.string()),
    ("status", pa.int64()),
    ("status_desc", pa.string()),
    ("status_date", pa.string()),
    ("title", pa.string()),
    ("description", pa.string()),
    ("committee_id", pa.int64()),
    ("committee", pa.string()),
    ("last_action_date", pa.string()),
    ("last_action", pa.string()),
    ("url", pa.string()),
    ("state_link", pa.string()),
    ("matched_keywords", pa.string()),
    ("history_action_count", pa.int64()),
    ("primary_sponsor_id", pa.int64()),
    ("legislator_name", pa.string()),
    ("primary_sponsor_party", pa.string()),
    ("rollcall_count", pa.int64()),
    ("document_count", pa.int64()),
)

_ELECTION_SPONSORS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("session_id", pa.int64()),
    ("State_Abbr", pa.string()),
    ("jurisdiction_scope", pa.string()),
    ("bill_id", pa.int64()),
    ("people_id", pa.int64()),
    ("sponsor_position", pa.int64()),
    ("legislator_name", pa.string()),
    ("legislator_first_name", pa.string()),
    ("legislator_last_name", pa.string()),
    ("legislator_middle_initial", pa.string()),
    ("legislator_suffix", pa.string()),
    ("party_id", pa.int64()),
    ("party", pa.string()),
    ("role_id", pa.int64()),
    ("role", pa.string()),
    ("district", pa.string()),
    ("votesmart_id", pa.string()),
    ("ballotpedia", pa.string()),
    ("committee_id", pa.int64()),
)

_ELECTION_HISTORY_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("session_id", pa.int64()),
    ("State_Abbr", pa.string()),
    ("jurisdiction_scope", pa.string()),
    ("bill_id", pa.int64()),
    ("action_date", pa.string()),
    ("chamber", pa.string()),
    ("sequence", pa.int64()),
    ("action", pa.string()),
)

_ELECTION_ROLLCALLS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("session_id", pa.int64()),
    ("State_Abbr", pa.string()),
    ("jurisdiction_scope", pa.string()),
    ("bill_id", pa.int64()),
    ("roll_call_id", pa.int64()),
    ("roll_call_date", pa.string()),
    ("chamber", pa.string()),
    ("description", pa.string()),
    ("yea", pa.int64()),
    ("nay", pa.int64()),
    ("nv", pa.int64()),
    ("absent", pa.int64()),
    ("total", pa.int64()),
)

_ELECTION_VOTES_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("session_id", pa.int64()),
    ("State_Abbr", pa.string()),
    ("jurisdiction_scope", pa.string()),
    ("bill_id", pa.int64()),
    ("roll_call_id", pa.int64()),
    ("people_id", pa.int64()),
    ("vote", pa.int64()),
    ("vote_desc", pa.string()),
)

_ELECTION_DOCUMENTS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("session_id", pa.int64()),
    ("State_Abbr", pa.string()),
    ("jurisdiction_scope", pa.string()),
    ("bill_id", pa.int64()),
    ("document_id", pa.int64()),
    ("document_type", pa.string()),
    ("document_size", pa.int64()),
    ("document_mime", pa.string()),
    ("document_desc", pa.string()),
    ("url", pa.string()),
    ("state_link", pa.string()),
)

_STATE_DIM_REL = RelationshipSpec(
    from_columns=("State_Abbr",),
    to_dataset="dim_state",
    to_columns=("State_Abbr",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description=(
        "Foreign key to single-PK dim_state (nulls skipped for federal U.S. Congress "
        "state_id=52 rows tagged jurisdiction_scope='federal')."
    ),
)
_SESSION_SUMMARY_REL = RelationshipSpec(
    from_columns=("session_id",),
    to_dataset="legiscan_session_summary",
    to_columns=("session_id",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="Foreign key to parent LegiScan legislative session summary.",
)
_ELECTION_BILL_REL = RelationshipSpec(
    from_columns=("session_id", "bill_id"),
    to_dataset="legiscan_election_bills",
    to_columns=("session_id", "bill_id"),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="Foreign key to parent LegiScan election-related bill.",
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "legiscan_session_summary": DatasetSpec(
        dataset_id="policy_legiscan_session_summary",
        table_name="legiscan_session_summary",
        tier=TIER,
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        primary_key=("session_id",),
        relationships=(_STATE_DIM_REL,),
        concept_tags={"year_start": "calendar-year"},
        caveats=(
            "Federal U.S. Congress sessions (state_id=52) set jurisdiction_scope='federal' and "
            "State_Abbr=None so State_Abbr strictly adheres to the 56 EAVS units.",
            "Raw session ZIP archives are shredded immediately after in-memory extraction.",
        ),
        description=(
            "Session-level LegiScan summary across all bills and election-filtered bills, "
            "rollcalls, votes, sponsors, and documents."
        ),
        physical_name=SESSION_SUMMARY_PARQUET,
        tags=("policy", "legiscan", "sessions", "legislation"),
    ),
    "legiscan_election_bills": DatasetSpec(
        dataset_id="policy_legiscan_election_bills",
        table_name="legiscan_election_bills",
        tier=TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=("session_id", "bill_id"),
        relationships=(_STATE_DIM_REL, _SESSION_SUMMARY_REL),
        concept_tags={
            "year_start": "calendar-year",
            "year_end": "calendar-year",
        },
        caveats=(
            "Filtered to election/voting keyword matches; federal Congress rows carry "
            "jurisdiction_scope='federal' and State_Abbr=None.",
        ),
        description=(
            "Election- and voting-related state and federal bills extracted from LegiScan bulk "
            "session CSV datasets (public_official grain)."
        ),
        physical_name=ELECTION_BILLS_PARQUET,
        tags=("policy", "legiscan", "bills", "legislation"),
    ),
    "legiscan_election_sponsors": DatasetSpec(
        dataset_id="policy_legiscan_election_sponsors",
        table_name="legiscan_election_sponsors",
        tier=TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=("session_id", "bill_id", "people_id", "sponsor_position"),
        relationships=(_STATE_DIM_REL, _SESSION_SUMMARY_REL, _ELECTION_BILL_REL),
        caveats=(
            "Legislator personal names are prefixed (legislator_name, legislator_first_name, "
            "legislator_last_name) for public_official grain compliance.",
        ),
        description=(
            "Sponsor-level legislator records joined to LegiScan election bills with Vote Smart "
            "and Ballotpedia cross-reference identifiers."
        ),
        physical_name=ELECTION_SPONSORS_PARQUET,
        tags=("policy", "legiscan", "sponsors", "legislation"),
    ),
    "legiscan_election_history": DatasetSpec(
        dataset_id="policy_legiscan_election_history",
        table_name="legiscan_election_history",
        tier=TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=("session_id", "bill_id", "sequence"),
        relationships=(_STATE_DIM_REL, _SESSION_SUMMARY_REL, _ELECTION_BILL_REL),
        description="Chronological legislative action history for LegiScan election bills.",
        physical_name=ELECTION_HISTORY_PARQUET,
        tags=("policy", "legiscan", "history", "legislation"),
    ),
    "legiscan_election_rollcalls": DatasetSpec(
        dataset_id="policy_legiscan_election_rollcalls",
        table_name="legiscan_election_rollcalls",
        tier=TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=("session_id", "roll_call_id"),
        relationships=(_STATE_DIM_REL, _SESSION_SUMMARY_REL, _ELECTION_BILL_REL),
        description="Chamber roll-call vote summaries for LegiScan election bills.",
        physical_name=ELECTION_ROLLCALLS_PARQUET,
        tags=("policy", "legiscan", "rollcalls", "legislation"),
    ),
    "legiscan_election_votes": DatasetSpec(
        dataset_id="policy_legiscan_election_votes",
        table_name="legiscan_election_votes",
        tier=TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=("session_id", "roll_call_id", "people_id"),
        relationships=(
            _STATE_DIM_REL,
            _SESSION_SUMMARY_REL,
            _ELECTION_BILL_REL,
            RelationshipSpec(
                from_columns=("session_id", "roll_call_id"),
                to_dataset="legiscan_election_rollcalls",
                to_columns=("session_id", "roll_call_id"),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description="Foreign key to parent LegiScan election roll call.",
            ),
        ),
        description="Individual legislator roll-call vote records for LegiScan election bills.",
        physical_name=ELECTION_VOTES_PARQUET,
        tags=("policy", "legiscan", "votes", "legislation"),
    ),
    "legiscan_election_documents": DatasetSpec(
        dataset_id="policy_legiscan_election_documents",
        table_name="legiscan_election_documents",
        tier=TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=("session_id", "document_id"),
        relationships=(_STATE_DIM_REL, _SESSION_SUMMARY_REL, _ELECTION_BILL_REL),
        description="Bill text and amendment document metadata for LegiScan election bills.",
        physical_name=ELECTION_DOCUMENTS_PARQUET,
        tags=("policy", "legiscan", "documents", "legislation"),
    ),
}


@dataclass
class ExtractedSessionBundle:
    """In-memory extracted tables and summary for one LegiScan session ZIP."""

    summary: dict[str, Any]
    election_bills: pd.DataFrame
    election_sponsors: pd.DataFrame
    election_history: pd.DataFrame
    election_rollcalls: pd.DataFrame
    election_votes: pd.DataFrame
    election_documents: pd.DataFrame


def sanitize_error_text(text: str) -> str:
    """Redact any ``key=...`` query token before logging or raising."""
    return _SECRET_PARAM_RE.sub(r"\1***", str(text))


def resolve_jurisdiction_scope(state_id: int) -> str:
    """Return ``'federal'`` for LegiScan U.S. Congress (``state_id == 52``), else ``'state'``."""
    return "federal" if int(state_id) == LEGISCAN_FEDERAL_STATE_ID else "state"


def resolve_state_abbr(state_id: int, *, zip_prefix: str | None = None) -> str | None:
    """Resolve LegiScan ``state_id`` (1..51) to EAVS ``State_Abbr``, or ``None`` for US Congress.

    Federal U.S. Congress rows (``state_id == 52``) return ``None`` rather than ``"US"`` so
    ``State_Abbr`` strictly stays within the 56-unit ``urn:ddk:eavs:concept:state-abbr`` domain.
    """
    sid = int(state_id)
    if sid == LEGISCAN_FEDERAL_STATE_ID:
        if zip_prefix:
            clean_prefix = zip_prefix.strip().upper()
            if len(clean_prefix) == 2 and clean_prefix.isalpha() and clean_prefix != "US":
                raise ValueError(
                    f"LegiScan state mismatch: state_id={state_id} (federal) vs "
                    f"ZIP prefix {clean_prefix!r}."
                )
        return None

    mapped = LEGISCAN_STATE_ID_TO_ABBR.get(sid)
    if zip_prefix:
        clean_prefix = zip_prefix.strip().upper()
        if len(clean_prefix) == 2 and clean_prefix.isalpha():
            if clean_prefix == "US":
                raise ValueError(
                    f"LegiScan state mismatch: state_id={state_id} ({mapped}) vs "
                    f"federal ZIP prefix {clean_prefix!r}."
                )
            if mapped is not None and mapped != clean_prefix:
                raise ValueError(
                    f"LegiScan state mismatch: state_id={state_id} ({mapped}) vs "
                    f"ZIP prefix {clean_prefix!r}."
                )
            if clean_prefix not in EAVS_STATE_ABBRS:
                raise ValueError(
                    f"LegiScan ZIP prefix {clean_prefix!r} is not a valid 56-unit EAVS State_Abbr."
                )
            return clean_prefix
    if mapped is None:
        raise ValueError(f"Unknown LegiScan state_id: {state_id!r}")
    return mapped


def filter_sessions(
    datasets: Sequence[Mapping[str, Any]],
    *,
    min_year: int = 2025,
    max_year: int = 2026,
    exclude_prefiled: bool = True,
    states: Sequence[str] | None = None,
) -> list[dict[str, Any]]:
    """Filter ``getDatasetList`` entries to sessions overlapping ``[min_year, max_year]``.

    Strictly excludes any session with ``year_start > max_year`` (e.g. prefiled ``2027+``
    sessions) and, when ``exclude_prefiled=True``, any dataset flagged ``prefile == 1``.
    On the live LegiScan catalog for ``2025-2026``, this selects the exact 109 active/recent
    sessions and excludes all 16 prefiled ``2027+`` sessions.
    """
    allowed_states = (
        frozenset(s.strip().upper() for s in states if s.strip()) if states is not None else None
    )
    selected: list[dict[str, Any]] = []
    for raw_item in datasets:
        year_start = int(raw_item.get("year_start", 0) or 0)
        year_end = int(raw_item.get("year_end", 0) or 0)
        prefile = int(raw_item.get("prefile", 0) or 0)

        # Strict exclusion of future/prefiled sessions (e.g. year_start >= 2027).
        if year_start > max_year or year_end < min_year:
            continue
        if exclude_prefiled and prefile != 0:
            continue

        state_id = int(raw_item.get("state_id", 0) or 0)
        state_abbr = resolve_state_abbr(state_id)
        scope = resolve_jurisdiction_scope(state_id)
        if allowed_states is not None:
            if state_abbr is not None:
                if state_abbr not in allowed_states:
                    continue
            elif "US" not in allowed_states and "FEDERAL" not in allowed_states:
                continue

        item = dict(raw_item)
        item["State_Abbr"] = state_abbr
        item["jurisdiction_scope"] = scope
        selected.append(item)

    selected.sort(
        key=lambda d: (
            1 if d["State_Abbr"] is None else 0,
            str(d["State_Abbr"] or ""),
            int(d["year_start"]),
            int(d["session_id"]),
        )
    )
    return selected


def validate_legiscan_zip_bytes(payload: bytes, *, context: str = "LegiScan payload") -> None:
    """Validate ``PK\\x03\\x04`` ZIP magic bytes and reject HTTP-200 JSON error payloads."""
    if not payload:
        raise ValueError(f"Empty 0-byte response for {context}.")
    if payload.startswith(ZIP_MAGIC):
        return
    snippet = payload[:256].lstrip()
    if snippet.startswith(b"{"):
        try:
            err = json.loads(payload.decode("utf-8", errors="replace"))
            status = err.get("status")
            alert = err.get("alert", {})
            msg = alert.get("message") if isinstance(alert, dict) else str(alert)
            raise ValueError(
                f"LegiScan returned JSON error instead of ZIP for {context} "
                f"(status={status!r}): {sanitize_error_text(str(msg or err))}"
            )
        except json.JSONDecodeError:
            pass
    raise ValueError(f"Expected ZIP magic PK\\x03\\x04 for {context}, got {payload[:24]!r}.")


def shred_raw_zip(path: Path) -> None:
    """Immediately delete a raw ZIP artifact if present on disk."""
    target = Path(path)
    if target.exists():
        target.unlink(missing_ok=True)


def _match_election_keywords(
    title: object,
    description: object,
    committee: object,
    *,
    pattern: re.Pattern[str],
    match_committee: bool = True,
) -> str | None:
    parts = [
        "" if title is None or pd.isna(title) else str(title),
        "" if description is None or pd.isna(description) else str(description),
    ]
    if match_committee and committee is not None and not pd.isna(committee):
        parts.append(str(committee))
    text = " ".join(parts)
    if not text.strip():
        return None
    hits = sorted({m.group(0).lower() for m in pattern.finditer(text)})
    return "|".join(hits) if hits else None


def _read_zip_csv(
    zf: zipfile.ZipFile, members_by_base: Mapping[str, str], filename: str
) -> pd.DataFrame:
    member = members_by_base.get(filename.lower())
    if member is None:
        return pd.DataFrame()
    with zf.open(member) as fh:
        raw_bytes = fh.read()
    if not raw_bytes.strip():
        return pd.DataFrame()
    return pd.read_csv(io.BytesIO(raw_bytes), low_memory=False)


def extract_session_zip_bytes(
    zip_bytes: bytes,
    *,
    session_meta: Mapping[str, Any],
    election_pattern: re.Pattern[str] = DEFAULT_ELECTION_REGEX,
    match_committee: bool = True,
    include_votes: bool = True,
) -> ExtractedSessionBundle:
    """Validate and extract all 7 CSVs in memory from a LegiScan CSV ZIP bundle."""
    session_id = int(session_meta["session_id"])
    state_id = int(session_meta["state_id"])
    ctx = f"session_id={session_id} (state_id={state_id})"
    validate_legiscan_zip_bytes(zip_bytes, context=ctx)
    raw_zip_sha = sha256(zip_bytes).hexdigest()

    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        names = [n for n in sorted(zf.namelist()) if not n.endswith("/")]
        zip_prefix: str | None = None
        if names and "/" in names[0]:
            zip_prefix = names[0].split("/", 1)[0]
        state_abbr = resolve_state_abbr(state_id, zip_prefix=zip_prefix)
        jurisdiction_scope = resolve_jurisdiction_scope(state_id)

        members_by_base: dict[str, str] = {}
        for name in names:
            base = Path(name).name.lower()
            if base.endswith(".csv") and base not in members_by_base:
                members_by_base[base] = name

        bills_raw = _read_zip_csv(zf, members_by_base, "bills.csv")
        history_raw = _read_zip_csv(zf, members_by_base, "history.csv")
        sponsors_raw = _read_zip_csv(zf, members_by_base, "sponsors.csv")
        rollcalls_raw = _read_zip_csv(zf, members_by_base, "rollcalls.csv")
        votes_raw = _read_zip_csv(zf, members_by_base, "votes.csv")
        people_raw = _read_zip_csv(zf, members_by_base, "people.csv")
        docs_raw = _read_zip_csv(zf, members_by_base, "documents.csv")

    total_bills = len(bills_raw)
    total_rollcalls = len(rollcalls_raw)
    total_votes = len(votes_raw)
    total_people = len(people_raw)
    total_docs = len(docs_raw)

    year_start = int(session_meta.get("year_start", 0) or 0)
    year_end = int(session_meta.get("year_end", 0) or 0)
    session_title = str(session_meta.get("session_title") or "")

    # Identify election-related bills via configurable keyword regex.
    if total_bills > 0 and "bill_id" in bills_raw.columns:
        status_num = pd.to_numeric(bills_raw.get("status"), errors="coerce")
        enacted_total = int((status_num == 4).sum())

        matched_list = [
            _match_election_keywords(
                row.get("title"),
                row.get("description"),
                row.get("committee"),
                pattern=election_pattern,
                match_committee=match_committee,
            )
            for row in bills_raw.to_dict("records")
        ]
        bills_work = bills_raw.copy()
        bills_work["matched_keywords"] = matched_list
        elec_mask = bills_work["matched_keywords"].notna()
        elec_bills_raw = bills_work.loc[elec_mask].copy().reset_index(drop=True)
    else:
        enacted_total = 0
        elec_bills_raw = pd.DataFrame()

    elec_bill_ids: set[int] = (
        {int(v) for v in pd.to_numeric(elec_bills_raw["bill_id"], errors="coerce").dropna()}
        if not elec_bills_raw.empty and "bill_id" in elec_bills_raw.columns
        else set()
    )

    # Filter child tables strictly to election bills.
    if not history_raw.empty and elec_bill_ids and "bill_id" in history_raw.columns:
        hb = pd.to_numeric(history_raw["bill_id"], errors="coerce")
        elec_history = history_raw.loc[hb.isin(elec_bill_ids)].copy()
        elec_history = elec_history.rename(columns={"date": "action_date"})
        elec_history["session_id"] = session_id
        elec_history["State_Abbr"] = state_abbr
        elec_history["jurisdiction_scope"] = jurisdiction_scope
    else:
        elec_history = pd.DataFrame()

    if not docs_raw.empty and elec_bill_ids and "bill_id" in docs_raw.columns:
        db = pd.to_numeric(docs_raw["bill_id"], errors="coerce")
        elec_docs = docs_raw.loc[db.isin(elec_bill_ids)].copy()
        elec_docs["session_id"] = session_id
        elec_docs["State_Abbr"] = state_abbr
        elec_docs["jurisdiction_scope"] = jurisdiction_scope
    else:
        elec_docs = pd.DataFrame()

    if not rollcalls_raw.empty and elec_bill_ids and "bill_id" in rollcalls_raw.columns:
        rb = pd.to_numeric(rollcalls_raw["bill_id"], errors="coerce")
        elec_rollcalls = rollcalls_raw.loc[rb.isin(elec_bill_ids)].copy()
        elec_rollcalls = elec_rollcalls.rename(columns={"date": "roll_call_date"})
        elec_rollcalls["session_id"] = session_id
        elec_rollcalls["State_Abbr"] = state_abbr
        elec_rollcalls["jurisdiction_scope"] = jurisdiction_scope
    else:
        elec_rollcalls = pd.DataFrame()

    elec_rc_ids: set[int] = (
        {int(v) for v in pd.to_numeric(elec_rollcalls["roll_call_id"], errors="coerce").dropna()}
        if not elec_rollcalls.empty and "roll_call_id" in elec_rollcalls.columns
        else set()
    )

    rc_to_bill: dict[int, int] = {}
    if not elec_rollcalls.empty:
        for rrow in elec_rollcalls[["roll_call_id", "bill_id"]].dropna().to_dict("records"):
            rc_to_bill[int(rrow["roll_call_id"])] = int(rrow["bill_id"])

    if not votes_raw.empty and elec_rc_ids and "roll_call_id" in votes_raw.columns:
        vr = pd.to_numeric(votes_raw["roll_call_id"], errors="coerce")
        elec_votes_full = votes_raw.loc[vr.isin(elec_rc_ids)].copy()
        elec_votes_count = len(elec_votes_full)
        if include_votes:
            elec_votes_full["bill_id"] = elec_votes_full["roll_call_id"].map(
                lambda x: rc_to_bill.get(int(x)) if pd.notna(x) else None
            )
            elec_votes_full["session_id"] = session_id
            elec_votes_full["State_Abbr"] = state_abbr
            elec_votes_full["jurisdiction_scope"] = jurisdiction_scope
            elec_votes = elec_votes_full
        else:
            elec_votes = pd.DataFrame()
    else:
        elec_votes_count = 0
        elec_votes = pd.DataFrame()

    # Build public_official-safe people lookup (renaming first_name/last_name/middle_name!).
    people_safe = pd.DataFrame()
    if not people_raw.empty and "people_id" in people_raw.columns:
        people_safe = pd.DataFrame(
            {
                "people_id": pd.to_numeric(people_raw["people_id"], errors="coerce"),
                "legislator_name": clean_opt_str(people_raw["name"])
                if "name" in people_raw.columns
                else pd.NA,
                "legislator_first_name": clean_opt_str(people_raw["first_name"])
                if "first_name" in people_raw.columns
                else pd.NA,
                "legislator_last_name": clean_opt_str(people_raw["last_name"])
                if "last_name" in people_raw.columns
                else pd.NA,
                "legislator_middle_initial": clean_opt_str(people_raw["middle_name"])
                if "middle_name" in people_raw.columns
                else pd.NA,
                "legislator_suffix": clean_opt_str(people_raw["suffix"])
                if "suffix" in people_raw.columns
                else pd.NA,
                "party_id": pd.to_numeric(people_raw.get("party_id"), errors="coerce")
                if "party_id" in people_raw.columns
                else pd.NA,
                "party": clean_opt_str(people_raw["party"])
                if "party" in people_raw.columns
                else pd.NA,
                "role_id": pd.to_numeric(people_raw.get("role_id"), errors="coerce")
                if "role_id" in people_raw.columns
                else pd.NA,
                "role": clean_opt_str(people_raw["role"])
                if "role" in people_raw.columns
                else pd.NA,
                "district": clean_opt_str(people_raw["district"])
                if "district" in people_raw.columns
                else pd.NA,
                "votesmart_id": clean_opt_str(people_raw["votesmart_id"])
                if "votesmart_id" in people_raw.columns
                else pd.NA,
                "ballotpedia": clean_opt_str(people_raw["ballotpedia"])
                if "ballotpedia" in people_raw.columns
                else pd.NA,
                "committee_id": pd.to_numeric(people_raw.get("committee_id"), errors="coerce")
                if "committee_id" in people_raw.columns
                else pd.NA,
            }
        ).drop_duplicates(subset=["people_id"], keep="first")

    if not sponsors_raw.empty and elec_bill_ids and "bill_id" in sponsors_raw.columns:
        sb = pd.to_numeric(sponsors_raw["bill_id"], errors="coerce")
        elec_sponsors = sponsors_raw.loc[sb.isin(elec_bill_ids)].copy()
        elec_sponsors = elec_sponsors.rename(columns={"position": "sponsor_position"})
        elec_sponsors["people_id"] = pd.to_numeric(elec_sponsors["people_id"], errors="coerce")
        if not people_safe.empty:
            elec_sponsors = elec_sponsors.merge(people_safe, on="people_id", how="left")
        elec_sponsors["session_id"] = session_id
        elec_sponsors["State_Abbr"] = state_abbr
        elec_sponsors["jurisdiction_scope"] = jurisdiction_scope
    else:
        elec_sponsors = pd.DataFrame()

    # Enrich election bills with primary sponsor, history/rollcall/document counts.
    enacted_elec = 0
    failed_elec = 0
    pending_elec = 0
    if not elec_bills_raw.empty:
        elec_status = pd.to_numeric(elec_bills_raw.get("status"), errors="coerce")
        enacted_elec = int((elec_status == 4).sum())
        failed_elec = int(elec_status.isin([5, 6]).sum())
        pending_elec = int(len(elec_bills_raw) - enacted_elec - failed_elec)

        hist_counts = (
            elec_history.groupby("bill_id").size().to_dict() if not elec_history.empty else {}
        )
        rc_counts = (
            elec_rollcalls.groupby("bill_id").size().to_dict() if not elec_rollcalls.empty else {}
        )
        doc_counts = elec_docs.groupby("bill_id").size().to_dict() if not elec_docs.empty else {}

        primary_sponsor_map: dict[int, tuple[int | None, str | None, str | None]] = {}
        if not elec_sponsors.empty:
            sp_sorted = elec_sponsors.sort_values(
                ["bill_id", "sponsor_position"], kind="mergesort"
            ).drop_duplicates(subset=["bill_id"], keep="first")
            for srow in sp_sorted.to_dict("records"):
                bid = int(srow["bill_id"])
                pid = int(srow["people_id"]) if pd.notna(srow.get("people_id")) else None
                lname = (
                    None
                    if pd.isna(srow.get("legislator_name"))
                    else str(srow.get("legislator_name"))
                )
                lparty = None if pd.isna(srow.get("party")) else str(srow.get("party"))
                primary_sponsor_map[bid] = (pid, lname, lparty)

        elec_bills_raw["session_id"] = session_id
        elec_bills_raw["State_Abbr"] = state_abbr
        elec_bills_raw["jurisdiction_scope"] = jurisdiction_scope
        elec_bills_raw["year_start"] = year_start
        elec_bills_raw["year_end"] = year_end
        elec_bills_raw["session_title"] = session_title
        elec_bills_raw["history_action_count"] = [
            int(hist_counts.get(int(b), 0)) for b in elec_bills_raw["bill_id"]
        ]
        elec_bills_raw["rollcall_count"] = [
            int(rc_counts.get(int(b), 0)) for b in elec_bills_raw["bill_id"]
        ]
        elec_bills_raw["document_count"] = [
            int(doc_counts.get(int(b), 0)) for b in elec_bills_raw["bill_id"]
        ]
        elec_bills_raw["primary_sponsor_id"] = [
            primary_sponsor_map.get(int(b), (None, None, None))[0]
            for b in elec_bills_raw["bill_id"]
        ]
        elec_bills_raw["legislator_name"] = [
            primary_sponsor_map.get(int(b), (None, None, None))[1]
            for b in elec_bills_raw["bill_id"]
        ]
        elec_bills_raw["primary_sponsor_party"] = [
            primary_sponsor_map.get(int(b), (None, None, None))[2]
            for b in elec_bills_raw["bill_id"]
        ]

    summary = {
        "session_id": session_id,
        "state_id": state_id,
        "State_Abbr": state_abbr,
        "jurisdiction_scope": jurisdiction_scope,
        "year_start": year_start,
        "year_end": year_end,
        "session_tag": str(session_meta.get("session_tag") or ""),
        "session_title": session_title,
        "session_name": str(session_meta.get("session_name") or ""),
        "special": bool(int(session_meta.get("special", 0) or 0)),
        "sine_die": bool(int(session_meta.get("sine_die", 0) or 0)),
        "prior": bool(int(session_meta.get("prior", 0) or 0)),
        "prefile": bool(int(session_meta.get("prefile", 0) or 0)),
        "dataset_date": str(session_meta.get("dataset_date") or ""),
        "dataset_hash": str(session_meta.get("dataset_hash") or ""),
        "raw_zip_sha256": raw_zip_sha,
        "raw_zip_bytes": len(zip_bytes),
        "total_bills": total_bills,
        "election_bills_count": len(elec_bills_raw),
        "election_bills_share": (len(elec_bills_raw) / total_bills) if total_bills > 0 else 0.0,
        "enacted_total_bills": enacted_total,
        "enacted_election_bills": enacted_elec,
        "failed_election_bills": failed_elec,
        "pending_election_bills": pending_elec,
        "total_rollcalls": total_rollcalls,
        "election_rollcalls_count": len(elec_rollcalls),
        "total_votes": total_votes,
        "election_votes_count": elec_votes_count,
        "total_people": total_people,
        "election_sponsors_count": len(elec_sponsors),
        "total_documents": total_docs,
        "election_documents_count": len(elec_docs),
    }

    return ExtractedSessionBundle(
        summary=summary,
        election_bills=apply_arrow_schema(elec_bills_raw, _ELECTION_BILLS_SCHEMA),
        election_sponsors=apply_arrow_schema(elec_sponsors, _ELECTION_SPONSORS_SCHEMA),
        election_history=apply_arrow_schema(elec_history, _ELECTION_HISTORY_SCHEMA),
        election_rollcalls=apply_arrow_schema(elec_rollcalls, _ELECTION_ROLLCALLS_SCHEMA),
        election_votes=apply_arrow_schema(elec_votes, _ELECTION_VOTES_SCHEMA),
        election_documents=apply_arrow_schema(elec_docs, _ELECTION_DOCUMENTS_SCHEMA),
    )


def _request_with_retries(
    client: httpx.Client,
    url: str,
    *,
    params: Mapping[str, Any],
    timeout: float = 90.0,
    max_retries: int = 3,
    backoff_seconds: float = 1.5,
) -> httpx.Response:
    last_exc: Exception | None = None
    for attempt in range(max_retries + 1):
        try:
            resp = client.get(url, params=params, timeout=timeout)
            if resp.status_code in _RETRYABLE_STATUS_CODES and attempt < max_retries:
                sleep_for = backoff_seconds * (2**attempt)
                logger.warning(
                    f"LegiScan HTTP {resp.status_code} on op={params.get('op')} "
                    f"(attempt {attempt + 1}/{max_retries + 1}); retrying in {sleep_for:.1f}s."
                )
                time.sleep(sleep_for)
                continue
            resp.raise_for_status()
            return resp
        except httpx.HTTPStatusError as exc:
            sanitized = sanitize_error_text(str(exc))
            raise RuntimeError(f"LegiScan HTTP error: {sanitized}") from None
        except httpx.HTTPError as exc:
            last_exc = exc
            if attempt < max_retries:
                sleep_for = backoff_seconds * (2**attempt)
                logger.warning(
                    f"LegiScan transient transport error on op={params.get('op')} "
                    f"(attempt {attempt + 1}/{max_retries + 1}): {sanitize_error_text(str(exc))}; "
                    f"retrying in {sleep_for:.1f}s."
                )
                time.sleep(sleep_for)
                continue
            raise RuntimeError(
                f"LegiScan request failed after {max_retries + 1} attempts: "
                f"{sanitize_error_text(str(exc))}"
            ) from None
    raise RuntimeError(f"LegiScan request failed: {sanitize_error_text(str(last_exc))}")


def fetch_dataset_list(
    *,
    api_key: str,
    api_url: str = LEGISCAN_API_URL,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = 60.0,
) -> list[dict[str, Any]]:
    """Call LegiScan ``op=getDatasetList`` and return raw dataset descriptors."""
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
    try:
        resp = _request_with_retries(
            active_client,
            api_url,
            params={"key": api_key, "op": "getDatasetList"},
            timeout=timeout,
        )
        payload = resp.json()
        if not isinstance(payload, dict) or payload.get("status") != "OK":
            alert = payload.get("alert", {}) if isinstance(payload, dict) else {}
            msg = alert.get("message") if isinstance(alert, dict) else str(payload)
            raise RuntimeError(f"LegiScan getDatasetList failed: {sanitize_error_text(str(msg))}")
        datasets = payload.get("datasetlist", [])
        if not isinstance(datasets, list):
            raise ValueError(f"Unexpected getDatasetList payload type: {type(datasets)}")
        return [dict(item) for item in datasets]
    finally:
        if own_client:
            active_client.close()


def fetch_dataset_raw_zip(
    *,
    api_key: str,
    session_id: int,
    access_key: str,
    api_url: str = LEGISCAN_API_URL,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = 120.0,
) -> bytes:
    """Call LegiScan ``op=getDatasetRaw&format=csv`` and validate ``PK\\x03\\x04`` magic bytes."""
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
    try:
        resp = _request_with_retries(
            active_client,
            api_url,
            params={
                "key": api_key,
                "op": "getDatasetRaw",
                "id": int(session_id),
                "access_key": str(access_key),
                "format": "csv",
            },
            timeout=timeout,
        )
        raw_bytes = resp.content
        validate_legiscan_zip_bytes(raw_bytes, context=f"getDatasetRaw session_id={session_id}")
        return raw_bytes
    finally:
        if own_client:
            active_client.close()


def _concat_nonempty(
    frames: Sequence[pd.DataFrame],
    schema: Sequence[tuple[str, pa.DataType]],
) -> pd.DataFrame:
    nonempty = [f for f in frames if not f.empty]
    if not nonempty:
        return apply_arrow_schema(pd.DataFrame(), schema)
    combined = pd.concat(nonempty, ignore_index=True, sort=False)
    return apply_arrow_schema(combined, schema)


def run(
    data_dir: Path | None = None,
    *,
    output_dir: Path | None = None,
    min_year: int = 2025,
    max_year: int = 2026,
    exclude_prefiled: bool = True,
    states: Sequence[str] | None = None,
    election_pattern: re.Pattern[str] = DEFAULT_ELECTION_REGEX,
    match_committee: bool = True,
    include_votes: bool = True,
    delay_seconds: float = 0.2,
    api_url: str = LEGISCAN_API_URL,
    env_file: Path | None = None,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> dict[str, Path]:
    """Pull LegiScan bulk CSV datasets in memory, shred ZIPs, and write Parquet + receipts."""
    if output_dir is not None:
        target_dir = Path(output_dir).resolve()
    else:
        target_dir = paths_for(data_dir, tier=TIER, subdir=SUBDIR).external_dir

    artifact_map: dict[str, Path] = {
        "session_summary": target_dir / SESSION_SUMMARY_PARQUET,
        "election_bills": target_dir / ELECTION_BILLS_PARQUET,
        "election_sponsors": target_dir / ELECTION_SPONSORS_PARQUET,
        "election_history": target_dir / ELECTION_HISTORY_PARQUET,
        "election_rollcalls": target_dir / ELECTION_ROLLCALLS_PARQUET,
        "election_documents": target_dir / ELECTION_DOCUMENTS_PARQUET,
    }
    if include_votes:
        artifact_map["election_votes"] = target_dir / ELECTION_VOTES_PARQUET

    if offline:
        for path in artifact_map.values():
            verify_parquet_receipt(path)
        return artifact_map

    assert_disk_headroom(target_dir)
    api_key = load_env_key(LEGISCAN_ENV_VAR, required=True, env_file=env_file)
    assert api_key is not None

    sanitized_sources = [
        f"{api_url.rstrip('/')}/?op=getDatasetList",
        f"{api_url.rstrip('/')}/?op=getDatasetRaw&format=csv",
    ]

    with httpx.Client(
        headers={"User-Agent": DEFAULT_USER_AGENT},
        follow_redirects=True,
        timeout=120.0,
        transport=transport,
    ) as client:
        all_datasets = fetch_dataset_list(api_key=api_key, api_url=api_url, client=client)
        selected = filter_sessions(
            all_datasets,
            min_year=min_year,
            max_year=max_year,
            exclude_prefiled=exclude_prefiled,
            states=states,
        )
        logger.info(
            f"LegiScan catalog: {len(all_datasets)} total datasets -> "
            f"{len(selected)} selected for {min_year}-{max_year} "
            f"(exclude_prefiled={exclude_prefiled})."
        )

        summaries: list[dict[str, Any]] = []
        bills_frames: list[pd.DataFrame] = []
        sponsors_frames: list[pd.DataFrame] = []
        history_frames: list[pd.DataFrame] = []
        rollcalls_frames: list[pd.DataFrame] = []
        votes_frames: list[pd.DataFrame] = []
        docs_frames: list[pd.DataFrame] = []
        raw_hashes: dict[str, str] = {}

        for idx, meta in enumerate(selected, start=1):
            sid = int(meta["session_id"])
            st_label = str(meta["State_Abbr"]) if meta.get("State_Abbr") is not None else "US"
            access_key = str(meta["access_key"])
            if idx > 1 and delay_seconds > 0:
                time.sleep(delay_seconds)

            zip_bytes = fetch_dataset_raw_zip(
                api_key=api_key,
                session_id=sid,
                access_key=access_key,
                api_url=api_url,
                client=client,
            )
            bundle = extract_session_zip_bytes(
                zip_bytes,
                session_meta=meta,
                election_pattern=election_pattern,
                match_committee=match_committee,
                include_votes=include_votes,
            )
            # Release raw ZIP bytes immediately so nothing lingers in memory or on disk.
            del zip_bytes

            summaries.append(bundle.summary)
            raw_hashes[f"{st_label}_{sid}"] = str(bundle.summary["raw_zip_sha256"])
            bills_frames.append(bundle.election_bills)
            sponsors_frames.append(bundle.election_sponsors)
            history_frames.append(bundle.election_history)
            rollcalls_frames.append(bundle.election_rollcalls)
            if include_votes:
                votes_frames.append(bundle.election_votes)
            docs_frames.append(bundle.election_documents)

            if idx % 15 == 0 or idx == len(selected):
                logger.info(
                    f"LegiScan progress: {idx}/{len(selected)} sessions processed "
                    f"(latest={st_label} session_id={sid}, "
                    f"total_bills={bundle.summary['total_bills']}, "
                    f"election_bills={bundle.summary['election_bills_count']})."
                )

    summary_df = apply_arrow_schema(pd.DataFrame(summaries), _SESSION_SUMMARY_SCHEMA)
    if not summary_df.empty:
        summary_df["State_Abbr"] = normalize_state_abbr(summary_df["State_Abbr"])
        bad_sum_states = sorted(set(summary_df["State_Abbr"].dropna().tolist()) - EAVS_STATE_ABBRS)
        if bad_sum_states:
            raise ValueError(
                f"LegiScan summary contains non-EAVS State_Abbr value(s): {bad_sum_states}"
            )
        summary_df = summary_df.sort_values(
            ["State_Abbr", "year_start", "session_id"],
            kind="mergesort",
            na_position="last",
        ).reset_index(drop=True)

    bills_df = _concat_nonempty(bills_frames, _ELECTION_BILLS_SCHEMA)
    if not bills_df.empty:
        bills_df["State_Abbr"] = normalize_state_abbr(bills_df["State_Abbr"])
        bad_bill_states = sorted(set(bills_df["State_Abbr"].dropna().tolist()) - EAVS_STATE_ABBRS)
        if bad_bill_states:
            raise ValueError(
                f"LegiScan bills contains non-EAVS State_Abbr value(s): {bad_bill_states}"
            )
        bills_df = bills_df.drop_duplicates(subset=["session_id", "bill_id"], keep="first")
        bills_df = bills_df.sort_values(
            ["State_Abbr", "session_id", "bill_id"],
            kind="mergesort",
            na_position="last",
        ).reset_index(drop=True)

    sponsors_df = _concat_nonempty(sponsors_frames, _ELECTION_SPONSORS_SCHEMA)
    history_df = _concat_nonempty(history_frames, _ELECTION_HISTORY_SCHEMA)
    rollcalls_df = _concat_nonempty(rollcalls_frames, _ELECTION_ROLLCALLS_SCHEMA)
    docs_df = _concat_nonempty(docs_frames, _ELECTION_DOCUMENTS_SCHEMA)

    common_meta: dict[str, Any] = {
        "min_year": int(min_year),
        "max_year": int(max_year),
        "exclude_prefiled": bool(exclude_prefiled),
        "sessions_count": int(len(summary_df)),
        "total_bills_all_sessions": int(summary_df["total_bills"].sum())
        if not summary_df.empty
        else 0,
        "election_bills_count": int(len(bills_df)),
        "raw_zips_shredded": True,
    }

    tables_to_write: list[tuple[str, pd.DataFrame, Path]] = [
        ("session_summary", summary_df, artifact_map["session_summary"]),
        ("election_bills", bills_df, artifact_map["election_bills"]),
        ("election_sponsors", sponsors_df, artifact_map["election_sponsors"]),
        ("election_history", history_df, artifact_map["election_history"]),
        ("election_rollcalls", rollcalls_df, artifact_map["election_rollcalls"]),
        ("election_documents", docs_df, artifact_map["election_documents"]),
    ]
    if include_votes:
        votes_df = _concat_nonempty(votes_frames, _ELECTION_VOTES_SCHEMA)
        tables_to_write.append(("election_votes", votes_df, artifact_map["election_votes"]))

    written: dict[str, Path] = {}
    total_bytes = 0
    for key, frame, out_path in tables_to_write:
        pq_path, _ = write_parquet_with_receipt(
            frame,
            out_path,
            source_urls=sanitized_sources,
            entity_grain=ENTITY_GRAIN,
            tier=TIER,
            raw_sha256=raw_hashes if key == "session_summary" else None,
            extra_meta=common_meta,
        )
        written[key] = pq_path
        total_bytes += pq_path.stat().st_size

    logger.success(
        f"LegiScan harvest complete in {target_dir}: {len(summary_df)} sessions, "
        f"{common_meta['total_bills_all_sessions']} total bills, "
        f"{len(bills_df)} election bills, {total_bytes / (1024 * 1024):.2f} MiB Parquet total."
    )
    return written


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Pull LegiScan bulk CSV session datasets into compact Parquet + receipts."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root data directory.")
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=None,
        help="Explicit output directory override for Parquet + receipts.",
    )
    parser.add_argument("--min-year", type=int, default=2025, help="Minimum session year overlap.")
    parser.add_argument("--max-year", type=int, default=2026, help="Maximum session year start.")
    parser.add_argument(
        "--include-prefiled",
        action="store_true",
        help="Include prefiled sessions (default excludes prefiled).",
    )
    parser.add_argument(
        "--states",
        nargs="*",
        default=None,
        help="Optional 2-letter State_Abbr filter (e.g. VA DC).",
    )
    parser.add_argument(
        "--no-votes",
        action="store_true",
        help="Skip writing election_votes.parquet to minimize footprint.",
    )
    parser.add_argument(
        "--delay-seconds",
        type=float,
        default=0.2,
        help="Polite pause between getDatasetRaw requests.",
    )
    parser.add_argument("--env-file", type=Path, default=None, help="Optional .env file path.")
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Verify existing Parquet receipts offline with zero network calls.",
    )
    args = parser.parse_args(argv)
    run(
        data_dir=args.data_dir,
        output_dir=args.output_dir,
        min_year=args.min_year,
        max_year=args.max_year,
        exclude_prefiled=not args.include_prefiled,
        states=args.states,
        include_votes=not args.no_votes,
        delay_seconds=args.delay_seconds,
        env_file=args.env_file,
        offline=args.skip_downloads,
    )


if __name__ == "__main__":
    main()
