"""NYC Board of Elections Tier C EDLevel residual-vote & calamine RCV CVR streamer.

Covers both official zero-WAF ``vote.nyc`` ballot-forensics formats across all 5 NYC boroughs
(``36005`` Bronx, ``36047`` Kings/Brooklyn, ``36061`` New York/Manhattan, ``36081`` Queens,
``36085`` Richmond/Staten Island):

1. **Headerless 22-column ``EDLevel.csv`` election-district tallies (2024G / 2026G):**
   Every row repeats all 11 literal label strings in columns ``0..10`` (``AD``, ``ED``, ``County``,
   ``EDAD Status``, ``Event``, ``Party/Independent Body``, ``Office/Position Title``,
   ``District Key``, ``VoteFor``, ``Unit Name``, ``Tally``) followed by values in columns
   ``11..21``. Aggregates ballot modality counters (``Public Counter``,
   ``Manually Counted Emergency``, ``Absentee / Military``, ``Federal``, ``Affidavit``) vs.
   candidate + ``Scattered`` tallies to derive exact borough/AD/ED x contest residual-vote rates.
2. **Primary RCV CVR 5-``.xlsx`` ZIP archives (e.g. ``2026_Primary_CVR_2026-06-23.zip``):**
   Reads all ``.xlsx`` members strictly via ``python-calamine`` (zero ``openpyxl``/``xlrd``
   runtime dependency), parses ``ABS`` / ``AFF`` / ``ED`` / ``EV`` ranked ballot matrices plus
   ``CandidacyID_To_Name.xlsx``, and runs exact NYC IRV elimination rounds (single skipped rank
   advances; two consecutive skipped ranks or an overvote exhausts) to produce borough/AD/ED x
   contest x ballot_type residual-vote and RCV-exhaustion Parquet.
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
import csv
from dataclasses import dataclass
from hashlib import sha256
import io
import os
from pathlib import Path
import re
import tempfile
from typing import Any
from urllib import parse
import zipfile

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa
from python_calamine import CalamineWorkbook

from companions.common import (
    MIN_FREE_DISK_GIB,
    ConnectorTier,
    EntityGrain,
    assert_disk_headroom,
    paths_for,
    receipt_path_for,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from companions.state_admin._helpers import build_state_admin_spec
from eavs.download import DEFAULT_USER_AGENT, blocked_network_transport, build_http_client
from eavs.io import apply_arrow_schema, apply_default_file_mode, file_sha256

CONNECTOR_NAME: str = "cvr_stream_nyc"
CONNECTOR_TIER: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "cvr/nyc"

NYC_BASE_URL: str = "https://www.vote.nyc"
NYC_SUMMARY_URLS: dict[int, str] = {
    2026: "https://www.vote.nyc/page/election-results-summary",
    2025: "https://www.vote.nyc/page/election-results-summary-2025",
    2024: "https://www.vote.nyc/page/election-results-summary-2024",
}
NYC_2026P_RCV_CVR_URL: str = (
    "https://www.vote.nyc/sites/default/files/pdf/election_results/2026/"
    "20260623Primary%20Election/2026_Primary_CVR_2026-06-23.zip"
)

NYC_EDLEVEL_PARQUET_NAME: str = "nyc_edlevel_residual_votes.parquet"
NYC_RCV_PARQUET_NAME: str = "nyc_rcv_cvr_exhaustion.parquet"

NYC_BOROUGH_TO_FIPS: dict[str, tuple[str, str]] = {
    "BRONX": ("Bronx", "36005"),
    "KINGS": ("Kings", "36047"),
    "BROOKLYN": ("Kings", "36047"),
    "NEW YORK": ("New York", "36061"),
    "MANHATTAN": ("New York", "36061"),
    "QUEENS": ("Queens", "36081"),
    "RICHMOND": ("Richmond", "36085"),
    "STATEN ISLAND": ("Richmond", "36085"),
}

NYC_FIVE_BOROUGH_FIPS: frozenset[str] = frozenset({"36005", "36047", "36061", "36081", "36085"})

_EXPECTED_EDLEVEL_LABELS: tuple[str, ...] = (
    "ad",
    "ed",
    "county",
    "edad status",
    "event",
    "party/independent body",
    "office/position title",
    "district key",
    "votefor",
    "unit name",
    "tally",
)

_MODALITY_UNIT_MAP: dict[str, str] = {
    "public counter": "public_counter",
    "manually counted emergency": "emergency",
    "absentee / military": "absentee_military",
    "absentee/military": "absentee_military",
    "federal": "federal",
    "affidavit": "affidavit",
}
_UNDERVOTE_UNITS: frozenset[str] = frozenset({"blank", "blanks", "undervote", "undervotes"})
_OVERVOTE_UNITS: frozenset[str] = frozenset({"void", "voids", "overvote", "overvotes"})

_ZIP_MAGIC: bytes = b"PK\x03\x04"
_HTML_MARKERS: tuple[bytes, ...] = (b"<!doctype html", b"<html", b"cf-mitigated", b"access denied")
_OVERVOTE_SENTINEL: str = "__OVERVOTE__"

_YEAR_RE = re.compile(r"\b(20\d{2})\b")
_HREF_RE = re.compile(r'href=["\']([^"\']+)["\']', re.IGNORECASE)
_NYC_EDLEVEL_PREFIX_RE = re.compile(r"^(?P<scope>\d{3})(?P<contest_key>\d{8})(?P<label>.*)$")
_PRECINCT_AD_ED_RE = re.compile(r"AD\s*:\s*(\d+)\s*ED\s*:\s*(\d+)", re.IGNORECASE)
_TRAILING_PAREN_ID_RE = re.compile(r"\s*\(\d+\)\s*$")
_CHOICE_COL_RE = re.compile(
    r"^(?P<prefix>.+?)\s+Choice\s+(?P<rank>\d+)\s+of\s+(?P<max_rank>\d+)(?:\s+(?P<suffix>.+))?$",
    re.IGNORECASE,
)

NYC_EDLEVEL_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("borough", pa.string()),
    ("ad", pa.string()),
    ("ed", pa.string()),
    ("event_name", pa.string()),
    ("contest_name", pa.string()),
    ("district_key", pa.string()),
    ("vote_for", pa.int64()),
    ("ballots_cast", pa.int64()),
    ("public_counter_ballots", pa.int64()),
    ("emergency_ballots", pa.int64()),
    ("absentee_military_ballots", pa.int64()),
    ("federal_ballots", pa.int64()),
    ("affidavit_ballots", pa.int64()),
    ("valid_votes", pa.int64()),
    ("scattered_votes", pa.int64()),
    ("explicit_undervotes", pa.int64()),
    ("explicit_overvotes", pa.int64()),
    ("residual_votes", pa.int64()),
    ("residual_vote_rate", pa.float64()),
)

NYC_RCV_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("borough", pa.string()),
    ("ad", pa.string()),
    ("ed", pa.string()),
    ("contest_name", pa.string()),
    ("ballot_type", pa.string()),
    ("max_ranks", pa.int64()),
    ("ballots_cast", pa.int64()),
    ("valid_round1_ballots", pa.int64()),
    ("undervotes", pa.int64()),
    ("overvotes", pa.int64()),
    ("residual_votes", pa.int64()),
    ("undervote_rate", pa.float64()),
    ("overvote_rate", pa.float64()),
    ("residual_vote_rate", pa.float64()),
    ("rcv_rounds", pa.int64()),
    ("rcv_single_rank_ballots", pa.int64()),
    ("rcv_exhausted_ballots", pa.int64()),
    ("rcv_exhaustion_rate", pa.float64()),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "nyc_edlevel_residual_votes": build_state_admin_spec(
        dataset_id="cvr_nyc_edlevel_residual_votes",
        table_name="nyc_edlevel_residual_votes",
        tier="C",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=(
            "Year",
            "county_fips_2022",
            "ad",
            "ed",
            "event_name",
            "contest_name",
            "district_key",
        ),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "Join NYC 5-borough FIPS (36005,36047,36061,36081,36085) to single-PK "
                    "dim_county_2022."
                ),
            ),
        ),
        concept_tags={
            "Year": "election-year",
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
            "residual_vote_rate": "residual-vote-rate",
        },
        caveats=(
            "NYC vote.nyc EDLevel CSVs are headerless 22-column files repeating literal labels in "
            "cols 0..10 and values in cols 11..21.",
            "Zero-ballot COMBINED INTO shell election districts are omitted to prevent empty rows.",
            "Where explicit Blank/Void lines are absent, residual_votes = max(ballots_cast * "
            "vote_for - valid_votes, 0).",
        ),
        description=(
            "NYC Board of Elections 5-borough AD/ED x contest ballot modality and residual-vote "
            "aggregates parsed from headerless 22-column EDLevel CSVs."
        ),
    ),
    "nyc_rcv_cvr_exhaustion": build_state_admin_spec(
        dataset_id="cvr_nyc_rcv_exhaustion",
        table_name="nyc_rcv_cvr_exhaustion",
        tier="C",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("Year", "county_fips_2022", "ad", "ed", "contest_name", "ballot_type"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "Join NYC 5-borough FIPS (36005,36047,36061,36081,36085) to single-PK "
                    "dim_county_2022."
                ),
            ),
        ),
        concept_tags={
            "Year": "election-year",
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
            "residual_vote_rate": "residual-vote-rate",
        },
        caveats=(
            "Parsed strictly via python-calamine from 5-.xlsx Primary RCV CVR ZIPs (ABS/AFF/ED/EV "
            "+ CandidacyID_To_Name).",
            "When EDLevel (AD, ED) borough crosswalk is absent, AD is mapped to its primary NYC "
            "borough (note a small number of crossover ADs span two boroughs).",
            "RCV exhaustion follows NYC IRV rules (single skipped rank advances; two consecutive "
            "skipped ranks or an overvoted rank exhausts the ballot).",
        ),
        description=(
            "NYC Board of Elections Primary RCV Cast Vote Record borough/AD/ED x contest x "
            "ballot_type residual-vote and IRV exhaustion aggregates."
        ),
    ),
}


@dataclass
class _EdLevelAcc:
    vote_for: int = 1
    public_counter: int = 0
    emergency: int = 0
    absentee_military: int = 0
    federal: int = 0
    affidavit: int = 0
    valid_votes: int = 0
    scattered_votes: int = 0
    explicit_undervotes: int = 0
    explicit_overvotes: int = 0
    has_explicit_residual: bool = False
    has_in_play: bool = False


@dataclass
class _RcvGroupAcc:
    ballots_cast: int = 0
    valid_round1_ballots: int = 0
    undervotes: int = 0
    overvotes: int = 0
    rcv_single_rank_ballots: int = 0


def map_nyc_borough(county_or_borough: str | None) -> tuple[str, str]:
    """Map NYC borough/county name to canonical `(borough, county_fips_2022)`."""
    key = re.sub(r"\s+", " ", str(county_or_borough or "").strip()).upper()
    if key in NYC_BOROUGH_TO_FIPS:
        return NYC_BOROUGH_TO_FIPS[key]
    raise ValueError(f"Unrecognized NYC borough/county label: {county_or_borough!r}")


def ad_to_primary_nyc_borough(ad_str: str) -> tuple[str, str]:
    """Map NY State Assembly District number in NYC to primary `(borough, county_fips_2022)`."""
    digits = re.sub(r"\D", "", str(ad_str or ""))
    if not digits:
        return "Unknown", ""
    ad = int(digits)
    if 23 <= ad <= 40:
        return "Queens", "36081"
    if 41 <= ad <= 60:
        return "Kings", "36047"
    if 61 <= ad <= 64:
        return "Richmond", "36085"
    if 65 <= ad <= 76:
        return "New York", "36061"
    if 77 <= ad <= 87:
        return "Bronx", "36005"
    return "Unknown", ""


def _safe_url_join(base_url: str, href: str) -> str:
    """Resolve relative `vote.nyc` hrefs and percent-encode raw spaces without double-encoding."""
    joined = parse.urljoin(base_url, href.strip())
    parts = parse.urlsplit(joined)
    # Unquote first then re-quote safe path chars so spaces become %20 cleanly
    clean_path = parse.quote(parse.unquote(parts.path), safe="/:@!$&'()*+,;=-._~")
    return parse.urlunsplit((parts.scheme, parts.netloc, clean_path, parts.query, parts.fragment))


def discover_nyc_edlevel_urls(
    html: str,
    *,
    base_url: str = NYC_BASE_URL,
    election_filter: str = "General",
    citywide_only: bool = False,
) -> list[str]:
    """Extract sorted, deduplicated, percent-encoded `EDLevel.csv` URLs from `vote.nyc` HTML.

    NYC BOE publishes BOTH combined citywide/crossover files (filename prefix ``000`` / ``010``,
    e.g. ``00000100000Citywide President ... EDLevel.csv``) AND per-borough slices of the exact
    same contest (prefixes ``001``..``005`` / ``011``..``015``). This helper strictly avoids
    selecting both the combined file and its per-borough duplicates (which would 2x double-count).
    """
    raw_matches: list[str] = []
    seen: set[str] = set()
    ef_low = election_filter.lower().strip()
    for href in _HREF_RE.findall(html):
        low = href.lower()
        if not low.endswith("edlevel.csv"):
            continue
        if ef_low and ef_low not in low:
            continue
        full = _safe_url_join(base_url, href)
        if full not in seen:
            seen.add(full)
            raw_matches.append(full)

    # Deduplicate combined 000/010 files against per-borough 001..005 / 011..015 slices
    combined_keys: set[tuple[str, str]] = set()
    parsed_entries: list[tuple[str, str, str | None, str | None, str]] = []
    for url in raw_matches:
        path_decoded = parse.unquote(parse.urlsplit(url).path)
        folder = str(Path(path_decoded).parent)
        fname = Path(path_decoded).name
        m = _NYC_EDLEVEL_PREFIX_RE.match(fname)
        scope = m.group("scope") if m else None
        ckey = m.group("contest_key") if m else None
        label = m.group("label") if m else fname
        if scope in {"000", "010"} and ckey is not None:
            combined_keys.add((folder, ckey))
        parsed_entries.append((url, folder, scope, ckey, label))

    selected: list[str] = []
    for url, folder, scope, ckey, label in parsed_entries:
        if citywide_only:
            if scope is not None:
                if scope not in {"000", "010"} or not label.lower().startswith("citywide"):
                    continue
            elif "citywide" not in label.lower():
                continue
        else:
            # Skip per-borough slice if the combined 000/010 file is present for the same contest
            if scope not in {None, "000", "010"} and ckey is not None:
                if (folder, ckey) in combined_keys:
                    continue
        selected.append(url)
    return sorted(selected)


def discover_nyc_rcv_cvr_urls(html: str, *, base_url: str = NYC_BASE_URL) -> list[str]:
    """Extract sorted, percent-encoded RCV `CVR*.zip` URLs from a `vote.nyc` summary HTML page."""
    found: list[str] = []
    seen: set[str] = set()
    for href in _HREF_RE.findall(html):
        low = href.lower()
        if "cvr" in low and low.endswith(".zip"):
            full = _safe_url_join(base_url, href)
            if full not in seen:
                seen.add(full)
                found.append(full)
    return sorted(found)


def _parse_int_tally(raw: str) -> int:
    text = str(raw or "").replace(",", "").strip()
    if not text:
        return 0
    return int(text)


def parse_nyc_edlevel_csv_stream(
    text_stream: io.TextIOBase,
    *,
    default_year: int | None = None,
    accumulators: dict[tuple[int, str, str, str, str, str, str, str], _EdLevelAcc] | None = None,
    completed_keys: set[tuple[int, str, str, str, str, str, str, str]] | None = None,
    ad_ed_borough_map: dict[tuple[str, str], tuple[str, str]] | None = None,
) -> tuple[dict[tuple[int, str, str, str, str, str, str, str], _EdLevelAcc], int]:
    """Stream-parse one headerless 22-column NYC `EDLevel.csv` into AD/ED x contest counts.

    When ``completed_keys`` is supplied across multiple files, keys already completed in an earlier
    file are skipped so combined citywide files and per-borough slices can never double-count 2x.
    """
    acc = accumulators if accumulators is not None else {}
    file_new_keys: set[tuple[int, str, str, str, str, str, str, str]] = set()
    reader = csv.reader(text_stream)
    rows_read = 0
    header_mode_11 = False

    for line_no, row in enumerate(reader, start=1):
        if not row:
            continue
        if len(row) == 22:
            if line_no == 1:
                labels = tuple(c.strip().lower() for c in row[:11])
                if labels != _EXPECTED_EDLEVEL_LABELS:
                    raise ValueError(
                        f"Unexpected NYC 22-col EDLevel label block: got {labels!r}, "
                        f"expected {_EXPECTED_EDLEVEL_LABELS!r}."
                    )
            vals = row[11:22]
        elif len(row) == 11:
            if line_no == 1 and tuple(c.strip().lower() for c in row) == _EXPECTED_EDLEVEL_LABELS:
                header_mode_11 = True
                continue
            if not header_mode_11:
                raise ValueError(
                    f"Unexpected 11-column row without header at line {line_no} of NYC EDLevel CSV."
                )
            vals = row
        else:
            raise ValueError(
                f"Expected 22-column headerless NYC EDLevel row at line {line_no}, got {len(row)}."
            )

        rows_read += 1
        ad = vals[0].strip().zfill(2)
        ed = vals[1].strip().zfill(3)
        county_raw = vals[2].strip()
        status = vals[3].strip().upper()
        event_name = vals[4].strip()
        contest_name = vals[6].strip()
        district_key = vals[7].strip() or "NYC"
        vote_for = max(_parse_int_tally(vals[8]), 1)
        unit_name = vals[9].strip()
        tally = _parse_int_tally(vals[10])

        borough, fips = map_nyc_borough(county_raw)
        if ad_ed_borough_map is not None:
            ad_ed_borough_map[(ad, ed)] = (borough, fips)

        year = default_year
        if year is None:
            m_yr = _YEAR_RE.search(event_name)
            if not m_yr:
                raise ValueError(f"Cannot infer election year from NYC Event {event_name!r}.")
            year = int(m_yr.group(1))

        key = (int(year), fips, borough, ad, ed, event_name, contest_name, district_key)
        if completed_keys is not None and key in completed_keys:
            continue
        file_new_keys.add(key)
        bucket = acc.get(key)
        if bucket is None:
            bucket = _EdLevelAcc(vote_for=vote_for)
            acc[key] = bucket
        bucket.vote_for = vote_for
        if status == "IN-PLAY":
            bucket.has_in_play = True

        unit_low = re.sub(r"\s+", " ", unit_name).lower()
        mod_field = _MODALITY_UNIT_MAP.get(unit_low)
        if mod_field is not None:
            setattr(bucket, mod_field, getattr(bucket, mod_field) + tally)
        elif unit_low in _UNDERVOTE_UNITS:
            bucket.explicit_undervotes += tally
            bucket.has_explicit_residual = True
        elif unit_low in _OVERVOTE_UNITS:
            bucket.explicit_overvotes += tally
            bucket.has_explicit_residual = True
        elif unit_low == "scattered":
            bucket.scattered_votes += tally
            bucket.valid_votes += tally
        else:
            bucket.valid_votes += tally

    if completed_keys is not None:
        completed_keys.update(file_new_keys)
    return acc, rows_read


def edlevel_accumulators_to_df(
    accumulators: Mapping[tuple[int, str, str, str, str, str, str, str], _EdLevelAcc],
) -> pd.DataFrame:
    """Convert streamed NYC EDLevel accumulators into an Arrow-typed DataFrame."""
    rows: list[dict[str, Any]] = []
    for (year, fips, borough, ad, ed, event_name, contest_name, district_key), b in sorted(
        accumulators.items()
    ):
        ballots_cast = (
            b.public_counter + b.emergency + b.absentee_military + b.federal + b.affidavit
        )
        # Drop empty COMBINED INTO shell rows that have zero ballots and zero votes
        if not b.has_in_play and ballots_cast == 0 and b.valid_votes == 0:
            continue
        max_possible = ballots_cast * b.vote_for
        if b.has_explicit_residual:
            residual = b.explicit_undervotes + b.explicit_overvotes
        else:
            residual = max(max_possible - b.valid_votes, 0)
        res_rate = (residual / max_possible) if max_possible > 0 else None

        rows.append(
            {
                "Year": int(year),
                "State_Abbr": "NY",
                "county_fips_2022": fips,
                "borough": borough,
                "ad": ad,
                "ed": ed,
                "event_name": event_name,
                "contest_name": contest_name,
                "district_key": district_key,
                "vote_for": int(b.vote_for),
                "ballots_cast": int(ballots_cast),
                "public_counter_ballots": int(b.public_counter),
                "emergency_ballots": int(b.emergency),
                "absentee_military_ballots": int(b.absentee_military),
                "federal_ballots": int(b.federal),
                "affidavit_ballots": int(b.affidavit),
                "valid_votes": int(b.valid_votes),
                "scattered_votes": int(b.scattered_votes),
                "explicit_undervotes": int(b.explicit_undervotes),
                "explicit_overvotes": int(b.explicit_overvotes),
                "residual_votes": int(residual),
                "residual_vote_rate": res_rate,
            }
        )
    return apply_arrow_schema(pd.DataFrame(rows), NYC_EDLEVEL_SCHEMA)


def _infer_nyc_ballot_type_from_member(member_name: str) -> str:
    stem = Path(member_name).stem.upper()
    if stem.endswith("_ABS") or "ABSENTEE" in stem:
        return "Absentee"
    if stem.endswith("_AFF") or "AFFIDAVIT" in stem:
        return "Affidavit"
    if stem.endswith("_EV") or "EARLY" in stem:
        return "Early Voting"
    if stem.endswith("_ED") or "ELECTION" in stem:
        return "Election Day"
    return "Other"


def _tabulate_nyc_irv(profiles: Counter[tuple[str, ...]]) -> tuple[frozenset[str], int]:
    """Run deterministic NYC Instant Runoff Voting rounds; return `(final_active, rounds)`."""
    active: set[str] = {tok for seq in profiles for tok in seq if tok != _OVERVOTE_SENTINEL}
    if not active:
        return frozenset(), 0

    rounds = 0
    while True:
        rounds += 1
        tallies: dict[str, int] = {cand: 0 for cand in active}
        continuing = 0
        for seq, cnt in profiles.items():
            for tok in seq:
                if tok == _OVERVOTE_SENTINEL:
                    break
                if tok in active:
                    tallies[tok] += cnt
                    continuing += cnt
                    break
        if continuing == 0 or len(active) <= 1:
            return frozenset(active), rounds
        if max(tallies.values()) * 2 > continuing:
            return frozenset(active), rounds
        min_v = min(tallies.values())
        elim = min(c for c, v in tallies.items() if v == min_v)
        active.remove(elim)
        if len(active) <= 1:
            return frozenset(active), rounds + 1


def _is_nyc_ballot_exhausted(seq: tuple[str, ...], final_active: frozenset[str]) -> bool:
    for tok in seq:
        if tok == _OVERVOTE_SENTINEL:
            return True
        if tok in final_active:
            return False
    return True


def _normalize_rcv_cell(val: Any) -> str:
    if val is None or (isinstance(val, float) and pd.isna(val)):
        return ""
    if isinstance(val, float) and val.is_integer():
        return str(int(val))
    return str(val).strip()


def parse_nyc_rcv_cvr_zip(
    zip_path: Path,
    *,
    year: int = 2026,
    ad_ed_borough_map: Mapping[tuple[str, str], tuple[str, str]] | None = None,
) -> tuple[pd.DataFrame, dict[str, int]]:
    """Parse one NYC Primary 5-`.xlsx` RCV CVR ZIP strictly via `python-calamine`."""
    src = Path(zip_path)
    if not src.is_file():
        raise FileNotFoundError(f"Missing NYC RCV CVR ZIP: {src}")

    group_counts: dict[tuple[str, str, str, str, str, str], _RcvGroupAcc] = {}
    group_profiles: dict[tuple[str, str, str, str, str, str], Counter[tuple[str, ...]]] = (
        defaultdict(Counter)
    )
    contest_profiles: dict[str, Counter[tuple[str, ...]]] = defaultdict(Counter)
    contest_max_ranks: dict[str, int] = {}

    workbooks_read = 0
    ballots_scanned = 0
    lookup_map = ad_ed_borough_map or {}

    with zipfile.ZipFile(src, "r") as zf:
        xlsx_members = [
            n
            for n in sorted(zf.namelist())
            if not n.endswith("/")
            and n.lower().endswith(".xlsx")
            and not Path(n).name.startswith(".")
        ]
        if not xlsx_members:
            raise ValueError(f"No .xlsx workbooks found inside NYC RCV CVR ZIP: {src}")

        for member in xlsx_members:
            if "candidacyid" in member.lower() or "to_name" in member.lower():
                continue

            ballot_type = _infer_nyc_ballot_type_from_member(member)
            raw_bytes = zf.read(member)
            wb = CalamineWorkbook.from_object(io.BytesIO(raw_bytes))
            if not wb.sheet_names:
                continue
            rows_iter = iter(wb.get_sheet_by_index(0).to_python())
            header_raw = next(rows_iter, None)
            if not header_raw:
                continue
            headers = [_normalize_rcv_cell(c) for c in header_raw]

            precinct_idx = -1
            for idx, h in enumerate(headers):
                if h.lower() == "precinct":
                    precinct_idx = idx
                    break
            if precinct_idx < 0:
                continue

            # Group choice columns by contest
            contest_cols: dict[str, list[tuple[int, int, int]]] = defaultdict(list)
            for idx, h in enumerate(headers):
                h_clean = _TRAILING_PAREN_ID_RE.sub("", h).strip()
                m_ch = _CHOICE_COL_RE.match(h_clean)
                if not m_ch:
                    continue
                prefix = m_ch.group("prefix").strip()
                suffix = (m_ch.group("suffix") or "").strip()
                cname = f"{prefix} - {suffix}" if suffix else prefix
                rank = int(m_ch.group("rank"))
                max_rank = int(m_ch.group("max_rank"))
                contest_cols[cname].append((rank, max_rank, idx))

            if not contest_cols:
                continue

            workbooks_read += 1
            ordered_contests: list[tuple[str, int, tuple[int, ...]]] = []
            for cname, entries in sorted(contest_cols.items()):
                entries.sort(key=lambda t: t[0])
                max_r = max(t[1] for t in entries)
                contest_max_ranks[cname] = max(contest_max_ranks.get(cname, 0), max_r)
                ordered_contests.append((cname, max_r, tuple(t[2] for t in entries)))

            for row in rows_iter:
                if not row or len(row) <= precinct_idx:
                    continue
                precinct_text = _normalize_rcv_cell(row[precinct_idx])
                m_pe = _PRECINCT_AD_ED_RE.search(precinct_text)
                if m_pe:
                    ad = m_pe.group(1).zfill(2)
                    ed = m_pe.group(2).zfill(3)
                else:
                    ad, ed = "00", precinct_text or "000"

                borough, fips = lookup_map.get((ad, ed)) or ad_to_primary_nyc_borough(ad)
                ballots_scanned += 1
                row_len = len(row)

                for cname, _max_r, col_indices in ordered_contests:
                    seq: list[str] = []
                    seen_cands: set[str] = set()
                    consecutive_skips = 0

                    for col_i in col_indices:
                        raw_val = _normalize_rcv_cell(row[col_i]) if col_i < row_len else ""
                        low_val = raw_val.lower()
                        if not low_val or low_val == "undervote":
                            consecutive_skips += 1
                            if consecutive_skips >= 2:
                                break
                            continue
                        if low_val == "overvote":
                            seq.append(_OVERVOTE_SENTINEL)
                            break
                        consecutive_skips = 0
                        if raw_val not in seen_cands:
                            seen_cands.add(raw_val)
                            seq.append(raw_val)

                    seq_t = tuple(seq)
                    gkey = (fips, borough, ad, ed, cname, ballot_type)
                    acc = group_counts.get(gkey)
                    if acc is None:
                        acc = _RcvGroupAcc()
                        group_counts[gkey] = acc
                    acc.ballots_cast += 1

                    if not seq_t:
                        acc.undervotes += 1
                    elif seq_t[0] == _OVERVOTE_SENTINEL:
                        acc.overvotes += 1
                    else:
                        acc.valid_round1_ballots += 1
                        valid_cands = [t for t in seq_t if t != _OVERVOTE_SENTINEL]
                        if len(valid_cands) == 1:
                            acc.rcv_single_rank_ballots += 1
                        group_profiles[gkey][seq_t] += 1
                        contest_profiles[cname][seq_t] += 1

    if workbooks_read == 0:
        raise ValueError(f"No readable RCV ballot .xlsx sheets found inside NYC CVR ZIP: {src}")

    contest_irv = {cname: _tabulate_nyc_irv(prof) for cname, prof in contest_profiles.items()}

    out_rows: list[dict[str, Any]] = []
    for (fips, borough, ad, ed, cname, ballot_type), acc in sorted(group_counts.items()):
        residual = acc.undervotes + acc.overvotes
        denom = acc.ballots_cast
        final_active, rounds = contest_irv.get(cname, (frozenset(), 0))
        exhausted = 0
        if rounds > 1 and acc.valid_round1_ballots > 0:
            for seq_t, cnt in group_profiles[(fips, borough, ad, ed, cname, ballot_type)].items():
                if _is_nyc_ballot_exhausted(seq_t, final_active):
                    exhausted += cnt
        exhaust_rate = (
            (exhausted / acc.valid_round1_ballots) if acc.valid_round1_ballots > 0 else None
        )
        out_rows.append(
            {
                "Year": int(year),
                "State_Abbr": "NY",
                "county_fips_2022": fips,
                "borough": borough,
                "ad": ad,
                "ed": ed,
                "contest_name": cname,
                "ballot_type": ballot_type,
                "max_ranks": int(contest_max_ranks.get(cname, 5)),
                "ballots_cast": int(denom),
                "valid_round1_ballots": int(acc.valid_round1_ballots),
                "undervotes": int(acc.undervotes),
                "overvotes": int(acc.overvotes),
                "residual_votes": int(residual),
                "undervote_rate": (acc.undervotes / denom) if denom > 0 else None,
                "overvote_rate": (acc.overvotes / denom) if denom > 0 else None,
                "residual_vote_rate": (residual / denom) if denom > 0 else None,
                "rcv_rounds": int(rounds),
                "rcv_single_rank_ballots": int(acc.rcv_single_rank_ballots),
                "rcv_exhausted_ballots": int(exhausted),
                "rcv_exhaustion_rate": exhaust_rate,
            }
        )

    df = apply_arrow_schema(pd.DataFrame(out_rows), NYC_RCV_SCHEMA)
    return df, {
        "workbooks_read": workbooks_read,
        "ballots_scanned": ballots_scanned,
        "output_rows": len(df),
    }


def _stream_download_file(
    url: str,
    dest: Path,
    *,
    expected_kind: str,
    client: httpx.Client,
    timeout: float = 180.0,
) -> tuple[Path, str]:
    target = Path(dest)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Path | None = None
    hasher = sha256()
    logger.info(f"Streaming NYC {expected_kind.upper()} {url} -> {target}")
    try:
        with client.stream("GET", url, timeout=timeout) as resp:
            resp.raise_for_status()
            if resp.status_code != 200:
                raise ValueError(
                    f"Expected HTTP 200 for NYC {expected_kind} {resp.url}, got {resp.status_code}."
                )
            with tempfile.NamedTemporaryFile(
                dir=target.parent,
                prefix=f".{target.name}.",
                suffix=".tmp",
                delete=False,
            ) as tmp_file:
                tmp_path = Path(tmp_file.name)
                first = True
                for chunk in resp.iter_bytes(chunk_size=1024 * 1024):
                    if not chunk:
                        continue
                    if first:
                        if expected_kind == "zip" and not chunk.startswith(_ZIP_MAGIC):
                            raise ValueError(
                                f"Expected ZIP magic PK\\x03\\x04 for {url}, got {chunk[:24]!r}."
                            )
                        if expected_kind == "csv":
                            low_head = chunk[:512].lstrip().lower()
                            if any(m in low_head for m in _HTML_MARKERS):
                                raise ValueError(
                                    f"Rejected HTML/WAF payload while expecting CSV at {url}."
                                )
                        first = False
                    tmp_file.write(chunk)
                    hasher.update(chunk)
        assert tmp_path is not None
        if tmp_path.stat().st_size == 0:
            raise ValueError(f"Empty 0-byte payload from {url}.")
        apply_default_file_mode(tmp_path)
        os.replace(tmp_path, target)
        tmp_path = None
        return target, hasher.hexdigest()
    except BaseException:
        if tmp_path is not None:
            tmp_path.unlink(missing_ok=True)
        raise


def stream_nyc_cvr(
    *,
    edlevel_years: Sequence[int] = (2026,),
    edlevel_urls: Sequence[str] | None = None,
    local_edlevel_csvs: Sequence[Path] | None = None,
    citywide_only: bool = True,
    include_rcv_cvr: bool = True,
    rcv_cvr_url: str | None = NYC_2026P_RCV_CVR_URL,
    rcv_year: int = 2026,
    local_rcv_zip: Path | None = None,
    data_dir: Path | None = None,
    shred_raw: bool = True,
    offline: bool = False,
    min_free_gib: float = MIN_FREE_DISK_GIB,
    transport: httpx.BaseTransport | None = None,
    timeout: float = 180.0,
) -> dict[str, Any]:
    """Stream NYC headerless 22-col EDLevel CSVs and/or 5-`.xlsx` RCV CVR ZIP into Tier C Parquet.

    In ``offline=True`` mode, each sub-stream (``edlevel`` and ``rcv``) is guarded independently:
    any sub-stream supplied via local files is parsed locally, while any sub-stream without local
    inputs verifies and reuses its existing receipt-backed Parquet via
    :func:`companions.common.verify_parquet_receipt` (failing closed with ``FileNotFoundError`` if
    missing) with zero HTTP requests.
    """
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    edlevel_pq = paths.external_dir / NYC_EDLEVEL_PARQUET_NAME
    rcv_pq = paths.external_dir / NYC_RCV_PARQUET_NAME
    eff_transport = blocked_network_transport() if offline else transport

    has_local = bool(local_edlevel_csvs or local_rcv_zip)
    if not offline or has_local:
        assert_disk_headroom(paths.raw_dir, min_free_gib=min_free_gib)

    result: dict[str, Any] = {}
    ad_ed_borough_map: dict[tuple[str, str], tuple[str, str]] = {}

    # --- 1. EDLevel CSV stream ---
    ed_acc: dict[tuple[int, str, str, str, str, str, str, str], _EdLevelAcc] = {}
    ed_completed_keys: set[tuple[int, str, str, str, str, str, str, str]] = set()
    ed_raw_sha: dict[str, str] = {}
    ed_sources: list[str] = []
    ed_rows_scanned = 0
    ed_files_read = 0
    managed_to_shred: list[Path] = []

    if local_edlevel_csvs:
        for csv_path in local_edlevel_csvs:
            p = Path(csv_path)
            ed_raw_sha[p.name] = file_sha256(p)
            ed_sources.append(f"local://{p.name}")
            with p.open("r", encoding="utf-8-sig", errors="replace", newline="") as fh:
                _, n_rows = parse_nyc_edlevel_csv_stream(
                    fh,
                    accumulators=ed_acc,
                    completed_keys=ed_completed_keys,
                    ad_ed_borough_map=ad_ed_borough_map,
                )
            ed_rows_scanned += n_rows
            ed_files_read += 1
    elif edlevel_urls or edlevel_years:
        if offline:
            verify_parquet_receipt(edlevel_pq)
            cached_ed_df = pd.read_parquet(edlevel_pq)
            if {"ad", "ed", "borough", "county_fips_2022"}.issubset(cached_ed_df.columns):
                for row in cached_ed_df.loc[
                    :, ["ad", "ed", "borough", "county_fips_2022"]
                ].itertuples(index=False):
                    ad_ed_borough_map[(str(row.ad), str(row.ed))] = (
                        str(row.borough),
                        str(row.county_fips_2022),
                    )
            result["edlevel_df"] = cached_ed_df
            result["edlevel_path"] = edlevel_pq
            result["edlevel_receipt"] = receipt_path_for(edlevel_pq)
        else:
            with build_http_client(transport=eff_transport) as client:
                client.headers["User-Agent"] = DEFAULT_USER_AGENT
                target_urls: list[str] = list(edlevel_urls or [])
                if not target_urls:
                    for yr in sorted({int(y) for y in edlevel_years}):
                        if yr not in NYC_SUMMARY_URLS:
                            raise ValueError(
                                f"No NYC summary URL configured for year {yr}; "
                                f"supported={sorted(NYC_SUMMARY_URLS)}."
                            )
                        idx_url = NYC_SUMMARY_URLS[yr]
                        resp = client.get(idx_url, timeout=min(timeout, 60.0))
                        resp.raise_for_status()
                        discovered = discover_nyc_edlevel_urls(
                            resp.text,
                            base_url=NYC_BASE_URL,
                            election_filter="General",
                            citywide_only=citywide_only,
                        )
                        if not discovered:
                            raise ValueError(
                                f"Discovered zero NYC General EDLevel CSV links at {idx_url}."
                            )
                        target_urls.extend(discovered)

                for idx, url in enumerate(target_urls):
                    ed_sources.append(url)
                    dest = paths.raw_dir / f"nyc_edlevel_{idx:04d}.csv"
                    try:
                        downloaded, raw_sha = _stream_download_file(
                            url, dest, expected_kind="csv", client=client, timeout=timeout
                        )
                        ed_raw_sha[Path(parse.unquote(parse.urlsplit(url).path)).name] = raw_sha
                        with downloaded.open(
                            "r", encoding="utf-8-sig", errors="replace", newline=""
                        ) as fh:
                            _, n_rows = parse_nyc_edlevel_csv_stream(
                                fh,
                                accumulators=ed_acc,
                                completed_keys=ed_completed_keys,
                                ad_ed_borough_map=ad_ed_borough_map,
                            )
                        ed_rows_scanned += n_rows
                        ed_files_read += 1
                        if shred_raw and len(target_urls) > 1:
                            downloaded.unlink(missing_ok=True)
                        elif shred_raw:
                            managed_to_shred.append(downloaded)
                    except BaseException:
                        if shred_raw:
                            dest.unlink(missing_ok=True)
                        raise

    if ed_files_read > 0:
        ed_df = edlevel_accumulators_to_df(ed_acc)
        target, rec = write_parquet_with_receipt(
            ed_df,
            edlevel_pq,
            source_urls=ed_sources,
            entity_grain=ENTITY_GRAIN,
            tier=CONNECTOR_TIER,
            raw_sha256=ed_raw_sha,
            extra_meta={
                "files_read": ed_files_read,
                "rows_scanned": ed_rows_scanned,
                "shred_raw": bool(shred_raw),
            },
        )
        verify_parquet_receipt(target)
        if shred_raw:
            for p in managed_to_shred:
                p.unlink(missing_ok=True)
        managed_to_shred.clear()
        logger.success(f"Saved {len(ed_df):,} NYC EDLevel residual-vote rows to {target}.")
        result["edlevel_df"] = ed_df
        result["edlevel_path"] = target
        result["edlevel_receipt"] = rec

    # --- 2. Primary 5-.xlsx RCV CVR ZIP stream (calamine) ---
    if include_rcv_cvr:
        if local_rcv_zip is None and offline:
            verify_parquet_receipt(rcv_pq)
            result["rcv_df"] = pd.read_parquet(rcv_pq)
            result["rcv_path"] = rcv_pq
            result["rcv_receipt"] = receipt_path_for(rcv_pq)
        else:
            rcv_raw_sha: dict[str, str] = {}
            rcv_sources: list[str] = []
            rcv_zip_to_shred: Path | None = None

            if local_rcv_zip is not None:
                zp = Path(local_rcv_zip)
                rcv_raw_sha[zp.name] = file_sha256(zp)
                rcv_sources.append(f"local://{zp.name}")
                rcv_df, rcv_stats = parse_nyc_rcv_cvr_zip(
                    zp, year=rcv_year, ad_ed_borough_map=ad_ed_borough_map
                )
            else:
                if not rcv_cvr_url:
                    raise ValueError("rcv_cvr_url is required when include_rcv_cvr=True.")
                rcv_sources.append(rcv_cvr_url)
                zip_dest = paths.raw_dir / f"nyc_{rcv_year}_rcv_cvr.zip"
                with build_http_client(transport=eff_transport) as client:
                    client.headers["User-Agent"] = DEFAULT_USER_AGENT
                    try:
                        downloaded, raw_sha = _stream_download_file(
                            rcv_cvr_url,
                            zip_dest,
                            expected_kind="zip",
                            client=client,
                            timeout=timeout,
                        )
                        rcv_raw_sha[zip_dest.name] = raw_sha
                        rcv_df, rcv_stats = parse_nyc_rcv_cvr_zip(
                            downloaded, year=rcv_year, ad_ed_borough_map=ad_ed_borough_map
                        )
                        if shred_raw:
                            rcv_zip_to_shred = downloaded
                    except BaseException:
                        if shred_raw:
                            zip_dest.unlink(missing_ok=True)
                        raise

            r_target, r_rec = write_parquet_with_receipt(
                rcv_df,
                rcv_pq,
                source_urls=rcv_sources,
                entity_grain=ENTITY_GRAIN,
                tier=CONNECTOR_TIER,
                raw_sha256=rcv_raw_sha,
                extra_meta={"rcv_year": int(rcv_year), "shred_raw": bool(shred_raw), **rcv_stats},
            )
            verify_parquet_receipt(r_target)
            if rcv_zip_to_shred is not None:
                rcv_zip_to_shred.unlink(missing_ok=True)
            logger.success(f"Saved {len(rcv_df):,} NYC RCV CVR exhaustion rows to {r_target}.")
            result["rcv_df"] = rcv_df
            result["rcv_path"] = r_target
            result["rcv_receipt"] = r_rec

    return result


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Stream NYC EDLevel residual-vote CSVs and calamine RCV CVR ZIP into Tier C."
    )
    parser.add_argument(
        "--years",
        nargs="+",
        type=int,
        default=[2026],
        help="NYC general election years for EDLevel CSV discovery (default: 2026).",
    )
    parser.add_argument(
        "--all-contests",
        action="store_true",
        help="Fetch all General EDLevel CSVs instead of citywide benchmark contests only.",
    )
    parser.add_argument(
        "--skip-rcv",
        action="store_true",
        help="Skip Primary 5-.xlsx RCV CVR ZIP ingestion.",
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root data directory override.")
    parser.add_argument(
        "--keep-raw",
        action="store_true",
        help="Retain downloaded raw CSV/ZIP files instead of shredding after verification.",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Offline mode: verify and reuse receipt-backed Parquets with zero HTTP requests.",
    )
    args = parser.parse_args(argv)
    stream_nyc_cvr(
        edlevel_years=args.years,
        citywide_only=not args.all_contests,
        include_rcv_cvr=not args.skip_rcv,
        data_dir=args.data_dir,
        shred_raw=not args.keep_raw,
        offline=args.skip_downloads,
    )


__all__ = [
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "NYC_2026P_RCV_CVR_URL",
    "NYC_BASE_URL",
    "NYC_BOROUGH_TO_FIPS",
    "NYC_EDLEVEL_PARQUET_NAME",
    "NYC_EDLEVEL_SCHEMA",
    "NYC_FIVE_BOROUGH_FIPS",
    "NYC_RCV_PARQUET_NAME",
    "NYC_RCV_SCHEMA",
    "NYC_SUMMARY_URLS",
    "ad_to_primary_nyc_borough",
    "discover_nyc_edlevel_urls",
    "discover_nyc_rcv_cvr_urls",
    "edlevel_accumulators_to_df",
    "map_nyc_borough",
    "parse_nyc_edlevel_csv_stream",
    "parse_nyc_rcv_cvr_zip",
    "stream_nyc_cvr",
]

if __name__ == "__main__":
    main()
