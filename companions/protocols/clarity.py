"""Reusable Clarity / Scytl ENR protocol engine (Tier A: CO, NJ, SC, WV).

Parses structured Clarity Elections JSON and XML archives using strictly Python stdlib
(``zipfile`` + ``xml.etree.ElementTree``) — NEVER error-prone fixed-width ``detail.txt``:

- **CO** (``https://results.enr.clarityelections.com/CO`` — 64 counties, 2026G EID 127407)
- **NJ** counties (``https://results.enr.clarityelections.com/NJ/{County}`` — Essex,
  Hudson, Mercer, Passaic, Somerset; precinct-level mode splits plus contest-level
  ``Undervotes`` and ``Overvotes``)
- **SC** (``https://www.enr-scvotes.org/SC`` — 46 counties, 2026G EID 127300 with full
  ``Election Day``, ``Early Voting``, ``Absentee By Mail``, and ``Provisional`` splits)
- **WV** (``https://results.enr.clarityelections.com/WV`` — 55 counties, 2026G EID 127496)

Key methodological guardrails:
- Resolves dynamic version IDs via ``current_ver.txt`` (and optional ``elections.json``
  discovery) when not explicitly pinned.
- Separates contest-level residual ballot tallies (``Undervotes`` / ``Overvotes``) via
  ``is_residual_ballot_item=True`` so candidate vote totals are never distorted.
- Prevents double-counting when ``Total Votes`` appears alongside mode splits: if mode
  splits exist (``Election Day``, ``Early Voting``, ``Absentee/Mail``, ``Provisional``,
  etc.), ``votes_total`` sums only the disjoint mode components (never adding a redundant
  ``Total Votes`` tag on top).
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
import json
from pathlib import Path
import re
from typing import Any
import xml.etree.ElementTree as ET
import zipfile

import httpx
from loguru import logger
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
    load_eavs_county_lookup,
    normalize_county_name,
)
from eavs.download import blocked_network_transport, build_http_client
from eavs.io import apply_arrow_schema, clean_opt_str_scalar, find_zip_member

CONNECTOR_NAME: str = "protocols_clarity"
CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "protocols/clarity"

DEFAULT_TIMEOUT: float = 60.0


@dataclass(frozen=True)
class ClarityTarget:
    """Configuration descriptor for one Clarity / Scytl state or county ENR portal."""

    key: str
    state_abbr: str
    year: int
    base_url: str
    election_id: str | None = None
    version_id: str | None = None
    county_name: str | None = None


CLARITY_TARGETS: dict[str, ClarityTarget] = {
    "co_2026": ClarityTarget(
        key="co_2026",
        state_abbr="CO",
        year=2026,
        base_url="https://results.enr.clarityelections.com/CO",
        election_id="127407",
        version_id="387525",
    ),
    "nj_essex_2026": ClarityTarget(
        key="nj_essex_2026",
        state_abbr="NJ",
        year=2026,
        base_url="https://results.enr.clarityelections.com/NJ/Essex",
        election_id="127486",
        version_id="387208",
        county_name="Essex",
    ),
    "nj_hudson_2026": ClarityTarget(
        key="nj_hudson_2026",
        state_abbr="NJ",
        year=2026,
        base_url="https://results.enr.clarityelections.com/NJ/Hudson",
        election_id=None,
        version_id=None,
        county_name="Hudson",
    ),
    "nj_mercer_2024": ClarityTarget(
        key="nj_mercer_2024",
        state_abbr="NJ",
        year=2024,
        base_url="https://results.enr.clarityelections.com/NJ/Mercer",
        election_id="122845",
        version_id=None,
        county_name="Mercer",
    ),
    "nj_passaic_2026": ClarityTarget(
        key="nj_passaic_2026",
        state_abbr="NJ",
        year=2026,
        base_url="https://results.enr.clarityelections.com/NJ/Passaic",
        election_id="127401",
        version_id=None,
        county_name="Passaic",
    ),
    "nj_somerset_2026": ClarityTarget(
        key="nj_somerset_2026",
        state_abbr="NJ",
        year=2026,
        base_url="https://results.enr.clarityelections.com/NJ/Somerset",
        election_id="127569",
        version_id=None,
        county_name="Somerset",
    ),
    "sc_2026": ClarityTarget(
        key="sc_2026",
        state_abbr="SC",
        year=2026,
        base_url="https://www.enr-scvotes.org/SC",
        election_id="127300",
        version_id="386661",
    ),
    "wv_2026": ClarityTarget(
        key="wv_2026",
        state_abbr="WV",
        year=2026,
        base_url="https://results.enr.clarityelections.com/WV",
        election_id="127496",
        version_id="387804",
    ),
}

# Built-in fallback county FIPS map for NJ Clarity portals + representative CO/SC/WV counties
# when eavs_geo_bridge.parquet is not yet materialized.
_BUILTIN_CLARITY_FIPS: dict[tuple[str, str], str] = {
    # NJ 21 counties (all NJ Clarity county portals)
    ("NJ", "ATLANTIC"): "34001",
    ("NJ", "BERGEN"): "34003",
    ("NJ", "BURLINGTON"): "34005",
    ("NJ", "CAMDEN"): "34007",
    ("NJ", "CAPE MAY"): "34009",
    ("NJ", "CUMBERLAND"): "34011",
    ("NJ", "ESSEX"): "34013",
    ("NJ", "GLOUCESTER"): "34015",
    ("NJ", "HUDSON"): "34017",
    ("NJ", "HUNTERDON"): "34019",
    ("NJ", "MERCER"): "34021",
    ("NJ", "MIDDLESEX"): "34023",
    ("NJ", "MONMOUTH"): "34025",
    ("NJ", "MORRIS"): "34027",
    ("NJ", "OCEAN"): "34029",
    ("NJ", "PASSAIC"): "34031",
    ("NJ", "SALEM"): "34033",
    ("NJ", "SOMERSET"): "34035",
    ("NJ", "SUSSEX"): "34037",
    ("NJ", "UNION"): "34039",
    ("NJ", "WARREN"): "34041",
    # Representative CO, SC, WV counties (augmented at runtime by eavs_geo_bridge)
    ("CO", "ADAMS"): "08001",
    ("CO", "ALAMOSA"): "08003",
    ("CO", "ARAPAHOE"): "08005",
    ("CO", "BOULDER"): "08013",
    ("CO", "DENVER"): "08031",
    ("CO", "EL PASO"): "08041",
    ("CO", "JEFFERSON"): "08059",
    ("SC", "ABBEVILLE"): "45001",
    ("SC", "AIKEN"): "45003",
    ("SC", "ALLENDALE"): "45005",
    ("SC", "CHARLESTON"): "45019",
    ("SC", "GREENVILLE"): "45045",
    ("SC", "RICHLAND"): "45079",
    ("WV", "BARBOUR"): "54001",
    ("WV", "BERKELEY"): "54003",
    ("WV", "BOONE"): "54005",
    ("WV", "KANAWHA"): "54039",
    ("WV", "MONONGALIA"): "54061",
}

_YEAR_RE = re.compile(r"\b(20\d{2})\b")
_XML_DTD_FORBIDDEN_RE = re.compile(rb"<!(?:DOCTYPE|ENTITY)\b", re.IGNORECASE)

CLARITY_RESULTS_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("election_id", pa.string()),
        ("version_id", pa.string()),
        ("election_name", pa.string()),
        ("election_date", pa.string()),
        ("region", pa.string()),
        ("granularity", pa.string()),
        ("county_name", pa.string()),
        ("county_fips_2022", pa.string()),
        ("precinct_name", pa.string()),
        ("contest_key", pa.string()),
        ("contest_name", pa.string()),
        ("contest_category", pa.string()),
        ("is_question", pa.bool_()),
        ("choice_key", pa.string()),
        ("choice_name", pa.string()),
        ("party", pa.string()),
        ("is_residual_ballot_item", pa.bool_()),
        ("votes_total", pa.int64()),
        ("votes_election_day", pa.int64()),
        ("votes_early_voting", pa.int64()),
        ("votes_absentee_mail", pa.int64()),
        ("votes_provisional", pa.int64()),
        ("votes_other_mode", pa.int64()),
    ]
)

CLARITY_SUMMARY_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("election_id", pa.string()),
        ("version_id", pa.string()),
        ("region", pa.string()),
        ("contest_key", pa.string()),
        ("contest_category", pa.string()),
        ("contest_name", pa.string()),
        ("vote_for", pa.int64()),
        ("total_precincts", pa.int64()),
        ("precincts_reported", pa.int64()),
        ("choice_name", pa.string()),
        ("party", pa.string()),
        ("votes", pa.int64()),
        ("vote_pct", pa.float64()),
    ]
)

_GEO_REL = (
    RelationshipSpec(
        from_columns=("county_fips_2022",),
        to_dataset="dim_county_2022",
        to_columns=("county_fips_2022",),
        relationship_type="foreignKey",
        cardinality="many_to_one",
        description="County FIPS foreign key to single-PK dim_county_2022.",
    ),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "clarity_results": build_state_admin_spec(
        dataset_id="protocols_clarity_results",
        table_name="clarity_results",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=(
            "Year",
            "State_Abbr",
            "election_id",
            "granularity",
            "county_name",
            "precinct_name",
            "contest_key",
            "choice_key",
        ),
        relationships=_GEO_REL,
        concept_tags={
            "Year": "election-year",
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
        },
        caveats=(
            "Parsed strictly from Clarity detailxml.zip (detail.xml) + summary.json rather "
            "than fixed-width detail.txt.",
            "Contest-level Undervotes and Overvotes (e.g. NJ county portals) carry "
            "is_residual_ballot_item=True; filter is_residual_ballot_item==False before "
            "summing candidate votes.",
            "When a jurisdiction publishes only 'Total Votes' (e.g. CO statewide detail.xml), "
            "mode-split columns stay null while votes_total holds the exact count.",
        ),
        description=(
            "County- and precinct-level mode-split election returns parsed from Clarity "
            "ENR detailxml.zip across CO, NJ counties, SC, and WV."
        ),
    ),
    "clarity_summary": build_state_admin_spec(
        dataset_id="protocols_clarity_summary",
        table_name="clarity_summary",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=(
            "Year",
            "State_Abbr",
            "election_id",
            "region",
            "contest_key",
            "choice_name",
        ),
        concept_tags={
            "Year": "election-year",
            "State_Abbr": "state-abbr",
        },
        description="Contest-level summary results parsed from Clarity json/en/summary.json.",
    ),
}


def build_clarity_urls(
    base_url: str,
    election_id: str,
    version_id: str,
) -> dict[str, str]:
    """Return canonical Clarity ENR URLs for `summary.json` and `reports/detailxml.zip`."""
    root = f"{base_url.rstrip('/')}/{str(election_id).strip()}/{str(version_id).strip()}"
    return {
        "summary_json": f"{root}/json/en/summary.json",
        "detailxml_zip": f"{root}/reports/detailxml.zip",
    }


def normalize_clarity_vote_mode(vote_type_name: str | None) -> str:
    """Classify a Clarity `<VoteType name='...'>` into a canonical mode bucket."""
    low = (vote_type_name or "").strip().lower()
    if not low or low in {"total", "total votes", "all votes"}:
        return "total"
    if "provisional" in low or "failsafe" in low:
        return "provisional"
    if "absentee" in low or "mail" in low or "vbm" in low or "by mail" in low:
        return "absentee_mail"
    if "early" in low or "advance" in low or "one-stop" in low or "in-person early" in low:
        return "early_voting"
    if "election day" in low or "polls" in low or "polling" in low or "in person" in low:
        return "election_day"
    return "other"


def _strip_ns(tag: str) -> str:
    return tag.rsplit("}", 1)[-1] if "}" in tag else tag


def _parse_int(val: Any) -> int | None:
    if val is None or isinstance(val, bool):
        return None
    text = str(val).strip().replace(",", "")
    if not text:
        return None
    try:
        return int(text)
    except ValueError:
        try:
            fval = float(text)
            return int(round(fval)) if fval == fval else None
        except ValueError:
            return None


def _parse_float(val: Any) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    text = str(val).strip().replace(",", "").rstrip("%")
    if not text:
        return None
    try:
        fval = float(text)
        return fval if fval == fval else None
    except ValueError:
        return None


def _resolve_clarity_fips(
    state_abbr: str,
    county_name: str | None,
    county_lookup: Mapping[tuple[str, str], str] | None = None,
) -> str | None:
    if not county_name:
        return None
    st = state_abbr.strip().upper()
    norm = normalize_county_name(county_name, state_abbr=st)
    if not norm:
        return None
    if county_lookup:
        hit = county_lookup.get((st, norm))
        if hit:
            return hit
    return _BUILTIN_CLARITY_FIPS.get((st, norm))


def parse_clarity_summary_json(
    payload: Sequence[Mapping[str, Any]] | Mapping[str, Any],
    *,
    state_abbr: str,
    year: int,
    election_id: str,
    version_id: str,
    region: str | None = None,
) -> tuple[pd.DataFrame, dict[str, str]]:
    """Parse Clarity ``json/en/summary.json`` into ``CLARITY_SUMMARY_SCHEMA`` + category map."""
    st = state_abbr.strip().upper()
    reg = region or st
    contests = payload if isinstance(payload, Sequence) else payload.get("Contests", [])
    cat_by_key: dict[str, str] = {}
    rows: list[dict[str, Any]] = []

    for item in contests or []:
        if not isinstance(item, Mapping):
            continue
        ckey = clean_opt_str_scalar(item.get("K")) or ""
        cname = clean_opt_str_scalar(item.get("C")) or ckey
        cat = clean_opt_str_scalar(item.get("CAT"))
        if ckey and cat:
            cat_by_key[ckey] = cat
        vote_for = _parse_int(item.get("VF"))
        total_pcts = _parse_int(item.get("TP"))
        rep_pcts = _parse_int(item.get("PR"))

        choices = item.get("CH") or []
        parties = item.get("P") or []
        votes_list = item.get("V") or []
        pcts = item.get("PCT") or []

        for idx, ch_name in enumerate(choices):
            ch_clean = clean_opt_str_scalar(ch_name) or f"choice_{idx}"
            party = clean_opt_str_scalar(parties[idx]) if idx < len(parties) else None
            votes = _parse_int(votes_list[idx]) if idx < len(votes_list) else None
            vpct = _parse_float(pcts[idx]) if idx < len(pcts) else None
            rows.append(
                {
                    "Year": int(year),
                    "State_Abbr": st,
                    "election_id": str(election_id),
                    "version_id": str(version_id),
                    "region": reg,
                    "contest_key": ckey,
                    "contest_category": cat,
                    "contest_name": cname,
                    "vote_for": vote_for,
                    "total_precincts": total_pcts,
                    "precincts_reported": rep_pcts,
                    "choice_name": ch_clean,
                    "party": party,
                    "votes": votes,
                    "vote_pct": vpct,
                }
            )

    if not rows:
        return apply_arrow_schema(pd.DataFrame(), CLARITY_SUMMARY_SCHEMA), cat_by_key
    df = pd.DataFrame(rows)
    df["State_Abbr"] = normalize_state_abbr(df["State_Abbr"])
    pk = ["Year", "State_Abbr", "election_id", "region", "contest_key", "choice_name"]
    df = (
        df.drop_duplicates(subset=pk, keep="last")
        .sort_values(pk, kind="mergesort")
        .reset_index(drop=True)
    )
    return apply_arrow_schema(df, CLARITY_SUMMARY_SCHEMA), cat_by_key


def parse_clarity_detail_xml_bytes(
    xml_bytes: bytes,
    *,
    state_abbr: str,
    year: int | None = None,
    election_id: str = "",
    version_id: str = "",
    default_county_name: str | None = None,
    contest_categories: Mapping[str, str] | None = None,
    county_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Parse Clarity ``detail.xml`` bytes into mode-split ``CLARITY_RESULTS_SCHEMA``."""
    st = state_abbr.strip().upper()
    if xml_bytes.startswith((b"\xff\xfe", b"\xfe\xff")):
        decoded_probe = xml_bytes.decode("utf-16", errors="ignore").encode("utf-8", errors="ignore")
    else:
        decoded_probe = xml_bytes
    if _XML_DTD_FORBIDDEN_RE.search(decoded_probe):
        raise ValueError(
            "Rejected Clarity XML payload containing forbidden <!DOCTYPE/<!ENTITY declaration."
        )
    root = ET.fromstring(xml_bytes)

    election_name = ""
    election_date = ""
    region = default_county_name or st
    for child in root:
        tag = _strip_ns(child.tag)
        if tag == "ElectionName":
            election_name = (child.text or "").strip()
        elif tag == "ElectionDate":
            election_date = (child.text or "").strip()
        elif tag == "Region" and (child.text or "").strip():
            region = (child.text or "").strip()

    eff_year = year
    if eff_year is None:
        m = _YEAR_RE.search(election_date) or _YEAR_RE.search(election_name)
        eff_year = int(m.group(1)) if m else 2026

    # Keyed accumulator: (granularity, county_name, precinct_name, contest_key, choice_key)
    # -> metadata + per-mode vote counts (never double-counting 'total' + splits).
    buckets: dict[tuple[str, str, str, str, str], dict[str, Any]] = {}

    def _accumulate(
        *,
        granularity: str,
        county_name: str,
        precinct_name: str,
        contest_key: str,
        contest_name: str,
        is_question: bool,
        choice_key: str,
        choice_name: str,
        party: str | None,
        is_residual: bool,
        mode: str,
        votes: int,
    ) -> None:
        key = (granularity, county_name, precinct_name, contest_key, choice_key)
        entry = buckets.get(key)
        if entry is None:
            entry = {
                "Year": int(eff_year),
                "State_Abbr": st,
                "election_id": str(election_id),
                "version_id": str(version_id),
                "election_name": election_name or None,
                "election_date": election_date or None,
                "region": region,
                "granularity": granularity,
                "county_name": county_name,
                "county_fips_2022": _resolve_clarity_fips(st, county_name, county_lookup),
                "precinct_name": precinct_name,
                "contest_key": contest_key,
                "contest_name": contest_name,
                "contest_category": (contest_categories or {}).get(contest_key),
                "is_question": is_question,
                "choice_key": choice_key,
                "choice_name": choice_name,
                "party": party,
                "is_residual_ballot_item": is_residual,
                "_modes": {},
            }
            buckets[key] = entry
        modes_dict: dict[str, int] = entry["_modes"]
        modes_dict[mode] = modes_dict.get(mode, 0) + int(votes)

    def _emit_vote_type(
        vt_elem: ET.Element,
        *,
        contest_key: str,
        contest_name: str,
        is_question: bool,
        choice_key: str,
        choice_name: str,
        party: str | None,
        is_residual: bool,
    ) -> None:
        vt_name = (vt_elem.attrib.get("name") or "").strip()
        mode = "total" if is_residual else normalize_clarity_vote_mode(vt_name)
        children = list(vt_elem)
        emitted_child = False

        for geo in children:
            gtag = _strip_ns(geo.tag)
            if gtag == "County":
                cname = (geo.attrib.get("name") or default_county_name or "").strip()
                nested_pcts = [c for c in geo if _strip_ns(c.tag) == "Precinct"]
                if nested_pcts:
                    for pct in nested_pcts:
                        pname = (pct.attrib.get("name") or "").strip()
                        v = _parse_int(pct.attrib.get("votes")) or 0
                        _accumulate(
                            granularity="precinct",
                            county_name=cname,
                            precinct_name=pname,
                            contest_key=contest_key,
                            contest_name=contest_name,
                            is_question=is_question,
                            choice_key=choice_key,
                            choice_name=choice_name,
                            party=party,
                            is_residual=is_residual,
                            mode=mode,
                            votes=v,
                        )
                        emitted_child = True
                else:
                    v = _parse_int(geo.attrib.get("votes")) or 0
                    _accumulate(
                        granularity="county",
                        county_name=cname,
                        precinct_name="",
                        contest_key=contest_key,
                        contest_name=contest_name,
                        is_question=is_question,
                        choice_key=choice_key,
                        choice_name=choice_name,
                        party=party,
                        is_residual=is_residual,
                        mode=mode,
                        votes=v,
                    )
                    emitted_child = True
            elif gtag == "Precinct":
                pname = (geo.attrib.get("name") or "").strip()
                cname = default_county_name or (region if region.upper() != st else "")
                v = _parse_int(geo.attrib.get("votes")) or 0
                _accumulate(
                    granularity="precinct",
                    county_name=cname,
                    precinct_name=pname,
                    contest_key=contest_key,
                    contest_name=contest_name,
                    is_question=is_question,
                    choice_key=choice_key,
                    choice_name=choice_name,
                    party=party,
                    is_residual=is_residual,
                    mode=mode,
                    votes=v,
                )
                emitted_child = True

        if not emitted_child:
            v = _parse_int(vt_elem.attrib.get("votes")) or 0
            cname = default_county_name or (region if region.upper() != st else "")
            _accumulate(
                granularity="region",
                county_name=cname,
                precinct_name="",
                contest_key=contest_key,
                contest_name=contest_name,
                is_question=is_question,
                choice_key=choice_key,
                choice_name=choice_name,
                party=party,
                is_residual=is_residual,
                mode=mode,
                votes=v,
            )

    for elem in root:
        if _strip_ns(elem.tag) != "Contest":
            continue
        ckey = (elem.attrib.get("key") or "").strip()
        cname = (elem.attrib.get("text") or ckey).strip()
        is_q = (elem.attrib.get("isQuestion") or "").strip().lower() == "true"

        for sub in elem:
            stag = _strip_ns(sub.tag)
            if stag == "VoteType":
                # Contest-level residual items (Undervotes / Overvotes on NJ county portals)
                rname = (sub.attrib.get("name") or "Residual").strip()
                rkey = f"__residual__{re.sub(r'[^a-z0-9]+', '_', rname.lower()).strip('_')}"
                _emit_vote_type(
                    sub,
                    contest_key=ckey,
                    contest_name=cname,
                    is_question=is_q,
                    choice_key=rkey,
                    choice_name=rname,
                    party=None,
                    is_residual=True,
                )
            elif stag == "Choice":
                ch_key = (sub.attrib.get("key") or "").strip()
                ch_name = (sub.attrib.get("text") or ch_key).strip()
                party = clean_opt_str_scalar(sub.attrib.get("party"))
                vote_types = [vt for vt in sub if _strip_ns(vt.tag) == "VoteType"]
                if vote_types:
                    for vt in vote_types:
                        _emit_vote_type(
                            vt,
                            contest_key=ckey,
                            contest_name=cname,
                            is_question=is_q,
                            choice_key=ch_key,
                            choice_name=ch_name,
                            party=party,
                            is_residual=False,
                        )
                else:
                    tot = _parse_int(sub.attrib.get("totalVotes")) or 0
                    cname_geo = default_county_name or (region if region.upper() != st else "")
                    _accumulate(
                        granularity="region",
                        county_name=cname_geo,
                        precinct_name="",
                        contest_key=ckey,
                        contest_name=cname,
                        is_question=is_q,
                        choice_key=ch_key,
                        choice_name=ch_name,
                        party=party,
                        is_residual=False,
                        mode="total",
                        votes=tot,
                    )

    if not buckets:
        return apply_arrow_schema(pd.DataFrame(), CLARITY_RESULTS_SCHEMA)

    rows: list[dict[str, Any]] = []
    for entry in buckets.values():
        modes: dict[str, int] = entry.pop("_modes")
        split_keys = {k for k in modes if k != "total"}
        if split_keys:
            # Disjoint mode splits present -> sum splits only (never add redundant 'total')
            v_ed = modes.get("election_day", 0)
            v_ev = modes.get("early_voting", 0)
            v_am = modes.get("absentee_mail", 0)
            v_pr = modes.get("provisional", 0)
            v_ot = modes.get("other", 0)
            v_tot = v_ed + v_ev + v_am + v_pr + v_ot
        else:
            v_tot = modes.get("total", 0)
            v_ed = None
            v_ev = None
            v_am = None
            v_pr = None
            v_ot = None

        entry["votes_total"] = v_tot
        entry["votes_election_day"] = v_ed
        entry["votes_early_voting"] = v_ev
        entry["votes_absentee_mail"] = v_am
        entry["votes_provisional"] = v_pr
        entry["votes_other_mode"] = v_ot
        rows.append(entry)

    df = pd.DataFrame(rows)
    df["State_Abbr"] = normalize_state_abbr(df["State_Abbr"])
    pk = [
        "Year",
        "State_Abbr",
        "election_id",
        "granularity",
        "county_name",
        "precinct_name",
        "contest_key",
        "choice_key",
    ]
    df = (
        df.drop_duplicates(subset=pk, keep="last")
        .sort_values(pk, kind="mergesort")
        .reset_index(drop=True)
    )
    return apply_arrow_schema(df, CLARITY_RESULTS_SCHEMA)


def parse_clarity_detailxml_zip(
    zip_path: Path,
    *,
    state_abbr: str,
    year: int | None = None,
    election_id: str = "",
    version_id: str = "",
    default_county_name: str | None = None,
    contest_categories: Mapping[str, str] | None = None,
    county_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Open Clarity ``detailxml.zip`` via stdlib ``zipfile`` and parse ``detail.xml``."""
    with zipfile.ZipFile(Path(zip_path), "r") as zf:
        member = find_zip_member(
            zf,
            suffix=".xml",
            description=f"Clarity detailxml.zip ({zip_path.name})",
        )
        xml_bytes = zf.read(member)
    return parse_clarity_detail_xml_bytes(
        xml_bytes,
        state_abbr=state_abbr,
        year=year,
        election_id=election_id,
        version_id=version_id,
        default_county_name=default_county_name,
        contest_categories=contest_categories,
        county_lookup=county_lookup,
    )


def resolve_clarity_election_and_version(
    target: ClarityTarget,
    *,
    raw_dir: Path,
    client: httpx.Client,
    transport: httpx.BaseTransport | None,
    timeout: float,
    offline: bool,
) -> tuple[str, str]:
    """Resolve Clarity ``(election_id, version_id)`` dynamically if not pinned on `target`."""
    eid = target.election_id
    if not eid:
        el_url = f"{target.base_url.rstrip('/')}/elections.json"
        assert_tier_a_url_safe(el_url)
        el_path, _ = fetch_with_content_guard(
            el_url,
            raw_dir / "elections.json",
            tier=CONNECTOR_TIER,
            expected_kind="json",
            client=client,
            transport=transport,
            timeout=timeout,
            offline=offline,
            label=f"{target.key} elections.json",
        )
        entries = json.loads(el_path.read_text(encoding="utf-8"))
        if not isinstance(entries, list) or not entries:
            raise ValueError(f"Clarity elections.json returned 0 entries for {target.key}.")
        matched = next(
            (
                e
                for e in entries
                if isinstance(e, Mapping)
                and str(target.year) in str(e.get("ElectionName") or e.get("Date") or "")
                and "general" in str(e.get("ElectionName") or "").lower()
            ),
            entries[0],
        )
        eid = clean_opt_str_scalar(matched.get("EID"))
        if not eid:
            raise ValueError(f"Clarity elections.json entry missing EID for {target.key}.")

    ver = target.version_id
    if not ver:
        ver_url = f"{target.base_url.rstrip('/')}/{eid}/current_ver.txt"
        assert_tier_a_url_safe(ver_url)
        ver_path, _ = fetch_with_content_guard(
            ver_url,
            raw_dir / f"current_ver_{eid}.txt",
            tier=CONNECTOR_TIER,
            expected_kind="text",
            client=client,
            transport=transport,
            timeout=timeout,
            offline=offline,
            label=f"{target.key} current_ver.txt",
        )
        ver = ver_path.read_text(encoding="utf-8").strip()
        if not ver.isdigit():
            raise ValueError(f"Invalid Clarity current_ver.txt for {target.key}: {ver!r}")
    return eid, ver


def run_clarity(
    data_dir: Path | None = None,
    *,
    targets: Sequence[str] = ("co_2026", "nj_essex_2026", "sc_2026", "wv_2026"),
    out_dir: Path | None = None,
    offline: bool = False,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = DEFAULT_TIMEOUT,
) -> dict[str, Path]:
    """Fetch Clarity ``summary.json`` + ``detailxml.zip`` and write Parquet + receipts."""
    cpaths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    county_lookup = load_eavs_county_lookup(cpaths.data_dir)
    target_dir = Path(out_dir) if out_dir is not None else cpaths.external_dir
    raw_root = cpaths.raw_dir

    eff_transport = blocked_network_transport() if offline else transport
    own_client = client is None
    active_client = build_http_client(transport=eff_transport) if own_client else client
    assert active_client is not None

    detail_frames: list[pd.DataFrame] = []
    summary_frames: list[pd.DataFrame] = []
    detail_urls: list[str] = []
    detail_shas: dict[str, str] = {}
    summary_urls: list[str] = []
    summary_shas: dict[str, str] = {}

    try:
        for key in targets:
            if key not in CLARITY_TARGETS:
                raise ValueError(
                    f"Unknown Clarity target {key!r}; expected one of {sorted(CLARITY_TARGETS)}."
                )
            cfg = CLARITY_TARGETS[key]
            t_raw = raw_root / cfg.key
            eid, ver = resolve_clarity_election_and_version(
                cfg,
                raw_dir=t_raw,
                client=active_client,
                transport=eff_transport,
                timeout=timeout,
                offline=offline,
            )
            urls = build_clarity_urls(cfg.base_url, eid, ver)
            assert_tier_a_url_safe(urls["summary_json"])
            assert_tier_a_url_safe(urls["detailxml_zip"])

            sum_path, sum_sha = fetch_with_content_guard(
                urls["summary_json"],
                t_raw / f"summary_{eid}_{ver}.json",
                tier=CONNECTOR_TIER,
                expected_kind="json",
                client=active_client,
                transport=eff_transport,
                timeout=timeout,
                offline=offline,
                label=f"Clarity {cfg.key} summary.json",
            )
            summary_urls.append(urls["summary_json"])
            summary_shas[f"{cfg.key}/{sum_path.name}"] = sum_sha
            sum_payload = json.loads(sum_path.read_text(encoding="utf-8"))
            sum_df, cat_map = parse_clarity_summary_json(
                sum_payload,
                state_abbr=cfg.state_abbr,
                year=cfg.year,
                election_id=eid,
                version_id=ver,
                region=cfg.county_name or cfg.state_abbr,
            )
            summary_frames.append(sum_df)

            zip_path, zip_sha = fetch_with_content_guard(
                urls["detailxml_zip"],
                t_raw / f"detailxml_{eid}_{ver}.zip",
                tier=CONNECTOR_TIER,
                expected_kind="zip",
                client=active_client,
                transport=eff_transport,
                timeout=timeout,
                offline=offline,
                label=f"Clarity {cfg.key} detailxml.zip",
            )
            detail_urls.append(urls["detailxml_zip"])
            detail_shas[f"{cfg.key}/{zip_path.name}"] = zip_sha
            det_df = parse_clarity_detailxml_zip(
                zip_path,
                state_abbr=cfg.state_abbr,
                year=cfg.year,
                election_id=eid,
                version_id=ver,
                default_county_name=cfg.county_name,
                contest_categories=cat_map,
                county_lookup=county_lookup,
            )
            detail_frames.append(det_df)
    finally:
        if own_client:
            active_client.close()

    combined_det = (
        apply_arrow_schema(pd.concat(detail_frames, ignore_index=True), CLARITY_RESULTS_SCHEMA)
        if detail_frames
        else apply_arrow_schema(pd.DataFrame(), CLARITY_RESULTS_SCHEMA)
    )
    combined_sum = (
        apply_arrow_schema(pd.concat(summary_frames, ignore_index=True), CLARITY_SUMMARY_SCHEMA)
        if summary_frames
        else apply_arrow_schema(pd.DataFrame(), CLARITY_SUMMARY_SCHEMA)
    )

    det_pq, det_rec = write_parquet_with_receipt(
        combined_det,
        target_dir / "clarity_results.parquet",
        source_urls=[*detail_urls, *summary_urls],
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256={**detail_shas, **summary_shas},
        extra_meta={"connector": CONNECTOR_NAME, "targets": list(targets)},
    )
    sum_pq, sum_rec = write_parquet_with_receipt(
        combined_sum,
        target_dir / "clarity_summary.parquet",
        source_urls=summary_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=summary_shas,
        extra_meta={"connector": CONNECTOR_NAME, "targets": list(targets)},
    )
    logger.success(
        f"Clarity written: {det_pq} ({len(combined_det):,} detail rows) & "
        f"{sum_pq} ({len(combined_sum):,} summary rows)"
    )
    return {
        "results_parquet": det_pq,
        "results_receipt": det_rec,
        "summary_parquet": sum_pq,
        "summary_receipt": sum_rec,
    }


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Run Clarity/Scytl ENR Tier A engine (CO, NJ counties, SC, WV)."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument("--out-dir", type=Path, default=None, help="Direct output directory.")
    parser.add_argument(
        "--targets",
        nargs="+",
        default=["co_2026", "nj_essex_2026", "sc_2026", "wv_2026"],
        help=f"Target keys from {sorted(CLARITY_TARGETS)}.",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Fail-closed offline mode using cached raw files only.",
    )
    args = parser.parse_args(argv)
    out = run_clarity(
        args.data_dir,
        targets=args.targets,
        out_dir=args.out_dir,
        offline=args.skip_downloads,
    )
    print(json.dumps({k: str(v) for k, v in out.items()}, indent=2))


__all__ = [
    "CLARITY_RESULTS_SCHEMA",
    "CLARITY_SUMMARY_SCHEMA",
    "CLARITY_TARGETS",
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "ClarityTarget",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "build_clarity_urls",
    "normalize_clarity_vote_mode",
    "parse_clarity_detail_xml_bytes",
    "parse_clarity_detailxml_zip",
    "parse_clarity_summary_json",
    "resolve_clarity_election_and_version",
    "run_clarity",
]


if __name__ == "__main__":
    main()
