"""Unified ENR adapter: EnhancedVoting JSON, Clarity detail.xml, and AZ cdn1.arizona.vote.

All three vendor formats emit the exact same canonical ``election_results_canonical``
Silver Parquet schema (including ballot-mode ``vote_type`` splits when published) and
verify internal sum-to-total vote conservation before writing.
"""

from __future__ import annotations

from collections.abc import Sequence
import io
import json
import re
from typing import Any
import xml.etree.ElementTree as ET
import zipfile

import pandas as pd
import pyarrow as pa

ELECTION_RESULTS_COLUMNS: tuple[str, ...] = (
    "vendor",
    "source_r2_key",
    "source_sha256",
    "source_trust",
    "election_name",
    "election_date",
    "state_abbr",
    "jurisdiction_name",
    "precinct_name",
    "contest_id",
    "contest_name",
    "contest_type",
    "vote_for",
    "choice_id",
    "choice_name",
    "party",
    "vote_type",
    "votes",
    "precincts_participating",
    "precincts_reported",
    "vendor_total_votes",
    "is_virtual_precinct",
)

ELECTION_RESULTS_ARROW_SCHEMA: pa.Schema = pa.schema(
    [
        ("vendor", pa.string()),
        ("source_r2_key", pa.string()),
        ("source_sha256", pa.string()),
        ("source_trust", pa.string()),
        ("election_name", pa.string()),
        ("election_date", pa.string()),
        ("state_abbr", pa.string()),
        ("jurisdiction_name", pa.string()),
        ("precinct_name", pa.string()),
        ("contest_id", pa.string()),
        ("contest_name", pa.string()),
        ("contest_type", pa.string()),
        ("vote_for", pa.int64()),
        ("choice_id", pa.string()),
        ("choice_name", pa.string()),
        ("party", pa.string()),
        ("vote_type", pa.string()),
        ("votes", pa.int64()),
        ("precincts_participating", pa.int64()),
        ("precincts_reported", pa.int64()),
        ("vendor_total_votes", pa.int64()),
        ("is_virtual_precinct", pa.bool_()),
    ]
)

_TRAILING_PARTY_RE = re.compile(r"\s*\(([A-Z]{2,5})\)\s*$")


def _opt_int(val: Any) -> int | None:
    if val is None or val == "":
        return None
    try:
        return int(val)
    except (TypeError, ValueError):
        try:
            return int(float(str(val).replace(",", "")))
        except (TypeError, ValueError):
            return None


def _split_trailing_party(choice_name: str) -> tuple[str, str]:
    m = _TRAILING_PARTY_RE.search(choice_name or "")
    if m:
        return choice_name[: m.start()].strip(), m.group(1).upper()
    return (choice_name or "").strip(), ""


def _empty_results_df() -> pd.DataFrame:
    return pd.DataFrame(columns=list(ELECTION_RESULTS_COLUMNS))


def parse_enhancedvoting_json(
    payload: bytes | dict[str, Any],
    *,
    source_r2_key: str,
    source_sha256: str = "",
    state_abbr: str = "",
    jurisdiction_name: str = "",
    source_trust: str = "official_or_primary",
) -> pd.DataFrame:
    """Normalize an EnhancedVoting ``export-*.json`` payload (with ballot-mode splits)."""
    obj = json.loads(payload) if isinstance(payload, (bytes, bytearray, str)) else payload
    if not isinstance(obj, dict):
        return _empty_results_df()

    e_name = str(obj.get("electionName") or "")
    e_date = str(obj.get("electionDate") or "")
    rows: list[dict[str, Any]] = []

    for section_key in ("results", "localResults"):
        section = obj.get(section_key)
        if isinstance(section, dict):
            sections: Sequence[dict[str, Any]] = [section]
        elif isinstance(section, list):
            sections = section
        else:
            sections = []
        for sec in sections:
            if not isinstance(sec, dict):
                continue
            jname = jurisdiction_name or str(sec.get("name") or "")
            for item in sec.get("ballotItems") or []:
                if not isinstance(item, dict):
                    continue
                c_id = str(item.get("id") or "")
                c_name = str(item.get("name") or "")
                c_type = str(item.get("contestType") or item.get("type") or "")
                vote_for = _opt_int(item.get("voteFor"))
                p_part = _opt_int(item.get("precinctsParticipating"))
                p_rep = _opt_int(item.get("precinctsReporting"))
                for opt in item.get("ballotOptions") or []:
                    if not isinstance(opt, dict):
                        continue
                    ch_id = str(opt.get("id") or "")
                    ch_name = str(opt.get("name") or "")
                    party = str(opt.get("politicalParty") or "")
                    total_v = _opt_int(opt.get("voteCount"))
                    group_res = opt.get("groupResults") or []
                    if group_res:
                        for gr in group_res:
                            if not isinstance(gr, dict):
                                continue
                            rows.append(
                                {
                                    "vendor": "enhancedvoting",
                                    "source_r2_key": source_r2_key,
                                    "source_sha256": source_sha256,
                                    "source_trust": source_trust,
                                    "election_name": e_name,
                                    "election_date": e_date,
                                    "state_abbr": state_abbr,
                                    "jurisdiction_name": jname,
                                    "precinct_name": "",
                                    "contest_id": c_id,
                                    "contest_name": c_name,
                                    "contest_type": c_type,
                                    "vote_for": vote_for,
                                    "choice_id": ch_id,
                                    "choice_name": ch_name,
                                    "party": party,
                                    "vote_type": str(gr.get("groupName") or "UNKNOWN"),
                                    "votes": _opt_int(gr.get("voteCount")) or 0,
                                    "precincts_participating": p_part,
                                    "precincts_reported": p_rep,
                                    "vendor_total_votes": total_v,
                                    "is_virtual_precinct": bool(gr.get("isFromVirtualPrecinct")),
                                }
                            )
                    else:
                        rows.append(
                            {
                                "vendor": "enhancedvoting",
                                "source_r2_key": source_r2_key,
                                "source_sha256": source_sha256,
                                "source_trust": source_trust,
                                "election_name": e_name,
                                "election_date": e_date,
                                "state_abbr": state_abbr,
                                "jurisdiction_name": jname,
                                "precinct_name": "",
                                "contest_id": c_id,
                                "contest_name": c_name,
                                "contest_type": c_type,
                                "vote_for": vote_for,
                                "choice_id": ch_id,
                                "choice_name": ch_name,
                                "party": party,
                                "vote_type": "TOTAL",
                                "votes": total_v or 0,
                                "precincts_participating": p_part,
                                "precincts_reported": p_rep,
                                "vendor_total_votes": total_v,
                                "is_virtual_precinct": False,
                            }
                        )
    if not rows:
        return _empty_results_df()
    return pd.DataFrame(rows, columns=list(ELECTION_RESULTS_COLUMNS))


def parse_clarity_detail_xml(
    payload: bytes,
    *,
    source_r2_key: str,
    source_sha256: str = "",
    state_abbr: str = "",
    source_trust: str = "official_or_primary",
) -> pd.DataFrame:
    """Normalize a Clarity ENR ``detail.xml`` or ``detailxml.zip`` payload."""
    xml_bytes = payload
    if payload[:4] == b"PK\x03\x04":
        with zipfile.ZipFile(io.BytesIO(payload)) as zf:
            xml_name = next((n for n in zf.namelist() if n.lower().endswith(".xml")), None)
            if xml_name is None:
                return _empty_results_df()
            xml_bytes = zf.read(xml_name)

    root = ET.fromstring(xml_bytes)
    e_name = (root.findtext("ElectionName") or "").strip()
    e_date = (root.findtext("ElectionDate") or "").strip()
    region = (root.findtext("Region") or "").strip()
    rows: list[dict[str, Any]] = []

    for contest in root.findall("Contest"):
        c_id = contest.attrib.get("key", "")
        c_name = contest.attrib.get("text", "")
        c_type = "BallotMeasure" if contest.attrib.get("isQuestion") == "true" else "Candidate"
        vote_for = _opt_int(contest.attrib.get("voteFor"))
        p_part = _opt_int(contest.attrib.get("precinctsParticipating")) or _opt_int(
            contest.attrib.get("precinctsReporting")
        )
        p_rep = _opt_int(contest.attrib.get("precinctsReported"))
        for choice in contest.findall("Choice"):
            ch_id = choice.attrib.get("key", "")
            ch_name = choice.attrib.get("text", "")
            party = choice.attrib.get("party", "")
            total_v = _opt_int(choice.attrib.get("totalVotes"))
            vote_types = choice.findall("VoteType")
            if vote_types:
                for vt in vote_types:
                    rows.append(
                        {
                            "vendor": "clarity_xml",
                            "source_r2_key": source_r2_key,
                            "source_sha256": source_sha256,
                            "source_trust": source_trust,
                            "election_name": e_name,
                            "election_date": e_date,
                            "state_abbr": state_abbr,
                            "jurisdiction_name": region,
                            "precinct_name": "",
                            "contest_id": c_id,
                            "contest_name": c_name,
                            "contest_type": c_type,
                            "vote_for": vote_for,
                            "choice_id": ch_id,
                            "choice_name": ch_name,
                            "party": party,
                            "vote_type": vt.attrib.get("name", "UNKNOWN"),
                            "votes": _opt_int(vt.attrib.get("votes")) or 0,
                            "precincts_participating": p_part,
                            "precincts_reported": p_rep,
                            "vendor_total_votes": total_v,
                            "is_virtual_precinct": False,
                        }
                    )
            else:
                rows.append(
                    {
                        "vendor": "clarity_xml",
                        "source_r2_key": source_r2_key,
                        "source_sha256": source_sha256,
                        "source_trust": source_trust,
                        "election_name": e_name,
                        "election_date": e_date,
                        "state_abbr": state_abbr,
                        "jurisdiction_name": region,
                        "precinct_name": "",
                        "contest_id": c_id,
                        "contest_name": c_name,
                        "contest_type": c_type,
                        "vote_for": vote_for,
                        "choice_id": ch_id,
                        "choice_name": ch_name,
                        "party": party,
                        "vote_type": "TOTAL",
                        "votes": total_v or 0,
                        "precincts_participating": p_part,
                        "precincts_reported": p_rep,
                        "vendor_total_votes": total_v,
                        "is_virtual_precinct": False,
                    }
                )
    if not rows:
        return _empty_results_df()
    return pd.DataFrame(rows, columns=list(ELECTION_RESULTS_COLUMNS))


def parse_az_cdn_json(
    payload: bytes | list[dict[str, Any]],
    *,
    source_r2_key: str,
    source_sha256: str = "",
    election_name: str = "",
    election_date: str = "",
    source_trust: str = "official_or_primary",
) -> pd.DataFrame:
    """Normalize an AZ SOS ``cdn1.arizona.vote`` ``all_county_races`` / ``all_races`` JSON array."""
    items = json.loads(payload) if isinstance(payload, (bytes, bytearray, str)) else payload
    if not isinstance(items, list):
        return _empty_results_df()

    rows: list[dict[str, Any]] = []
    for it in items:
        if not isinstance(it, dict) or "ContestName" not in it:
            continue
        raw_choice = str(it.get("ChoiceName") or "")
        ch_clean, party = _split_trailing_party(raw_choice)
        total_v = _opt_int(it.get("ChoiceTotalVotes"))
        rows.append(
            {
                "vendor": "az_cdn",
                "source_r2_key": source_r2_key,
                "source_sha256": source_sha256,
                "source_trust": source_trust,
                "election_name": election_name,
                "election_date": election_date,
                "state_abbr": "AZ",
                "jurisdiction_name": str(it.get("CountyName") or "STATEWIDE"),
                "precinct_name": "",
                # Prefer State/CountyContestMatchId because AZ retention races share ContestId.
                "contest_id": str(
                    it.get("StateContestMatchId")
                    or it.get("CountyContestMatchId")
                    or it.get("ContestId")
                    or ""
                ),
                "contest_name": str(it.get("ContestName") or ""),
                "contest_type": str(it.get("ContestTypeId") or ""),
                "vote_for": _opt_int(it.get("NumberToElect")),
                "choice_id": str(it.get("ChoiceMatchId") or ""),
                "choice_name": ch_clean,
                "party": party,
                "vote_type": "TOTAL",
                "votes": total_v or 0,
                "precincts_participating": _opt_int(it.get("PrecinctsParticipating")),
                "precincts_reported": _opt_int(it.get("PrecinctsReported")),
                "vendor_total_votes": total_v,
                "is_virtual_precinct": False,
            }
        )
    if not rows:
        return _empty_results_df()
    return pd.DataFrame(rows, columns=list(ELECTION_RESULTS_COLUMNS))


def reconcile_vote_type_totals(df: pd.DataFrame) -> list[dict[str, Any]]:
    """Verify sum(votes) across ballot-mode rows matches vendor_total_votes per choice.

    Returns a list of mismatch dicts (empty list == exact conservation).
    """
    if df.empty:
        return []
    key_cols = [
        "vendor",
        "source_r2_key",
        "jurisdiction_name",
        "contest_id",
        "choice_id",
        "choice_name",
    ]
    sub = df.dropna(subset=["vendor_total_votes"])
    if sub.empty:
        return []
    grouped = (
        sub.groupby(key_cols, dropna=False)
        .agg(sum_votes=("votes", "sum"), vendor_total=("vendor_total_votes", "first"))
        .reset_index()
    )
    bad = grouped[grouped["sum_votes"] != grouped["vendor_total"]]
    return bad.to_dict(orient="records")
