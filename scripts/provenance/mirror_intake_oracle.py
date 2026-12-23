#!/usr/bin/env python3
"""Reusable header, ZIP-member, PDF, SHA-dedup, and PII intake oracle for third-party mirrors."""

from __future__ import annotations

import argparse
from collections import defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
import json
from pathlib import Path
import re
from typing import Any
import urllib.parse

from scripts.provenance import assert_no_private_leaks, iter_unique_preserve_order

ELECTION_YEAR_RE = re.compile(r"(?<!\d)(20(?:0\d|1\d|2\d|30))(?!\d)")
VERSION_TOKEN_RE = re.compile(r"\b\d+(?:\.\d+){2,}\b")
RUN_DATE_RE = re.compile(r"run\s*date\s*:\s*\d{1,2}/\d{1,2}/\d{2,4}", re.IGNORECASE)
SUMMARY_HEADER_RE = re.compile(
    r"\bsummary\s+rept\b|"
    r"(?=.*\bofficial\s+results\b)(?=.*\bregistered\s+voters\b)(?=.*\bballots\s+cast\b)",
    re.IGNORECASE | re.DOTALL,
)
PII_MEMBER_PATTERNS = (
    "exit checklist",
    "voter participation",
    "voter list",
    "voter roll",
    "absentee request",
    "provisional list",
    "poll book",
)
STATE_NAME_TO_ABBR: dict[str, str] = {
    "alabama": "AL",
    "alaska": "AK",
    "arizona": "AZ",
    "arkansas": "AR",
    "california": "CA",
    "colorado": "CO",
    "connecticut": "CT",
    "delaware": "DE",
    "district of columbia": "DC",
    "florida": "FL",
    "georgia": "GA",
    "hawaii": "HI",
    "idaho": "ID",
    "illinois": "IL",
    "indiana": "IN",
    "iowa": "IA",
    "kansas": "KS",
    "kentucky": "KY",
    "louisiana": "LA",
    "maine": "ME",
    "maryland": "MD",
    "massachusetts": "MA",
    "michigan": "MI",
    "minnesota": "MN",
    "mississippi": "MS",
    "missouri": "MO",
    "montana": "MT",
    "nebraska": "NE",
    "nevada": "NV",
    "new hampshire": "NH",
    "new jersey": "NJ",
    "new mexico": "NM",
    "new york": "NY",
    "north carolina": "NC",
    "north dakota": "ND",
    "ohio": "OH",
    "oklahoma": "OK",
    "oregon": "OR",
    "pennsylvania": "PA",
    "rhode island": "RI",
    "south carolina": "SC",
    "south dakota": "SD",
    "tennessee": "TN",
    "texas": "TX",
    "utah": "UT",
    "vermont": "VT",
    "virginia": "VA",
    "washington": "WA",
    "west virginia": "WV",
    "wisconsin": "WI",
    "wyoming": "WY",
}

KNOWN_MISLABELED_MIRROR_KEYS: dict[str, tuple[str, str, str]] = {
    "raw/fetched-tier-bc/tier4_serp_ga/cvr_mirror/ga_fayette_2024_cvr.csv": (
        "MISLABELED_STATE",
        "quarantine_remap_county",
        "Fayette URL served Forsyth County 2024 General CVR (SHA-256 duplicate of ga_forsyth).",
    ),
    "raw/fetched-tier-bc/tier4_serp_in/cvr/in_carroll_2022_cvr.pdf": (
        "MISLABELED_CYCLE",
        "quarantine_exclude_non_cvr",
        "Labeled 2022 CVR, content is 2020 General Election official results summary PDF.",
    ),
    "raw/fetched-tier-bc/votedatabase_cvr_mirror/dc/xyz.csv.gz": (
        "MISLABELED_STATE",
        "quarantine_remap_state",
        "Filed under DC, content header is 2024 Gasconade Primary (MO).",
    ),
    "raw/fetched-tier-bc/votedatabase_cvr_mirror/dc/xyz_csv.csv.gz": (
        "MISLABELED_STATE",
        "quarantine_remap_state",
        "Filed under DC, duplicate of xyz.csv.gz containing 2024 Gasconade Primary (MO).",
    ),
    "raw/fetched-tier-bc/votedatabase_cvr_mirror/id/kootenai_nov2024_from_or_dir.csv.gz": (
        "MISLABELED_STATE",
        "quarantine_dedup_cross_state",
        "Upstream URL filed under /Oregon/, exact SHA-256 duplicate of Idaho 2024 Kootenai CVR.",
    ),
    "raw/fetched-tier-bc/votedatabase_cvr_mirror/pa/2026__erie__cvr.csv.gz": (
        "MISLABELED_CYCLE",
        "quarantine_remap_cycle",
        "Labeled 2026, header is Erie General Election 2020.",
    ),
    "raw/fetched-tier-bc/votedatabase_cvr_mirror/pa/2026__lycoming__cvr.csv.gz": (
        "MISLABELED_CYCLE",
        "quarantine_remap_cycle",
        "Labeled 2026, header is November 3, 2020 General Election.",
    ),
}

KNOWN_MANUAL_REVIEW_GATES: dict[str, tuple[str, str, str]] = {
    "raw/fetched-tier-bc/votedatabase_cvr_mirror/vt/Hubbardton_File_4.zip": (
        "PII_REVIEW_REQUIRED",
        "hold_visual_pii_review",
        (
            "Contains 'Exit checklist.pdf' and 'November 2020 Voter Participation.pdf' "
            "requiring visual PII check."
        ),
    ),
    "raw/fetched-tier-bc/tier4_serp_ma/cvr/ma_pelham_cvr.pdf": (
        "OCR_REQUIRED",
        "hold_for_ocr",
        "Valid 14-page scanned image PDF with no embedded text layer; OCR required before parsing.",
    ),
}

_COUNTY_TOKEN_RE = re.compile(
    r"^(?:[a-z]{2}_)?([a-z][a-z]+?)(?:_\d{4}[a-z]?|_cvr|_gen|_primary|\.csv|\.pdf|\.zip|\.gz|$)",
    re.IGNORECASE,
)
_GENERIC_STEMS = frozenset({"cvr", "ballot", "export", "file", "xyz", "data", "results"})


@dataclass(frozen=True)
class MirrorFileInput:
    """Bounded header and archive metadata extracted from one mirror object."""

    r2_key: str
    state_folder: str = ""
    expected_year: str = ""
    sha256: str = ""
    header_text: str = ""
    zip_members: tuple[str, ...] = ()
    pdf_pages: int = 0
    source_url: str = ""
    bytes_size: int = 0


@dataclass(frozen=True)
class MirrorIntakeVerdict:
    """Fail-closed intake verdict controlling L0->L1 mirror admission."""

    r2_key: str
    verdict: str
    admissible_for_l1: bool
    reasons: tuple[str, ...]
    detected_years: tuple[str, ...]
    pii_flags: tuple[str, ...]
    duplicate_keys: tuple[str, ...]
    quarantine_action: str


def extract_election_years(text: str) -> list[str]:
    """Extract plausible 4-digit election years (2000-2030), ignoring version/run-date tokens."""
    if not text:
        return []
    cleaned = VERSION_TOKEN_RE.sub(" ", text)
    cleaned = RUN_DATE_RE.sub(" ", cleaned)
    return iter_unique_preserve_order(ELECTION_YEAR_RE.findall(cleaned))


def detect_pii_zip_members(member_names: Iterable[str]) -> list[str]:
    """Flag archive members whose filenames suggest individual voter lists or checklists."""
    flagged: list[str] = []
    for name in member_names:
        low = str(name).lower()
        if any(marker in low for marker in PII_MEMBER_PATTERNS):
            flagged.append(str(name))
    return iter_unique_preserve_order(flagged)


def detect_summary_report_header(text: str) -> bool:
    """Return True when a file labeled as CVR actually looks like an election summary report."""
    if not text:
        return False
    return bool(SUMMARY_HEADER_RE.search(text))


def _state_from_url(url: str) -> str:
    if not url:
        return ""
    decoded = urllib.parse.unquote(urllib.parse.urlparse(url).path).lower()
    segments = [seg.strip() for seg in decoded.split("/") if seg.strip()]
    for seg in segments:
        if seg in STATE_NAME_TO_ABBR:
            return STATE_NAME_TO_ABBR[seg]
    return ""


def _county_token_from_key(r2_key: str) -> str:
    name = r2_key.rsplit("/", 1)[-1].lower()
    name = re.sub(r"\.(?:csv|xlsx|xls|pdf|zip|gz|tar)+$", "", name)
    match = _COUNTY_TOKEN_RE.match(name)
    if not match:
        return ""
    tok = match.group(1)
    return "" if tok in _GENERIC_STEMS or tok.isdigit() else tok


def detect_cross_folder_sha_duplicates(
    records: Sequence[MirrorFileInput],
) -> dict[str, list[str]]:
    """Map each r2_key to sibling r2_keys sharing the same non-empty SHA-256 digest."""
    by_sha: dict[str, list[str]] = defaultdict(list)
    for rec in records:
        sha = rec.sha256.strip().lower()
        if sha:
            by_sha[sha].append(rec.r2_key)
    out: dict[str, list[str]] = {}
    for keys in by_sha.values():
        unique_keys = sorted(set(keys))
        if len(unique_keys) <= 1:
            continue
        for key in unique_keys:
            out[key] = [other for other in unique_keys if other != key]
    return out


def evaluate_mirror_batch(records: Sequence[MirrorFileInput]) -> list[MirrorIntakeVerdict]:
    """Evaluate a batch of third-party mirror records with fail-closed L1 admission."""
    by_key = {rec.r2_key: rec for rec in records}
    dup_map = detect_cross_folder_sha_duplicates(records)
    verdicts: list[MirrorIntakeVerdict] = []

    for rec in records:
        reasons: list[str] = []
        detected_years = tuple(extract_election_years(rec.header_text))
        pii_flags = tuple(detect_pii_zip_members(rec.zip_members))
        dup_keys = tuple(dup_map.get(rec.r2_key, ()))
        verdict = "NEEDS_MANUAL_CHECK"
        action = "allow_with_audit_note"
        admissible = True

        known = KNOWN_MISLABELED_MIRROR_KEYS.get(rec.r2_key)
        gate = KNOWN_MANUAL_REVIEW_GATES.get(rec.r2_key)
        state_folder = rec.state_folder.strip().upper()
        url_state = _state_from_url(rec.source_url)
        expected_year = rec.expected_year.strip()
        is_cvr_path = "cvr" in rec.r2_key.lower()

        if known is not None:
            verdict, action, note = known
            reasons.append(note)
            admissible = False
        elif gate is not None:
            verdict, action, note = gate
            reasons.append(note)
            admissible = False

        if pii_flags:
            reasons.append(f"PII-risk archive members: {', '.join(pii_flags)}")
            if verdict in {"NEEDS_MANUAL_CHECK", "VERIFIED_MATCH"}:
                verdict = "PII_REVIEW_REQUIRED"
                action = "hold_visual_pii_review"
            admissible = False

        if state_folder and url_state and url_state != state_folder:
            reasons.append(f"Source URL indicates state {url_state} but folder is {state_folder}.")
            if verdict in {"NEEDS_MANUAL_CHECK", "VERIFIED_MATCH"}:
                verdict = "MISLABELED_STATE"
                action = "quarantine_remap_state"
            admissible = False

        if dup_keys:
            my_county = _county_token_from_key(rec.r2_key)
            for other_key in dup_keys:
                other = by_key.get(other_key)
                other_state = (other.state_folder.strip().upper() if other else "") or ""
                other_county = _county_token_from_key(other_key)
                if state_folder and other_state and other_state != state_folder:
                    reasons.append(f"Cross-state SHA-256 duplicate of {other_key} ({other_state}).")
                    if verdict in {"NEEDS_MANUAL_CHECK", "VERIFIED_MATCH"}:
                        verdict = "MISLABELED_STATE"
                        action = "quarantine_dedup_cross_state"
                    admissible = False
                elif my_county and other_county and my_county != other_county:
                    reasons.append(
                        f"Cross-county SHA-256 duplicate ({my_county} vs {other_county}): "
                        f"{other_key}."
                    )
                    if verdict in {"NEEDS_MANUAL_CHECK", "VERIFIED_MATCH"}:
                        verdict = "MISLABELED_STATE"
                        action = "quarantine_remap_county"
                    admissible = False

        if expected_year and detected_years and expected_year not in detected_years:
            reasons.append(
                f"Expected cycle {expected_year}, header detected {list(detected_years)}."
            )
            if verdict in {"NEEDS_MANUAL_CHECK", "VERIFIED_MATCH"}:
                verdict = "MISLABELED_CYCLE"
                action = "quarantine_remap_cycle"
            admissible = False

        if is_cvr_path and detect_summary_report_header(rec.header_text):
            reasons.append("Header resembles an election summary report rather than a CVR.")
            if verdict in {"NEEDS_MANUAL_CHECK", "VERIFIED_MATCH"}:
                verdict = "NON_CVR_SUMMARY_REPORT"
                action = "quarantine_exclude_non_cvr"
            admissible = False

        if rec.pdf_pages > 0 and not rec.header_text.strip():
            reasons.append(f"PDF has {rec.pdf_pages} pages with empty embedded text; OCR required.")
            if verdict in {"NEEDS_MANUAL_CHECK", "VERIFIED_MATCH"}:
                verdict = "OCR_REQUIRED"
                action = "hold_for_ocr"
            admissible = False

        if admissible and not reasons:
            if expected_year and expected_year in detected_years:
                verdict = "VERIFIED_MATCH"
                action = "admit_l1"
                reasons.append(f"Header year matches expected cycle {expected_year}.")
            else:
                verdict = "NEEDS_MANUAL_CHECK"
                action = "allow_with_audit_note"
                reasons.append("No mislabel, duplicate, or PII risk signals detected.")

        verdicts.append(
            MirrorIntakeVerdict(
                r2_key=rec.r2_key,
                verdict=verdict,
                admissible_for_l1=admissible,
                reasons=tuple(iter_unique_preserve_order(reasons)),
                detected_years=detected_years,
                pii_flags=pii_flags,
                duplicate_keys=dup_keys,
                quarantine_action=action,
            )
        )

    return verdicts


def _records_from_audit_json(payload: dict[str, Any]) -> list[MirrorFileInput]:
    records: list[MirrorFileInput] = []
    for entry in payload.get("all_files") or []:
        if not isinstance(entry, dict) or not entry.get("r2_key"):
            continue
        header_parts = [
            str(entry.get("header_title") or ""),
            str(entry.get("header_preview") or ""),
        ]
        members = entry.get("zip_members") or entry.get("member_names") or ()
        records.append(
            MirrorFileInput(
                r2_key=str(entry["r2_key"]),
                state_folder=str(entry.get("state_folder") or ""),
                expected_year=str(entry.get("expected_year") or ""),
                sha256=str(entry.get("sha256") or entry.get("sha256_prefix") or ""),
                header_text=" | ".join(p for p in header_parts if p),
                zip_members=tuple(str(m) for m in members),
                pdf_pages=int(entry.get("pdf_pages") or 0),
                source_url=str(entry.get("source_url") or ""),
                bytes_size=int(entry.get("bytes") or 0),
            )
        )
    return records


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--audit-json", type=Path, required=True)
    parser.add_argument("--output", type=Path, default=None)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    payload = json.loads(args.audit_json.read_text(encoding="utf-8"))
    records = _records_from_audit_json(payload)
    verdicts = evaluate_mirror_batch(records)

    by_verdict: dict[str, int] = defaultdict(int)
    for item in verdicts:
        by_verdict[item.verdict] += 1

    output_doc = {
        "schema_version": "mirror_intake_oracle.v1",
        "summary": {
            "total_evaluated": len(verdicts),
            "admissible_count": sum(1 for v in verdicts if v.admissible_for_l1),
            "quarantined_count": sum(1 for v in verdicts if not v.admissible_for_l1),
            "by_verdict": dict(sorted(by_verdict.items())),
        },
        "verdicts": [
            {
                "r2_key": v.r2_key,
                "verdict": v.verdict,
                "admissible_for_l1": v.admissible_for_l1,
                "reasons": list(v.reasons),
                "detected_years": list(v.detected_years),
                "pii_flags": list(v.pii_flags),
                "duplicate_keys": list(v.duplicate_keys),
                "quarantine_action": v.quarantine_action,
            }
            for v in verdicts
        ],
    }
    assert_no_private_leaks(output_doc, label="mirror_intake_oracle.v1")
    text = json.dumps(output_doc, indent=2, sort_keys=True) + "\n"
    if args.output is not None:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(text, encoding="utf-8")
    else:
        print(text, end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
