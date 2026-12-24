#!/usr/bin/env python3
"""CLI wrapper over ``companions.intake.oracle`` for third-party mirror intake audits."""

from __future__ import annotations

import argparse
from collections import defaultdict
import json
from pathlib import Path

from companions.intake.oracle import (
    ELECTION_YEAR_RE,
    KNOWN_MANUAL_REVIEW_GATES,
    KNOWN_MISLABELED_MIRROR_KEYS,
    PII_MEMBER_PATTERNS,
    RUN_DATE_RE,
    STATE_NAME_TO_ABBR,
    SUMMARY_HEADER_RE,
    VERSION_TOKEN_RE,
    MirrorFileInput,
    MirrorIntakeVerdict,
    _records_from_audit_json,
    detect_cross_folder_sha_duplicates,
    detect_pii_zip_members,
    detect_summary_report_header,
    evaluate_mirror_batch,
    extract_election_years,
)
from scripts.provenance import assert_no_private_leaks

__all__ = [
    "ELECTION_YEAR_RE",
    "KNOWN_MANUAL_REVIEW_GATES",
    "KNOWN_MISLABELED_MIRROR_KEYS",
    "MirrorFileInput",
    "MirrorIntakeVerdict",
    "PII_MEMBER_PATTERNS",
    "RUN_DATE_RE",
    "STATE_NAME_TO_ABBR",
    "SUMMARY_HEADER_RE",
    "VERSION_TOKEN_RE",
    "_records_from_audit_json",
    "build_parser",
    "detect_cross_folder_sha_duplicates",
    "detect_pii_zip_members",
    "detect_summary_report_header",
    "evaluate_mirror_batch",
    "extract_election_years",
    "main",
]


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
