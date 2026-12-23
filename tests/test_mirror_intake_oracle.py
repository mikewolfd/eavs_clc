"""Unit tests for the reusable third-party CVR mirror intake oracle."""

from __future__ import annotations

import json
from pathlib import Path

from scripts.provenance.mirror_intake_oracle import (
    KNOWN_MANUAL_REVIEW_GATES,
    KNOWN_MISLABELED_MIRROR_KEYS,
    MirrorFileInput,
    detect_cross_folder_sha_duplicates,
    detect_pii_zip_members,
    detect_summary_report_header,
    evaluate_mirror_batch,
    extract_election_years,
    main,
)


def test_extract_election_years_ignores_versions_and_run_dates() -> None:
    header = (
        "SUMMARY REPT CARROLL COUNTY, IN OFFICIAL RESULTS 2020 GENERAL ELECTION "
        "Run Date:11/13/2022 03:19 PM"
    )
    assert extract_election_years(header) == ["2020"]
    assert extract_election_years('"2024 Gasconade Primary","5.17.17.1"') == ["2024"]
    assert extract_election_years("Election 2020 and 2024; build 2020.2024.1") == ["2020", "2024"]


def test_pii_member_and_summary_header_detectors() -> None:
    assert detect_pii_zip_members(
        ["Batch01.pdf", "Exit checklist.pdf", "November 2020 Voter Participation.pdf"]
    ) == ["Exit checklist.pdf", "November 2020 Voter Participation.pdf"]
    assert detect_pii_zip_members(["tabulator_tape.pdf", "summary.json"]) == []

    assert (
        detect_summary_report_header(
            "SUMMARY REPT OFFICIAL RESULTS 2020 REGISTERED VOTERS 14007 BALLOTS CAST 9689"
        )
        is True
    )
    assert (
        detect_summary_report_header("Cast Vote Record,Batch,Ballot Status,Precinct,President")
        is False
    )


def test_known_seven_mislabels_and_manual_gates_fail_closed() -> None:
    records = [
        MirrorFileInput(r2_key=key, state_folder="XX", expected_year="2024")
        for key in (*KNOWN_MISLABELED_MIRROR_KEYS, *KNOWN_MANUAL_REVIEW_GATES)
    ]
    assert len(KNOWN_MISLABELED_MIRROR_KEYS) == 7
    verdicts = {v.r2_key: v for v in evaluate_mirror_batch(records)}
    for key, (expected_verdict, expected_action, _) in KNOWN_MISLABELED_MIRROR_KEYS.items():
        v = verdicts[key]
        assert v.admissible_for_l1 is False
        assert v.verdict == expected_verdict
        assert v.quarantine_action == expected_action

    hub = verdicts["raw/fetched-tier-bc/votedatabase_cvr_mirror/vt/Hubbardton_File_4.zip"]
    assert hub.admissible_for_l1 is False
    assert hub.verdict == "PII_REVIEW_REQUIRED"

    pel = verdicts["raw/fetched-tier-bc/tier4_serp_ma/cvr/ma_pelham_cvr.pdf"]
    assert pel.admissible_for_l1 is False
    assert pel.verdict == "OCR_REQUIRED"


def test_general_detectors_catch_unseen_mislabels_pii_and_ocr() -> None:
    records = [
        MirrorFileInput(
            r2_key="raw/fetched-tier-bc/unseen_mirror/co/co_adams_2024_cvr.csv.gz",
            state_folder="CO",
            expected_year="2024",
            sha256="aaaa" * 16,
            header_text="Adams County 2020 General Election,5.5.12.1",
        ),
        MirrorFileInput(
            r2_key="raw/fetched-tier-bc/unseen_mirror/nv/nv_washoe_2024_cvr.csv.gz",
            state_folder="NV",
            expected_year="2024",
            sha256="bbbb" * 16,
            header_text="Cast Vote Record,Batch,Precinct",
            source_url="https://example.org/cvr/Arizona/2024/washoe.csv",
        ),
        MirrorFileInput(
            r2_key="raw/fetched-tier-bc/unseen_mirror/oh/oh_alpha_2024_cvr.csv",
            state_folder="OH",
            expected_year="2024",
            sha256="cccc" * 16,
            header_text="Alpha 2024 General Election",
        ),
        MirrorFileInput(
            r2_key="raw/fetched-tier-bc/unseen_mirror/oh/oh_beta_2024_cvr.csv",
            state_folder="OH",
            expected_year="2024",
            sha256="cccc" * 16,
            header_text="Alpha 2024 General Election",
        ),
        MirrorFileInput(
            r2_key="raw/fetched-tier-bc/unseen_mirror/vt/town_bundle.zip",
            state_folder="VT",
            expected_year="2024",
            sha256="dddd" * 16,
            zip_members=("tape.pdf", "Voter Roll Export.pdf"),
        ),
        MirrorFileInput(
            r2_key="raw/fetched-tier-bc/unseen_mirror/nh/nh_town_2024_cvr.pdf",
            state_folder="NH",
            expected_year="2024",
            sha256="eeee" * 16,
            header_text="",
            pdf_pages=6,
        ),
        MirrorFileInput(
            r2_key="raw/fetched-tier-bc/unseen_mirror/in/in_summary_2024_cvr.pdf",
            state_folder="IN",
            expected_year="2024",
            sha256="ffff" * 16,
            header_text=(
                "SUMMARY REPT OFFICIAL RESULTS 2024 REGISTERED VOTERS 1000 BALLOTS CAST 700"
            ),
        ),
        # Valid controls: exact match & blank-header tabular file
        MirrorFileInput(
            r2_key="raw/fetched-tier-bc/unseen_mirror/me/me_portland_2024_cvr.csv.gz",
            state_folder="ME",
            expected_year="2024",
            sha256="1111" * 16,
            header_text="Portland 2024 General Election,Cast Vote Record",
        ),
        MirrorFileInput(
            r2_key="raw/fetched-tier-bc/unseen_mirror/mi/mi_county_2024_cvr.csv.gz",
            state_folder="MI",
            expected_year="2024",
            sha256="2222" * 16,
            header_text="",
        ),
    ]

    dups = detect_cross_folder_sha_duplicates(records)
    assert (
        "raw/fetched-tier-bc/unseen_mirror/oh/oh_beta_2024_cvr.csv"
        in dups["raw/fetched-tier-bc/unseen_mirror/oh/oh_alpha_2024_cvr.csv"]
    )

    by_key = {v.r2_key: v for v in evaluate_mirror_batch(records)}
    assert (
        by_key["raw/fetched-tier-bc/unseen_mirror/co/co_adams_2024_cvr.csv.gz"].verdict
        == "MISLABELED_CYCLE"
    )
    assert (
        by_key["raw/fetched-tier-bc/unseen_mirror/nv/nv_washoe_2024_cvr.csv.gz"].verdict
        == "MISLABELED_STATE"
    )
    assert (
        by_key["raw/fetched-tier-bc/unseen_mirror/oh/oh_alpha_2024_cvr.csv"].verdict
        == "MISLABELED_STATE"
    )
    assert (
        by_key["raw/fetched-tier-bc/unseen_mirror/vt/town_bundle.zip"].verdict
        == "PII_REVIEW_REQUIRED"
    )
    assert (
        by_key["raw/fetched-tier-bc/unseen_mirror/nh/nh_town_2024_cvr.pdf"].verdict
        == "OCR_REQUIRED"
    )
    assert (
        by_key["raw/fetched-tier-bc/unseen_mirror/in/in_summary_2024_cvr.pdf"].verdict
        == "NON_CVR_SUMMARY_REPORT"
    )

    ok_match = by_key["raw/fetched-tier-bc/unseen_mirror/me/me_portland_2024_cvr.csv.gz"]
    assert ok_match.verdict == "VERIFIED_MATCH"
    assert ok_match.admissible_for_l1 is True

    ok_blank = by_key["raw/fetched-tier-bc/unseen_mirror/mi/mi_county_2024_cvr.csv.gz"]
    assert ok_blank.verdict == "NEEDS_MANUAL_CHECK"
    assert ok_blank.admissible_for_l1 is True


def test_cli_evaluates_audit_json_and_writes_leak_free_report(tmp_path: Path) -> None:
    audit_path = tmp_path / "audit.json"
    out_path = tmp_path / "oracle_report.json"
    audit_path.write_text(
        json.dumps(
            {
                "all_files": [
                    {
                        "r2_key": (
                            "raw/fetched-tier-bc/votedatabase_cvr_mirror/pa/2026__erie__cvr.csv.gz"
                        ),
                        "state_folder": "PA",
                        "expected_year": "2026",
                        "sha256_prefix": "abc123",
                        "header_title": "Erie General Election 2020,5.5.12.1",
                    },
                    {
                        "r2_key": "raw/fetched-tier-bc/unseen/ca/ca_test_2024_cvr.csv.gz",
                        "state_folder": "CA",
                        "expected_year": "2024",
                        "sha256_prefix": "def456",
                        "header_title": "Test County 2024 General Election",
                    },
                ]
            }
        ),
        encoding="utf-8",
    )
    assert main(["--audit-json", str(audit_path), "--output", str(out_path)]) == 0
    doc = json.loads(out_path.read_text(encoding="utf-8"))
    assert doc["summary"]["total_evaluated"] == 2
    assert doc["summary"]["quarantined_count"] == 1
    assert doc["summary"]["admissible_count"] == 1
