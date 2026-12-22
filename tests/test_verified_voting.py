"""Offline mocked tests (+ opt-in network audit) for the Verified Voting Verifier connector."""

from __future__ import annotations

from hashlib import sha256
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import warnings
import zipfile

import httpx
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from eavs.config import CLEANED_DATA_DIR, ENRICHED_DATA_DIR, EXTERNAL_DATA_DIR, RAW_DATA_DIR
from eavs.download import DEFAULT_USER_AGENT
from eavs.fips import TERRITORY_ABBRS
from verified_voting import clean as vv_clean_mod
from verified_voting import config as vv_config
from verified_voting.audit import (
    DRE_AGREEMENT_STATUSES,
    audit_paperless_dre,
)
from verified_voting.audit import (
    main as audit_main,
)
from verified_voting.clean import (
    VERIFIER_JURISDICTIONS_MEMBER,
    VERIFIER_MACHINES_MEMBER,
    clean_verifier_zip,
    join_verifier_to_eavs,
    normalize_verifier_fips10,
)
from verified_voting.clean import (
    main as clean_main,
)
from verified_voting.config import dre_audit_paths, verifier_parquet_path
from verified_voting.download import (
    MANIFEST_PATH,
    _verify_existing_receipt,
    compute_csv_body_sha256,
    download_verifier_snapshot,
    load_manifest,
    receipt_path_for,
    validate_verifier_url,
    verify_verifier_zip_structure,
)
from verified_voting.download import (
    main as download_main,
)

MACHINES_HEADER = (
    "FIPS code,State,Jurisdiction,Equipment Type,Manufacturer,Model,"
    "First Year in Use,QR/Barcode,VVPAT,Election Day Standard,Election Day Accessible,"
    "Early Voting Standard,Early Voting Accessible,Mail Ballot/Absentee Equipment,Notes on usage"
)
JURISDICTIONS_HEADER = (
    "FIPS code,State,Jurisdiction,Registered Voters,Precincts,Voting Location,"
    "All Mail Ballot?,Election Day Marking Method,Election Day Tabulation"
)


def _sha256(payload: bytes) -> str:
    return sha256(payload).hexdigest()


def _make_verifier_zip_bytes(
    *,
    banner_year: int = 2024,
    as_of_date: str = "December 17, 2026",
    machine_rows: list[list[str]] | None = None,
    jurisdiction_rows: list[list[str]] | None = None,
    zip_date_time: tuple[int, int, int, int, int, int] = (2026, 12, 17, 16, 0, 0),
    trailing_comma: bool = True,
    machines_header: str = MACHINES_HEADER,
    jurisdictions_header: str = JURISDICTIONS_HEADER,
) -> bytes:
    """Build a realistic Verifier ZIP matching the live trailing-comma CSV format."""
    if machine_rows is None:
        machine_rows = [
            # LA Acadia Parish: standalone paperless DRE (Sequoia + Dominion) + Paper Poll Book N/A.
            [
                "2200100000",
                "Louisiana",
                "Acadia Parish",
                "DRE-Push Button",
                "Sequoia",
                "AVC Advantage",
                "2005",
                "No",
                "No",
                "Yes",
                "Yes",
                "No",
                "No",
                "No",
                "",
            ],
            [
                "2200100000",
                "Louisiana",
                "Acadia Parish",
                "DRE-Touchscreen",
                "Dominion",
                "ImageCast X DRE",
                "2019",
                "No",
                "No",
                "No",
                "No",
                "Yes",
                "Yes",
                "No",
                "",
            ],
            [
                "2200100000",
                "Louisiana",
                "Acadia Parish",
                "Paper Poll Book",
                "Not Applicable",
                "Not Applicable",
                "",
                "N/A",
                "N/A",
                "Yes",
                "Yes",
                "No",
                "No",
                "No",
                "",
            ],
            # TX Anderson County: ES&S optical scan + ADA/curbside ExpressTouch standalone DRE.
            [
                "4800100000",
                "Texas",
                "Anderson County",
                "Hand-Fed Optical Scanner",
                "ES&S",
                "DS200",
                "2018",
                "N/A",
                "N/A",
                "Yes",
                "No",
                "Yes",
                "No",
                "No",
                "",
            ],
            [
                "4800100000",
                "Texas",
                "Anderson County",
                "DRE-Touchscreen",
                "ES&S",
                "ExpressTouch",
                "2018",
                "No",
                "No",
                "No",
                "Yes",
                "No",
                "Yes",
                "No",
                "Curbside ADA",
            ],
            # TX Hall County: ES&S optical scan only (NO paperless DRE in Verifier).
            [
                "4819100000",
                "Texas",
                "Hall County",
                "Hand-Fed Optical Scanner",
                "ES&S",
                "DS200",
                "2020",
                "N/A",
                "N/A",
                "Yes",
                "No",
                "Yes",
                "No",
                "No",
                "",
            ],
            # TX Andrews County: non-DRE Hart scanner + KNOWiNK commercial e-pollbook.
            [
                "4800300000",
                "Texas",
                "Andrews County",
                "Hand-Fed Optical Scanner",
                "Hart InterCivic",
                "Verity Scan",
                "2020",
                "N/A",
                "N/A",
                "Yes",
                "No",
                "Yes",
                "No",
                "No",
                "",
            ],
            [
                "4800300000",
                "Texas",
                "Andrews County",
                "Commercial Electronic Poll Book",
                "KNOWiNK",
                "Poll Pad",
                "2020",
                "N/A",
                "N/A",
                "Yes",
                "No",
                "Yes",
                "No",
                "No",
                "",
            ],
            # OK Adair County: Hybrid Optical Scan/DRE (Hart eScan A/T) with VVPAT == No.
            [
                "4000100000",
                "Oklahoma",
                "Adair County",
                "Hybrid Optical Scan/DRE",
                "Hart InterCivic",
                "eScan A/T",
                "2010",
                "No",
                "No",
                "Yes",
                "Yes",
                "Yes",
                "Yes",
                "No",
                "",
            ],
            # WI City of Adams (5500100275): 5-digit MCD join + multi-vendor ED Standard.
            [
                "5500100275",
                "Wisconsin",
                "City of Adams (Adams County)",
                "Hand-Fed Optical Scanner",
                "ES&S",
                "DS200",
                "2018",
                "N/A",
                "N/A",
                "Yes",
                "No",
                "No",
                "No",
                "No",
                "",
            ],
            [
                "5500100275",
                "Wisconsin",
                "City of Adams (Adams County)",
                "Ballot Marking Device",
                "Dominion",
                "ImageCast Evolution",
                "2020",
                "N/A",
                "N/A",
                "Yes",
                "Yes",
                "No",
                "No",
                "No",
                "",
            ],
            # WI Village of Greenville (5508731550): unique county+stem fallback when MCD shifted.
            [
                "5508731550",
                "Wisconsin",
                "Village of Greenville (Outagamie County)",
                "Hand-Fed Optical Scanner",
                "ES&S",
                "DS200",
                "2021",
                "N/A",
                "N/A",
                "Yes",
                "No",
                "No",
                "No",
                "No",
                "",
            ],
            # WI Village of Lisbon (5513344847): unique in Waukesha County for Town of Lisbon.
            [
                "5513344847",
                "Wisconsin",
                "Village of Lisbon (Waukesha County)",
                "Hand-Fed Optical Scanner",
                "ES&S",
                "DS200",
                "2023",
                "N/A",
                "N/A",
                "Yes",
                "No",
                "No",
                "No",
                "No",
                "",
            ],
            # WI ambiguous pair in Dane County (55025): Town + City of Madison share stem "MADISON".
            [
                "5502548000",
                "Wisconsin",
                "City of Madison (Dane County)",
                "Hand-Fed Optical Scanner",
                "ES&S",
                "DS200",
                "2018",
                "N/A",
                "N/A",
                "Yes",
                "No",
                "No",
                "No",
                "No",
                "",
            ],
            [
                "5502548025",
                "Wisconsin",
                "Town of Madison (Dane County)",
                "Hand-Fed Optical Scanner",
                "Dominion",
                "ImageCast Precinct",
                "2018",
                "N/A",
                "N/A",
                "Yes",
                "No",
                "No",
                "No",
                "No",
                "",
            ],
            # CT Bridgeport Town (9-digit leading-zero FIPS + Unknown VVPAT gap).
            [
                "900108070",
                "Connecticut",
                "City of Bridgeport (Fairfield County)",
                "DRE-Touchscreen",
                "Dominion",
                "ImageCast X",
                "2020",
                "No",
                "Unknown",
                "Yes",
                "Yes",
                "No",
                "No",
                "No",
                "",
            ],
            # MA Nantucket (2501900000): consolidated county alias for EAVS 2501943790.
            [
                "2501900000",
                "Massachusetts",
                "Town and County of Nantucket",
                "Hand-Fed Optical Scanner",
                "ES&S",
                "DS200",
                "2018",
                "N/A",
                "N/A",
                "Yes",
                "No",
                "No",
                "No",
                "No",
                "",
            ],
            # OR Multnomah County: all-mail state (ED Standard == No, Mail scanner == Yes).
            [
                "4105100000",
                "Oregon",
                "Multnomah County",
                "Batch-Fed Optical Scanner",
                "Clear Ballot",
                "ClearCount",
                "2016",
                "N/A",
                "N/A",
                "No",
                "No",
                "No",
                "No",
                "Yes",
                "",
            ],
            # IL Danville City (1718563000) vs IL Wabash County (1718500000).
            [
                "1718563000",
                "Illinois",
                "City of Danville",
                "Hand-Fed Optical Scanner",
                "ES&S",
                "DS200",
                "2018",
                "N/A",
                "N/A",
                "Yes",
                "No",
                "No",
                "No",
                "No",
                "",
            ],
            [
                "1718500000",
                "Illinois",
                "Wabash County",
                "Hand-Fed Optical Scanner",
                "Dominion",
                "ImageCast Precinct",
                "2018",
                "N/A",
                "N/A",
                "Yes",
                "No",
                "No",
                "No",
                "No",
                "",
            ],
            # DC (1100000000) alias test.
            [
                "1100000000",
                "District of Columbia",
                "District of Columbia",
                "Hand-Fed Optical Scanner",
                "ES&S",
                "DS200",
                "2018",
                "N/A",
                "N/A",
                "Yes",
                "No",
                "Yes",
                "No",
                "No",
                "",
            ],
        ]

    if jurisdiction_rows is None:
        jurisdiction_rows = [
            [
                "2200100000",
                "Louisiana",
                "Acadia Parish",
                "38000",
                "40",
                "Assigned Polling Place",
                "No",
                "DREs without VVPAT for all voters",
                "DRE",
            ],
            [
                "4800100000",
                "Texas",
                "Anderson County",
                "31000",
                "22",
                "Vote Centers",
                "No",
                "Hand marked paper ballots and DREs without VVPAT",
                "Optical Scan and DRE",
            ],
            [
                "4819100000",
                "Texas",
                "Hall County",
                "1900",
                "4",
                "Assigned Polling Place",
                "No",
                "Hand marked paper ballots and BMDs",
                "Optical Scan",
            ],
            [
                "4800300000",
                "Texas",
                "Andrews County",
                "9500",
                "4",
                "Vote Centers",
                "No",
                "Hand marked paper ballots and BMDs",
                "Optical Scan",
            ],
            [
                "4000100000",
                "Oklahoma",
                "Adair County",
                "11000",
                "15",
                "Assigned Polling Place",
                "No",
                "Hand marked paper ballots; Direct recording assistive interface without VVPAT",
                "Optical Scan",
            ],
            [
                "5500100275",
                "Wisconsin",
                "City of Adams (Adams County)",
                "1200",
                "1",
                "Assigned Polling Place",
                "No",
                "Hand marked paper ballots and BMDs",
                "Optical Scan",
            ],
            [
                "5508731550",
                "Wisconsin",
                "Village of Greenville (Outagamie County)",
                "9000",
                "1",
                "Assigned Polling Place",
                "No",
                "Hand marked paper ballots and BMDs",
                "Optical Scan",
            ],
            [
                "5513344847",
                "Wisconsin",
                "Village of Lisbon (Waukesha County)",
                "8000",
                "1",
                "Assigned Polling Place",
                "No",
                "Hand marked paper ballots and BMDs",
                "Optical Scan",
            ],
            [
                "5502548000",
                "Wisconsin",
                "City of Madison (Dane County)",
                "190000",
                "90",
                "Assigned Polling Place",
                "No",
                "Hand marked paper ballots and BMDs",
                "Optical Scan",
            ],
            [
                "5502548025",
                "Wisconsin",
                "Town of Madison (Dane County)",
                "4000",
                "3",
                "Assigned Polling Place",
                "No",
                "Hand marked paper ballots and BMDs",
                "Optical Scan",
            ],
            [
                "900108070",
                "Connecticut",
                "City of Bridgeport (Fairfield County)",
                "75000",
                "25",
                "Assigned Polling Place",
                "No",
                "Hand marked paper ballots and DREs with VVPAT",
                "Optical Scan",
            ],
            [
                "2501900000",
                "Massachusetts",
                "Town and County of Nantucket",
                "9500",
                "1",
                "Assigned Polling Place",
                "No",
                "Hand marked paper ballots and BMDs",
                "Optical Scan",
            ],
            [
                "4105100000",
                "Oregon",
                "Multnomah County",
                "570000",
                "100",
                "Vote Centers",
                "Yes",
                "Hand marked paper ballots and BMDs",
                "Optical Scan",
            ],
            [
                "1718563000",
                "Illinois",
                "City of Danville",
                "18000",
                "20",
                "Assigned Polling Place",
                "No",
                "Hand marked paper ballots and BMDs",
                "Optical Scan",
            ],
            [
                "1718500000",
                "Illinois",
                "Wabash County",
                "8000",
                "10",
                "Assigned Polling Place",
                "No",
                "Hand marked paper ballots and BMDs",
                "Optical Scan",
            ],
            [
                "1100000000",
                "District of Columbia",
                "District of Columbia",
                "450000",
                "144",
                "Vote Centers",
                "No",
                "Hand marked paper ballots and BMDs",
                "Optical Scan",
            ],
        ]

    suffix = "," if trailing_comma else ""
    banner = f"The Verifier - November {banner_year}. Data as of {as_of_date}."

    def _encode_csv(header: str, rows: list[list[str]]) -> bytes:
        lines = [banner, header]
        for r in rows:
            quoted = ",".join(f'"{val.replace(chr(34), chr(34) * 2)}"' for val in r)
            lines.append(quoted + suffix)
        return ("\n".join(lines) + "\n").encode("utf-8")

    machines_bytes = _encode_csv(machines_header, machine_rows)
    juris_bytes = _encode_csv(jurisdictions_header, jurisdiction_rows)

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for name, data in (
            (VERIFIER_MACHINES_MEMBER, machines_bytes),
            (VERIFIER_JURISDICTIONS_MEMBER, juris_bytes),
        ):
            info = zipfile.ZipInfo(filename=name, date_time=zip_date_time)
            zf.writestr(info, data)
    return buf.getvalue()


def test_live_manifest_uses_historical_bulk_csv_and_blocks_info_only() -> None:
    manifest = load_manifest(MANIFEST_PATH)
    assert manifest["dataset"] == "verified_voting_verifier"
    assert "info_only" not in manifest["url_template"].lower()

    snap_2024 = manifest["snapshots"]["2024"]
    expected_url = (
        "https://verifiedvoting.org/wp-content/themes/dt-the7-child/"
        "verifier/api/api_sandbox.php?advanced&year=2024&download=csv"
    )
    assert snap_2024["url"] == expected_url
    assert snap_2024["live_database"] is True
    assert set(snap_2024["required_members"]) == {
        VERIFIER_MACHINES_MEMBER,
        VERIFIER_JURISDICTIONS_MEMBER,
    }
    # R2-2 P0 #1: no brittle mutable static hash pins in Git manifest.
    for removed_key in ("sha256sum", "size_bytes", "member_body_sha256"):
        assert removed_key not in snap_2024
    assert validate_verifier_url(expected_url, year=2024) == expected_url

    # HARD BLOCK: info_only=1 and malformed/conflicting query parameters must fail closed.
    for bad_url, match in (
        (
            "https://verifiedvoting.org/api_sandbox.php?info_only=1&year=2024&state_fips=48",
            "forbidden 'info_only'",
        ),
        (f"{expected_url}&info_only=1", "forbidden 'info_only'"),
        ("https://verifiedvoting.org/api_sandbox.php?year=2024&download=csv", "advanced"),
        ("https://verifiedvoting.org/api_sandbox.php?advanced&year=2024", "single 'download=csv'"),
        (f"{expected_url}&download=json", "single 'download=csv'"),
        (f"{expected_url}&year=2026", "single numeric 'year='"),
        (
            "https://verifiedvoting.org/api_sandbox.php?advanced&year=2020&download=csv",
            "does not match requested year=2024",
        ),
    ):
        with pytest.raises(ValueError, match=match):
            validate_verifier_url(bad_url, year=2024)


def test_download_verifier_snapshot_receipt_cache_reuse_and_refresh(tmp_path: Path) -> None:
    zip_v1 = _make_verifier_zip_bytes(
        as_of_date="December 17, 2026",
        zip_date_time=(2026, 12, 17, 14, 0, 0),
    )
    # Simulate a legitimate upstream live-curated edit (e.g., county pollbook update).
    zip_v2 = _make_verifier_zip_bytes(
        as_of_date="December 18, 2026",
        zip_date_time=(2026, 12, 18, 10, 15, 0),
        machine_rows=[
            [
                "4848300000",
                "Texas",
                "Wheeler County",
                "Commercial Electronic Poll Book",
                "KNOWiNK",
                "Poll Pad",
                "2024",
                "N/A",
                "N/A",
                "Yes",
                "No",
                "No",
                "No",
                "No",
                "",
            ]
        ],
        jurisdiction_rows=[
            [
                "4848300000",
                "Texas",
                "Wheeler County",
                "3200",
                "6",
                "Vote Centers",
                "No",
                "Hand marked paper ballots and BMDs",
                "Optical Scan",
            ]
        ],
    )
    url = "https://example.test/api_sandbox.php?advanced&year=2024&download=csv"
    manifest = tmp_path / "manifest.json"
    manifest.write_text(
        json.dumps(
            {
                "dataset": "verified_voting_verifier",
                "url_template": "https://example.test/api_sandbox.php?advanced&year={year}&download=csv",
                "snapshots": {
                    "2024": {
                        "year": 2024,
                        "url": url,
                        "live_database": True,
                        "required_members": [
                            VERIFIER_MACHINES_MEMBER,
                            VERIFIER_JURISDICTIONS_MEMBER,
                        ],
                    }
                },
            }
        ),
        encoding="utf-8",
    )

    payloads = [zip_v1, zip_v2]
    seen_requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_requests.append(request)
        return httpx.Response(200, content=payloads[min(len(seen_requests) - 1, len(payloads) - 1)])

    transport = httpx.MockTransport(handler)
    dest = download_verifier_snapshot(
        year=2024,
        raw_dir=tmp_path / "raw",
        manifest_path=manifest,
        transport=transport,
    )
    assert dest == tmp_path / "raw" / "2024" / "verifier_2024.zip"
    assert dest.read_bytes() == zip_v1
    assert len(seen_requests) == 1
    assert seen_requests[0].headers["user-agent"] == DEFAULT_USER_AGENT
    assert not list((tmp_path / "raw").rglob("*.tmp"))

    # Sibling atomic capture receipt is written with complete provenance metadata.
    rpath = receipt_path_for(dest)
    assert rpath == Path(f"{dest}.sha256.json")
    assert rpath.is_file()
    receipt = json.loads(rpath.read_text(encoding="utf-8"))
    assert receipt["url"] == url
    assert receipt["year"] == 2024
    assert receipt["size_bytes"] == len(zip_v1)
    assert receipt["outer_zip_sha256"] == _sha256(zip_v1)
    assert "captured_at_utc" in receipt and receipt["captured_at_utc"]
    assert set(receipt["line0_headers"]) == {
        VERIFIER_MACHINES_MEMBER,
        VERIFIER_JURISDICTIONS_MEMBER,
    }
    assert set(receipt["member_body_sha256"]) == {
        VERIFIER_MACHINES_MEMBER,
        VERIFIER_JURISDICTIONS_MEMBER,
    }

    # Second call with refresh=False reuses cached ZIP with zero HTTP calls.
    dest_cached = download_verifier_snapshot(
        year=2024,
        raw_dir=tmp_path / "raw",
        manifest_path=manifest,
        transport=transport,
    )
    assert dest_cached == dest
    assert len(seen_requests) == 1

    # refresh=True re-fetches updated live-curated capture and updates sibling receipt!
    dest_refreshed = download_verifier_snapshot(
        year=2024,
        raw_dir=tmp_path / "raw",
        manifest_path=manifest,
        transport=transport,
        refresh=True,
    )
    assert dest_refreshed == dest
    assert len(seen_requests) == 2
    assert dest.read_bytes() == zip_v2
    receipt_v2 = json.loads(rpath.read_text(encoding="utf-8"))
    assert receipt_v2["outer_zip_sha256"] == _sha256(zip_v2)
    assert receipt_v2["size_bytes"] == len(zip_v2)

    # Corrupted cached ZIP fails closed against sibling receipt with zero HTTP calls.
    dest.write_bytes(b"tampered-local-cache")
    with pytest.raises(ValueError, match="Existing file checksum mismatch against receipt"):
        download_verifier_snapshot(
            year=2024,
            raw_dir=tmp_path / "raw",
            manifest_path=manifest,
            transport=httpx.MockTransport(lambda _: httpx.Response(500)),
        )


def test_download_verifier_fail_closed_structure_optional_pin_and_interrupt(
    tmp_path: Path,
) -> None:
    """Structural validation, info_only block, optional pin check, corrupt ZIP, & BaseException."""
    pinned_zip = _make_verifier_zip_bytes(
        as_of_date="December 17, 2026",
        zip_date_time=(2026, 12, 17, 14, 0, 0),
    )
    fresh_zip = _make_verifier_zip_bytes(
        as_of_date="December 18, 2026",
        zip_date_time=(2026, 12, 18, 9, 30, 0),
    )
    assert _sha256(pinned_zip) != _sha256(fresh_zip)

    with zipfile.ZipFile(io.BytesIO(pinned_zip)) as zf:
        _, machines_body_sha = compute_csv_body_sha256(zf.read(VERIFIER_MACHINES_MEMBER))
        _, juris_body_sha = compute_csv_body_sha256(zf.read(VERIFIER_JURISDICTIONS_MEMBER))
    pin_map = {
        VERIFIER_MACHINES_MEMBER: machines_body_sha,
        VERIFIER_JURISDICTIONS_MEMBER: juris_body_sha,
    }

    url = "https://example.test/api_sandbox.php?advanced&year=2024&download=csv"
    manifest = tmp_path / "manifest.json"
    manifest.write_text(
        json.dumps(
            {
                "dataset": "verified_voting_verifier",
                "snapshots": {"2024": {"year": 2024, "url": url, "live_database": True}},
            }
        ),
        encoding="utf-8",
    )

    # 1. Optional expected_member_body_sha256 verifies identical CSV bodies across DOS timestamps.
    dest_pin = download_verifier_snapshot(
        year=2024,
        raw_dir=tmp_path / "raw_pinned",
        manifest_path=manifest,
        transport=httpx.MockTransport(lambda _: httpx.Response(200, content=fresh_zip)),
        expected_member_body_sha256=pin_map,
    )
    assert dest_pin.exists()

    # 2. Tampered CSV body fails closed when explicit pin is requested.
    tampered_zip = _make_verifier_zip_bytes(
        machine_rows=[
            [
                "2200100000",
                "Louisiana",
                "Acadia Parish",
                "Hand-Fed Optical Scanner",
                "ES&S",
                "DS200",
                "2024",
                "N/A",
                "N/A",
                "Yes",
                "No",
                "No",
                "No",
                "No",
                "",
            ]
        ]
    )
    with pytest.raises(ValueError, match="Inner CSV body checksum mismatch"):
        download_verifier_snapshot(
            year=2024,
            raw_dir=tmp_path / "raw_tampered",
            manifest_path=manifest,
            transport=httpx.MockTransport(lambda _: httpx.Response(200, content=tampered_zip)),
            expected_member_body_sha256=pin_map,
        )
    assert not (tmp_path / "raw_tampered" / "2024" / "verifier_2024.zip").exists()

    # 3. Partial explicit pin map fails closed.
    with pytest.raises(ValueError, match="must pin all required CSV members"):
        verify_verifier_zip_structure(
            dest_pin,
            year=2024,
            expected_member_body_sha256={VERIFIER_MACHINES_MEMBER: machines_body_sha},
        )

    # 4. Non-ZIP HTML error response, HTTP 500, wrong year, bad header, empty rows all fail closed.
    with pytest.raises(ValueError, match="Corrupted ZIP archive"):
        download_verifier_snapshot(
            year=2024,
            raw_dir=tmp_path / "raw_html",
            manifest_path=manifest,
            transport=httpx.MockTransport(lambda _: httpx.Response(200, content=b"<html>err")),
        )
    assert not list((tmp_path / "raw_html").rglob("*.tmp"))

    with pytest.raises(httpx.HTTPStatusError):
        download_verifier_snapshot(
            year=2024,
            raw_dir=tmp_path / "raw_500",
            manifest_path=manifest,
            transport=httpx.MockTransport(lambda _: httpx.Response(500)),
        )

    wrong_year_zip = _make_verifier_zip_bytes(banner_year=2026)
    with pytest.raises(ValueError, match="Snapshot header year mismatch"):
        download_verifier_snapshot(
            year=2024,
            raw_dir=tmp_path / "raw_wrong_year",
            manifest_path=manifest,
            transport=httpx.MockTransport(lambda _: httpx.Response(200, content=wrong_year_zip)),
        )

    shifted_zip = _make_verifier_zip_bytes(machines_header="State,FIPS code,Jurisdiction")
    with pytest.raises(ValueError, match="Column-shift guard failed"):
        download_verifier_snapshot(
            year=2024,
            raw_dir=tmp_path / "raw_shifted",
            manifest_path=manifest,
            transport=httpx.MockTransport(lambda _: httpx.Response(200, content=shifted_zip)),
        )

    empty_zip = _make_verifier_zip_bytes(machine_rows=[])
    with pytest.raises(ValueError, match="zero data rows"):
        download_verifier_snapshot(
            year=2024,
            raw_dir=tmp_path / "raw_empty",
            manifest_path=manifest,
            transport=httpx.MockTransport(lambda _: httpx.Response(200, content=empty_zip)),
        )

    # 5. Corrupted ZIP CRC raises ValueError with delete-and-rerun hint.
    corrupt_zip = tmp_path / "corrupt_crc.zip"
    mutated = bytearray(fresh_zip)
    mutated[len(mutated) // 2] ^= 0xFF
    corrupt_zip.write_bytes(bytes(mutated))
    with pytest.raises(ValueError, match="delete the file and re-run to re-download"):
        verify_verifier_zip_structure(corrupt_zip, year=2024)

    # 6. info_only=1 manifest URL fails closed before any HTTP request.
    bad_manifest = tmp_path / "bad_manifest.json"
    bad_manifest.write_text(
        json.dumps(
            {
                "dataset": "verified_voting_verifier",
                "snapshots": {
                    "2024": {
                        "year": 2024,
                        "url": "https://example.test/api_sandbox.php?info_only=1&year=2024",
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    called = False

    def should_not_call(_: httpx.Request) -> httpx.Response:
        nonlocal called
        called = True
        return httpx.Response(200, content=fresh_zip)

    with pytest.raises(ValueError, match="forbidden 'info_only'"):
        download_verifier_snapshot(
            year=2024,
            raw_dir=tmp_path / "raw_blocked",
            manifest_path=bad_manifest,
            transport=httpx.MockTransport(should_not_call),
        )
    assert not called

    # 7. BaseException mid-stream cleans up temporary staging file atomically.
    class _InterruptStream(httpx.SyncByteStream):
        def __iter__(self):
            yield b"partial-zip-bytes"
            raise KeyboardInterrupt

    raw_int = tmp_path / "raw_interrupt"
    with pytest.raises(KeyboardInterrupt):
        download_verifier_snapshot(
            year=2024,
            raw_dir=raw_int,
            manifest_path=manifest,
            transport=httpx.MockTransport(lambda _: httpx.Response(200, stream=_InterruptStream())),
        )
    assert not (raw_int / "2024" / "verifier_2024.zip").exists()
    assert not list(raw_int.rglob("*.tmp"))


def test_verifier_receipt_fail_closed_backfill_and_offline_mode(tmp_path: Path) -> None:
    """R3-2 P2 #3, R3-3 Finding 4, R3-4 BLOCKER #1: receipt fail-closed, backfill, offline mode."""
    valid_zip = _make_verifier_zip_bytes()
    valid_sha = _sha256(valid_zip)
    url = "https://example.test/api_sandbox.php?advanced&year=2024&download=csv"
    manifest = tmp_path / "manifest.json"
    manifest.write_text(
        json.dumps(
            {
                "dataset": "verified_voting_verifier",
                "snapshots": {"2024": {"year": 2024, "url": url, "live_database": True}},
            }
        ),
        encoding="utf-8",
    )

    # 1. offline=True + refresh=True fails closed immediately.
    with pytest.raises(ValueError, match=r"Cannot combine offline=True.*refresh=True"):
        download_verifier_snapshot(
            year=2024,
            raw_dir=tmp_path / "raw_conflict",
            manifest_path=manifest,
            refresh=True,
            offline=True,
        )

    # 2. offline=True with missing cached ZIP fails closed with FileNotFoundError (zero HTTP).
    called = False

    def fail_if_called(_: httpx.Request) -> httpx.Response:
        nonlocal called
        called = True
        return httpx.Response(500)

    raw_missing = tmp_path / "raw_missing"
    with pytest.raises(
        FileNotFoundError,
        match=r"Offline mode \(--skip-downloads\): missing cached raw file",
    ):
        download_verifier_snapshot(
            year=2024,
            raw_dir=raw_missing,
            manifest_path=manifest,
            transport=httpx.MockTransport(fail_if_called),
            offline=True,
        )
    assert not called
    assert not raw_missing.exists()

    # 3. Pre-existing structurally valid ZIP with NO sibling receipt fails closed in offline=True
    #    mode with FileNotFoundError (zero HTTP, zero writes), while online cache reuse
    #    (offline=False) backfills the atomic .sha256.json receipt with zero HTTP.
    raw_backfill = tmp_path / "raw_backfill"
    dest = raw_backfill / "2024" / "verifier_2024.zip"
    dest.parent.mkdir(parents=True)
    dest.write_bytes(valid_zip)
    rpath = receipt_path_for(dest)
    assert not rpath.exists()

    with pytest.raises(
        FileNotFoundError,
        match=r"Offline mode \(--skip-downloads\): missing capture receipt",
    ):
        download_verifier_snapshot(
            year=2024,
            raw_dir=raw_backfill,
            manifest_path=manifest,
            transport=httpx.MockTransport(fail_if_called),
            offline=True,
        )
    assert not called
    assert not rpath.exists()

    verified_dest = download_verifier_snapshot(
        year=2024,
        raw_dir=raw_backfill,
        manifest_path=manifest,
        transport=httpx.MockTransport(fail_if_called),
        offline=False,
    )
    assert verified_dest == dest
    assert not called
    assert rpath.is_file()
    backfilled = json.loads(rpath.read_text(encoding="utf-8"))
    assert backfilled["url"] == url
    assert backfilled["year"] == 2024
    assert backfilled["size_bytes"] == len(valid_zip)
    assert backfilled["outer_zip_sha256"] == valid_sha
    assert set(backfilled["member_body_sha256"]) == {
        VERIFIER_MACHINES_MEMBER,
        VERIFIER_JURISDICTIONS_MEMBER,
    }

    # Re-verifying offline against the now-present valid receipt succeeds with zero HTTP.
    assert (
        download_verifier_snapshot(
            year=2024,
            raw_dir=raw_backfill,
            manifest_path=manifest,
            transport=httpx.MockTransport(fail_if_called),
            offline=True,
        )
        == dest
    )
    assert not called

    # 4. _verify_existing_receipt fails closed on empty/null/bool/malformed/mismatched receipts.
    bad_receipts: list[tuple[dict[str, object], str]] = [
        ({}, "'year' must be an integer"),
        ({"year": None, "outer_zip_sha256": ""}, "'year' must be an integer"),
        ({"year": True, "outer_zip_sha256": valid_sha}, "'year' must be an integer"),
        ({"year": "2024", "outer_zip_sha256": valid_sha}, "'year' must be an integer"),
        ({"year": 2020, "outer_zip_sha256": valid_sha}, "year mismatch"),
        ({"year": 2024}, "missing non-empty 'outer_zip_sha256'"),
        ({"year": 2024, "outer_zip_sha256": ""}, "missing non-empty 'outer_zip_sha256'"),
        ({"year": 2024, "outer_zip_sha256": "   "}, "missing non-empty 'outer_zip_sha256'"),
        ({"year": 2024, "outer_zip_sha256": "deadbeef"}, "Existing file checksum mismatch"),
        (
            {"year": 2024, "outer_zip_sha256": valid_sha, "member_body_sha256": {}},
            "non-empty JSON object",
        ),
        (
            {
                "year": 2024,
                "outer_zip_sha256": valid_sha,
                "member_body_sha256": {VERIFIER_MACHINES_MEMBER: ""},
            },
            "invalid member_body_sha256 entry",
        ),
    ]
    for bad_payload, match in bad_receipts:
        rpath.write_text(json.dumps(bad_payload), encoding="utf-8")
        with pytest.raises(ValueError, match=match):
            _verify_existing_receipt(dest, year=2024)
        with pytest.raises(ValueError, match=match):
            download_verifier_snapshot(
                year=2024,
                raw_dir=raw_backfill,
                manifest_path=manifest,
                transport=httpx.MockTransport(fail_if_called),
                offline=True,
            )

    # Mismatched member_body_sha256 inside an otherwise matching outer-SHA receipt fails closed.
    rpath.write_text(
        json.dumps(
            {
                "year": 2024,
                "outer_zip_sha256": valid_sha,
                "member_body_sha256": {VERIFIER_MACHINES_MEMBER: "0" * 64},
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="member_body_sha256 mismatch"):
        download_verifier_snapshot(
            year=2024,
            raw_dir=raw_backfill,
            manifest_path=manifest,
            transport=httpx.MockTransport(fail_if_called),
            offline=True,
        )
    assert not called


def test_clean_verifier_zip_standalone_vs_hybrid_dre_and_parquet(
    tmp_path: Path,
) -> None:
    zip_path = tmp_path / "verifier_2024.zip"
    zip_path.write_bytes(_make_verifier_zip_bytes(trailing_comma=True))
    out_pq = tmp_path / "external" / "verified_voting" / "verified_voting_2024.parquet"

    df = clean_verifier_zip(zip_path, year=2024, out_path=out_pq)
    assert len(df) == 16
    assert df["fips_10_digit"].dtype == pd.ArrowDtype(pa.string())
    assert df["fips_10_digit"].is_unique
    # P1-4 & R3-1 MINOR-6: redundant aliases / duplicate DRE booleans are NOT emitted.
    assert "has_paperless_dre_verifier" not in df.columns
    assert "primary_vendor" not in df.columns
    assert "has_vvpat_gap" not in df.columns

    by_fips = df.set_index("fips_10_digit")

    # Zero column shift: 9-digit CT FIPS normalized cleanly to 10 digits; Unknown VVPAT != No.
    assert by_fips.loc["0900108070", "State_Abbr"] == "CT"
    assert bool(by_fips.loc["0900108070", "verifier_has_paperless_dre"]) is False

    # P1-2: LA Acadia Parish & TX Anderson County -> standalone paperless DRE (not hybrid).
    for fips10 in ("2200100000", "4800100000"):
        assert bool(by_fips.loc[fips10, "verifier_has_paperless_dre"]) is True
        assert bool(by_fips.loc[fips10, "verifier_has_standalone_paperless_dre"]) is True
        assert bool(by_fips.loc[fips10, "verifier_has_hybrid_paperless_dre"]) is False

    # P1-2: OK Adair County (Hart eScan A/T Hybrid Optical Scan/DRE) -> hybrid ONLY!
    assert bool(by_fips.loc["4000100000", "verifier_has_paperless_dre"]) is True
    assert bool(by_fips.loc["4000100000", "verifier_has_standalone_paperless_dre"]) is False
    assert bool(by_fips.loc["4000100000", "verifier_has_hybrid_paperless_dre"]) is True
    assert by_fips.loc["4000100000", "verifier_dre_models"] == "Hart InterCivic eScan A/T"

    # LA models & vendor exclusion of "Not Applicable".
    assert by_fips.loc["2200100000", "verifier_dre_models"] == (
        "Dominion ImageCast X DRE; Sequoia AVC Advantage"
    )
    assert by_fips.loc["2200100000", "verifier_manufacturers"] == "Dominion; Sequoia"
    assert by_fips.loc["2200100000", "verifier_primary_manufacturer"] == "Sequoia"
    assert by_fips.loc["2200100000", "verifier_machine_rows"] == 3
    assert "DRE-Push Button" in by_fips.loc["2200100000", "equipment_types"]

    # TX Andrews pollbook kept in verifier_manufacturers, primary voting vendor is Hart InterCivic.
    assert by_fips.loc["4800300000", "verifier_manufacturers"] == "Hart InterCivic; KNOWiNK"
    assert by_fips.loc["4800300000", "verifier_primary_manufacturer"] == "Hart InterCivic"

    # WI City of Adams multi-vendor ED Standard -> "Multiple"; OR all-mail -> "Clear Ballot".
    assert by_fips.loc["5500100275", "verifier_primary_manufacturer"] == "Multiple"
    assert by_fips.loc["4105100000", "verifier_all_mail_ballot"] == "Yes"
    assert by_fips.loc["4105100000", "verifier_primary_manufacturer"] == "Clear Ballot"

    # Parquet contract: single row group, ZSTD compression, sorted round-trip.
    pf = pq.ParquetFile(out_pq)
    assert pf.metadata.num_row_groups == 1
    assert pf.metadata.row_group(0).column(0).compression == "ZSTD"
    assert pd.read_parquet(out_pq)["fips_10_digit"].tolist() == df["fips_10_digit"].tolist()


def test_clean_verifier_zip_guards_empty_machines_and_fips_validation(tmp_path: Path) -> None:
    # Upstream silent-year-ignore regression (line 0 says 2026 when 2024 requested).
    wrong_year = tmp_path / "wrong_year.zip"
    wrong_year.write_bytes(_make_verifier_zip_bytes(banner_year=2026))
    with pytest.raises(ValueError, match="Snapshot header year mismatch"):
        clean_verifier_zip(wrong_year, year=2024)

    # Reverse guard: 'Data as of December 17, 2026.' must NOT satisfy expected year=2026.
    as_of_2026 = tmp_path / "as_of_2026.zip"
    as_of_2026.write_bytes(
        _make_verifier_zip_bytes(banner_year=2024, as_of_date="December 17, 2026")
    )
    with pytest.raises(ValueError, match="Snapshot header year mismatch"):
        clean_verifier_zip(as_of_2026, year=2026)

    # Shifted / non-numeric FIPS code guard + length & '00' prefix guards.
    for bad_fips, match in (
        ("Alabama", "Non-numeric FIPS code"),
        ("48001", "Expected 9- or 10-digit"),
        ("0012345678", "Invalid state FIPS prefix '00'"),
    ):
        with pytest.raises(ValueError, match=match):
            normalize_verifier_fips10(pd.Series([bad_fips]))

    # Empty verifier-machines.csv cleans without KeyError or FutureWarning.
    empty_machines = tmp_path / "empty_machines.zip"
    empty_machines.write_bytes(_make_verifier_zip_bytes(machine_rows=[]))
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", FutureWarning)
        df_empty = clean_verifier_zip(empty_machines, year=2024)
    assert len(df_empty) == 16
    assert (df_empty["verifier_machine_rows"] == 0).all()
    assert (~df_empty["verifier_has_paperless_dre"]).all()
    assert (~df_empty["verifier_has_standalone_paperless_dre"]).all()
    assert (~df_empty["verifier_has_hybrid_paperless_dre"]).all()
    assert not [w for w in caught if issubclass(w.category, FutureWarning)]


def test_join_verifier_to_eavs_nantucket_wi_stem_fallback_and_board_guard(
    tmp_path: Path,
) -> None:
    """R2-1 m2 & R2-4: Nantucket alias, WI county+stem fallback, board guard, no dead 5-digit."""
    zip_path = tmp_path / "verifier_2024.zip"
    zip_path.write_bytes(_make_verifier_zip_bytes())
    vv = clean_verifier_zip(zip_path, year=2024)

    ts_df = pd.DataFrame(
        {
            "Year": [2024] * 12 + [2022],
            "State_Abbr": [
                "LA",
                "MA",
                "WI",
                "WI",
                "WI",
                "WI",
                "WI",
                "WI",
                "IL",
                "IL",
                "DC",
                "TX",
                "LA",
            ],
            "FIPSCode": [
                "2200100000",  # exact 10-digit
                "2501943790",  # MA Nantucket Town -> 2501900000 (ma_consolidated_county_alias)
                "00275",  # WI 5-digit MCD match -> 5500100275
                "31525",  # WI Greenville shifted MCD -> 5508731550 (wi_county_muni_name_fallback)
                "44850",  # WI Town of Lisbon -> 5513344847 (wi_county_muni_name_fallback)
                "99999",  # WI ambiguous stem "MADISON" in Dane County -> MUST stay unmatched!
                "99998",  # WI multi-county -> MUST stay unmatched!
                "31375",  # WI Greenleaf (absent from Verifier) -> unmatched
                "17185",  # IL Danville City municipal board -> 1718563000
                "1718500000",  # IL Wabash County exact 10-digit -> 1718500000
                "1100100000",  # DC 10-digit alias -> 1100000000
                "48001",  # 5-digit non-WI/non-board (dead legacy fallback removed -> unmatched)
                "2200100000",  # 2022 excluded when year=2024
            ],
            "Jurisdiction_Name": [
                "ACADIA PARISH",
                "NANTUCKET TOWN",
                "CITY OF ADAMS - ADAMS COUNTY",
                "VILLAGE OF GREENVILLE - OUTAGAMIE COUNTY",
                "TOWN OF LISBON - WAUKESHA COUNTY",
                "VILLAGE OF MADISON - DANE COUNTY",
                "VILLAGE OF GREENVILLE - MULTIPLE COUNTIES",
                "VILLAGE OF GREENLEAF - BROWN COUNTY",
                "DANVILLE CITY",
                "WABASH COUNTY",
                "DISTRICT OF COLUMBIA",
                "ANDERSON COUNTY",
                "ACADIA PARISH",
            ],
            "turnout_tot": [
                25000,
                7174,
                900,
                8366,
                0,
                500,
                100,
                325,
                11000,
                5000,
                320000,
                22000,
                20000,
            ],
        }
    )

    # Works even when State_Abbr is absent from verifier_df.
    joined = join_verifier_to_eavs(vv.drop(columns=["State_Abbr"]), ts_df, year=2024)
    assert len(joined) == 12
    by_name = joined.set_index("Jurisdiction_Name")

    assert by_name.loc["ACADIA PARISH", "verifier_join_method"] == "exact_10_digit"
    assert by_name.loc["NANTUCKET TOWN", "fips_10_digit"] == "2501900000"
    assert by_name.loc["NANTUCKET TOWN", "verifier_join_method"] == "ma_consolidated_county_alias"
    assert by_name.loc["CITY OF ADAMS - ADAMS COUNTY", "fips_10_digit"] == "5500100275"
    assert by_name.loc["CITY OF ADAMS - ADAMS COUNTY", "verifier_join_method"] == "wi_mcd_5_digit"
    assert by_name.loc["VILLAGE OF GREENVILLE - OUTAGAMIE COUNTY", "fips_10_digit"] == "5508731550"
    assert (
        by_name.loc["VILLAGE OF GREENVILLE - OUTAGAMIE COUNTY", "verifier_join_method"]
        == "wi_county_muni_name_fallback"
    )
    assert by_name.loc["TOWN OF LISBON - WAUKESHA COUNTY", "fips_10_digit"] == "5513344847"
    assert (
        by_name.loc["TOWN OF LISBON - WAUKESHA COUNTY", "verifier_join_method"]
        == "wi_county_muni_name_fallback"
    )
    # Ambiguous stem (Town + City of Madison in Dane County) & multi-county stay unmatched!
    assert by_name.loc["VILLAGE OF MADISON - DANE COUNTY", "verifier_join_method"] == "unmatched"
    assert pd.isna(by_name.loc["VILLAGE OF MADISON - DANE COUNTY", "fips_10_digit"])
    assert (
        by_name.loc["VILLAGE OF GREENVILLE - MULTIPLE COUNTIES", "verifier_join_method"]
        == "unmatched"
    )
    assert by_name.loc["VILLAGE OF GREENLEAF - BROWN COUNTY", "verifier_join_method"] == "unmatched"
    assert by_name.loc["DANVILLE CITY", "fips_10_digit"] == "1718563000"
    assert by_name.loc["DANVILLE CITY", "verifier_join_method"] == "municipal_board_place_fips"
    assert by_name.loc["WABASH COUNTY", "fips_10_digit"] == "1718500000"
    assert by_name.loc["DISTRICT OF COLUMBIA", "fips_10_digit"] == "1100000000"
    assert by_name.loc["ANDERSON COUNTY", "verifier_join_method"] == "unmatched"

    # When Danville City's PLACE FIPS (1718563000) is absent from verifier_df and Wabash County
    # (1718500000) IS present, Danville City MUST stay unmatched (no county collision).
    vv_no_danville = vv[vv["fips_10_digit"] != "1718563000"].copy()
    danville_and_wabash = ts_df[ts_df["Jurisdiction_Name"].isin(["DANVILLE CITY", "WABASH COUNTY"])]
    joined_guard = join_verifier_to_eavs(vv_no_danville, danville_and_wabash, year=2024).set_index(
        "Jurisdiction_Name"
    )
    assert pd.isna(joined_guard.loc["DANVILLE CITY", "fips_10_digit"])
    assert joined_guard.loc["DANVILLE CITY", "verifier_join_method"] == "unmatched"
    assert joined_guard.loc["WABASH COUNTY", "fips_10_digit"] == "1718500000"


def test_audit_paperless_dre_covers_all_six_statuses_and_missing_column(tmp_path: Path) -> None:
    zip_path = tmp_path / "verifier_2024.zip"
    zip_path.write_bytes(_make_verifier_zip_bytes())
    vv = clean_verifier_zip(zip_path, year=2024)

    eavs_df = pd.DataFrame(
        {
            "Year": [2024] * 8,
            "State_Abbr": ["LA", "TX", "TX", "TX", "OK", "OR", "WI", "WI"],
            "FIPSCode": [
                "2200100000",  # LA Acadia: agree_paperless_dre (standalone)
                "4800300000",  # TX Andrews: agree_no_paperless_dre
                "4800100000",  # TX Anderson: verifier_only_paperless_dre (standalone)
                "4819100000",  # TX Hall: eavs_only_paperless_dre
                "4000100000",  # OK Adair: agree_no_paperless_dre (hybrid eScan A/T)
                "4105100000",  # OR Multnomah: EAVS=-99 -> eavs_missing
                "00275",  # WI City of Adams: EAVS=NA -> eavs_missing
                "31375",  # WI unmatched village -> verifier_unmatched
            ],
            "Jurisdiction_Name": [
                "ACADIA PARISH",
                "ANDREWS COUNTY",
                "ANDERSON COUNTY",
                "HALL COUNTY",
                "ADAIR COUNTY",
                "MULTNOMAH COUNTY",
                "CITY OF ADAMS - ADAMS COUNTY",
                "VILLAGE OF GREENLEAF - BROWN COUNTY",
            ],
            "drenovvpat_use": [1, 0, 0, 1, 0, -99, pd.NA, 0],
        }
    )

    joined = join_verifier_to_eavs(vv, eavs_df, year=2024)
    j_audit, s_summary = audit_paperless_dre(joined)

    assert set(j_audit["dre_agreement_status"].tolist()) == set(DRE_AGREEMENT_STATUSES)
    assert "has_vvpat_gap" not in j_audit.columns
    assert "verifier_primary_manufacturer" not in j_audit.columns
    by_j = j_audit.set_index("Jurisdiction_Name")
    assert by_j.loc["ADAIR COUNTY", "dre_agreement_status"] == "agree_no_paperless_dre"
    assert bool(by_j.loc["ADAIR COUNTY", "hybrid_only_paperless_dre"]) is True
    assert bool(by_j.loc["ADAIR COUNTY", "verifier_has_hybrid_paperless_dre"]) is True
    assert bool(by_j.loc["ADAIR COUNTY", "verifier_has_standalone_paperless_dre"]) is False
    assert bool(by_j.loc["ACADIA PARISH", "verifier_has_standalone_paperless_dre"]) is True
    assert bool(by_j.loc["ACADIA PARISH", "hybrid_only_paperless_dre"]) is False
    assert bool(by_j.loc["ANDERSON COUNTY", "hybrid_only_paperless_dre"]) is False
    assert (
        bool(by_j.loc["VILLAGE OF GREENLEAF - BROWN COUNTY", "hybrid_only_paperless_dre"]) is False
    )

    s_by_state = s_summary.set_index("State_Abbr")
    assert s_by_state["eavs_paperless_dre_count"].dtype == pd.ArrowDtype(pa.int64())
    assert s_by_state.loc["LA", "agree_paperless_dre"] == 1
    assert s_by_state.loc["LA", "eavs_paperless_dre_count"] == 1
    assert s_by_state.loc["LA", "verifier_standalone_paperless_dre_count"] == 1
    assert s_by_state.loc["LA", "verifier_hybrid_paperless_dre_count"] == 0
    assert float(s_by_state.loc["LA", "eavs_positive_agreement_rate"]) == pytest.approx(1.0)
    assert s_by_state.loc["OK", "agree_no_paperless_dre"] == 1
    assert s_by_state.loc["OK", "eavs_paperless_dre_count"] == 0
    assert s_by_state.loc["OK", "verifier_standalone_paperless_dre_count"] == 0
    assert s_by_state.loc["OK", "verifier_hybrid_paperless_dre_count"] == 1
    assert s_by_state.loc["OK", "discrepancy_count"] == 0
    assert float(s_by_state.loc["OK", "overall_agreement_rate"]) == pytest.approx(1.0)
    assert s_by_state.loc["TX", "eavs_paperless_dre_count"] == 1
    assert s_by_state.loc["TX", "verifier_standalone_paperless_dre_count"] == 1
    assert s_by_state.loc["TX", "verifier_hybrid_paperless_dre_count"] == 0
    assert s_by_state.loc["TX", "discrepancy_count"] == 2
    assert float(s_by_state.loc["TX", "overall_agreement_rate"]) == pytest.approx(1 / 3)
    assert s_by_state.loc["OR", "eavs_missing"] == 1
    assert s_by_state.loc["OR", "comparable_jurisdictions"] == 0
    assert pd.isna(s_by_state.loc["OR", "eavs_paperless_dre_count"])
    assert pd.isna(s_by_state.loc["OR", "overall_agreement_rate"])
    assert s_by_state.loc["WI", "verifier_unmatched"] == 1
    assert pd.isna(s_by_state.loc["WI", "eavs_paperless_dre_count"])

    # Missing drenovvpat_use column -> matched become eavs_missing, eavs_paperless_dre_count is NA,
    # while BOTH verifier_standalone and verifier_hybrid counts stay preserved across matched rows!
    j_no_col, s_no_col = audit_paperless_dre(joined.drop(columns=["drenovvpat_use"]))
    assert j_no_col["dre_agreement_status"].value_counts().to_dict() == {
        "eavs_missing": 7,
        "verifier_unmatched": 1,
    }
    s_no_col_st = s_no_col.set_index("State_Abbr")
    assert s_no_col_st["eavs_paperless_dre_count"].isna().all()
    assert s_no_col_st.loc["LA", "verifier_standalone_paperless_dre_count"] == 1
    assert s_no_col_st.loc["TX", "verifier_standalone_paperless_dre_count"] == 1
    assert s_no_col_st.loc["OK", "verifier_standalone_paperless_dre_count"] == 0
    assert s_no_col_st.loc["OK", "verifier_hybrid_paperless_dre_count"] == 1

    # Mixed state: 1 comparable agree_no_paperless_dre + 1 eavs_missing standalone DRE ->
    # eavs_paperless_dre_count == 0 (comparable > 0) and verifier_standalone counts ALL matched (1).
    mixed_df = pd.DataFrame(
        {
            "Year": [2024, 2024],
            "State_Abbr": ["ZZ", "ZZ"],
            "drenovvpat_use": [0, -99],
            "verifier_has_paperless_dre": [False, True],
            "verifier_has_standalone_paperless_dre": [False, True],
            "verifier_has_hybrid_paperless_dre": [False, False],
        }
    )
    _, s_mixed = audit_paperless_dre(mixed_df)
    assert s_mixed.loc[0, "matched_jurisdictions"] == 2
    assert s_mixed.loc[0, "comparable_jurisdictions"] == 1
    assert s_mixed.loc[0, "eavs_paperless_dre_count"] == 0
    assert s_mixed.loc[0, "verifier_standalone_paperless_dre_count"] == 1

    # Fail closed if verifier_has_standalone_paperless_dre is absent (even with union column).
    with pytest.raises(ValueError, match="verifier_has_standalone_paperless_dre"):
        audit_paperless_dre(joined.drop(columns=["verifier_has_standalone_paperless_dre"]))
    with pytest.raises(ValueError, match="verifier_has_standalone_paperless_dre"):
        audit_paperless_dre(
            pd.DataFrame({"Year": [], "State_Abbr": [], "verifier_has_paperless_dre": []})
        )

    # Jurisdiction with BOTH standalone and hybrid DRE is standalone, NOT hybrid_only.
    both_df = pd.DataFrame(
        {
            "Year": [2024],
            "State_Abbr": ["XX"],
            "drenovvpat_use": [1],
            "verifier_has_paperless_dre": [True],
            "verifier_has_standalone_paperless_dre": [True],
            "verifier_has_hybrid_paperless_dre": [True],
        }
    )
    j_both, s_both = audit_paperless_dre(both_df)
    assert j_both.loc[0, "dre_agreement_status"] == "agree_paperless_dre"
    assert bool(j_both.loc[0, "hybrid_only_paperless_dre"]) is False
    assert s_both.loc[0, "verifier_standalone_paperless_dre_count"] == 1
    assert s_both.loc[0, "verifier_hybrid_paperless_dre_count"] == 0


def test_join_verifier_nh_ward_to_city_fallback_and_null_fips_guard(tmp_path: Path) -> None:
    """NH wards (01-09 & 10-12) fall back to parent NH city; null verifier FIPS fails closed."""
    nh_machines = [
        [
            "3300140180",
            "New Hampshire",
            "City of Laconia (Belknap County)",
            "Hand-Fed Optical Scanner",
            "LHS Associates",
            "AccuVote-OS",
            "2010",
            "N/A",
            "N/A",
            "Yes",
            "No",
            "No",
            "No",
            "No",
            "",
        ],
        [
            "3301145140",
            "New Hampshire",
            "City of Manchester (Hillsborough County)",
            "Hand-Fed Optical Scanner",
            "ES&S",
            "DS200",
            "2020",
            "N/A",
            "N/A",
            "Yes",
            "No",
            "No",
            "No",
            "No",
            "",
        ],
        [
            "3301314200",
            "New Hampshire",
            "City of Concord (Merrimack County)",
            "Hand-Fed Optical Scanner",
            "Dominion",
            "ImageCast Precinct",
            "2020",
            "N/A",
            "N/A",
            "Yes",
            "No",
            "No",
            "No",
            "No",
            "",
        ],
    ]
    nh_juris = [
        [
            "3300140180",
            "New Hampshire",
            "City of Laconia (Belknap County)",
            "11000",
            "6",
            "Assigned Polling Place",
            "No",
            "Hand marked paper ballots",
            "Optical Scan",
        ],
        [
            "3301145140",
            "New Hampshire",
            "City of Manchester (Hillsborough County)",
            "70000",
            "12",
            "Assigned Polling Place",
            "No",
            "Hand marked paper ballots",
            "Optical Scan",
        ],
        [
            "3301314200",
            "New Hampshire",
            "City of Concord (Merrimack County)",
            "30000",
            "10",
            "Assigned Polling Place",
            "No",
            "Hand marked paper ballots",
            "Optical Scan",
        ],
    ]
    zip_path = tmp_path / "nh_verifier.zip"
    zip_path.write_bytes(
        _make_verifier_zip_bytes(machine_rows=nh_machines, jurisdiction_rows=nh_juris)
    )
    vv = clean_verifier_zip(zip_path, year=2024)

    eavs_nh = pd.DataFrame(
        {
            "Year": [2024] * 7,
            "State_Abbr": ["NH", "NH", "NH", "NH", "NH", "NH", "VT"],
            "FIPSCode": [
                "3300140181",  # Laconia Ward 1 -> 3300140180
                "3300140186",  # Laconia Ward 6 without ward suffix -> 3300140180 via [:-1]+"0"
                "3301145150",  # Manchester Ward 10 -> 3301145140
                "3301145152",  # Manchester Ward 12 -> 3301145140
                "3301314210",  # Concord Ward 10 -> 3301314200
                "3300708420",  # Unincorporated Cambridge 00 -> unmatched
                "5000140181",  # Non-NH trailing 1 -> must NOT use NH fallback
            ],
            "Jurisdiction_Name": [
                "LACONIA 01",
                "LACONIA",
                "MANCHESTER 10",
                "MANCHESTER 12",
                "CONCORD 10",
                "CAMBRIDGE 00",
                "FAKE VT WARD 01",
            ],
            "turnout_tot": [2075, 1933, 4278, 4562, 3114, 5, 100],
        }
    )
    joined = join_verifier_to_eavs(vv, eavs_nh, year=2024).set_index("Jurisdiction_Name")

    assert joined.loc["LACONIA 01", "fips_10_digit"] == "3300140180"
    assert joined.loc["LACONIA 01", "verifier_join_method"] == "nh_ward_to_city_fallback"
    assert joined.loc["LACONIA 01", "verifier_primary_manufacturer"] == "LHS Associates"
    assert joined.loc["LACONIA", "fips_10_digit"] == "3300140180"
    assert joined.loc["LACONIA", "verifier_join_method"] == "nh_ward_to_city_fallback"
    assert joined.loc["MANCHESTER 10", "fips_10_digit"] == "3301145140"
    assert joined.loc["MANCHESTER 10", "verifier_join_method"] == "nh_ward_to_city_fallback"
    assert joined.loc["MANCHESTER 10", "verifier_primary_manufacturer"] == "ES&S"
    assert joined.loc["MANCHESTER 12", "fips_10_digit"] == "3301145140"
    assert joined.loc["CONCORD 10", "fips_10_digit"] == "3301314200"
    assert joined.loc["CONCORD 10", "verifier_primary_manufacturer"] == "Dominion"
    assert joined.loc["CAMBRIDGE 00", "verifier_join_method"] == "unmatched"
    assert pd.isna(joined.loc["CAMBRIDGE 00", "fips_10_digit"])
    assert joined.loc["FAKE VT WARD 01", "verifier_join_method"] == "unmatched"

    # Null fips_10_digit in verifier_df must fail closed before merge.
    vv_with_null = vv.copy()
    vv_with_null.loc[vv_with_null.index[0], "fips_10_digit"] = pd.NA
    with pytest.raises(ValueError, match="null fips_10_digit"):
        join_verifier_to_eavs(vv_with_null, eavs_nh, year=2024)


def test_audit_cli_writes_year_scoped_dre_audit_parquets_atomically(tmp_path: Path) -> None:
    """verified_voting.audit.main() writes year-scoped DRE audit Parquets atomically."""
    zip_path = tmp_path / "verifier_2024.zip"
    zip_path.write_bytes(_make_verifier_zip_bytes())
    vv_path = tmp_path / "verified_voting_2024.parquet"
    clean_verifier_zip(zip_path, year=2024, out_path=vv_path)

    ts_df = pd.DataFrame(
        {
            "eavs_row_id": [
                "2024|LA|2200100000|ACADIA PARISH|1",
                "2024|OK|4000100000|ADAIR COUNTY|1",
                "2024|TX|4800100000|ANDERSON COUNTY|1",
            ],
            "Year": [2024, 2024, 2024],
            "State_Abbr": ["LA", "OK", "TX"],
            "FIPSCode": ["2200100000", "4000100000", "4800100000"],
            "Jurisdiction_Name": ["ACADIA PARISH", "ADAIR COUNTY", "ANDERSON COUNTY"],
            "drenovvpat_use": [1, 0, 0],
        }
    )
    ts_path = tmp_path / "timeseries.parquet"
    ts_df.to_parquet(ts_path, index=False)

    out_dir = tmp_path / "enriched"
    audit_main(
        [
            "--year",
            "2024",
            "--verifier-parquet",
            str(vv_path),
            "--timeseries-parquet",
            str(ts_path),
            "--out-dir",
            str(out_dir),
        ]
    )

    j_path, s_path = dre_audit_paths(2024, out_dir=out_dir)
    assert j_path == out_dir / "verified_voting_dre_audit_2024_jurisdiction.parquet"
    assert s_path == out_dir / "verified_voting_dre_audit_2024_state.parquet"
    assert j_path.exists() and s_path.exists()
    assert not list(out_dir.glob("*.tmp"))

    for p in (j_path, s_path):
        pf = pq.ParquetFile(p)
        assert pf.metadata.num_row_groups == 1
        assert pf.metadata.row_group(0).column(0).compression == "ZSTD"

    j_df = pd.read_parquet(j_path).set_index("Jurisdiction_Name")
    s_df = pd.read_parquet(s_path).set_index("State_Abbr")
    assert j_df.loc["ACADIA PARISH", "dre_agreement_status"] == "agree_paperless_dre"
    assert j_df.loc["ADAIR COUNTY", "dre_agreement_status"] == "agree_no_paperless_dre"
    assert bool(j_df.loc["ADAIR COUNTY", "hybrid_only_paperless_dre"]) is True
    assert j_df.loc["ANDERSON COUNTY", "dre_agreement_status"] == "verifier_only_paperless_dre"
    assert int(s_df.loc["LA", "agree_paperless_dre"]) == 1
    assert int(s_df.loc["OK", "verifier_hybrid_paperless_dre_count"]) == 1
    assert int(s_df.loc["TX", "discrepancy_count"]) == 1


def test_config_paths_no_import_cycle_and_cli_zero_warnings(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    # Standardized paths & cleaned-up config surface.
    assert vv_config.RAW_DATA_DIR == RAW_DATA_DIR
    assert vv_config.CLEANED_DATA_DIR == CLEANED_DATA_DIR
    assert vv_config.EXTERNAL_DATA_DIR == EXTERNAL_DATA_DIR
    assert vv_config.ENRICHED_DATA_DIR == ENRICHED_DATA_DIR
    assert vv_config.VV_CLEANED_DIR == EXTERNAL_DATA_DIR / "verified_voting"
    assert verifier_parquet_path(2024) == (
        EXTERNAL_DATA_DIR / "verified_voting" / "verified_voting_2024.parquet"
    )
    assert dre_audit_paths(2024) == (
        ENRICHED_DATA_DIR / "verified_voting_dre_audit_2024_jurisdiction.parquet",
        ENRICHED_DATA_DIR / "verified_voting_dre_audit_2024_state.parquet",
    )
    for removed in ("PARQUET_KWARGS", "PROJ_ROOT", "DATA_DIR"):
        assert not hasattr(vv_config, removed)

    # R2-4: clean.py no longer imports audit.py (zero import cycle).
    assert not hasattr(vv_clean_mod, "audit_paperless_dre")
    assert not hasattr(vv_clean_mod, "DRE_AGREEMENT_STATUSES")
    # R4 B1: verified_voting/__init__.py is docstring-only (no unused lazy-export facade).
    import verified_voting as vv_pkg

    assert not hasattr(vv_pkg, "_LAZY_EXPORTS")
    assert not hasattr(vv_pkg, "__getattr__")

    dl_calls: list[tuple[int, Path | None, bool, bool]] = []

    def fake_download(
        year: int = 2024,
        *,
        raw_dir: Path | None = None,
        refresh: bool = False,
        offline: bool = False,
    ) -> Path:
        dl_calls.append((year, raw_dir, refresh, offline))
        return tmp_path / "verifier_2024.zip"

    monkeypatch.setattr("verified_voting.download.download_verifier_snapshot", fake_download)
    download_main(["--year", "2024", "--raw-dir", str(tmp_path), "--refresh"])
    download_main(["--year", "2024", "--raw-dir", str(tmp_path), "--skip-downloads"])
    assert dl_calls == [
        (2024, tmp_path, True, False),
        (2024, tmp_path, False, True),
    ]

    # --strict-zip-sha256 has been removed.
    with pytest.raises(SystemExit) as exc_info:
        download_main(["--strict-zip-sha256"])
    assert exc_info.value.code != 0

    clean_calls: list[tuple[Path, int, Path]] = []

    def fake_clean(zip_path: Path, *, year: int = 2024, out_path: Path | None = None) -> None:
        assert out_path is not None
        clean_calls.append((zip_path, year, out_path))

    monkeypatch.setattr("verified_voting.clean.clean_verifier_zip", fake_clean)
    zpath = tmp_path / "in.zip"
    opath = tmp_path / "out.parquet"
    clean_main(["--year", "2024", "--zip-path", str(zpath), "--out-path", str(opath)])
    assert clean_calls == [(zpath, 2024, opath)]

    for mod in ("verified_voting.download", "verified_voting.clean", "verified_voting.audit"):
        res = subprocess.run(
            [sys.executable, "-W", "error", "-m", mod, "--help"],
            capture_output=True,
            text=True,
            check=False,
        )
        assert res.returncode == 0, f"{mod} --help failed: {res.stderr}"
        assert res.stderr == ""


@pytest.mark.network
def test_live_verifier_2024_download_and_real_eavs_audit(tmp_path: Path) -> None:
    """Opt-in network test: download live 2024 Verifier ZIP and audit against real EAVS."""
    zip_path = download_verifier_snapshot(year=2024, raw_dir=tmp_path / "raw")
    assert zip_path.exists()
    assert zip_path.stat().st_size > 200_000
    rpath = receipt_path_for(zip_path)
    assert rpath.is_file()
    receipt = json.loads(rpath.read_text(encoding="utf-8"))
    assert receipt["year"] == 2024
    assert receipt["size_bytes"] == zip_path.stat().st_size

    out_pq = tmp_path / "verified_voting_2024.parquet"
    vv = clean_verifier_zip(zip_path, year=2024, out_path=out_pq)
    assert len(vv) >= 6300
    assert vv["fips_10_digit"].is_unique
    assert out_pq.exists()

    # Verify standalone (LA 64, TX 17) vs hybrid (OK 77 Hart eScan A/T) split.
    assert vv[vv["verifier_has_paperless_dre"]].groupby("State_Abbr").size().to_dict() == {
        "LA": 64,
        "OK": 77,
        "TX": 17,
    }
    assert vv[vv["verifier_has_standalone_paperless_dre"]].groupby(
        "State_Abbr"
    ).size().to_dict() == {"LA": 64, "TX": 17}
    assert vv[vv["verifier_has_hybrid_paperless_dre"]].groupby("State_Abbr").size().to_dict() == {
        "OK": 77
    }

    env_ts = os.environ.get("EAVS_TIMESERIES_PATH")
    ts_path = Path(env_ts) if env_ts else CLEANED_DATA_DIR / "timeseries.parquet"
    if not ts_path.exists():
        pytest.skip(f"Local timeseries.parquet not found at {ts_path}; skipping EAVS join checks.")

    ts = pd.read_parquet(ts_path)
    joined = join_verifier_to_eavs(vv, ts, year=2024)

    # 50-state+DC turnout match exceeds 99.99% with Nantucket MA + 7 WI villages recovered!
    sub50 = joined[~joined["State_Abbr"].isin(TERRITORY_ABBRS)]
    turnout_50 = pd.to_numeric(sub50["turnout_tot"], errors="coerce").where(lambda s: s > 0)
    matched_50 = sub50["verifier_matched"].fillna(False)
    national_50_share = float(turnout_50[matched_50].sum() / turnout_50.sum())
    assert national_50_share >= 0.9999, (
        f"50-state+DC turnout join < 99.99%: {national_50_share:.6%}"
    )

    nantucket = joined[(joined["State_Abbr"] == "MA") & (joined["FIPSCode"] == "2501943790")].iloc[
        0
    ]
    assert nantucket["fips_10_digit"] == "2501900000"
    assert nantucket["verifier_join_method"] == "ma_consolidated_county_alias"

    wi_fb = joined[joined["verifier_join_method"] == "wi_county_muni_name_fallback"]
    assert len(wi_fb) == 7

    j_audit, s_summary = audit_paperless_dre(joined)
    by_st = s_summary.set_index("State_Abbr")
    assert int(by_st.loc["LA", "agree_paperless_dre"]) == 64
    assert int(by_st.loc["LA", "discrepancy_count"]) == 0
    assert int(by_st.loc["OK", "agree_no_paperless_dre"]) == 77
    assert int(by_st.loc["OK", "verifier_hybrid_paperless_dre_count"]) == 77
    assert int(by_st.loc["OK", "discrepancy_count"]) == 0
    assert int(by_st.loc["TX", "agree_paperless_dre"]) == 13
    assert int(by_st.loc["TX", "verifier_standalone_paperless_dre_count"]) == 17
    assert len(j_audit) == len(joined)

    # Verify NH ward-to-city fallback recovers all 73 NH city wards (>99.9% NH turnout).
    nh_joined = joined[joined["State_Abbr"] == "NH"]
    nh_ward_rows = nh_joined[nh_joined["verifier_join_method"] == "nh_ward_to_city_fallback"]
    assert len(nh_ward_rows) == 73
    nh_turnout = pd.to_numeric(nh_joined["turnout_tot"], errors="coerce").where(lambda s: s > 0)
    nh_matched_share = float(
        nh_turnout[nh_joined["verifier_matched"].fillna(False)].sum() / nh_turnout.sum()
    )
    assert nh_matched_share >= 0.999
