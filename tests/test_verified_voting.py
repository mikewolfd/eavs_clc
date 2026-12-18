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

from eavs.config import CLEANED_DATA_DIR
from eavs.download import DEFAULT_USER_AGENT
from verified_voting.audit import (
    DRE_AUDIT_JURISDICTION_FILENAME,
    DRE_AUDIT_STATE_FILENAME,
)
from verified_voting.audit import (
    main as audit_main,
)
from verified_voting.clean import (
    DRE_AGREEMENT_STATUSES,
    VERIFIER_JURISDICTIONS_MEMBER,
    VERIFIER_MACHINES_MEMBER,
    audit_paperless_dre,
    clean_verifier_zip,
    join_verifier_to_eavs,
    normalize_verifier_fips10,
)
from verified_voting.clean import (
    main as clean_main,
)
from verified_voting.download import (
    MANIFEST_PATH,
    compute_csv_body_sha256,
    download_verifier_snapshot,
    load_manifest,
    validate_verifier_url,
    verify_verifier_zip_members,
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
            # MA Nantucket (2501900000): "Town and County of Nantucket" hits Step 5 NE fallback.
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

    machines_bytes = _encode_csv(MACHINES_HEADER, machine_rows)
    juris_bytes = _encode_csv(JURISDICTIONS_HEADER, jurisdiction_rows)

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for name, data in (
            (VERIFIER_MACHINES_MEMBER, machines_bytes),
            (VERIFIER_JURISDICTIONS_MEMBER, juris_bytes),
        ):
            info = zipfile.ZipInfo(filename=name, date_time=zip_date_time)
            zf.writestr(info, data)
    return buf.getvalue()


def test_pinned_manifest_uses_historical_bulk_csv_and_blocks_info_only() -> None:
    manifest = load_manifest(MANIFEST_PATH)
    assert manifest["dataset"] == "verified_voting_verifier"
    assert "info_only" not in manifest["url_template"].lower()

    snap_2024 = manifest["snapshots"]["2024"]
    expected_url = (
        "https://verifiedvoting.org/wp-content/themes/dt-the7-child/"
        "verifier/api/api_sandbox.php?advanced&year=2024&download=csv"
    )
    assert snap_2024["url"] == expected_url
    assert snap_2024["size_bytes"] == 285861
    assert (
        snap_2024["sha256sum"] == "ad5f772239b60866430deba262add4697a445a1867451d20d0c14db6c6da1142"
    )
    assert set(snap_2024["member_body_sha256"].keys()) == {
        VERIFIER_MACHINES_MEMBER,
        VERIFIER_JURISDICTIONS_MEMBER,
    }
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


def test_download_verifier_snapshot_mock_transport_and_cache_reuse(tmp_path: Path) -> None:
    zip_bytes = _make_verifier_zip_bytes()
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
                        "size_bytes": len(zip_bytes),
                        "sha256sum": _sha256(zip_bytes),
                    }
                },
            }
        ),
        encoding="utf-8",
    )

    seen_requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_requests.append(request)
        return httpx.Response(200, content=zip_bytes)

    transport = httpx.MockTransport(handler)
    dest = download_verifier_snapshot(
        year=2024,
        raw_dir=tmp_path / "raw",
        manifest_path=manifest,
        transport=transport,
    )
    assert dest == tmp_path / "raw" / "2024" / "verifier_2024.zip"
    assert dest.read_bytes() == zip_bytes
    assert len(seen_requests) == 1
    assert seen_requests[0].headers["user-agent"] == DEFAULT_USER_AGENT
    assert not list((tmp_path / "raw").rglob("*.tmp"))

    # Second call reuses verified cached ZIP with zero HTTP calls.
    seen_requests.clear()
    dest_cached = download_verifier_snapshot(
        year=2024,
        raw_dir=tmp_path / "raw",
        manifest_path=manifest,
        transport=transport,
    )
    assert dest_cached == dest
    assert seen_requests == []


def test_download_verifier_snapshot_sha256_mismatch_and_info_only_fail_closed(
    tmp_path: Path,
) -> None:
    zip_bytes = _make_verifier_zip_bytes()
    url = "https://example.test/api_sandbox.php?advanced&year=2024&download=csv"
    manifest = tmp_path / "manifest.json"
    manifest.write_text(
        json.dumps(
            {
                "dataset": "verified_voting_verifier",
                "snapshots": {
                    "2024": {
                        "year": 2024,
                        "url": url,
                        "sha256sum": _sha256(zip_bytes),
                    }
                },
            }
        ),
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="Checksum mismatch"):
        download_verifier_snapshot(
            year=2024,
            raw_dir=tmp_path / "raw_bad",
            manifest_path=manifest,
            transport=httpx.MockTransport(lambda _: httpx.Response(200, content=b"<html>err")),
        )
    assert not (tmp_path / "raw_bad" / "2024" / "verifier_2024.zip").exists()
    assert not list((tmp_path / "raw_bad").rglob("*.tmp"))

    with pytest.raises(httpx.HTTPStatusError):
        download_verifier_snapshot(
            year=2024,
            raw_dir=tmp_path / "raw_500",
            manifest_path=manifest,
            transport=httpx.MockTransport(lambda _: httpx.Response(500)),
        )

    dest = tmp_path / "raw_corrupt" / "2024" / "verifier_2024.zip"
    dest.parent.mkdir(parents=True)
    dest.write_bytes(b"corrupted-local-cache")
    with pytest.raises(ValueError, match="Existing file checksum mismatch"):
        download_verifier_snapshot(
            year=2024,
            raw_dir=tmp_path / "raw_corrupt",
            manifest_path=manifest,
            transport=httpx.MockTransport(lambda _: httpx.Response(500)),
        )

    bad_manifest = tmp_path / "bad_manifest.json"
    bad_manifest.write_text(
        json.dumps(
            {
                "dataset": "verified_voting_verifier",
                "snapshots": {
                    "2024": {
                        "year": 2024,
                        "url": "https://example.test/api_sandbox.php?info_only=1&year=2024",
                        "sha256sum": _sha256(zip_bytes),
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
        return httpx.Response(200, content=zip_bytes)

    with pytest.raises(ValueError, match="forbidden 'info_only'"):
        download_verifier_snapshot(
            year=2024,
            raw_dir=tmp_path / "raw_blocked",
            manifest_path=bad_manifest,
            transport=httpx.MockTransport(should_not_call),
        )
    assert not called


def test_download_dynamic_zip_fallback_pins_corrupt_zip_and_tmp_cleanup(
    tmp_path: Path,
) -> None:
    """Dynamic-timestamp fallback requires both CSV pins, handles corrupt ZIPs & BaseException."""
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

    manifest = tmp_path / "manifest.json"
    manifest.write_text(
        json.dumps(
            {
                "dataset": "verified_voting_verifier",
                "snapshots": {
                    "2024": {
                        "year": 2024,
                        "url": "https://example.test/api_sandbox.php?advanced&year=2024&download=csv",
                        "sha256sum": _sha256(pinned_zip),
                        "member_body_sha256": {
                            VERIFIER_MACHINES_MEMBER: machines_body_sha,
                            VERIFIER_JURISDICTIONS_MEMBER: juris_body_sha,
                        },
                    }
                },
            }
        ),
        encoding="utf-8",
    )

    calls = 0

    def fresh_handler(_: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, content=fresh_zip)

    dest = download_verifier_snapshot(
        year=2024,
        raw_dir=tmp_path / "raw_live_sim",
        manifest_path=manifest,
        transport=httpx.MockTransport(fresh_handler),
    )
    assert dest.exists() and calls == 1

    # Second run reuses cached file with 0 HTTP requests.
    download_verifier_snapshot(
        year=2024,
        raw_dir=tmp_path / "raw_live_sim",
        manifest_path=manifest,
        transport=httpx.MockTransport(fresh_handler),
    )
    assert calls == 1

    # strict_zip_sha256=True enforces exact outer ZIP byte match.
    with pytest.raises(ValueError, match="Checksum mismatch"):
        download_verifier_snapshot(
            year=2024,
            raw_dir=tmp_path / "raw_strict",
            manifest_path=manifest,
            transport=httpx.MockTransport(lambda _: httpx.Response(200, content=fresh_zip)),
            strict_zip_sha256=True,
        )

    # Wrong snapshot year in line 0 fails closed even with identical CSV bodies.
    wrong_year_zip = _make_verifier_zip_bytes(banner_year=2026)
    with pytest.raises(ValueError, match="Snapshot header year mismatch"):
        download_verifier_snapshot(
            year=2024,
            raw_dir=tmp_path / "raw_wrong_year",
            manifest_path=manifest,
            transport=httpx.MockTransport(lambda _: httpx.Response(200, content=wrong_year_zip)),
        )

    # Tampered CSV row fails closed on inner body SHA-256 mismatch.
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
        )

    # P2-1: missing one of the two required CSV pins fails closed.
    with pytest.raises(ValueError, match="must pin both required CSV members"):
        verify_verifier_zip_members(
            dest,
            year=2024,
            expected_member_body_sha256={VERIFIER_MACHINES_MEMBER: machines_body_sha},
        )

    # P2-1: corrupted ZIP data raises ValueError with delete-and-rerun hint.
    corrupt_zip = tmp_path / "corrupt_crc.zip"
    mutated = bytearray(fresh_zip)
    mutated[len(mutated) // 2] ^= 0xFF  # Corrupt compressed payload triggering CRC/zlib error.
    corrupt_zip.write_bytes(bytes(mutated))
    with pytest.raises(ValueError, match="delete the file and re-run to re-download"):
        verify_verifier_zip_members(
            corrupt_zip,
            year=2024,
            expected_member_body_sha256={
                VERIFIER_MACHINES_MEMBER: machines_body_sha,
                VERIFIER_JURISDICTIONS_MEMBER: juris_body_sha,
            },
        )

    # P2-1: BaseException mid-stream cleans up .tmp on _download_with_member_fallback.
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


def test_clean_verifier_zip_standalone_vs_hybrid_dre_and_parquet(
    tmp_path: Path,
) -> None:
    zip_path = tmp_path / "verifier_2024.zip"
    zip_path.write_bytes(_make_verifier_zip_bytes(trailing_comma=True))
    out_pq = tmp_path / "cleaned" / "verified_voting_2024.parquet"

    df = clean_verifier_zip(zip_path, year=2024, out_path=out_pq)
    assert len(df) == 12
    assert df["fips_10_digit"].dtype == pd.ArrowDtype(pa.string())
    assert df["fips_10_digit"].is_unique
    # P1-4: redundant aliases are NOT emitted.
    assert "has_paperless_dre_verifier" not in df.columns
    assert "primary_vendor" not in df.columns

    by_fips = df.set_index("fips_10_digit")

    # Zero column shift: 9-digit CT FIPS normalized cleanly to 10 digits; Unknown VVPAT gap.
    assert by_fips.loc["0900108070", "State_Abbr"] == "CT"
    assert bool(by_fips.loc["0900108070", "verifier_has_paperless_dre"]) is False
    assert bool(by_fips.loc["0900108070", "has_vvpat_gap"]) is True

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

    # Shifted / non-numeric FIPS code guard + P2-2 length & '00' prefix guards.
    for bad_fips, match in (
        ("Alabama", "Non-numeric FIPS code"),
        ("48001", "Expected 9- or 10-digit"),
        ("0012345678", "Invalid state FIPS prefix '00'"),
    ):
        with pytest.raises(ValueError, match=match):
            normalize_verifier_fips10(pd.Series([bad_fips]))

    # P2-2: empty verifier-machines.csv cleans without KeyError or FutureWarning.
    empty_machines = tmp_path / "empty_machines.zip"
    empty_machines.write_bytes(_make_verifier_zip_bytes(machine_rows=[]))
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", FutureWarning)
        df_empty = clean_verifier_zip(empty_machines, year=2024)
    assert len(df_empty) == 12
    assert (df_empty["verifier_machine_rows"] == 0).all()
    assert (~df_empty["verifier_has_paperless_dre"]).all()
    assert (~df_empty["verifier_has_standalone_paperless_dre"]).all()
    assert (~df_empty["verifier_has_hybrid_paperless_dre"]).all()
    assert not [w for w in caught if issubclass(w.category, FutureWarning)]


def test_join_verifier_to_eavs_exact_wi_mcd_municipal_board_guard_and_ne(
    tmp_path: Path,
) -> None:
    zip_path = tmp_path / "verifier_2024.zip"
    zip_path.write_bytes(_make_verifier_zip_bytes())
    vv = clean_verifier_zip(zip_path, year=2024)

    ts_df = pd.DataFrame(
        {
            "Year": [2024] * 9 + [2022],
            "State_Abbr": ["LA", "TX", "WI", "WI", "IL", "IL", "CT", "MA", "DC", "LA"],
            "FIPSCode": [
                "2200100000",  # exact 10-digit
                "48001",  # legacy 5-digit county fallback
                "00275",  # WI 5-digit MCD match -> 5500100275
                "99999",  # unmatched WI village
                "17185",  # legacy 5-digit Danville City -> 1718563000
                "17185",  # legacy 5-digit Wabash County -> 1718500000
                "09001",  # legacy 5-digit CT town -> 0900108070 (Step 5)
                "25019",  # legacy 5-digit MA Nantucket -> 2501900000 (Step 5, skips Step 4)
                "1100100000",  # DC 10-digit alias -> 1100000000
                "2200100000",  # 2022 excluded when year=2024
            ],
            "Jurisdiction_Name": [
                "ACADIA PARISH",
                "ANDERSON COUNTY",
                "CITY OF ADAMS - ADAMS COUNTY",
                "VILLAGE OF RIB MOUNTAIN - MARATHON COUNTY",
                "DANVILLE CITY",
                "WABASH COUNTY",
                "BRIDGEPORT TOWN",
                "NANTUCKET TOWN",
                "DISTRICT OF COLUMBIA",
                "ACADIA PARISH",
            ],
            "turnout_tot": [25000, 22000, 900, 100, 11000, 5000, 40000, 7174, 320000, 20000],
        }
    )

    # P2-2: works even when State_Abbr is absent from verifier_df.
    joined = join_verifier_to_eavs(vv.drop(columns=["State_Abbr"]), ts_df, year=2024)
    assert len(joined) == 9
    by_name = joined.set_index("Jurisdiction_Name")

    assert by_name.loc["ACADIA PARISH", "verifier_join_method"] == "exact_10_digit"
    assert by_name.loc["ANDERSON COUNTY", "verifier_join_method"] == "legacy_county_5_digit"
    assert by_name.loc["CITY OF ADAMS - ADAMS COUNTY", "fips_10_digit"] == "5500100275"
    assert by_name.loc["CITY OF ADAMS - ADAMS COUNTY", "verifier_join_method"] == "wi_mcd_5_digit"
    assert by_name.loc["VILLAGE OF RIB MOUNTAIN - MARATHON COUNTY", "verifier_join_method"] == (
        "unmatched"
    )
    assert by_name.loc["DANVILLE CITY", "fips_10_digit"] == "1718563000"
    assert by_name.loc["DANVILLE CITY", "verifier_primary_manufacturer"] == "ES&S"
    assert by_name.loc["WABASH COUNTY", "fips_10_digit"] == "1718500000"
    assert by_name.loc["WABASH COUNTY", "verifier_primary_manufacturer"] == "Dominion"
    assert by_name.loc["BRIDGEPORT TOWN", "verifier_join_method"] == "legacy_ne_town_fallback"
    assert by_name.loc["NANTUCKET TOWN", "fips_10_digit"] == "2501900000"
    assert by_name.loc["NANTUCKET TOWN", "verifier_join_method"] == "legacy_ne_town_fallback"
    assert by_name.loc["DISTRICT OF COLUMBIA", "fips_10_digit"] == "1100000000"

    # P1-3 regression: when Danville City's PLACE FIPS (1718563000) is absent from verifier_df
    # and Wabash County (1718500000) IS present, Danville City MUST stay unmatched (no collision!).
    vv_no_danville = vv[vv["fips_10_digit"] != "1718563000"].copy()
    danville_and_wabash = ts_df[ts_df["Jurisdiction_Name"].isin(["DANVILLE CITY", "WABASH COUNTY"])]
    joined_guard = join_verifier_to_eavs(vv_no_danville, danville_and_wabash, year=2024).set_index(
        "Jurisdiction_Name"
    )
    assert pd.isna(joined_guard.loc["DANVILLE CITY", "fips_10_digit"])
    assert joined_guard.loc["DANVILLE CITY", "verifier_join_method"] == "unmatched"
    assert joined_guard.loc["WABASH COUNTY", "fips_10_digit"] == "1718500000"

    # P2-2 regression: an unmatched legacy 5-digit MA town in county 25019 does NOT hit Step 4.
    ne_other = pd.DataFrame(
        {
            "Year": [2024],
            "State_Abbr": ["MA"],
            "FIPSCode": ["25019"],
            "Jurisdiction_Name": ["NONEXISTENT VILLAGE"],
        }
    )
    ne_joined = join_verifier_to_eavs(vv, ne_other, year=2024)
    assert ne_joined.loc[0, "verifier_join_method"] == "unmatched"
    assert pd.isna(ne_joined.loc[0, "fips_10_digit"])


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
                "4000100000",  # OK Adair: verifier_only_paperless_dre (hybrid eScan A/T)
                "4105100000",  # OR Multnomah: EAVS=-99 -> eavs_missing
                "00275",  # WI City of Adams: EAVS=NA -> eavs_missing
                "99999",  # WI unmatched village -> verifier_unmatched
            ],
            "Jurisdiction_Name": [
                "ACADIA PARISH",
                "ANDREWS COUNTY",
                "ANDERSON COUNTY",
                "HALL COUNTY",
                "ADAIR COUNTY",
                "MULTNOMAH COUNTY",
                "CITY OF ADAMS - ADAMS COUNTY",
                "VILLAGE OF RIB MOUNTAIN - MARATHON COUNTY",
            ],
            "drenovvpat_use": [1, 0, 0, 1, 0, -99, pd.NA, 0],
        }
    )

    joined = join_verifier_to_eavs(vv, eavs_df, year=2024)
    j_audit, s_summary = audit_paperless_dre(joined)

    assert set(j_audit["dre_agreement_status"].tolist()) == set(DRE_AGREEMENT_STATUSES)
    by_j = j_audit.set_index("Jurisdiction_Name")
    # OK Adair County (Hart eScan A/T hybrid) agrees on standalone DREs and is flagged hybrid-only.
    assert by_j.loc["ADAIR COUNTY", "dre_agreement_status"] == "agree_no_paperless_dre"
    assert bool(by_j.loc["ADAIR COUNTY", "hybrid_only_paperless_dre"]) is True
    assert bool(by_j.loc["ADAIR COUNTY", "verifier_has_hybrid_paperless_dre"]) is True
    assert bool(by_j.loc["ADAIR COUNTY", "verifier_has_standalone_paperless_dre"]) is False
    assert bool(by_j.loc["ACADIA PARISH", "verifier_has_standalone_paperless_dre"]) is True
    assert bool(by_j.loc["ACADIA PARISH", "hybrid_only_paperless_dre"]) is False
    assert bool(by_j.loc["ANDERSON COUNTY", "hybrid_only_paperless_dre"]) is False
    # Unmatched row treats missing verifier booleans safely as False for hybrid_only_paperless_dre.
    assert (
        bool(by_j.loc["VILLAGE OF RIB MOUNTAIN - MARATHON COUNTY", "hybrid_only_paperless_dre"])
        is False
    )

    s_by_state = s_summary.set_index("State_Abbr")
    assert s_by_state.loc["LA", "agree_paperless_dre"] == 1
    assert s_by_state.loc["LA", "verifier_standalone_paperless_dre_count"] == 1
    assert s_by_state.loc["LA", "verifier_hybrid_paperless_dre_count"] == 0
    assert float(s_by_state.loc["LA", "eavs_positive_agreement_rate"]) == pytest.approx(1.0)
    assert s_by_state.loc["OK", "agree_no_paperless_dre"] == 1
    assert s_by_state.loc["OK", "verifier_standalone_paperless_dre_count"] == 0
    assert s_by_state.loc["OK", "verifier_hybrid_paperless_dre_count"] == 1
    assert s_by_state.loc["OK", "discrepancy_count"] == 0
    assert float(s_by_state.loc["OK", "overall_agreement_rate"]) == pytest.approx(1.0)
    assert s_by_state.loc["TX", "verifier_standalone_paperless_dre_count"] == 1
    assert s_by_state.loc["TX", "verifier_hybrid_paperless_dre_count"] == 0
    assert s_by_state.loc["TX", "discrepancy_count"] == 2
    assert float(s_by_state.loc["TX", "overall_agreement_rate"]) == pytest.approx(1 / 3)
    assert s_by_state.loc["OR", "eavs_missing"] == 1
    assert pd.isna(s_by_state.loc["OR", "overall_agreement_rate"])
    assert s_by_state.loc["WI", "verifier_unmatched"] == 1

    # Missing drenovvpat_use column -> matched become eavs_missing, hybrid count preserved.
    j_no_col, s_no_col = audit_paperless_dre(joined.drop(columns=["drenovvpat_use"]))
    assert j_no_col["dre_agreement_status"].value_counts().to_dict() == {
        "eavs_missing": 7,
        "verifier_unmatched": 1,
    }
    assert s_no_col.set_index("State_Abbr").loc["OK", "verifier_hybrid_paperless_dre_count"] == 1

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

    # R1-3 WARNING #8: null fips_10_digit in verifier_df must fail closed before merge
    # (preventing pandas NA == NA from stamping verifier rows onto unmatched EAVS rows).
    vv_with_null = vv.copy()
    vv_with_null.loc[vv_with_null.index[0], "fips_10_digit"] = pd.NA
    with pytest.raises(ValueError, match="null fips_10_digit"):
        join_verifier_to_eavs(vv_with_null, eavs_nh, year=2024)


def test_audit_cli_writes_dre_audit_parquets_atomically(tmp_path: Path) -> None:
    """verified_voting.audit.main() joins Verifier to EAVS and writes both audit parquets."""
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

    j_path = out_dir / DRE_AUDIT_JURISDICTION_FILENAME
    s_path = out_dir / DRE_AUDIT_STATE_FILENAME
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


def test_cli_entrypoints_delegate_cleanly_and_emit_zero_warnings(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    dl_calls: list[tuple[int, Path | None, bool]] = []

    def fake_download(
        year: int = 2024,
        *,
        raw_dir: Path | None = None,
        strict_zip_sha256: bool = False,
    ) -> Path:
        dl_calls.append((year, raw_dir, strict_zip_sha256))
        return tmp_path / "verifier_2024.zip"

    monkeypatch.setattr("verified_voting.download.download_verifier_snapshot", fake_download)
    download_main(["--year", "2024", "--raw-dir", str(tmp_path), "--strict-zip-sha256"])
    assert dl_calls == [(2024, tmp_path, True)]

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


@pytest.mark.network
def test_live_verifier_2024_download_and_real_eavs_audit(tmp_path: Path) -> None:
    """Opt-in network test: download live 2024 Verifier ZIP and audit against real EAVS."""
    zip_path = download_verifier_snapshot(year=2024, raw_dir=tmp_path / "raw")
    assert zip_path.exists()
    assert zip_path.stat().st_size > 200_000

    out_pq = tmp_path / "verified_voting_2024.parquet"
    vv = clean_verifier_zip(zip_path, year=2024, out_path=out_pq)
    assert len(vv) == 6373
    assert vv["fips_10_digit"].is_unique
    assert out_pq.exists()

    # P1-2: verify standalone (LA 64, TX 17) vs hybrid (OK 77 Hart eScan A/T) split.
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

    turnout_pos = pd.to_numeric(joined["turnout_tot"], errors="coerce").where(lambda s: s > 0)
    matched = joined["verifier_matched"].fillna(False)
    national_turnout_share = float(turnout_pos[matched].sum() / turnout_pos.sum())
    assert national_turnout_share >= 0.99, (
        f"National turnout join < 99%: {national_turnout_share:.4%}"
    )

    sub5 = joined[joined["State_Abbr"].isin(["DE", "PA", "TX", "LA", "WI"])]
    t5 = pd.to_numeric(sub5["turnout_tot"], errors="coerce").where(lambda s: s > 0)
    m5 = sub5["verifier_matched"].fillna(False)
    five_state_turnout_share = float(t5[m5].sum() / t5.sum())
    assert five_state_turnout_share >= 0.99, (
        f"5-state turnout join < 99%: {five_state_turnout_share:.4%}"
    )

    j_audit, s_summary = audit_paperless_dre(joined)
    by_st = s_summary.set_index("State_Abbr")
    assert int(by_st.loc["LA", "agree_paperless_dre"]) == 64
    assert int(by_st.loc["LA", "eavs_paperless_dre_count"]) == 64
    assert int(by_st.loc["LA", "verifier_standalone_paperless_dre_count"]) == 64
    assert int(by_st.loc["LA", "verifier_hybrid_paperless_dre_count"]) == 0
    assert float(by_st.loc["LA", "eavs_positive_agreement_rate"]) == pytest.approx(1.0)
    assert int(by_st.loc["LA", "discrepancy_count"]) == 0

    assert int(by_st.loc["OK", "agree_no_paperless_dre"]) == 77
    assert int(by_st.loc["OK", "verifier_standalone_paperless_dre_count"]) == 0
    assert int(by_st.loc["OK", "verifier_hybrid_paperless_dre_count"]) == 77
    assert int(by_st.loc["OK", "discrepancy_count"]) == 0
    assert float(by_st.loc["OK", "overall_agreement_rate"]) == pytest.approx(1.0)

    assert int(by_st.loc["TX", "agree_paperless_dre"]) == 13
    assert int(by_st.loc["TX", "eavs_paperless_dre_count"]) == 14
    assert int(by_st.loc["TX", "verifier_standalone_paperless_dre_count"]) == 17
    assert int(by_st.loc["TX", "verifier_hybrid_paperless_dre_count"]) == 0
    assert int(by_st.loc["TX", "verifier_only_paperless_dre"]) == 4
    assert int(by_st.loc["TX", "eavs_only_paperless_dre"]) == 1
    assert float(by_st.loc["TX", "eavs_positive_agreement_rate"]) == pytest.approx(13 / 14)
    assert float(by_st.loc["TX", "overall_agreement_rate"]) == pytest.approx(249 / 254)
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
