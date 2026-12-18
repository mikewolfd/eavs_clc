"""Offline mocked tests (+ opt-in network audit) for the Verified Voting Verifier connector."""

from __future__ import annotations

from hashlib import sha256
import io
import json
import os
from pathlib import Path
import warnings
import zipfile

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from verified_voting.clean import (
    DRE_AGREEMENT_STATUSES,
    EQUIPMENT_AUDIT_COLUMNS,
    VERIFIER_JURISDICTIONS_MEMBER,
    VERIFIER_MACHINES_MEMBER,
    audit_paperless_dre,
    audit_vendor_missingness,
    clean_verifier_zip,
    join_verifier_to_eavs,
    normalize_verifier_fips10,
)
from verified_voting.clean import (
    main as clean_main,
)
from verified_voting.download import (
    MANIFEST_PATH,
    build_verifier_url,
    compute_csv_body_sha256,
    download_verifier_snapshot,
    load_manifest,
    validate_verifier_url,
    verify_verifier_zip_members,
)
from verified_voting.download import (
    main as download_main,
)

from eavs.config import CLEANED_DATA_DIR
from eavs.download import DEFAULT_USER_AGENT
from eavs.sentinels import CORE_RATE_COLUMNS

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
    assert snap_2024["size_bytes"] == 285862
    assert (
        snap_2024["sha256sum"] == "0b41b6228b1abf7ab6be97cde7b306c2ad619366551838ca9d00ec85fc619a98"
    )
    assert set(snap_2024["member_body_sha256"].keys()) == {
        VERIFIER_MACHINES_MEMBER,
        VERIFIER_JURISDICTIONS_MEMBER,
    }
    assert build_verifier_url(2024) == expected_url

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


def test_audit_vendor_missingness_row_id_inline_duplicates_and_fail_closed() -> None:
    # 1. External sentinel ledger with unique eavs_row_id disambiguating duplicate 4-tuples.
    joined = pd.DataFrame(
        {
            "eavs_row_id": [
                "2024|TX|4800100000|ANDERSON COUNTY|1",
                "2024|TX|4800300000|ANDREWS COUNTY|1",
                "2024|WI|00275|CITY OF ADAMS|1",
                "2024|WI|00275|CITY OF ADAMS|2",
            ],
            "Year": [2024, 2024, 2024, 2024],
            "State_Abbr": ["TX", "TX", "WI", "WI"],
            "FIPSCode": ["4800100000", "4800300000", "00275", "00275"],
            "Jurisdiction_Name": [
                "ANDERSON COUNTY",
                "ANDREWS COUNTY",
                "CITY OF ADAMS",
                "CITY OF ADAMS",
            ],
            "verifier_manufacturers": [
                "ES&S",
                "Hart InterCivic; KNOWiNK",
                "Dominion; ES&S",
                "Dominion",
            ],
            "verifier_primary_manufacturer": ["ES&S", "Hart InterCivic", "Multiple", "Dominion"],
        }
    )
    sentinels = pd.DataFrame(
        {
            "eavs_row_id": [
                "2024|TX|4800100000|ANDERSON COUNTY|1",
                "2024|TX|4800300000|ANDREWS COUNTY|1",
                "2024|WI|00275|CITY OF ADAMS|1",
                "2024|WI|00275|CITY OF ADAMS|2",
            ],
            "Year": [2024, 2024, 2024, 2024],
            "State_Abbr": ["TX", "TX", "WI", "WI"],
            "FIPSCode": ["4800100000", "4800300000", "00275", "00275"],
            "Jurisdiction_Name": [
                "ANDERSON COUNTY",
                "ANDREWS COUNTY",
                "CITY OF ADAMS",
                "CITY OF ADAMS",
            ],
            "variable": ["mail_rej_tot", "prov_rej", "mail_rej_tot", "prov_rej"],
            "sentinel_code": [-99, -88, -99999, -88],
        }
    )

    by_var, overall = audit_vendor_missingness(
        joined, sentinels, variables=("mail_rej_tot", "prov_rej")
    )
    ov = overall.set_index("manufacturer")
    assert ov.loc["ES&S", "not_available_99_count"] == 2
    assert ov.loc["ES&S", "not_applicable_88_count"] == 0
    assert ov.loc["Dominion", "not_available_99_count"] == 1
    assert ov.loc["Dominion", "not_applicable_88_count"] == 1
    assert ov.loc["Hart InterCivic", "not_applicable_88_count"] == 1
    assert ov.loc["KNOWiNK", "not_applicable_88_count"] == 1
    bv = by_var.set_index(["manufacturer", "variable"])
    assert pd.isna(bv.loc[("Hart InterCivic", "prov_rej"), "not_available_99_of_applicable_rate"])

    # Primary-manufacturer grouping works without explosion.
    _, ov_prim = audit_vendor_missingness(
        joined,
        sentinels,
        variables=("mail_rej_tot", "prov_rej"),
        manufacturer_col="verifier_primary_manufacturer",
    )
    assert set(ov_prim["manufacturer"].tolist()) == {
        "Dominion",
        "ES&S",
        "Hart InterCivic",
        "Multiple",
    }

    # 2. P1-1: duplicate 4-tuple rows with inline -99 / -88 stay distinct by _row_idx.
    dup_inline = pd.DataFrame(
        {
            "Year": [2024, 2024],
            "State_Abbr": ["WI", "WI"],
            "FIPSCode": ["00275", "00275"],
            "Jurisdiction_Name": ["CITY OF ADAMS", "CITY OF ADAMS"],
            "verifier_manufacturers": ["ES&S", "Dominion"],
            "mail_rej_tot": [-99, -88],
            "prov_rej": [10, -99999],
        }
    )
    _, ov_dup = audit_vendor_missingness(
        dup_inline, sentinels_df=None, variables=("mail_rej_tot", "prov_rej")
    )
    ov_dup_idx = ov_dup.set_index("manufacturer")
    assert ov_dup_idx.loc["ES&S", "not_available_99_count"] == 1
    assert ov_dup_idx.loc["ES&S", "not_applicable_88_count"] == 0
    assert ov_dup_idx.loc["Dominion", "not_available_99_count"] == 1
    assert ov_dup_idx.loc["Dominion", "not_applicable_88_count"] == 1

    # 3. P1-1: sentinels_df=None on cleaned nulls warns; missing all variables raises ValueError.
    cleaned_no_sidecar = pd.DataFrame(
        {
            "Year": [2024],
            "State_Abbr": ["TX"],
            "FIPSCode": ["4800100000"],
            "Jurisdiction_Name": ["ANDERSON COUNTY"],
            "verifier_manufacturers": ["ES&S"],
            "mail_rej_tot": [pd.NA],
        }
    )
    warnings_seen: list[str] = []
    sink_id = logger.add(warnings_seen.append, level="WARNING")
    try:
        audit_vendor_missingness(cleaned_no_sidecar, sentinels_df=None, variables=("mail_rej_tot",))
    finally:
        logger.remove(sink_id)
    assert any("timeseries_sentinels.parquet" in msg for msg in warnings_seen)

    with pytest.raises(ValueError, match="none of the requested variables"):
        audit_vendor_missingness(cleaned_no_sidecar, sentinels_df=None, variables=("missing_col",))

    # 4. P1-1: malformed sentinels_df fails closed (even when empty!).
    with pytest.raises(ValueError, match="missing required column"):
        audit_vendor_missingness(joined, pd.DataFrame({"foo": []}), variables=("mail_rej_tot",))
    with pytest.raises(ValueError, match="must include either 'eavs_row_id' or the 4-tuple"):
        audit_vendor_missingness(
            joined,
            pd.DataFrame({"variable": [], "sentinel_code": []}),
            variables=("mail_rej_tot",),
        )

    # 5. P1-1: non-unique/null eavs_row_id on working falls back cleanly to 4-tuple join.
    bad_row_id_joined = joined.copy()
    bad_row_id_joined["eavs_row_id"] = ["dup", "dup", None, "x"]
    sentinels_4t = pd.DataFrame(
        {
            "Year": [2024],
            "State_Abbr": ["TX"],
            "FIPSCode": ["4800100000"],
            "Jurisdiction_Name": ["ANDERSON COUNTY"],
            "variable": ["mail_rej_tot"],
            "sentinel_code": [-99],
        }
    )
    _, ov_fb = audit_vendor_missingness(
        bad_row_id_joined, sentinels_4t, variables=("mail_rej_tot",)
    )
    assert ov_fb.set_index("manufacturer").loc["ES&S", "not_available_99_count"] == 1


def test_audit_vendor_missingness_state_adjustment_and_variable_scope() -> None:
    # 1. Exact hand-worked primary-attribution multi-state fixture:
    #    - LA (single-vendor monopoly): L1 Sequoia (1.0), L2 Sequoia (0.5) -> NaN delta.
    #    - ME (single-vendor monopoly): M1 ES&S (1.0) -> excluded from ES&S comparable delta.
    #    - TX (multi-vendor, mean=0.50; var1=0.75, var2=0.25):
    #        T1 ES&S (1.0), T2 ES&S (0.5), T3 Dominion (0.0), T4 Dominion (0.5)
    #    - WI (multi-vendor, mean=0.25; var1=0.50, var2=0.00):
    #        W1 ES&S (0.5), W2 Dominion (0.0)
    primary_df = pd.DataFrame(
        {
            "eavs_row_id": ["L1", "L2", "M1", "T1", "T2", "T3", "T4", "W1", "W2"],
            "Year": [2024] * 9,
            "State_Abbr": ["LA", "LA", "ME", "TX", "TX", "TX", "TX", "WI", "WI"],
            "verifier_primary_manufacturer": [
                "Sequoia",
                "Sequoia",
                "ES&S",
                "ES&S",
                "ES&S",
                "Dominion",
                "Dominion",
                "ES&S",
                "Dominion",
            ],
            "mail_rej_tot": [-99, -99, -99, -99, -99, 10, -99, -99, 5],
            "prov_rej": [-99, 10, -99, -99, 10, 10, 10, 10, 5],
        }
    )
    by_var, overall = audit_vendor_missingness(
        primary_df,
        sentinels_df=None,
        variables=("mail_rej_tot", "prov_rej"),
        manufacturer_col="verifier_primary_manufacturer",
    )
    ov = overall.set_index("manufacturer")
    bv = by_var.set_index(["manufacturer", "variable"])

    # Sequoia: 100% LA monopoly -> 0 comparable states/jurisdictions and NaN (not 0.0!).
    assert ov.loc["Sequoia", "dominant_state"] == "LA"
    assert float(ov.loc["Sequoia", "dominant_state_share"]) == pytest.approx(1.0)
    assert int(ov.loc["Sequoia", "within_state_comparable_states"]) == 0
    assert int(ov.loc["Sequoia", "within_state_comparable_jurisdictions"]) == 0
    assert pd.isna(ov.loc["Sequoia", "state_adjusted_99_delta"])
    assert pd.isna(bv.loc[("Sequoia", "mail_rej_tot"), "state_adjusted_99_delta"])

    # ES&S: 2 TX, 1 WI, 1 ME -> dominant TX (0.50); comparable = TX + WI (2 states, 3 juris).
    # Residuals: T1 (+0.50), T2 (0.00), W1 (+0.25) -> mean +0.25.
    assert ov.loc["ES&S", "dominant_state"] == "TX"
    assert float(ov.loc["ES&S", "dominant_state_share"]) == pytest.approx(0.5)
    assert int(ov.loc["ES&S", "within_state_comparable_states"]) == 2
    assert int(ov.loc["ES&S", "within_state_comparable_jurisdictions"]) == 3
    assert float(ov.loc["ES&S", "state_adjusted_99_delta"]) == pytest.approx(0.25)
    assert float(bv.loc[("ES&S", "mail_rej_tot"), "state_adjusted_99_delta"]) == pytest.approx(
        1 / 3
    )
    assert float(bv.loc[("ES&S", "prov_rej"), "state_adjusted_99_delta"]) == pytest.approx(1 / 6)

    # Dominion: 2 TX, 1 WI -> dominant TX (2/3); comparable = 2 states, 3 juris; delta = -0.25.
    assert ov.loc["Dominion", "dominant_state"] == "TX"
    assert float(ov.loc["Dominion", "dominant_state_share"]) == pytest.approx(2 / 3)
    assert int(ov.loc["Dominion", "within_state_comparable_states"]) == 2
    assert int(ov.loc["Dominion", "within_state_comparable_jurisdictions"]) == 3
    assert float(ov.loc["Dominion", "state_adjusted_99_delta"]) == pytest.approx(-0.25)
    assert float(bv.loc[("Dominion", "mail_rej_tot"), "state_adjusted_99_delta"]) == pytest.approx(
        -1 / 3
    )
    assert float(bv.loc[("Dominion", "prov_rej"), "state_adjusted_99_delta"]) == pytest.approx(
        -1 / 6
    )

    # 2. Exploded attribution: state baseline uses unique jurisdictions BEFORE exploding
    #    (no double-weighting of multi-vendor J1) and excludes statewide-uniform LA bundle.
    #    TX unique jurisdictions: J1=1.0, J2=0.5, J3=0.0 -> state_mean_99_TX = 0.50 (NOT 0.625).
    #    LA unique jurisdictions: L1=1.0, L2=0.0, both "Dominion; Sequoia" -> non-comparable.
    exploded_df = pd.DataFrame(
        {
            "Year": [2024] * 5,
            "State_Abbr": ["TX", "TX", "TX", "LA", "LA"],
            "verifier_manufacturers": [
                "ES&S; KNOWiNK",
                "ES&S",
                "Dominion",
                "Dominion; Sequoia",
                "Dominion; Sequoia",
            ],
            "mail_rej_tot": [-99, -99, 10, -99, 10],
            "prov_rej": [-99, 10, 10, -99, 10],
        }
    )
    _, ov_exp_df = audit_vendor_missingness(
        exploded_df, sentinels_df=None, variables=("mail_rej_tot", "prov_rej")
    )
    ov_exp = ov_exp_df.set_index("manufacturer")
    # ES&S (J1:+0.5, J2:0.0) -> +0.25; KNOWiNK (J1:+0.5) -> +0.50; Dominion (J3:-0.5) -> -0.50.
    assert int(ov_exp.loc["ES&S", "within_state_comparable_states"]) == 1
    assert int(ov_exp.loc["ES&S", "within_state_comparable_jurisdictions"]) == 2
    assert float(ov_exp.loc["ES&S", "state_adjusted_99_delta"]) == pytest.approx(0.25)
    assert int(ov_exp.loc["KNOWiNK", "within_state_comparable_states"]) == 1
    assert int(ov_exp.loc["KNOWiNK", "within_state_comparable_jurisdictions"]) == 1
    assert float(ov_exp.loc["KNOWiNK", "state_adjusted_99_delta"]) == pytest.approx(0.5)
    assert ov_exp.loc["Dominion", "dominant_state"] == "LA"
    assert float(ov_exp.loc["Dominion", "dominant_state_share"]) == pytest.approx(2 / 3)
    assert int(ov_exp.loc["Dominion", "within_state_comparable_states"]) == 1
    assert int(ov_exp.loc["Dominion", "within_state_comparable_jurisdictions"]) == 1
    assert float(ov_exp.loc["Dominion", "state_adjusted_99_delta"]) == pytest.approx(-0.5)
    assert ov_exp.loc["Sequoia", "dominant_state"] == "LA"
    assert int(ov_exp.loc["Sequoia", "within_state_comparable_states"]) == 0
    assert int(ov_exp.loc["Sequoia", "within_state_comparable_jurisdictions"]) == 0
    assert pd.isna(ov_exp.loc["Sequoia", "state_adjusted_99_delta"])

    # 3. Deterministic alphabetical tie-break for dominant_state + per-year state isolation.
    tie_yr_df = pd.DataFrame(
        {
            "Year": [2020, 2020, 2024, 2024],
            "State_Abbr": ["WI", "AZ", "WI", "WI"],
            "verifier_primary_manufacturer": ["ES&S", "ES&S", "ES&S", "Dominion"],
            "mail_rej_tot": [-99, 10, -99, 10],
        }
    )
    _, ov_tie = audit_vendor_missingness(
        tie_yr_df,
        sentinels_df=None,
        variables=("mail_rej_tot",),
        manufacturer_col="verifier_primary_manufacturer",
    )
    ov_tie_idx = ov_tie.set_index(["Year", "manufacturer"])
    assert ov_tie_idx.loc[(2020, "ES&S"), "dominant_state"] == "AZ"
    assert float(ov_tie_idx.loc[(2020, "ES&S"), "dominant_state_share"]) == pytest.approx(0.5)
    assert int(ov_tie_idx.loc[(2020, "ES&S"), "within_state_comparable_states"]) == 0
    assert pd.isna(ov_tie_idx.loc[(2020, "ES&S"), "state_adjusted_99_delta"])
    assert int(ov_tie_idx.loc[(2024, "ES&S"), "within_state_comparable_states"]) == 1
    assert float(ov_tie_idx.loc[(2024, "ES&S"), "state_adjusted_99_delta"]) == pytest.approx(0.5)

    # 4. variable_scope="equipment" vs "core" and fail-closed conflicts/invalid scopes.
    scope_joined = pd.DataFrame(
        {
            "eavs_row_id": ["R1", "R2"],
            "Year": [2024, 2024],
            "State_Abbr": ["TX", "TX"],
            "verifier_primary_manufacturer": ["ES&S", "Dominion"],
        }
    )
    scope_sentinels = pd.DataFrame(
        {
            "eavs_row_id": ["R1", "R1", "R2"],
            "variable": ["drenovvpat_use", "mail_rej_tot", "epb_use"],
            "sentinel_code": [-99, -99, -88],
        }
    )
    bv_eq, ov_eq = audit_vendor_missingness(
        scope_joined,
        scope_sentinels,
        variable_scope="equipment",
        manufacturer_col="verifier_primary_manufacturer",
    )
    assert set(bv_eq["variable"].tolist()) == set(EQUIPMENT_AUDIT_COLUMNS)
    assert (ov_eq["variables_audited"] == len(EQUIPMENT_AUDIT_COLUMNS)).all()
    ov_eq_idx = ov_eq.set_index("manufacturer")
    assert int(ov_eq_idx.loc["ES&S", "not_available_99_count"]) == 1
    assert int(ov_eq_idx.loc["Dominion", "not_applicable_88_count"]) == 1
    # TX equipment state_mean_99 = (0.5 + 0.0) / 2 = 0.25 -> ES&S +0.25, Dominion -0.25.
    assert float(ov_eq_idx.loc["ES&S", "state_adjusted_99_delta"]) == pytest.approx(0.25)
    assert float(ov_eq_idx.loc["Dominion", "state_adjusted_99_delta"]) == pytest.approx(-0.25)

    _, ov_core = audit_vendor_missingness(
        scope_joined,
        scope_sentinels,
        variable_scope="core",
        manufacturer_col="verifier_primary_manufacturer",
    )
    assert (ov_core["variables_audited"] == len(CORE_RATE_COLUMNS)).all()
    assert int(ov_core.set_index("manufacturer").loc["ES&S", "not_available_99_count"]) == 2

    with pytest.raises(ValueError, match="Cannot specify both explicit 'variables'"):
        audit_vendor_missingness(
            scope_joined,
            scope_sentinels,
            variables=("mail_rej_tot",),
            variable_scope="equipment",
            manufacturer_col="verifier_primary_manufacturer",
        )
    with pytest.raises(ValueError, match="Invalid variable_scope"):
        audit_vendor_missingness(
            scope_joined,
            scope_sentinels,
            variable_scope="unknown_scope",  # type: ignore[arg-type]
            manufacturer_col="verifier_primary_manufacturer",
        )


def test_cli_entrypoints_delegate_cleanly(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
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

    # P1-1: load sibling sentinel ledger if present; verify real non-zero -99 and -88 counts.
    sentinel_sidecar = ts_path.with_name("timeseries_sentinels.parquet")
    sentinels_df = pd.read_parquet(sentinel_sidecar) if sentinel_sidecar.exists() else None
    by_var, overall = audit_vendor_missingness(
        joined,
        sentinels_df=sentinels_df,
        manufacturer_col="verifier_primary_manufacturer",
    )
    assert not by_var.empty and not overall.empty
    assert {"ES&S", "Dominion", "Hart InterCivic"}.issubset(set(overall["manufacturer"].tolist()))
    assert int(overall["not_available_99_count"].sum()) > 0
    assert int(overall["not_applicable_88_count"].sum()) > 0
    assert (overall["not_available_99_rate"] >= 0.0).all()
    assert (overall["not_available_99_rate"] <= 1.0).all()
    assert (overall["not_applicable_88_rate"] >= 0.0).all()
    assert (overall["not_applicable_88_rate"] <= 1.0).all()
    ov_by_mfr = overall.set_index("manufacturer")
    assert ov_by_mfr.loc["Sequoia", "dominant_state"] == "LA"
    assert int(ov_by_mfr.loc["Sequoia", "within_state_comparable_states"]) == 0
    assert pd.isna(ov_by_mfr.loc["Sequoia", "state_adjusted_99_delta"])
    assert pd.notna(ov_by_mfr.loc["Dominion", "state_adjusted_99_delta"])
    assert pd.notna(ov_by_mfr.loc["ES&S", "state_adjusted_99_delta"])
