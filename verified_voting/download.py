"""Fail-closed live-curated database capture downloader for Verified Voting Verifier.

Uses ONLY the verified cycle-specific bulk download route:
``api_sandbox.php?advanced&year={YEAR}&download=csv``.

HARD BLOCK: NEVER call ``api_sandbox.php?info_only=1&year={YEAR}&state_fips={SS}``.
Empirical falsification proved that ``info_only=1`` silently ignores ``year=`` and returns
the live current-year database for every requested year, corrupting historical EAVS audits.

Because Verified Voting continuously curates historical Verifier records (and generates ZIP
archives dynamically with server DOS timestamps and ``Data as of <date>`` banners), captures
use fail-closed structural & schema verification plus an atomic sibling capture receipt
(``{dest}.sha256.json``), matching :mod:`census_context.openfema`. Callers requiring strict
reproducibility against a specific prior capture may optionally supply
``expected_member_body_sha256``.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable, Mapping, Sequence
import csv
from datetime import UTC, datetime
from hashlib import sha256
import io
import json
from pathlib import Path
import re
import time
from typing import Any
from urllib import parse
import zipfile
import zlib

import httpx
from loguru import logger

from eavs.download import build_http_client, stream_to_file_atomic
from eavs.io import clean_opt_str_scalar, file_sha256, write_text_atomic
from verified_voting.config import ALL_VERIFIER_YEARS, DEFAULT_VERIFIER_YEARS, VV_RAW_DIR

MANIFEST_PATH: Path = Path(__file__).parent / "assets" / "manifest.json"
DEFAULT_YEAR: int = 2024
MIN_VERIFIER_TIMEOUT_SECONDS: float = 120.0
VERIFIER_TIMEOUT_SECONDS: float = 150.0
MIN_VERIFIER_PACING_SECONDS: float = 1.0
VERIFIER_PACING_SECONDS: float = 1.0
VERIFIER_MACHINES_MEMBER: str = "verifier-machines.csv"
VERIFIER_JURISDICTIONS_MEMBER: str = "verifier-jurisdictions.csv"
REQUIRED_ZIP_MEMBERS: frozenset[str] = frozenset(
    {VERIFIER_MACHINES_MEMBER, VERIFIER_JURISDICTIONS_MEMBER}
)
REQUIRED_MACHINE_COLS: tuple[str, ...] = (
    "FIPS code",
    "State",
    "Jurisdiction",
    "Equipment Type",
    "Manufacturer",
    "Model",
    "VVPAT",
    "Election Day Standard",
)
REQUIRED_JURISDICTION_COLS: tuple[str, ...] = (
    "FIPS code",
    "State",
    "Jurisdiction",
    "All Mail Ballot?",
    "Election Day Marking Method",
    "Election Day Tabulation",
)
_MEMBER_REQUIRED_COLS: dict[str, tuple[str, ...]] = {
    VERIFIER_MACHINES_MEMBER: REQUIRED_MACHINE_COLS,
    VERIFIER_JURISDICTIONS_MEMBER: REQUIRED_JURISDICTION_COLS,
}


def receipt_path_for(zip_path: Path) -> Path:
    """Return the canonical sibling capture receipt path ``{zip_path}.sha256.json``."""
    return Path(f"{zip_path}.sha256.json")


def normalize_fips10_scalar(val: object) -> str | None:
    """Validate and normalize one Verifier ``FIPS code`` cell to a 10-digit string or None."""
    text = clean_opt_str_scalar(val)
    if text is None:
        return None
    text = re.sub(r"\.0$", "", text)
    if not text.isdigit():
        raise ValueError(
            f"Non-numeric FIPS code {val!r} detected in Verifier CSV "
            "(possible trailing-comma column shift)."
        )
    if len(text) not in (9, 10):
        raise ValueError(f"Expected 9- or 10-digit Verifier FIPS code, got {val!r}.")
    padded = text.zfill(10)
    if padded[:2] == "00":
        raise ValueError(f"Invalid state FIPS prefix '00' in Verifier FIPS code: {val!r}.")
    return padded


def load_manifest(manifest_path: Path = MANIFEST_PATH) -> dict[str, Any]:
    """Load the Verified Voting Verifier manifest JSON."""
    data = json.loads(Path(manifest_path).read_text(encoding="utf-8"))
    if not isinstance(data, dict) or "snapshots" not in data:
        raise ValueError(f"Invalid Verified Voting manifest structure in {manifest_path}.")
    return data


def validate_verifier_url(url: str, *, year: int | None = None) -> str:
    """Enforce the historical bulk CSV endpoint contract and reject ``info_only=1``."""
    raw = str(url).strip()
    if not raw:
        raise ValueError("Verified Voting download URL must be non-empty.")

    parsed = parse.urlparse(raw)
    query_params = parse.parse_qs(parsed.query, keep_blank_values=True)
    lowered_keys = {k.lower() for k in query_params}

    if "info_only" in lowered_keys or "info_only=" in raw.lower():
        raise ValueError(
            "Blocked Verified Voting URL containing forbidden 'info_only' parameter "
            f"({raw!r}); info_only=1 silently ignores year= and returns the live snapshot. "
            "Use '?advanced&year={YEAR}&download=csv' instead."
        )

    if "advanced" not in lowered_keys:
        raise ValueError(
            f"Verified Voting URL must include 'advanced' bulk query parameter: {raw!r}."
        )

    download_vals = [
        v.strip().lower()
        for k, vals in query_params.items()
        if k.lower() == "download"
        for v in vals
    ]
    if len(download_vals) != 1 or download_vals[0] != "csv":
        raise ValueError(
            "Verified Voting URL must include a single 'download=csv' query parameter: "
            f"{raw!r} (got download={download_vals!r})."
        )

    year_vals = [v.strip() for k, vals in query_params.items() if k.lower() == "year" for v in vals]
    if len(year_vals) != 1 or not year_vals[0].isdigit():
        raise ValueError(
            "Verified Voting URL must include a single numeric 'year=' parameter: "
            f"{raw!r} (got year={year_vals!r})."
        )
    if year is not None and year_vals[0] != str(year):
        raise ValueError(
            f"Verified Voting URL year parameter {year_vals!r} "
            f"does not match requested year={year}."
        )

    return raw


def _split_and_hash_csv_body(raw_bytes: bytes) -> tuple[str, str, str]:
    """Decode UTF-8 CSV once, returning ``(line_0_header, body_text, body_sha256)``."""
    text = raw_bytes.decode("utf-8-sig")
    lines = text.splitlines()
    if len(lines) < 2:
        raise ValueError("Verifier CSV member is missing metadata banner or header row.")
    header_line = lines[0].strip()
    body_text = "\n".join(lines[1:])
    body_sha = sha256(body_text.encode("utf-8")).hexdigest()
    return header_line, body_text, body_sha


def compute_csv_body_sha256(raw_bytes: bytes) -> tuple[str, str]:
    """Return ``(line_0_header, body_sha256)`` hashing lines ``1:`` normalized with ``\\n``."""
    header_line, _body_text, body_sha = _split_and_hash_csv_body(raw_bytes)
    return header_line, body_sha


def verify_snapshot_header_year(
    header_line: str,
    expected_year: int,
    *,
    member_name: str = "",
) -> None:
    """Verify the snapshot title before ``Data as of`` matches ``expected_year``."""
    snapshot_prefix = re.split(r"data\s+as\s+of", header_line, maxsplit=1, flags=re.IGNORECASE)[0]
    if not re.search(rf"\b{int(expected_year)}\b", snapshot_prefix):
        context = f" in {member_name!r}" if member_name else ""
        raise ValueError(
            f"Snapshot header year mismatch{context}: "
            f"expected {expected_year}, got line 0 {header_line!r}."
        )


def verify_verifier_zip_structure(
    zip_path: Path,
    *,
    year: int,
    required_members: Sequence[str] | frozenset[str] = REQUIRED_ZIP_MEMBERS,
    expected_member_body_sha256: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Validate Verifier ZIP structure, snapshot year, schemas, FIPS rows, and optional pins.

    Fails closed if:
    - ``zip_path`` is not a readable, uncorrupted ZIP archive;
    - either required CSV member (``verifier-machines.csv``, ``verifier-jurisdictions.csv``)
      is missing;
    - line-0 snapshot banner does not match ``year``;
    - column 0 is not ``"FIPS code"`` or any required column is absent;
    - any member has zero data rows or any row has a null/malformed/non-9-or-10-digit FIPS code;
    - ``expected_member_body_sha256`` is supplied and omits a required member or mismatches.

    Returns ``{"line0_headers": {...}, "member_body_sha256": {...}, "member_row_counts": {...}}``.
    """
    req_set = frozenset(required_members)
    if not REQUIRED_ZIP_MEMBERS.issubset(req_set):
        missing_req = sorted(REQUIRED_ZIP_MEMBERS - req_set)
        raise ValueError(
            f"required_members must include {sorted(REQUIRED_ZIP_MEMBERS)} "
            f"(missing: {missing_req})."
        )

    if expected_member_body_sha256 is not None:
        if not req_set.issubset(expected_member_body_sha256.keys()):
            missing_pins = sorted(req_set - set(expected_member_body_sha256.keys()))
            raise ValueError(
                "expected_member_body_sha256 must pin all required CSV members "
                f"{sorted(req_set)} (missing: {missing_pins})."
            )

    try:
        zf = zipfile.ZipFile(zip_path)
    except (zipfile.BadZipFile, zlib.error, EOFError) as exc:
        raise ValueError(
            f"Corrupted ZIP archive {zip_path}: {exc}; delete the file and re-run to re-download."
        ) from exc

    line0_headers: dict[str, str] = {}
    member_body_sha256: dict[str, str] = {}
    member_row_counts: dict[str, int] = {}

    with zf:
        available = set(zf.namelist())
        for member_name in sorted(req_set):
            if member_name not in available:
                raise ValueError(
                    f"ZIP {zip_path} missing required member {member_name!r} "
                    f"(found: {sorted(available)})."
                )
            try:
                member_bytes = zf.read(member_name)
            except (zipfile.BadZipFile, zlib.error, EOFError) as exc:
                raise ValueError(
                    f"Corrupted ZIP archive {zip_path} while reading {member_name!r}: {exc}; "
                    "delete the file and re-run to re-download."
                ) from exc

            header_line, body_text, actual_body_sha = _split_and_hash_csv_body(member_bytes)
            verify_snapshot_header_year(header_line, int(year), member_name=member_name)

            if expected_member_body_sha256 is not None:
                expected_clean = str(expected_member_body_sha256[member_name]).strip().lower()
                if not expected_clean:
                    raise ValueError(f"Missing expected body SHA-256 for member {member_name!r}.")
                if actual_body_sha != expected_clean:
                    raise ValueError(
                        f"Inner CSV body checksum mismatch for {member_name!r}: "
                        f"expected {expected_clean}, got {actual_body_sha}."
                    )

            reader = csv.reader(io.StringIO(body_text))
            raw_cols = next(reader, None)
            if not raw_cols:
                raise ValueError(f"Verifier CSV {member_name!r} is missing its header row.")
            cols = [c.strip() for c in raw_cols]
            if cols[0] != "FIPS code":
                raise ValueError(
                    f"Column-shift guard failed in {member_name!r}: "
                    f"expected column 0 == 'FIPS code', got {cols[:3]!r}."
                )
            required_cols = _MEMBER_REQUIRED_COLS.get(member_name, ())
            missing_cols = [c for c in required_cols if c not in cols]
            if missing_cols:
                raise ValueError(
                    f"Verifier CSV {member_name!r} missing required column(s): {missing_cols}."
                )

            row_count = 0
            for row in reader:
                if not row or not any(cell.strip() for cell in row):
                    continue
                if normalize_fips10_scalar(row[0]) is None:
                    raise ValueError(f"Verifier CSV {member_name!r} contains a null FIPS code row.")
                row_count += 1
            if row_count == 0:
                raise ValueError(f"Verifier CSV {member_name!r} contains zero data rows.")

            line0_headers[member_name] = header_line
            member_body_sha256[member_name] = actual_body_sha
            member_row_counts[member_name] = row_count

    return {
        "line0_headers": line0_headers,
        "member_body_sha256": member_body_sha256,
        "member_row_counts": member_row_counts,
    }


def _verify_receipt_member_hashes(
    rpath: Path,
    receipt: Mapping[str, Any],
    actual_member_body_sha256: Mapping[str, str] | None,
) -> None:
    """Validate optional ``member_body_sha256`` mapping in a capture receipt fail-closed."""
    if "member_body_sha256" not in receipt:
        return
    recorded_members = receipt["member_body_sha256"]
    if not isinstance(recorded_members, dict) or not recorded_members:
        raise ValueError(
            f"Malformed capture receipt {rpath}: 'member_body_sha256' must be a "
            "non-empty JSON object."
        )
    for member_name, expected_member_sha in recorded_members.items():
        if (
            not isinstance(member_name, str)
            or not member_name.strip()
            or not isinstance(expected_member_sha, str)
            or not expected_member_sha.strip()
        ):
            raise ValueError(
                f"Malformed capture receipt {rpath}: invalid member_body_sha256 entry "
                f"{member_name!r}: {expected_member_sha!r}."
            )
        if actual_member_body_sha256 is not None:
            actual_member = actual_member_body_sha256.get(member_name)
            exp_clean = expected_member_sha.strip().lower()
            if actual_member is None or actual_member.lower() != exp_clean:
                raise ValueError(
                    f"Capture receipt {rpath} member_body_sha256 mismatch for {member_name!r}: "
                    f"expected {exp_clean}, got {actual_member!r}."
                )


def _verify_existing_receipt(
    dest: Path,
    *,
    year: int,
    actual_member_body_sha256: Mapping[str, str] | None = None,
) -> dict[str, Any] | None:
    """Verify sibling capture receipt matches ``dest`` fail-closed if present on disk."""
    rpath = receipt_path_for(dest)
    if not rpath.exists():
        return None
    try:
        receipt = json.loads(rpath.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise ValueError(
            f"Malformed capture receipt {rpath}: {exc}; pass refresh=True to re-download."
        ) from exc
    if not isinstance(receipt, dict):
        raise ValueError(f"Malformed capture receipt {rpath}: expected JSON object.")

    recorded_year = receipt.get("year")
    if isinstance(recorded_year, bool) or not isinstance(recorded_year, int):
        raise ValueError(
            f"Malformed capture receipt {rpath}: 'year' must be an integer, got {recorded_year!r}."
        )
    if recorded_year != int(year):
        raise ValueError(
            f"Capture receipt {rpath} year mismatch: expected {year}, got {recorded_year}."
        )

    raw_outer = receipt.get("outer_zip_sha256")
    if not isinstance(raw_outer, str) or not raw_outer.strip():
        raise ValueError(
            f"Malformed capture receipt {rpath}: missing non-empty 'outer_zip_sha256'."
        )
    expected_outer = raw_outer.strip().lower()
    actual_outer = file_sha256(dest).lower()
    if actual_outer != expected_outer:
        raise ValueError(
            f"Existing file checksum mismatch against receipt {rpath} for {dest}: "
            f"expected {expected_outer}, got {actual_outer}; "
            "delete the file or pass refresh=True to re-download."
        )

    _verify_receipt_member_hashes(rpath, receipt, actual_member_body_sha256)
    return receipt


def _write_capture_receipt(
    dest: Path,
    *,
    url: str,
    year: int,
    size_bytes: int,
    outer_zip_sha256: str,
    line0_headers: Mapping[str, str],
    member_body_sha256: Mapping[str, str],
) -> Path:
    """Atomically write sibling capture receipt ``{dest}.sha256.json``."""
    receipt = {
        "url": url,
        "year": int(year),
        "captured_at_utc": datetime.now(UTC).isoformat(),
        "size_bytes": int(size_bytes),
        "outer_zip_sha256": outer_zip_sha256,
        "line0_headers": dict(sorted(line0_headers.items())),
        "member_body_sha256": dict(sorted(member_body_sha256.items())),
    }
    return write_text_atomic(
        json.dumps(receipt, indent=2, sort_keys=True) + "\n",
        receipt_path_for(dest),
    )


def _build_verifier_http_client(
    transport: httpx.BaseTransport | None = None,
    *,
    timeout: float = VERIFIER_TIMEOUT_SECONDS,
) -> httpx.Client:
    """Build an HTTP client enforcing >=120s timeout for dynamic Verifier ZIP generation."""
    timeout_val = float(timeout)
    if timeout_val < MIN_VERIFIER_TIMEOUT_SECONDS:
        raise ValueError(
            f"Verifier download timeout must be >= {MIN_VERIFIER_TIMEOUT_SECONDS:.0f}s "
            f"(live server ZIP generation takes ~31-41s), got {timeout_val}s."
        )
    client = build_http_client(transport=transport)
    client.timeout = httpx.Timeout(timeout_val)
    return client


def download_verifier_snapshot(
    year: int = DEFAULT_YEAR,
    *,
    raw_dir: Path | None = None,
    manifest_path: Path = MANIFEST_PATH,
    transport: httpx.BaseTransport | None = None,
    refresh: bool = False,
    offline: bool = False,
    expected_member_body_sha256: Mapping[str, str] | None = None,
    timeout: float = VERIFIER_TIMEOUT_SECONDS,
) -> Path:
    """Download, structurally verify, and receipt-stamp a live-curated Verifier ZIP snapshot.

    - Reuses an existing cached ZIP with zero HTTP requests when ``refresh=False`` after
      validating ZIP structure, CSV schemas/FIPS rows, optional ``expected_member_body_sha256``,
      and any sibling ``{dest}.sha256.json`` capture receipt (atomically backfilling the
      sibling receipt if absent when ``offline=False``).
    - When ``offline=True`` (``--skip-downloads``), verifies cached ZIP structure and sibling
      ``{dest}.sha256.json`` capture receipt with zero HTTP traffic and zero writes, failing
      closed with ``FileNotFoundError`` if either the ZIP or its sibling receipt is missing
      and ``ValueError`` if combined with ``refresh=True``.
    - Streams fresh captures atomically via :func:`eavs.download.stream_to_file_atomic`
      (cleaning up on ``BaseException``) and writes an atomic sibling receipt
      ``{dest}.sha256.json`` recording ``url``, ``year``, ``captured_at_utc``, ``size_bytes``,
      ``outer_zip_sha256``, ``line0_headers``, and ``member_body_sha256``.
    """
    if offline and refresh:
        raise ValueError(
            "Cannot combine offline=True (--skip-downloads) with refresh=True (--refresh)."
        )

    year_int = int(year)
    manifest = load_manifest(manifest_path)
    snapshots = manifest.get("snapshots")
    if not isinstance(snapshots, dict) or str(year_int) not in snapshots:
        available = sorted(snapshots.keys()) if isinstance(snapshots, dict) else []
        raise ValueError(
            f"No Verified Voting snapshot entry for year={year_int} in {manifest_path} "
            f"(available: {available})."
        )

    entry = snapshots[str(year_int)]
    if not isinstance(entry, dict):
        raise ValueError(f"Invalid snapshot entry for year={year_int} in {manifest_path}.")

    url = validate_verifier_url(str(entry.get("url", "")), year=year_int)
    raw_members = entry.get("required_members")
    required_members = (
        frozenset(str(m) for m in raw_members)
        if isinstance(raw_members, list) and raw_members
        else REQUIRED_ZIP_MEMBERS
    )

    target_root = Path(raw_dir) if raw_dir is not None else VV_RAW_DIR
    dest = target_root / str(year_int) / f"verifier_{year_int}.zip"
    label = f"Verified Voting Verifier {year_int}"

    if dest.exists() and not refresh:
        existing_receipt = _verify_existing_receipt(dest, year=year_int)
        if existing_receipt is None and offline:
            rpath = receipt_path_for(dest)
            raise FileNotFoundError(
                f"Offline mode (--skip-downloads): missing capture receipt {rpath} for cached "
                f"Verifier ZIP {dest} ({label}); re-run online (without --skip-downloads) to "
                "verify and stamp the capture receipt."
            )
        meta = verify_verifier_zip_structure(
            dest,
            year=year_int,
            required_members=required_members,
            expected_member_body_sha256=expected_member_body_sha256,
        )
        if existing_receipt is None:
            receipt_path = _write_capture_receipt(
                dest,
                url=url,
                year=year_int,
                size_bytes=dest.stat().st_size,
                outer_zip_sha256=file_sha256(dest),
                line0_headers=meta["line0_headers"],
                member_body_sha256=meta["member_body_sha256"],
            )
            logger.info(
                "Backfilled sibling capture receipt for structurally verified cached "
                f"Verifier ZIP: {receipt_path}"
            )
        else:
            _verify_receipt_member_hashes(
                receipt_path_for(dest),
                existing_receipt,
                meta["member_body_sha256"],
            )
        logger.info(f"Reusing structurally verified cached Verifier ZIP: {dest}")
        return dest

    if offline:
        raise FileNotFoundError(
            f"Offline mode (--skip-downloads): missing cached raw file {dest} ({label})."
        )

    captured_meta: dict[str, Any] = {}

    def _validate_tmp_zip(tmp_path: Path, _actual_sha256: str) -> None:
        captured_meta.update(
            verify_verifier_zip_structure(
                tmp_path,
                year=year_int,
                required_members=required_members,
                expected_member_body_sha256=expected_member_body_sha256,
            )
        )

    with _build_verifier_http_client(transport=transport, timeout=timeout) as client:
        _, outer_sha = stream_to_file_atomic(
            url,
            dest,
            client=client,
            label=label,
            validator=_validate_tmp_zip,
        )

    size_bytes = dest.stat().st_size
    receipt_path = _write_capture_receipt(
        dest,
        url=url,
        year=year_int,
        size_bytes=size_bytes,
        outer_zip_sha256=outer_sha,
        line0_headers=captured_meta["line0_headers"],
        member_body_sha256=captured_meta["member_body_sha256"],
    )
    logger.success(
        f"Verified Voting {year_int} snapshot captured ({size_bytes:,} bytes, "
        f"sha256={outer_sha[:12]}…): {dest} (receipt: {receipt_path})"
    )
    return dest


def download_verifier_snapshots(
    years: Sequence[int] = DEFAULT_VERIFIER_YEARS,
    *,
    raw_dir: Path | None = None,
    manifest_path: Path = MANIFEST_PATH,
    transport: httpx.BaseTransport | None = None,
    refresh: bool = False,
    offline: bool = False,
    timeout: float = VERIFIER_TIMEOUT_SECONDS,
    pacing_seconds: float = VERIFIER_PACING_SECONDS,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[int, Path]:
    """Download/verify multiple Verifier even-year ZIPs (2006-2026) with >=1.0s live pacing."""
    if offline and refresh:
        raise ValueError(
            "Cannot combine offline=True (--skip-downloads) with refresh=True (--refresh)."
        )
    pacing_val = float(pacing_seconds)
    if pacing_val < MIN_VERIFIER_PACING_SECONDS:
        raise ValueError(
            f"Verifier live request pacing must be >= {MIN_VERIFIER_PACING_SECONDS:.1f}s, "
            f"got {pacing_val}s."
        )
    if float(timeout) < MIN_VERIFIER_TIMEOUT_SECONDS:
        raise ValueError(
            f"Verifier download timeout must be >= {MIN_VERIFIER_TIMEOUT_SECONDS:.0f}s, "
            f"got {timeout}s."
        )

    unique_years = list(dict.fromkeys(int(y) for y in years))
    if not unique_years:
        raise ValueError("years must contain at least one Verifier election year.")

    target_root = Path(raw_dir) if raw_dir is not None else VV_RAW_DIR
    results: dict[int, Path] = {}
    prior_live_fetch = False
    for year_int in unique_years:
        dest = target_root / str(year_int) / f"verifier_{year_int}.zip"
        needs_live_fetch = (not offline) and (refresh or not dest.exists())
        if prior_live_fetch and needs_live_fetch:
            sleep_fn(pacing_val)
        results[year_int] = download_verifier_snapshot(
            year=year_int,
            raw_dir=raw_dir,
            manifest_path=manifest_path,
            transport=transport,
            refresh=refresh,
            offline=offline,
            timeout=timeout,
        )
        if needs_live_fetch:
            prior_live_fetch = True
    return results


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Download and structurally verify live-curated Verifier CSV ZIP snapshot(s)."
    )
    parser.add_argument(
        "--year",
        type=int,
        default=DEFAULT_YEAR,
        help="Single election year snapshot to download (default: 2024).",
    )
    parser.add_argument(
        "--years",
        type=int,
        nargs="+",
        default=None,
        help="Explicit list of Verifier even years (e.g. 2006 2008 ... 2026) to download.",
    )
    parser.add_argument(
        "--all-years",
        action="store_true",
        help="Download all Verifier snapshots across 2006-2026 with >=1.0s pacing.",
    )
    parser.add_argument(
        "--raw-dir",
        type=Path,
        default=None,
        help="Optional override for raw snapshot output directory.",
    )
    parser.add_argument(
        "--refresh",
        action="store_true",
        help="Force a fresh capture from Verified Voting even if a cached ZIP exists.",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Verify cached Verifier ZIP structure and receipt offline with zero HTTP requests.",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=VERIFIER_TIMEOUT_SECONDS,
        help=f"HTTP timeout in seconds (>=120, default: {VERIFIER_TIMEOUT_SECONDS:.0f}).",
    )
    parser.add_argument(
        "--pacing-seconds",
        type=float,
        default=VERIFIER_PACING_SECONDS,
        help=(
            "Delay between consecutive live requests in seconds "
            f"(>=1.0, default: {VERIFIER_PACING_SECONDS:.1f})."
        ),
    )
    args = parser.parse_args(argv)
    if args.all_years and args.years is not None:
        parser.error("Cannot combine --all-years with --years.")
    if args.all_years or args.years is not None:
        selected = ALL_VERIFIER_YEARS if args.all_years else tuple(args.years)
        download_verifier_snapshots(
            years=selected,
            raw_dir=args.raw_dir,
            refresh=args.refresh,
            offline=args.skip_downloads,
            timeout=args.timeout,
            pacing_seconds=args.pacing_seconds,
        )
        return

    if args.timeout != VERIFIER_TIMEOUT_SECONDS:
        download_verifier_snapshot(
            year=args.year,
            raw_dir=args.raw_dir,
            refresh=args.refresh,
            offline=args.skip_downloads,
            timeout=args.timeout,
        )
    else:
        download_verifier_snapshot(
            year=args.year,
            raw_dir=args.raw_dir,
            refresh=args.refresh,
            offline=args.skip_downloads,
        )


if __name__ == "__main__":
    main()
