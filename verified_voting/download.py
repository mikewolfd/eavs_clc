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
from collections.abc import Mapping, Sequence
import csv
from datetime import datetime, timezone
from hashlib import sha256
import io
import json
import os
from pathlib import Path
import re
import tempfile
from typing import Any
from urllib import parse
import zipfile
import zlib

import httpx
from loguru import logger

from eavs.download import build_http_client
from eavs.io import clean_opt_str_scalar, file_sha256, write_text_atomic
from verified_voting.config import VV_RAW_DIR

MANIFEST_PATH: Path = Path(__file__).parent / "assets" / "manifest.json"
DEFAULT_YEAR: int = 2024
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


def compute_csv_body_sha256(raw_bytes: bytes) -> tuple[str, str]:
    """Return ``(line_0_header, body_sha256)`` hashing lines ``1:`` normalized with ``\\n``."""
    text = raw_bytes.decode("utf-8-sig")
    lines = text.splitlines()
    if len(lines) < 2:
        raise ValueError("Verifier CSV member is missing metadata banner or header row.")
    header_line = lines[0].strip()
    body_sha = sha256("\n".join(lines[1:]).encode("utf-8")).hexdigest()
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

            header_line, actual_body_sha = compute_csv_body_sha256(member_bytes)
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

            text = member_bytes.decode("utf-8-sig")
            lines = text.splitlines()
            reader = csv.reader(io.StringIO("\n".join(lines[1:])))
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


def _verify_existing_receipt(dest: Path, *, year: int) -> None:
    """Verify sibling capture receipt matches ``dest`` if present on disk."""
    rpath = receipt_path_for(dest)
    if not rpath.is_file():
        return
    try:
        receipt = json.loads(rpath.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise ValueError(
            f"Malformed capture receipt {rpath}: {exc}; pass refresh=True to re-download."
        ) from exc
    if not isinstance(receipt, dict):
        raise ValueError(f"Malformed capture receipt {rpath}: expected JSON object.")

    recorded_year = receipt.get("year")
    if recorded_year is not None and int(recorded_year) != int(year):
        raise ValueError(
            f"Capture receipt {rpath} year mismatch: expected {year}, got {recorded_year}."
        )
    expected_outer = str(receipt.get("outer_zip_sha256") or "").strip().lower()
    if expected_outer:
        actual_outer = file_sha256(dest).lower()
        if actual_outer != expected_outer:
            raise ValueError(
                f"Existing file checksum mismatch against receipt {rpath} for {dest}: "
                f"expected {expected_outer}, got {actual_outer}; "
                "delete the file or pass refresh=True to re-download."
            )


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
        "captured_at_utc": datetime.now(timezone.utc).isoformat(),
        "size_bytes": int(size_bytes),
        "outer_zip_sha256": outer_zip_sha256,
        "line0_headers": dict(sorted(line0_headers.items())),
        "member_body_sha256": dict(sorted(member_body_sha256.items())),
    }
    return write_text_atomic(
        json.dumps(receipt, indent=2, sort_keys=True) + "\n",
        receipt_path_for(dest),
    )


def download_verifier_snapshot(
    year: int = DEFAULT_YEAR,
    *,
    raw_dir: Path | None = None,
    manifest_path: Path = MANIFEST_PATH,
    transport: httpx.BaseTransport | None = None,
    refresh: bool = False,
    expected_member_body_sha256: Mapping[str, str] | None = None,
) -> Path:
    """Download, structurally verify, and receipt-stamp a live-curated Verifier ZIP snapshot.

    - Reuses an existing cached ZIP with zero HTTP requests when ``refresh=False`` after
      validating ZIP structure, CSV schemas/FIPS rows, optional ``expected_member_body_sha256``,
      and any sibling ``{dest}.sha256.json`` capture receipt.
    - Streams fresh captures atomically via ``tempfile.NamedTemporaryFile`` + ``os.replace``
      (cleaning up on ``BaseException``) and writes an atomic sibling receipt
      ``{dest}.sha256.json`` recording ``url``, ``year``, ``captured_at_utc``, ``size_bytes``,
      ``outer_zip_sha256``, ``line0_headers``, and ``member_body_sha256``.
    """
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
        _verify_existing_receipt(dest, year=year_int)
        verify_verifier_zip_structure(
            dest,
            year=year_int,
            required_members=required_members,
            expected_member_body_sha256=expected_member_body_sha256,
        )
        logger.info(f"Reusing structurally verified cached Verifier ZIP: {dest}")
        return dest

    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Path | None = None
    logger.info(f"Downloading {url} ({label}) to {dest}.")
    try:
        hasher = sha256()
        size_bytes = 0
        with build_http_client(transport=transport) as client:
            with client.stream("GET", url) as resp:
                resp.raise_for_status()
                with tempfile.NamedTemporaryFile(
                    dir=dest.parent,
                    prefix=f".{dest.name}.",
                    suffix=".tmp",
                    delete=False,
                ) as tmp_file:
                    tmp_path = Path(tmp_file.name)
                    for chunk in resp.iter_bytes():
                        tmp_file.write(chunk)
                        hasher.update(chunk)
                        size_bytes += len(chunk)

        if tmp_path is None:
            raise RuntimeError(f"Failed to stage temporary ZIP capture for {dest}.")
        outer_sha = hasher.hexdigest()
        meta = verify_verifier_zip_structure(
            tmp_path,
            year=year_int,
            required_members=required_members,
            expected_member_body_sha256=expected_member_body_sha256,
        )
        os.replace(tmp_path, dest)
        tmp_path = None
        receipt_path = _write_capture_receipt(
            dest,
            url=url,
            year=year_int,
            size_bytes=size_bytes,
            outer_zip_sha256=outer_sha,
            line0_headers=meta["line0_headers"],
            member_body_sha256=meta["member_body_sha256"],
        )
    except BaseException:
        if tmp_path is not None:
            tmp_path.unlink(missing_ok=True)
        raise

    logger.success(
        f"Verified Voting {year_int} snapshot captured ({size_bytes:,} bytes, "
        f"sha256={outer_sha[:12]}…): {dest} (receipt: {receipt_path})"
    )
    return dest


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Download and structurally verify a live-curated Verifier CSV ZIP snapshot."
    )
    parser.add_argument(
        "--year",
        type=int,
        default=DEFAULT_YEAR,
        help="Election year snapshot to download (default: 2024).",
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
    args = parser.parse_args(argv)
    download_verifier_snapshot(
        year=args.year,
        raw_dir=args.raw_dir,
        refresh=args.refresh,
    )


if __name__ == "__main__":
    main()
