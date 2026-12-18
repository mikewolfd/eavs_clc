"""Fail-closed downloader for Verified Voting Verifier historical CSV ZIP snapshots.

Uses ONLY the verified cycle-specific bulk download route:
``api_sandbox.php?advanced&year={YEAR}&download=csv``.

HARD BLOCK: NEVER call ``api_sandbox.php?info_only=1&year={YEAR}&state_fips={SS}``.
Empirical falsification proved that ``info_only=1`` silently ignores ``year=`` and returns
the live current-year database for every requested year, corrupting historical EAVS audits.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from hashlib import sha256
import json
from pathlib import Path
import re
from typing import Any
from urllib import parse
import zipfile
import zlib

import httpx
from loguru import logger

from eavs.download import build_http_client, download_verified_file
from verified_voting.config import VV_RAW_DIR

MANIFEST_PATH: Path = Path(__file__).parent / "assets" / "manifest.json"
DEFAULT_YEAR: int = 2024
REQUIRED_ZIP_MEMBERS: frozenset[str] = frozenset(
    {"verifier-machines.csv", "verifier-jurisdictions.csv"}
)


def load_manifest(manifest_path: Path = MANIFEST_PATH) -> dict[str, Any]:
    """Load the pinned Verified Voting Verifier manifest JSON."""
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


def build_verifier_url(year: int = DEFAULT_YEAR, *, manifest_path: Path = MANIFEST_PATH) -> str:
    """Construct and validate the historical CSV ZIP download URL for ``year``."""
    manifest = load_manifest(manifest_path)
    template = manifest.get("url_template")
    if not isinstance(template, str) or not template.strip():
        raise ValueError(f"Missing 'url_template' in manifest {manifest_path}.")
    return validate_verifier_url(template.format(year=int(year)), year=int(year))


def _file_sha256(path: Path) -> str:
    hasher = sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65_536), b""):
            hasher.update(chunk)
    return hasher.hexdigest()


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


def verify_verifier_zip_members(
    zip_path: Path,
    *,
    year: int,
    expected_member_body_sha256: Mapping[str, str],
) -> None:
    """Verify inner CSV member body SHA-256s and line-0 snapshot year fail-closed."""
    if not REQUIRED_ZIP_MEMBERS.issubset(expected_member_body_sha256.keys()):
        missing_pins = sorted(REQUIRED_ZIP_MEMBERS - set(expected_member_body_sha256.keys()))
        raise ValueError(
            "expected_member_body_sha256 must pin both required CSV members "
            f"{sorted(REQUIRED_ZIP_MEMBERS)} (missing: {missing_pins})."
        )

    try:
        zf = zipfile.ZipFile(zip_path)
    except (zipfile.BadZipFile, zlib.error, EOFError) as exc:
        raise ValueError(
            f"Corrupted ZIP archive {zip_path}: {exc}; delete the file and re-run to re-download."
        ) from exc

    with zf:
        available = set(zf.namelist())
        for member_name, expected_body_sha in expected_member_body_sha256.items():
            expected_clean = str(expected_body_sha).strip().lower()
            if not expected_clean:
                raise ValueError(f"Missing expected body SHA-256 for member {member_name!r}.")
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
            if actual_body_sha != expected_clean:
                raise ValueError(
                    f"Inner CSV body checksum mismatch for {member_name!r}: "
                    f"expected {expected_clean}, got {actual_body_sha}."
                )


def _download_with_member_fallback(
    url: str,
    dest: Path,
    *,
    year: int,
    expected_sha256: str,
    member_body_sha256: Mapping[str, str],
    client: httpx.Client,
    label: str,
) -> Path:
    """Download once via `.tmp`, verifying outer ZIP SHA-256 first and inner CSV bodies second."""
    if not REQUIRED_ZIP_MEMBERS.issubset(member_body_sha256.keys()):
        missing_pins = sorted(REQUIRED_ZIP_MEMBERS - set(member_body_sha256.keys()))
        raise ValueError(
            f"member_body_sha256 must pin both required CSV members (missing: {missing_pins})."
        )

    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.exists():
        actual = _file_sha256(dest)
        if actual.lower() == expected_sha256.lower():
            logger.info(f"{dest} already exists and matches pinned outer ZIP SHA-256.")
            return dest
        try:
            verify_verifier_zip_members(
                dest, year=year, expected_member_body_sha256=member_body_sha256
            )
        except ValueError as member_err:
            raise ValueError(
                f"Existing file checksum mismatch for {dest}: "
                f"expected {expected_sha256}, got {actual} ({member_err}); "
                "delete the file and re-run to re-download."
            ) from member_err
        logger.info(
            f"{dest} already exists; outer ZIP timestamp hash differed ({actual[:12]}…) "
            "but all pinned inner CSV body SHA-256s verified."
        )
        return dest

    tmp_path = dest.with_suffix(f"{dest.suffix}.tmp")
    logger.info(f"Downloading {url} ({label}) to {dest}.")
    try:
        hasher = sha256()
        with client.stream("GET", url) as resp:
            resp.raise_for_status()
            with tmp_path.open("wb") as out_f:
                for chunk in resp.iter_bytes():
                    out_f.write(chunk)
                    hasher.update(chunk)
        actual = hasher.hexdigest()
        if actual.lower() != expected_sha256.lower():
            try:
                verify_verifier_zip_members(
                    tmp_path, year=year, expected_member_body_sha256=member_body_sha256
                )
            except ValueError as member_err:
                raise ValueError(
                    f"Checksum mismatch for {dest}: "
                    f"expected {expected_sha256}, got {actual} ({member_err})."
                ) from member_err
            logger.info(
                f"Outer ZIP SHA-256 differed ({actual[:12]}… vs pinned {expected_sha256[:12]}…) "
                "due to server-generated ZIP timestamps; all pinned inner CSV body SHA-256s "
                f"and snapshot year {year} verified."
            )
        tmp_path.replace(dest)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise
    return dest


def download_verifier_snapshot(
    year: int = DEFAULT_YEAR,
    *,
    raw_dir: Path | None = None,
    manifest_path: Path = MANIFEST_PATH,
    transport: httpx.BaseTransport | None = None,
    strict_zip_sha256: bool = False,
) -> Path:
    """Download and cryptographically verify the historical Verifier ZIP snapshot for ``year``."""
    year_int = int(year)
    manifest = load_manifest(manifest_path)
    snapshots = manifest.get("snapshots")
    if not isinstance(snapshots, dict) or str(year_int) not in snapshots:
        available = sorted(snapshots.keys()) if isinstance(snapshots, dict) else []
        raise ValueError(
            f"No pinned Verified Voting snapshot for year={year_int} in {manifest_path} "
            f"(available: {available})."
        )

    entry = snapshots[str(year_int)]
    if not isinstance(entry, dict):
        raise ValueError(f"Invalid snapshot entry for year={year_int} in {manifest_path}.")

    url = validate_verifier_url(str(entry.get("url", "")), year=year_int)
    expected_sha = str(entry.get("sha256sum", "")).strip()
    if not expected_sha:
        raise ValueError(f"Missing sha256sum for Verified Voting {year_int} in {manifest_path}.")

    member_body_sha = entry.get("member_body_sha256")
    has_member_pins = isinstance(member_body_sha, dict) and bool(member_body_sha)

    target_root = Path(raw_dir) if raw_dir is not None else VV_RAW_DIR
    dest = target_root / str(year_int) / f"verifier_{year_int}.zip"
    label = f"Verified Voting Verifier {year_int}"

    with build_http_client(transport=transport) as client:
        if strict_zip_sha256 or not has_member_pins:
            path = download_verified_file(
                url,
                dest,
                expected_sha,
                client=client,
                label=label,
            )
        else:
            path = _download_with_member_fallback(
                url,
                dest,
                year=year_int,
                expected_sha256=expected_sha,
                member_body_sha256=member_body_sha,
                client=client,
                label=label,
            )

    logger.success(f"Verified Voting {year_int} snapshot ready: {path}")
    return path


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Download a verified historical Verified Voting Verifier CSV ZIP snapshot."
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
        "--strict-zip-sha256",
        action="store_true",
        help=(
            "Require exact outer ZIP SHA-256 match without dynamic-timestamp "
            "inner CSV verification."
        ),
    )
    args = parser.parse_args(argv)
    download_verifier_snapshot(
        year=args.year,
        raw_dir=args.raw_dir,
        strict_zip_sha256=args.strict_zip_sha256,
    )


if __name__ == "__main__":
    main()
