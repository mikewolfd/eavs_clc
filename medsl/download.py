"""Zero-key 2-step Harvard Dataverse downloader for MIT MEDSL County Presidential Returns."""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
import json
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import httpx
from loguru import logger

from eavs.download import blocked_network_transport, build_http_client, download_verified_file
from medsl.config import MEDSL_RAW_DIR

MANIFEST_PATH: Path = Path(__file__).parent / "assets" / "manifest.json"
DEFAULT_GUESTBOOK_PAYLOAD: dict[str, str] = {
    "name": "Civic Tech DC EAVS Pipeline",
    "email": "data@civictechdc.org",
    "institution": "Civic Tech DC",
    "position": "Civic Data Pipeline",
}
_REQUIRED_MANIFEST_FIELDS: tuple[str, ...] = (
    "version",
    "filename",
    "datafile_url",
    "sha256sum",
)


def load_manifest(manifest_path: Path = MANIFEST_PATH) -> dict[str, Any]:
    """Load and validate the pinned MEDSL Dataverse manifest JSON."""
    raw = json.loads(Path(manifest_path).read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError(f"Expected JSON object in MEDSL manifest {manifest_path}.")
    for field in _REQUIRED_MANIFEST_FIELDS:
        val = raw.get(field)
        if not isinstance(val, str) or not val.strip():
            raise ValueError(f"MEDSL manifest {manifest_path} missing required field {field!r}.")
    return raw


def _request_dataverse_signed_url(
    datafile_url: str,
    *,
    client: httpx.Client,
    guestbook_payload: Mapping[str, str],
) -> str:
    """POST guestbook metadata to Harvard Dataverse and extract the short-lived signedUrl."""
    logger.info(f"Requesting Dataverse signedUrl via guestbook POST: {datafile_url}")
    resp = client.post(datafile_url, json=dict(guestbook_payload))
    resp.raise_for_status()
    if resp.status_code != 200:
        raise ValueError(
            f"Expected HTTP 200 from Dataverse guestbook POST {datafile_url}, "
            f"got {resp.status_code}."
        )
    try:
        body = resp.json()
    except ValueError as exc:
        raise ValueError(
            f"Dataverse guestbook POST {datafile_url} returned non-JSON response."
        ) from exc

    data = body.get("data") if isinstance(body, dict) else None
    signed_url = data.get("signedUrl") if isinstance(data, dict) else None
    if not isinstance(signed_url, str) or not signed_url.strip():
        raise ValueError(
            f"Dataverse guestbook POST {datafile_url} response missing non-empty data.signedUrl."
        )
    signed = signed_url.strip()
    parsed_signed = urlparse(signed)
    parsed_datafile = urlparse(datafile_url)
    if parsed_signed.scheme != "https" or parsed_signed.netloc != parsed_datafile.netloc:
        raise ValueError(
            f"Dataverse signedUrl {signed!r} failed HTTPS/host check "
            f"(expected https://{parsed_datafile.netloc})."
        )
    return signed


def download_medsl_countypres(
    *,
    raw_dir: Path = MEDSL_RAW_DIR,
    manifest_path: Path = MANIFEST_PATH,
    transport: httpx.BaseTransport | None = None,
    guestbook_payload: Mapping[str, str] | None = None,
    offline: bool = False,
) -> Path:
    """Download and SHA-256 verify MIT MEDSL countypres_2000-2024.tab via Dataverse 2-step API.

    Direct GET against Harvard Dataverse datafile 13573089 fails with HTTP 400 because
    guestbookID 458 is required. When the target file is already present on disk—or when
    ``offline=True`` (``--skip-downloads``)—this verifies its SHA-256 locally fail-closed via
    :func:`eavs.download.download_verified_file` with zero network requests (raising
    ``FileNotFoundError`` if missing in offline mode). Otherwise it submits the documented
    unauthenticated guestbook POST to obtain a short-lived ``signedUrl`` and streams the file
    fail-closed (atomic ``.tmp`` write with ``BaseException`` cleanup and SHA-256 verification).
    """
    manifest = load_manifest(manifest_path)
    version = str(manifest["version"]).strip()
    filename = str(manifest["filename"]).strip()
    datafile_url = str(manifest["datafile_url"]).strip()
    expected_sha = str(manifest["sha256sum"]).strip()

    dest = Path(raw_dir) / version / filename
    label = f"MEDSL {filename}"
    effective_transport = blocked_network_transport() if offline else transport

    with build_http_client(transport=effective_transport) as client:
        if offline or dest.exists():
            return download_verified_file(
                datafile_url,
                dest,
                expected_sha,
                client=client,
                label=label,
                offline=offline,
            )

        payload = DEFAULT_GUESTBOOK_PAYLOAD if guestbook_payload is None else guestbook_payload
        signed_url = _request_dataverse_signed_url(
            datafile_url,
            client=client,
            guestbook_payload=payload,
        )
        return download_verified_file(
            signed_url,
            dest,
            expected_sha,
            client=client,
            label=label,
        )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Download verified MIT MEDSL County Presidential Returns (2000-2024)."
    )
    parser.add_argument(
        "--raw-dir",
        type=Path,
        default=MEDSL_RAW_DIR,
        help="Destination root directory for raw MEDSL files.",
    )
    parser.add_argument(
        "--manifest",
        type=Path,
        default=MANIFEST_PATH,
        help="Path to MEDSL manifest.json.",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Verify cached raw file SHA-256 offline with zero HTTP requests.",
    )
    args = parser.parse_args(argv)
    path = download_medsl_countypres(
        raw_dir=args.raw_dir,
        manifest_path=args.manifest,
        offline=args.skip_downloads,
    )
    logger.success(
        f"MEDSL {'offline verification' if args.skip_downloads else 'download'} verified: {path}"
    )


if __name__ == "__main__":
    main()
