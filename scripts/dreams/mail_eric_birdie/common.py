"""Shared disk-headroom, secure shredding, HTTP, and atomic Parquet/receipt helpers for Wave 7-E.

All receipts emit basenames only (zero host-specific home directory paths) and
strictly avoid em-dashes and en-dashes.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shutil
import tempfile
from typing import Any

import httpx
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

USER_AGENT: str = "eavs-clc-research/0.3 (+https://github.com/civictechdc/eavs_clc)"
MIN_FREE_DISK_GIB: float = 21.5

_STATE_ABBR_TO_FIPS: dict[str, str] = {
    "AL": "01",
    "AK": "02",
    "AZ": "04",
    "AR": "05",
    "CA": "06",
    "CO": "08",
    "CT": "09",
    "DE": "10",
    "DC": "11",
    "FL": "12",
    "GA": "13",
    "HI": "15",
    "ID": "16",
    "IL": "17",
    "IN": "18",
    "IA": "19",
    "KS": "20",
    "KY": "21",
    "LA": "22",
    "ME": "23",
    "MD": "24",
    "MA": "25",
    "MI": "26",
    "MN": "27",
    "MS": "28",
    "MO": "29",
    "MT": "30",
    "NE": "31",
    "NV": "32",
    "NH": "33",
    "NJ": "34",
    "NM": "35",
    "NY": "36",
    "NC": "37",
    "ND": "38",
    "OH": "39",
    "OK": "40",
    "OR": "41",
    "PA": "42",
    "RI": "44",
    "SC": "45",
    "SD": "46",
    "TN": "47",
    "TX": "48",
    "UT": "49",
    "VT": "50",
    "VA": "51",
    "WA": "53",
    "WV": "54",
    "WI": "55",
    "WY": "56",
    "AS": "60",
    "GU": "66",
    "MP": "69",
    "PR": "72",
    "VI": "78",
}

_STATE_NAME_TO_ABBR: dict[str, str] = {
    "ALABAMA": "AL",
    "ALASKA": "AK",
    "ARIZONA": "AZ",
    "ARKANSAS": "AR",
    "CALIFORNIA": "CA",
    "COLORADO": "CO",
    "CONNECTICUT": "CT",
    "DELAWARE": "DE",
    "DISTRICT OF COLUMBIA": "DC",
    "FLORIDA": "FL",
    "GEORGIA": "GA",
    "HAWAII": "HI",
    "IDAHO": "ID",
    "ILLINOIS": "IL",
    "INDIANA": "IN",
    "IOWA": "IA",
    "KANSAS": "KS",
    "KENTUCKY": "KY",
    "LOUISIANA": "LA",
    "MAINE": "ME",
    "MARYLAND": "MD",
    "MASSACHUSETTS": "MA",
    "MICHIGAN": "MI",
    "MINNESOTA": "MN",
    "MISSISSIPPI": "MS",
    "MISSOURI": "MO",
    "MONTANA": "MT",
    "NEBRASKA": "NE",
    "NEVADA": "NV",
    "NEW HAMPSHIRE": "NH",
    "NEW JERSEY": "NJ",
    "NEW MEXICO": "NM",
    "NEW YORK": "NY",
    "NORTH CAROLINA": "NC",
    "NORTH DAKOTA": "ND",
    "OHIO": "OH",
    "OKLAHOMA": "OK",
    "OREGON": "OR",
    "PENNSYLVANIA": "PA",
    "RHODE ISLAND": "RI",
    "SOUTH CAROLINA": "SC",
    "SOUTH DAKOTA": "SD",
    "TENNESSEE": "TN",
    "TEXAS": "TX",
    "UTAH": "UT",
    "VERMONT": "VT",
    "VIRGINIA": "VA",
    "WASHINGTON": "WA",
    "WEST VIRGINIA": "WV",
    "WISCONSIN": "WI",
    "WYOMING": "WY",
    "PUERTO RICO": "PR",
    "GUAM": "GU",
    "AMERICAN SAMOA": "AS",
    "U.S. VIRGIN ISLANDS": "VI",
    "VIRGIN ISLANDS": "VI",
    "NORTHERN MARIANA ISLANDS": "MP",
}


def state_to_abbr(val: Any) -> str | None:
    if val is None or pd.isna(val):
        return None
    s = str(val).strip().upper()
    if not s:
        return None
    if s in _STATE_ABBR_TO_FIPS:
        return s
    return _STATE_NAME_TO_ABBR.get(s)


def state_abbr_to_fips(abbr: str) -> str | None:
    return _STATE_ABBR_TO_FIPS.get(str(abbr).strip().upper())


def assert_disk_headroom(path: Path, *, min_free_gib: float = MIN_FREE_DISK_GIB) -> float:
    """Fail closed if free disk space drops below `min_free_gib`."""
    probe = Path(path).resolve()
    while not probe.exists() and probe.parent != probe:
        probe = probe.parent
    free_gib = shutil.disk_usage(probe).free / (1024**3)
    if free_gib < min_free_gib:
        raise RuntimeError(
            f"Disk headroom floor breached at {probe}: {free_gib:.2f} GiB < {min_free_gib:.2f} GiB."
        )
    return free_gib


def build_http_client(*, timeout: float = 120.0) -> httpx.Client:
    return httpx.Client(
        headers={"User-Agent": USER_AGENT},
        follow_redirects=True,
        timeout=timeout,
    )


def file_sha256(path: Path, *, chunk_size: int = 1_048_576) -> str:
    h = hashlib.sha256()
    with Path(path).open("rb") as fh:
        while True:
            buf = fh.read(chunk_size)
            if not buf:
                break
            h.update(buf)
    return h.hexdigest()


def bytes_sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def download_stream_to_file(
    client: httpx.Client,
    url: str,
    dest: Path,
    *,
    timeout: float = 300.0,
    mode: int = 0o600,
) -> tuple[Path, str, int]:
    """Stream download to disk, returning `(path, sha256, size_bytes)`."""
    target = Path(dest)
    target.parent.mkdir(parents=True, exist_ok=True)
    h = hashlib.sha256()
    n_bytes = 0
    with client.stream("GET", url, timeout=timeout) as resp:
        resp.raise_for_status()
        with target.open("wb") as fh:
            for chunk in resp.iter_bytes(chunk_size=1_048_576):
                fh.write(chunk)
                h.update(chunk)
                n_bytes += len(chunk)
    os.chmod(target, mode)
    return target, h.hexdigest(), n_bytes


def secure_shred_file(path: Path, *, chunk_bytes: int = 8 * 1024 * 1024) -> None:
    """Zero-overwrite file bytes, fsync, and unlink immediately."""
    target = Path(path)
    if not target.exists():
        return
    try:
        if target.is_file() and not target.is_symlink():
            size = target.stat().st_size
            if size > 0:
                zeros = b"\x00" * min(size, chunk_bytes)
                with target.open("r+b") as fh:
                    remaining = size
                    while remaining > 0:
                        step = min(remaining, len(zeros))
                        fh.write(zeros if step == len(zeros) else b"\x00" * step)
                        remaining -= step
                    fh.flush()
                    os.fsync(fh.fileno())
    finally:
        target.unlink(missing_ok=True)


def secure_shred_dir(directory: Path) -> None:
    """Zero-overwrite every file inside `directory` and remove the directory tree."""
    root = Path(directory)
    if not root.exists():
        return
    for item in sorted(root.rglob("*"), reverse=True):
        if item.is_symlink():
            item.unlink(missing_ok=True)
        elif item.is_file():
            secure_shred_file(item)
        elif item.is_dir():
            item.rmdir()
    if root.exists():
        root.rmdir()


def sanitize_ascii_dashes(text: str) -> str:
    """Replace any Unicode em-dash or en-dash with plain ASCII hyphens."""
    return text.replace("\u2014", " - ").replace("\u2013", "-")


def assert_clean_receipt_json(payload_text: str, *, label: str) -> None:
    """Fail closed if a receipt JSON leaks host paths or em/en-dashes."""
    if "\u2014" in payload_text or "\u2013" in payload_text:
        raise ValueError(f"Unicode em/en-dash detected in {label}.")
    home_markers = ("/" + "Users" + "/", "/" + "home" + "/")
    if any(m in payload_text for m in home_markers):
        raise ValueError(f"Host home path leaked into {label}.")


def write_json_atomic(payload: Mapping[str, Any], out_path: Path) -> Path:
    target = Path(out_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    text = sanitize_ascii_dashes(json.dumps(payload, indent=2, sort_keys=True) + "\n")
    assert_clean_receipt_json(text, label=target.name)
    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=target.parent,
            prefix=f".{target.name}.",
            suffix=".tmp",
            delete=False,
        ) as fh:
            tmp_path = Path(fh.name)
            fh.write(text)
        os.chmod(tmp_path, 0o644)
        os.replace(tmp_path, target)
        tmp_path = None
        return target
    except BaseException:
        if tmp_path is not None:
            tmp_path.unlink(missing_ok=True)
        raise


def write_parquet_and_receipt(
    df: pd.DataFrame,
    out_path: Path,
    *,
    schema: pa.Schema,
    source_urls: Sequence[str],
    entity_grain: str = "voter_aggregate",
    tier: str = "C",
    raw_sha256: str | Mapping[str, str] | None = None,
    extra_meta: Mapping[str, Any] | None = None,
) -> tuple[Path, Path]:
    """Write ZSTD-3 atomic Parquet matching `schema` and canonical `.sha256.json` receipt."""
    target = Path(out_path)
    target.parent.mkdir(parents=True, exist_ok=True)

    # Align column order and enforce Arrow schema
    aligned = df.loc[:, list(schema.names)].copy()
    table = pa.Table.from_pandas(aligned, schema=schema, preserve_index=False)

    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            dir=target.parent,
            prefix=f".{target.name}.",
            suffix=".tmp",
            delete=False,
        ) as fh:
            tmp_path = Path(fh.name)
        pq.write_table(
            table,
            tmp_path,
            compression="zstd",
            compression_level=3,
            row_group_size=max(table.num_rows, 1),
        )
        os.chmod(tmp_path, 0o644)
        os.replace(tmp_path, target)
        tmp_path = None
    except BaseException:
        if tmp_path is not None:
            tmp_path.unlink(missing_ok=True)
        raise

    meta = pq.read_metadata(target)
    receipt: dict[str, Any] = {
        "artifact": target.name,
        "col_count": int(meta.num_columns),
        "entity_grain": entity_grain,
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "parquet_sha256": file_sha256(target),
        "raw_sha256": dict(raw_sha256) if isinstance(raw_sha256, Mapping) else raw_sha256,
        "row_count": int(meta.num_rows),
        "size_bytes": int(target.stat().st_size),
        "source_urls": [str(u) for u in source_urls],
        "tier": tier,
    }
    if extra_meta:
        receipt["extra_meta"] = dict(extra_meta)

    rec_path = target.with_name(f"{target.name}.sha256.json")
    write_json_atomic(receipt, rec_path)
    return target, rec_path


def haversine_miles(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Great-circle distance in statute miles between two WGS84 points."""
    r_miles = 3958.7613
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlmb = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2.0) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlmb / 2.0) ** 2
    return 2.0 * r_miles * math.asin(min(1.0, math.sqrt(max(0.0, a))))


_COUNTY_SUFFIX_RE = re.compile(
    r"\s+(?:COUNTY|PARISH|BOROUGH|CENSUS\s+AREA|MUNICIPALITY|MUNICIPIO)\s*$",
    re.IGNORECASE,
)


def norm_county_name(raw: str | None) -> str:
    if raw is None or pd.isna(raw):
        return ""
    s = str(raw).strip().upper()
    s = re.sub(r"[.'`’]", "", s)
    s = re.sub(r"[-/]", " ", s)
    s = re.sub(r"\s+", " ", s).strip()
    return _COUNTY_SUFFIX_RE.sub("", s).strip()


def load_dim_county_lookup(
    dim_county_parquet: Path,
) -> tuple[pd.DataFrame, dict[tuple[str, str], str]]:
    """Load `dim_county_2022.parquet` and build `(State_Abbr, norm_name) -> county_fips_2022`."""
    df = pd.read_parquet(dim_county_parquet)
    lookup: dict[tuple[str, str], str] = {}
    for row in df.itertuples(index=False):
        st = str(row.State_Abbr).strip().upper()
        fips = str(row.county_fips_2022).strip().zfill(5)
        nm = str(row.county_name).strip()
        n_full = norm_county_name(nm)
        if n_full:
            lookup[(st, n_full)] = fips
        # Also index bare uppercase with punctuation stripped (for independent cities like VA/MD).
        raw_clean = re.sub(r"\s+", " ", re.sub(r"[.'`’]", "", nm.upper())).strip()
        if raw_clean:
            lookup.setdefault((st, raw_clean), fips)
    return df, lookup
