"""Shared tier-isolation, PII-guard, pagination, receipt, and HTTP helpers for companions."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
import json
import os
from pathlib import Path
import re
import shutil
import tempfile
from typing import Any, Literal
from urllib import parse

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from eavs.config import resolve_data_dir
from eavs.download import DEFAULT_USER_AGENT, blocked_network_transport, build_http_client
from eavs.io import (
    apply_default_file_mode,
    file_sha256,
    to_arrow_string,
    write_parquet_atomic,
    write_text_atomic,
)

ConnectorTier = Literal["A", "B", "C"]
EntityGrain = Literal["voter_aggregate", "public_facility", "election_office", "public_official"]
ExpectedContentKind = Literal["csv", "json", "zip", "xlsx", "xls", "xml", "text", "binary"]

TIER_SUBDIR_NAMES: dict[ConnectorTier, str] = {
    "A": "companions",
    "B": "companions_api",
    "C": "companions_local",
}

MIN_FREE_DISK_GIB: float = 20.0

_GLOBAL_PII_BLOCK_RE = re.compile(
    r"^contact\d*$|"
    r"(^|_)(ssn|social_sec|dob|date_?of_?birth|birth_?date|birth_?year|voter_?id|"
    r"sos_?voter|ncid|county_?voter_?id|driver_?lic|ip_?addr|user_?ip|remote_?addr|"
    r"contact\d*_?(?:name|email|e_?mail|phone|tel(?:ephone)?|mobile|cell|fax|person|user|"
    r"addr(?:ess)?|info|num(?:ber)?)|"
    r"poc\d*_?(?:name|email|e_?mail|phone|tel(?:ephone)?|mobile|cell|fax|contact|person|user|"
    r"addr(?:ess)?|info|num(?:ber)?)|"
    r"editor\d*|creator\d*|last_?edited_?user\d*|last_?edit_?user\d*|edit_?user\d*|"
    r"created_?user\d*|create_?user\d*|"
    r"modified_?by\d*|updated_?by\d*|last_?edited_?by\d*|edited_?by\d*|created_?by\d*|"
    r"staff_?name\d*|clerk_?name\d*)($|_)",
    re.IGNORECASE,
)

_VOTER_AGG_PII_BLOCK_RE = re.compile(
    r"(^|_)(first_?name|last_?name|middle_?name|full_?name|voter_?name|street_?addr|"
    r"res_?addr|mail_?addr|home_?addr|email|e_?mail|phone|telephone|mobile|cell)($|_)",
    re.IGNORECASE,
)

_CAMEL_ACRONYM_RE = re.compile(r"([A-Z]+)([A-Z][a-z])")
_CAMEL_LOWER_UPPER_RE = re.compile(r"([a-z0-9])([A-Z])")
_COL_SEP_NORM_RE = re.compile(r"[\s\-./]+")
_MULTI_UNDERSCORE_RE = re.compile(r"_+")


def _normalize_pii_column_name(raw_col: Any) -> str:
    """Split camelCase/acronyms and normalize separators to lowercase snake_case."""
    text = str(raw_col).strip()
    text = _CAMEL_ACRONYM_RE.sub(r"\1_\2", text)
    text = _CAMEL_LOWER_UPPER_RE.sub(r"\1_\2", text)
    text = _COL_SEP_NORM_RE.sub("_", text).lower()
    return _MULTI_UNDERSCORE_RE.sub("_", text).strip("_")


_GRAIN_ALLOWED_PREF_COLS: dict[EntityGrain, frozenset[str]] = {
    "voter_aggregate": frozenset(),
    "public_facility": frozenset(
        {
            "facility_name",
            "facility_address",
            "facility_street_address",
            "facility_city",
            "facility_state",
            "facility_zip",
            "facility_phone",
            "site_name",
            "site_address",
            "polling_place_name",
            "polling_place_address",
            "address",
            "street_address",
            "city",
            "zip",
            "zip_code",
        }
    ),
    "election_office": frozenset(
        {
            "office_name",
            "office_address",
            "office_street_address",
            "office_phone",
            "office_email",
            "office_fax",
            "office_website",
            "official_title",
            "address",
        }
    ),
    "public_official": frozenset(
        {
            "legislator_first_name",
            "legislator_last_name",
            "legislator_name",
            "official_name",
            "official_first_name",
            "official_last_name",
            "candidate_name",
            "candidate_first_name",
            "candidate_last_name",
            "sponsor_name",
            "office_email",
            "office_phone",
        }
    ),
}

_TIER_A_FORBIDDEN_HOSTS: frozenset[str] = frozenset(
    {
        "api.census.gov",
        "api.legiscan.com",
        "v3.openstates.org",
        "api.ipums.org",
        "www.huduser.gov",
        "www.courtlistener.com",
        "redistrictingdatahub.org",
    }
)

_SOFT_HTML_WAF_MARKERS: tuple[bytes, ...] = (
    b"<html",
    b"<!doctype html",
    b"cf-mitigated",
    b"incapsula",
    b"radware captcha",
    b"access denied",
    b"just a moment...",
)

_ZIP_MAGIC: bytes = b"PK\x03\x04"
_OLE2_XLS_MAGIC: bytes = b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1"
_STATE_ABBR_RE = re.compile(r"^[A-Z]{2}$")
_FIVE_DIGIT_FIPS_RE = re.compile(r"^\d{5}$")


@dataclass(frozen=True)
class CompanionPaths:
    """Tier-isolated directory layout for one companion connector."""

    tier: ConnectorTier
    subdir: str
    data_dir: Path
    raw_dir: Path
    external_dir: Path
    enriched_dir: Path


def paths_for(
    data_dir: Path | None,
    *,
    tier: ConnectorTier,
    subdir: str,
) -> CompanionPaths:
    """Resolve tier-isolated raw/external/enriched directories under `data_dir`."""
    if tier not in TIER_SUBDIR_NAMES:
        raise ValueError(f"Unsupported connector tier: {tier!r}")
    clean_subdir = str(subdir).strip().strip("/")
    if not clean_subdir or ".." in clean_subdir.split("/"):
        raise ValueError(f"Invalid companion subdir: {subdir!r}")
    root = (resolve_data_dir() if data_dir is None else Path(data_dir)).resolve()
    tier_dir = TIER_SUBDIR_NAMES[tier]
    return CompanionPaths(
        tier=tier,
        subdir=clean_subdir,
        data_dir=root,
        raw_dir=root / "raw" / tier_dir / clean_subdir,
        external_dir=root / "external" / tier_dir / clean_subdir,
        enriched_dir=root / "enriched" / tier_dir / clean_subdir,
    )


def assert_disk_headroom(path: Path, *, min_free_gib: float = MIN_FREE_DISK_GIB) -> float:
    """Fail closed if free disk space on the filesystem containing `path` drops below floor."""
    probe = Path(path).resolve()
    while not probe.exists() and probe.parent != probe:
        probe = probe.parent
    usage = shutil.disk_usage(probe)
    free_gib = usage.free / (1024**3)
    if free_gib < min_free_gib:
        raise RuntimeError(
            f"Disk headroom floor breached at {probe}: {free_gib:.2f} GiB free < "
            f"{min_free_gib:.2f} GiB minimum."
        )
    return free_gib


def assert_tier_a_url_safe(url: str) -> None:
    """Reject API-key hosts from Tier A zero-key connectors."""
    host = (parse.urlparse(str(url).strip()).hostname or "").lower()
    if host in _TIER_A_FORBIDDEN_HOSTS:
        raise ValueError(f"Tier A zero-key connector cannot request authenticated host {host!r}.")


def assert_entity_grain_pii_clean(
    df: pd.DataFrame,
    *,
    entity_grain: EntityGrain,
    context: str = "DataFrame",
) -> None:
    """Enforce global hard PII block + grain-aware allowlist before any Parquet write."""
    if entity_grain not in _GRAIN_ALLOWED_PREF_COLS:
        raise ValueError(f"Invalid entity_grain: {entity_grain!r}")
    allowed = _GRAIN_ALLOWED_PREF_COLS[entity_grain]
    violations: list[str] = []
    for raw_col in df.columns:
        col = str(raw_col).strip()
        col_norm = _normalize_pii_column_name(raw_col)
        if _GLOBAL_PII_BLOCK_RE.search(col_norm):
            violations.append(f"{col} (global PII block)")
            continue
        if entity_grain == "voter_aggregate":
            if _VOTER_AGG_PII_BLOCK_RE.search(col_norm):
                violations.append(f"{col} (voter_aggregate PII block)")
        else:
            if _VOTER_AGG_PII_BLOCK_RE.search(col_norm) and col_norm not in allowed:
                violations.append(f"{col} (unprefixed PII column for {entity_grain})")
    if violations:
        raise ValueError(
            f"Entity-grain PII guard blocked {context} ({entity_grain}): {', '.join(violations)}"
        )


def project_allowlist_columns(
    df: pd.DataFrame,
    allowed_columns: Sequence[str],
    *,
    strict: bool = False,
) -> pd.DataFrame:
    """Project `df` to explicitly allowlisted columns in declared order without mutating input.

    Drops any unlisted column (including upstream staff/contact/GIS audit fields) before Parquet
    writes. When `strict=True`, raises ``ValueError`` if any allowlisted column is absent from
    `df`. Under `strict=False`, missing columns are silently omitted, so callers should pass
    `strict=True` for required keys or assert ``len(projected.columns) > 0`` to detect upstream
    schema renames. Raises ``TypeError`` if `allowed_columns` is a bare ``str``/``bytes`` or
    contains non-string entries, and ``ValueError`` if `allowed_columns` is empty or if an
    allowlisted column appears multiple times in `df.columns`.
    """
    if isinstance(allowed_columns, (str, bytes)):
        raise TypeError(
            "allowed_columns must be a sequence of column names, not a bare str or bytes."
        )

    ordered_allowed: list[str] = []
    seen_allowed: set[str] = set()
    for col in allowed_columns:
        if not isinstance(col, str):
            raise TypeError(f"allowed_columns entries must be str, got {type(col).__name__!r}.")
        if col not in seen_allowed:
            seen_allowed.add(col)
            ordered_allowed.append(col)
    if not ordered_allowed:
        raise ValueError("allowed_columns must be non-empty.")

    col_counts: dict[Any, int] = {}
    for col_label in df.columns:
        col_counts[col_label] = col_counts.get(col_label, 0) + 1

    if strict:
        missing = [col for col in ordered_allowed if col not in col_counts]
        if missing:
            raise ValueError(f"Missing required allowlisted column(s): {', '.join(missing)}")

    present = [col for col in ordered_allowed if col in col_counts]
    dup_present = [col for col in present if col_counts[col] > 1]
    if dup_present:
        raise ValueError(f"Duplicate allowlisted column(s) in DataFrame: {', '.join(dup_present)}")

    return df.loc[:, present].copy()


def receipt_path_for(parquet_path: Path) -> Path:
    """Return canonical sibling `.sha256.json` receipt path for a Parquet artifact."""
    p = Path(parquet_path)
    return p.with_name(f"{p.name}.sha256.json")


def write_parquet_with_receipt(
    df: pd.DataFrame,
    out_path: Path,
    *,
    source_urls: Sequence[str],
    entity_grain: EntityGrain,
    tier: ConnectorTier,
    raw_sha256: str | Mapping[str, str] | None = None,
    extra_meta: Mapping[str, Any] | None = None,
    single_row_group: bool = True,
) -> tuple[Path, Path]:
    """Run PII guard, write atomic ZSTD-3 Parquet (`0o644`), and write sibling `.sha256.json`."""
    assert_entity_grain_pii_clean(df, entity_grain=entity_grain, context=str(out_path))
    target = write_parquet_atomic(df, Path(out_path), single_row_group=single_row_group)
    meta = pq.read_metadata(target)
    receipt: dict[str, Any] = {
        "artifact": target.name,
        "col_count": int(meta.num_columns),
        "entity_grain": entity_grain,
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "parquet_sha256": file_sha256(target),
        "raw_sha256": raw_sha256,
        "row_count": int(meta.num_rows),
        "size_bytes": int(target.stat().st_size),
        "source_urls": [str(u) for u in source_urls],
        "tier": tier,
    }
    if extra_meta:
        receipt["extra_meta"] = dict(extra_meta)
    rec_path = receipt_path_for(target)
    write_text_atomic(json.dumps(receipt, indent=2, sort_keys=True) + "\n", rec_path)
    return target, rec_path


def verify_parquet_receipt(parquet_path: Path) -> dict[str, Any]:
    """Fail-closed verification of a Tier C Parquet file against its sibling `.sha256.json`."""
    target = Path(parquet_path)
    rec_path = receipt_path_for(target)
    if not target.is_file():
        raise FileNotFoundError(f"Missing receipt-backed Parquet artifact: {target}")
    if not rec_path.is_file():
        raise FileNotFoundError(f"Missing sibling provenance receipt: {rec_path}")
    receipt = json.loads(rec_path.read_text(encoding="utf-8"))
    actual_sha = file_sha256(target)
    expected_sha = str(receipt.get("parquet_sha256") or "")
    if actual_sha.lower() != expected_sha.lower():
        raise ValueError(
            f"Parquet receipt SHA-256 mismatch for {target}: "
            f"expected {expected_sha}, got {actual_sha}."
        )
    meta = pq.read_metadata(target)
    if int(meta.num_rows) != int(receipt.get("row_count", -1)):
        raise ValueError(
            f"Parquet row count mismatch for {target}: "
            f"disk={meta.num_rows} vs receipt={receipt.get('row_count')}."
        )
    return receipt


def _validate_downloaded_bytes(path: Path, expected_kind: ExpectedContentKind) -> None:
    """Reject empty files, soft-200 HTML WAF challenges, and wrong binary magic headers."""
    size = path.stat().st_size
    if size == 0:
        raise ValueError(f"Downloaded empty 0-byte payload at {path}.")
    with path.open("rb") as fh:
        head = fh.read(512)
    head_nobom = head[3:] if head.startswith(b"\xef\xbb\xbf") else head
    head_low = head_nobom.lstrip().lower()

    if expected_kind in {"zip", "xlsx"}:
        if not head.startswith(_ZIP_MAGIC):
            raise ValueError(f"Expected ZIP/XLSX magic PK\\x03\\x04 for {path}, got {head[:24]!r}.")
        return
    if expected_kind == "xls":
        if not (head.startswith(_OLE2_XLS_MAGIC) or head.startswith(_ZIP_MAGIC)):
            raise ValueError(f"Expected XLS/OLE2 or XLSX magic for {path}, got {head[:24]!r}.")
        return
    if expected_kind in {"csv", "json", "xml", "text"}:
        if any(marker in head_low for marker in _SOFT_HTML_WAF_MARKERS):
            raise ValueError(
                f"Rejected soft-200 HTML/WAF challenge while expecting {expected_kind} at {path}."
            )
        if expected_kind == "json" and not (head_low.startswith(b"{") or head_low.startswith(b"[")):
            raise ValueError(f"Expected JSON object/array for {path}, got {head[:32]!r}.")
        if expected_kind == "xml" and not head_low.startswith(b"<"):
            raise ValueError(f"Expected XML document for {path}, got {head[:32]!r}.")


def fetch_with_content_guard(
    url: str,
    dest: Path,
    *,
    tier: ConnectorTier,
    expected_kind: ExpectedContentKind = "binary",
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    headers: Mapping[str, str] | None = None,
    timeout: float = 60.0,
    offline: bool = False,
    label: str = "",
) -> tuple[Path, str]:
    """Download `url` atomically with Tier A host guard, soft-200 WAF guard, and `0o644` mode."""
    if tier == "A":
        assert_tier_a_url_safe(url)
    target = Path(dest)
    if target.is_file() and target.stat().st_size > 0:
        _validate_downloaded_bytes(target, expected_kind)
        return target, file_sha256(target)
    if offline:
        ctx = f" ({label})" if label else ""
        raise FileNotFoundError(
            f"Offline mode (--skip-downloads): missing cached raw file {target}{ctx}."
        )

    target.parent.mkdir(parents=True, exist_ok=True)
    own_client = client is None
    eff_transport = blocked_network_transport() if offline else transport
    active_client = (
        httpx.Client(
            headers={"User-Agent": DEFAULT_USER_AGENT, **dict(headers or {})},
            follow_redirects=True,
            timeout=timeout,
            transport=eff_transport,
        )
        if own_client
        else client
    )
    assert active_client is not None

    tmp_path: Path | None = None
    try:
        logger.info(f"Fetching {url} ({label or target.name}) -> {target}")
        req_headers = dict(headers) if headers and not own_client else None
        with active_client.stream("GET", url, headers=req_headers, timeout=timeout) as resp:
            resp.raise_for_status()
            with tempfile.NamedTemporaryFile(
                dir=target.parent,
                prefix=f".{target.name}.",
                suffix=".tmp",
                delete=False,
            ) as tmp_file:
                tmp_path = Path(tmp_file.name)
                for chunk in resp.iter_bytes():
                    tmp_file.write(chunk)
        assert tmp_path is not None
        _validate_downloaded_bytes(tmp_path, expected_kind)
        apply_default_file_mode(tmp_path)
        os.replace(tmp_path, target)
        tmp_path = None
        return target, file_sha256(target)
    except BaseException:
        if tmp_path is not None:
            tmp_path.unlink(missing_ok=True)
        raise
    finally:
        if own_client:
            active_client.close()


def fetch_socrata_paginated(
    base_url: str,
    *,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    params: Mapping[str, str | int] | None = None,
    page_size: int = 50_000,
    max_pages: int = 200,
    timeout: float = 60.0,
) -> list[dict[str, Any]]:
    """Paginate a Socrata SODA JSON endpoint cleanly past its 50,000-row cap."""
    own_client = client is None
    active_client = build_http_client(transport=transport) if own_client else client
    assert active_client is not None
    rows: list[dict[str, Any]] = []
    base_params = dict(params or {})
    try:
        for page in range(max_pages):
            req_params = {
                **base_params,
                "$limit": page_size,
                "$offset": page * page_size,
            }
            resp = active_client.get(base_url, params=req_params, timeout=timeout)
            resp.raise_for_status()
            batch = resp.json()
            if not isinstance(batch, list):
                raise ValueError(f"Expected JSON list from Socrata {base_url}, got {type(batch)}")
            rows.extend(batch)
            if len(batch) < page_size:
                break
        else:
            raise RuntimeError(
                f"Socrata pagination hit max_pages={max_pages} ({len(rows)} rows) on {base_url}"
            )
    finally:
        if own_client:
            active_client.close()
    return rows


def fetch_arcgis_paginated(
    layer_url: str,
    *,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    where: str = "1=1",
    out_fields: str = "*",
    out_sr: int = 4326,
    page_size: int = 1_000,
    max_pages: int = 200,
    timeout: float = 60.0,
) -> list[dict[str, Any]]:
    """Paginate an ArcGIS FeatureServer/MapServer query endpoint with WGS84 outSR=4326."""
    query_url = layer_url.rstrip("/")
    if not query_url.endswith("/query"):
        query_url = f"{query_url}/query"
    own_client = client is None
    active_client = build_http_client(transport=transport) if own_client else client
    assert active_client is not None
    features: list[dict[str, Any]] = []
    offset = 0
    try:
        for _ in range(max_pages):
            resp = active_client.get(
                query_url,
                params={
                    "where": where,
                    "outFields": out_fields,
                    "outSR": str(out_sr),
                    "f": "json",
                    "resultOffset": str(offset),
                    "resultRecordCount": str(page_size),
                },
                timeout=timeout,
            )
            resp.raise_for_status()
            payload = resp.json()
            if isinstance(payload, dict) and "error" in payload:
                raise RuntimeError(f"ArcGIS error from {query_url}: {payload['error']}")
            batch = payload.get("features", []) if isinstance(payload, dict) else []
            if not isinstance(batch, list):
                raise ValueError(f"Unexpected ArcGIS features payload from {query_url}")
            features.extend(batch)
            has_exceeded_key = isinstance(payload, dict) and "exceededTransferLimit" in payload
            exceeded = (
                bool(payload.get("exceededTransferLimit", False))
                if isinstance(payload, dict)
                else False
            )
            if (
                not batch
                or (has_exceeded_key and not exceeded)
                or (not exceeded and len(batch) < page_size)
            ):
                break
            offset += len(batch)
        else:
            raise RuntimeError(
                f"ArcGIS pagination hit max_pages={max_pages} ({len(features)} features) on "
                f"{query_url}"
            )
    finally:
        if own_client:
            active_client.close()
    return features


def load_env_key(
    env_var: str,
    *,
    required: bool = True,
    env_file: Path | None = None,
) -> str | None:
    """Read an API key from `os.environ` (or optional key=value `.env` file) without logging it."""
    val = os.environ.get(env_var, "").strip()
    if val:
        return val
    candidate = env_file
    if candidate is None:
        override = os.environ.get("EAVS_ENV_FILE", "").strip()
        if override:
            candidate = Path(override).expanduser()
    if candidate is not None and candidate.is_file():
        for raw_line in candidate.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            if k.strip() == env_var:
                cleaned = v.strip().strip('"').strip("'")
                if cleaned:
                    return cleaned
    if required:
        raise RuntimeError(f"Missing required API credential environment variable: {env_var}")
    return None


def normalize_state_abbr(series: pd.Series) -> pd.Series:
    """Normalize 2-letter uppercase state/territory abbreviations as Arrow string."""
    s = to_arrow_string(series).str.strip().str.upper()
    bad = s.dropna()
    invalid = [str(v) for v in bad.unique().tolist() if not _STATE_ABBR_RE.match(str(v))]
    if invalid:
        raise ValueError(f"Invalid State_Abbr value(s): {invalid[:10]}")
    return s


def normalize_county_fips(series: pd.Series) -> pd.Series:
    """Normalize 5-digit zero-padded county FIPS codes as Arrow string."""
    cleaned: list[str | None] = []
    for raw in series.tolist():
        if raw is None or pd.isna(raw):
            cleaned.append(None)
            continue
        text = str(raw).strip()
        if not text:
            cleaned.append(None)
            continue
        if text.endswith(".0"):
            text = text[:-2]
        digits = re.sub(r"\D", "", text)
        if not digits:
            cleaned.append(None)
            continue
        if len(digits) <= 5:
            fips = digits.zfill(5)
        elif len(digits) == 10:
            fips = digits[:5]
        else:
            raise ValueError(f"Malformed county FIPS value: {raw!r}")
        if not _FIVE_DIGIT_FIPS_RE.match(fips):
            raise ValueError(f"Invalid 5-digit county FIPS: {fips!r}")
        cleaned.append(fips)
    return pd.Series(cleaned, index=series.index, dtype=pd.ArrowDtype(pa.string()))
