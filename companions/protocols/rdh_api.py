"""Redistricting Data Hub (RDH) Bulk Download API connector (Tier B — Authenticated).

Tier B (``companions_api/protocols/rdh_api``) authenticated connector targeting the
Redistricting Data Hub WordPress Bulk Download API:
- Catalog listing: ``https://redistrictingdatahub.org/wp-json/download/list``
- File download: ``https://redistrictingdatahub.org/wp-json/download/file/<filename>``
  (follows authenticated ``item['URL']`` redirect to signed S3 object).

Security & operational guardrails (non-negotiable):
- Credentials ``RDH_USERNAME`` and ``RDH_PASSWORD`` are loaded strictly via
  :func:`companions.common.load_env_key` (never hardcoded, never logged, never echoed
  into error messages, catalog tables, or ``.sha256.json`` provenance receipts).
- Every persisted URL is stripped of ``username``, ``password``, and AWS presigned query
  parameters via :func:`strip_rdh_secrets_from_url`.
- Enforces ``states=<2-letter>`` on every ``/wp-json/download/list`` request (omitting
  ``states`` returns ``state_filter_bad``) and queries one state at a time to stay below
  RDH's 1,000-file listing cap.
- Enforces >= 20 GiB free disk headroom (:func:`companions.common.assert_disk_headroom`)
  before streaming large downloads and supports streaming tabular CSV/ZIP/DBF
  summarization into compact ZSTD-3 Parquet (with optional raw archive shredding after
  receipt creation).
- Strict fail-closed ``offline=True`` mode makes zero HTTP requests and requires no
  live credentials when summarizing cached local catalog/archive files.
"""

from __future__ import annotations

import argparse
from collections.abc import Iterator, Mapping, Sequence
import csv
from hashlib import sha256
import io
import json
import os
from pathlib import Path
import re
import struct
import tempfile
from typing import Any
from urllib import parse
import zipfile

import httpx
from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa

from companions.common import (
    MIN_FREE_DISK_GIB,
    ConnectorTier,
    EntityGrain,
    assert_disk_headroom,
    load_env_key,
    normalize_county_fips,
    normalize_state_abbr,
    paths_for,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from companions.state_admin._helpers import build_state_admin_spec
from eavs.download import DEFAULT_USER_AGENT, blocked_network_transport
from eavs.fips import EAVS_STATE_ABBRS, STATE_ABBR_TO_FIPS
from eavs.io import apply_arrow_schema, apply_default_file_mode, clean_opt_str_scalar, file_sha256

CONNECTOR_NAME: str = "protocols_rdh_api"
CONNECTOR_TIER: ConnectorTier = "B"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "protocols/rdh_api"

RDH_LIST_URL: str = "https://redistrictingdatahub.org/wp-json/download/list"
RDH_FILE_BASE_URL: str = "https://redistrictingdatahub.org/wp-json/download/file"
RDH_USERNAME_ENV_VAR: str = "RDH_USERNAME"
RDH_PASSWORD_ENV_VAR: str = "RDH_PASSWORD"
DEFAULT_TIMEOUT: float = 120.0

STATE_NAME_TO_ABBR: dict[str, str] = {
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
    "AMERICAN SAMOA": "AS",
    "GUAM": "GU",
    "NORTHERN MARIANA ISLANDS": "MP",
    "PUERTO RICO": "PR",
    "U.S. VIRGIN ISLANDS": "VI",
    "VIRGIN ISLANDS": "VI",
}

_SECRET_QUERY_KEYS: frozenset[str] = frozenset(
    {
        "username",
        "password",
        "pass",
        "pwd",
        "key",
        "api_key",
        "apikey",
        "token",
        "awsaccesskeyid",
        "signature",
        "expires",
        "x-amz-signature",
        "x-amz-credential",
        "x-amz-security-token",
    }
)
_SECRET_INLINE_RE = re.compile(
    r"((?:username|password|pass|pwd|key|api_?key|token|awsaccesskeyid|signature|"
    r"x-amz-signature|x-amz-security-token)=)[^&\s'\"<>]+",
    re.IGNORECASE,
)
_BASIC_AUTH_RE = re.compile(r"(Authorization\s*:\s*Basic\s+)[A-Za-z0-9+/=]+", re.IGNORECASE)
_YEAR_RE = re.compile(r"\b(20\d{2})\b")

# VEST / RDH standard contest & demographic column name patterns (e.g. G26GOVD, G24PRER,
# G20PREDBID, P26USS, VAP, CVAP_TOT24, TOTPOP, HVAP, BVAP, WVAP, REG_TOT).
_VEST_ELECTION_COL_RE = re.compile(
    r"^(?P<cycle>[GPCRS]\d{2})(?P<office>[A-Z0-9]{2,6}?)(?P<party>[DRLGIUOW])(?P<cand>[A-Z0-9_]*)$",
    re.IGNORECASE,
)
_RDH_METRIC_COL_RE = re.compile(
    r"^(?:[GPCRS]\d{2}[A-Z0-9_]+|VAP(?:_[A-Z0-9]+)?|[BHWAIO]VAP\d*|CVAP[A-Z0-9_]*|"
    r"TOT(?:POP|VAP|REG|VOT|_?[A-Z0-9]+)|REG(?:_[A-Z0-9]+)?|TURN(?:OUT)?[A-Z0-9_]*|"
    r"VOTE[S]?[A-Z0-9_]*|BALLOT[S]?[A-Z0-9_]*|DEM[A-Z0-9_]*|REP[A-Z0-9_]*)$",
    re.IGNORECASE,
)
_NON_METRIC_COLS: frozenset[str] = frozenset(
    {
        "state",
        "statefp",
        "statefp20",
        "county",
        "countyfp",
        "countyfp20",
        "county_name",
        "cnty_name",
        "countyname",
        "geoid",
        "geoid20",
        "geoid10",
        "vtdst",
        "vtdst20",
        "precinct",
        "prec_id",
        "precinct_id",
        "precinct_name",
        "pct_name",
        "unique_id",
        "uid",
        "name",
        "name20",
        "namelsad",
        "namelsad20",
        "aland",
        "aland20",
        "awater",
        "awater20",
        "intptlat",
        "intptlat20",
        "intptlon",
        "intptlon20",
        "shape_area",
        "shape_leng",
        "shape_len",
        "objectid",
        "fid",
        "gid",
        "id",
    }
)

RDH_CATALOG_SCHEMA: pa.Schema = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("Year", pa.int64()),
        ("title", pa.string()),
        ("source", pa.string()),
        ("format", pa.string()),
        ("size_mb", pa.float64()),
        ("updated", pa.string()),
        ("filename", pa.string()),
        ("dataset_id", pa.string()),
        ("download_url_sanitized", pa.string()),
        ("is_election_results", pa.bool_()),
        ("is_vap_cvap", pa.bool_()),
        ("is_tabular_csv", pa.bool_()),
    ]
)

RDH_PRECINCT_RETURNS_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("dataset_filename", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("geoid", pa.string()),
        ("precinct_id", pa.string()),
        ("precinct_name", pa.string()),
        ("contest_column", pa.string()),
        ("office_code", pa.string()),
        ("party_code", pa.string()),
        ("votes", pa.float64()),
        ("is_disaggregated", pa.bool_()),
    ]
)

RDH_COUNTY_SUMMARY_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("dataset_filename", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("precinct_count", pa.int64()),
        ("contest_column", pa.string()),
        ("office_code", pa.string()),
        ("party_code", pa.string()),
        ("total_votes", pa.float64()),
    ]
)

_GEO_REL = (
    RelationshipSpec(
        from_columns=("county_fips_2022",),
        to_dataset="dim_county_2022",
        to_columns=("county_fips_2022",),
        relationship_type="foreignKey",
        cardinality="many_to_one",
        description="County FIPS foreign key to single-PK dim_county_2022.",
    ),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "rdh_catalog": build_state_admin_spec(
        dataset_id="protocols_rdh_catalog",
        table_name="rdh_catalog",
        tier=CONNECTOR_TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=("State_Abbr", "filename", "format"),
        concept_tags={
            "State_Abbr": "state-abbr",
            "Year": "election-year",
        },
        caveats=(
            "All URLs are sanitized to strip username, password, and presigned S3 query tokens.",
        ),
        description="Redistricting Data Hub available dataset catalog queried via Bulk API.",
    ),
    "rdh_precinct_returns": build_state_admin_spec(
        dataset_id="protocols_rdh_precinct_returns",
        table_name="rdh_precinct_returns",
        tier=CONNECTOR_TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=(
            "Year",
            "State_Abbr",
            "dataset_filename",
            "precinct_id",
            "contest_column",
        ),
        relationships=_GEO_REL,
        concept_tags={
            "Year": "election-year",
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
        },
        caveats=(
            "Disaggregated block/VTD estimates may carry fractional vote allocations; "
            "votes is stored as float64 with is_disaggregated flagged.",
        ),
        description=(
            "Precinct-level election returns and VAP/CVAP counts stream-summarized from "
            "Redistricting Data Hub Bulk Download API archives."
        ),
    ),
    "rdh_county_summary": build_state_admin_spec(
        dataset_id="protocols_rdh_county_summary",
        table_name="rdh_county_summary",
        tier=CONNECTOR_TIER,
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        primary_key=(
            "Year",
            "State_Abbr",
            "dataset_filename",
            "county_fips_2022",
            "county_name",
            "contest_column",
        ),
        relationships=_GEO_REL,
        concept_tags={
            "Year": "election-year",
            "State_Abbr": "state-abbr",
            "county_fips_2022": "county-fips-2022",
        },
        description="Compact county x contest rollup of RDH precinct election/VAP returns.",
    ),
}


def strip_rdh_secrets_from_url(url: str) -> str:
    """Strip credentials and signed-S3 query parameters from an RDH URL before persistence."""
    parsed = parse.urlsplit(str(url).strip())
    if not parsed.query:
        return str(url).strip()
    kept = [
        (k, v)
        for k, v in parse.parse_qsl(parsed.query, keep_blank_values=True)
        if k.lower() not in _SECRET_QUERY_KEYS
    ]
    return parse.urlunsplit(
        (parsed.scheme, parsed.netloc, parsed.path, parse.urlencode(kept), parsed.fragment)
    )


def sanitize_rdh_text(text: str, *, secrets: Sequence[str] = ()) -> str:
    """Redact credentials, Basic Auth tokens, and signed query strings from logs/exceptions."""
    cleaned = _SECRET_INLINE_RE.sub(r"\1***", str(text))
    cleaned = _BASIC_AUTH_RE.sub(r"\1***", cleaned)
    for secret in secrets:
        s = str(secret).strip()
        if s:
            cleaned = cleaned.replace(s, "***")
            quoted = parse.quote(s, safe="")
            if quoted and quoted != s:
                cleaned = cleaned.replace(quoted, "***")
            quoted_plus = parse.quote_plus(s)
            if quoted_plus and quoted_plus not in {s, quoted}:
                cleaned = cleaned.replace(quoted_plus, "***")
    return cleaned


def load_rdh_credentials(
    *,
    username: str | None = None,
    password: str | None = None,
    env_file: Path | None = None,
) -> tuple[str, str]:
    """Load RDH credentials from explicit args or env / `EAVS_ENV_FILE` without logging them."""
    user = (
        username.strip()
        if isinstance(username, str) and username.strip()
        else load_env_key(RDH_USERNAME_ENV_VAR, required=True, env_file=env_file)
    )
    pwd = (
        password.strip()
        if isinstance(password, str) and password.strip()
        else load_env_key(RDH_PASSWORD_ENV_VAR, required=True, env_file=env_file)
    )
    assert user is not None and pwd is not None
    return user, pwd


def _normalize_state_list(states: Sequence[str]) -> list[str]:
    clean: list[str] = []
    for raw in states:
        st = str(raw).strip().upper()
        if st not in EAVS_STATE_ABBRS:
            raise ValueError(f"Invalid RDH state code {raw!r}; expected 2-letter US state abbr.")
        if st not in clean:
            clean.append(st)
    if not clean:
        raise ValueError("RDH /wp-json/download/list requires at least one 2-letter state code.")
    return clean


def _parse_size_mb(raw: Any) -> float | None:
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, (int, float, np.integer, np.floating)):
        fval = float(raw)
        return fval if np.isfinite(fval) else None
    text = str(raw).strip().upper().replace(",", "")
    if not text:
        return None
    mult = 1.0
    if text.endswith("GB"):
        mult = 1024.0
        text = text[:-2].strip()
    elif text.endswith("KB"):
        mult = 1.0 / 1024.0
        text = text[:-2].strip()
    elif text.endswith("MB"):
        text = text[:-2].strip()
    elif text.endswith("B"):
        mult = 1.0 / (1024.0 * 1024.0)
        text = text[:-1].strip()
    try:
        return float(text) * mult
    except ValueError:
        return None


def _extract_dataset_id(raw_url: str) -> str | None:
    parsed = parse.urlsplit(str(raw_url))
    for k, v in parse.parse_qsl(parsed.query, keep_blank_values=False):
        if k.lower() == "datasetid":
            return clean_opt_str_scalar(v)
    return None


def normalize_rdh_state_abbr(raw_state: Any, *, fallback: str | None = None) -> str | None:
    """Normalize RDH ``State`` values (full state names like ``'Delaware'`` or 2-letter abbrs)."""
    text = clean_opt_str_scalar(raw_state)
    if text:
        up = " ".join(text.upper().split())
        if up in EAVS_STATE_ABBRS:
            return up
        if up in STATE_NAME_TO_ABBR:
            return STATE_NAME_TO_ABBR[up]
    if fallback:
        fb = fallback.strip().upper()
        if fb in EAVS_STATE_ABBRS:
            return fb
    return None


def parse_rdh_catalog_entries(
    entries: Sequence[Mapping[str, Any]],
    *,
    default_state: str | None = None,
) -> pd.DataFrame:
    """Normalize RDH ``/wp-json/download/list`` JSON entries into ``RDH_CATALOG_SCHEMA``."""
    rows: list[dict[str, Any]] = []
    for item in entries:
        if not isinstance(item, Mapping):
            continue
        st = normalize_rdh_state_abbr(
            item.get("State"),
            fallback=clean_opt_str_scalar(item.get("_queried_state")) or default_state,
        )
        if not st:
            continue
        title = clean_opt_str_scalar(item.get("Title")) or ""
        source = clean_opt_str_scalar(item.get("Source"))
        fmt = (clean_opt_str_scalar(item.get("Format")) or "").upper() or "UNKNOWN"
        size_mb = _parse_size_mb(item.get("SizeMB"))
        updated = clean_opt_str_scalar(item.get("Updated"))
        filename = clean_opt_str_scalar(item.get("Filename")) or ""
        raw_url = clean_opt_str_scalar(item.get("URL")) or ""
        dataset_id = _extract_dataset_id(raw_url)
        safe_url = strip_rdh_secrets_from_url(raw_url) if raw_url else ""

        if not filename and safe_url:
            path_tail = parse.unquote(parse.urlsplit(safe_url).path.rsplit("/", 1)[-1])
            filename = path_tail.rsplit("/", 1)[-1]

        yr_match = _YEAR_RE.search(title) or _YEAR_RE.search(filename)
        yr = int(yr_match.group(1)) if yr_match else None
        hay = f"{title} {filename}".lower()
        is_elec = any(
            tok in hay
            for tok in ("election", "precinct", "general", "primary", "vest", "results", "gen_")
        )
        is_vap = any(tok in hay for tok in ("vap", "cvap", "demographic", "pl 94-171", "pl94171"))
        is_csv = fmt == "CSV" or filename.lower().endswith(".csv") or "_csv." in filename.lower()

        rows.append(
            {
                "State_Abbr": st,
                "Year": yr,
                "title": title,
                "source": source,
                "format": fmt,
                "size_mb": size_mb if size_mb is not None else np.nan,
                "updated": updated,
                "filename": filename,
                "dataset_id": dataset_id,
                "download_url_sanitized": safe_url,
                "is_election_results": is_elec,
                "is_vap_cvap": is_vap,
                "is_tabular_csv": is_csv,
            }
        )

    if not rows:
        return apply_arrow_schema(pd.DataFrame(), RDH_CATALOG_SCHEMA)
    df = pd.DataFrame(rows)
    df["State_Abbr"] = normalize_state_abbr(df["State_Abbr"])
    df = (
        df.drop_duplicates(subset=["State_Abbr", "filename", "format"], keep="last")
        .sort_values(["State_Abbr", "Year", "filename", "format"], kind="mergesort")
        .reset_index(drop=True)
    )
    return apply_arrow_schema(df, RDH_CATALOG_SCHEMA)


def fetch_rdh_catalog(
    states: Sequence[str],
    *,
    keywords: str | None = None,
    username: str | None = None,
    password: str | None = None,
    env_file: Path | None = None,
    use_basic_auth: bool = False,
    cache_dir: Path | None = None,
    offline: bool = False,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = DEFAULT_TIMEOUT,
) -> tuple[pd.DataFrame, list[str], dict[str, str]]:
    """Query RDH ``/wp-json/download/list`` per state (required) with zero credential leaks."""
    clean_states = _normalize_state_list(states)
    kw = clean_opt_str_scalar(keywords)

    creds: tuple[str, str] | None = None
    if not offline:
        creds = load_rdh_credentials(username=username, password=password, env_file=env_file)

    eff_transport = blocked_network_transport() if offline else transport
    own_client = client is None
    active_client = (
        httpx.Client(
            headers={"User-Agent": DEFAULT_USER_AGENT, "Accept": "application/json"},
            follow_redirects=True,
            timeout=timeout,
            transport=eff_transport,
        )
        if own_client
        else client
    )
    assert active_client is not None

    all_entries: list[dict[str, Any]] = []
    sanitized_urls: list[str] = []
    raw_shas: dict[str, str] = {}

    try:
        for st in clean_states:
            kw_slug = re.sub(r"[^a-z0-9]+", "_", (kw or "all").lower()).strip("_")
            cache_path = cache_dir / f"rdh_list_{st.lower()}_{kw_slug}.json" if cache_dir else None

            safe_params: dict[str, str] = {"format": "json", "states": st}
            if kw:
                safe_params["keywords"] = kw
            safe_url = f"{RDH_LIST_URL}?{parse.urlencode(safe_params)}"
            sanitized_urls.append(safe_url)

            if cache_path is not None and cache_path.is_file() and cache_path.stat().st_size > 0:
                raw_bytes = cache_path.read_bytes()
                raw_shas[cache_path.name] = sha256(raw_bytes).hexdigest()
                payload = json.loads(raw_bytes.decode("utf-8"))
            elif offline:
                raise FileNotFoundError(
                    f"Offline mode (--skip-downloads): missing cached RDH catalog for {st} "
                    f"(expected {cache_path})."
                )
            else:
                assert creds is not None
                user, pwd = creds
                req_params: dict[str, str] = {
                    **safe_params,
                    "username": user,
                    "password": pwd,
                }
                req_auth = httpx.BasicAuth(user, pwd) if use_basic_auth else None
                logger.info(f"Querying RDH catalog ({safe_url})")
                try:
                    resp = active_client.get(
                        RDH_LIST_URL,
                        params=req_params,
                        auth=req_auth,
                        timeout=timeout,
                    )
                    resp.raise_for_status()
                except httpx.HTTPError as exc:
                    raise RuntimeError(
                        f"RDH catalog request failed ({safe_url}): "
                        f"{sanitize_rdh_text(str(exc), secrets=(user, pwd))}"
                    ) from None

                body = resp.content
                head_low = body[:512].lstrip().lower()
                if head_low.startswith((b"<html", b"<!doctype html")):
                    raise ValueError(f"RDH catalog returned HTML/WAF payload for {safe_url}.")
                payload = resp.json()
                if isinstance(payload, Mapping) and ("code" in payload or "error" in payload):
                    code_val = str(payload.get("code") or "")
                    msg = sanitize_rdh_text(
                        str(payload.get("message") or code_val or payload),
                        secrets=(user, pwd),
                    )
                    if code_val == "state_filter_bad" and len(clean_states) > 1:
                        logger.warning(f"RDH catalog does not index jurisdiction {st!r}: {msg}")
                        payload = []
                    else:
                        raise RuntimeError(f"RDH catalog API error for {st}: {msg}")

                # Persist sanitized JSON cache (scrub any echoed secrets from URL fields)
                if isinstance(payload, list):
                    sanitized_payload = [
                        {
                            **entry,
                            **(
                                {"URL": strip_rdh_secrets_from_url(str(entry["URL"]))}
                                if isinstance(entry, Mapping) and "URL" in entry
                                else {}
                            ),
                        }
                        for entry in payload
                        if isinstance(entry, Mapping)
                    ]
                    payload = sanitized_payload
                serialized = (json.dumps(payload, indent=2) + "\n").encode("utf-8")
                digest = sha256(serialized).hexdigest()
                if cache_path is not None:
                    cache_path.parent.mkdir(parents=True, exist_ok=True)
                    cache_path.write_bytes(serialized)
                    apply_default_file_mode(cache_path)
                    raw_shas[cache_path.name] = digest
                else:
                    raw_shas[f"rdh_list_{st.lower()}_{kw_slug}.json"] = digest

            if not isinstance(payload, list):
                raise ValueError(f"Expected JSON list from RDH catalog for {st}.")
            for entry in payload:
                if isinstance(entry, Mapping):
                    rec = dict(entry)
                    rec["_queried_state"] = st
                    rec.setdefault("State", st)
                    all_entries.append(rec)
    finally:
        if own_client:
            active_client.close()

    return parse_rdh_catalog_entries(all_entries), sanitized_urls, raw_shas


def disambiguate_rdh_filename(filename: str, fmt: str | None = None) -> str:
    """Append ``_<fmt>`` before extension when CSV and SHP datasets share a base filename."""
    clean = Path(str(filename).strip()).name
    if not clean:
        raise ValueError(f"Empty RDH filename: {filename!r}")
    fmt_low = (fmt or "").strip().lower()
    if not fmt_low or fmt_low == "unknown":
        return clean
    if "." in clean:
        stem, ext = clean.rsplit(".", 1)
        suffix = f"_{fmt_low}"
        if not stem.lower().endswith(suffix):
            return f"{stem}{suffix}.{ext}"
        return clean
    return f"{clean}_{fmt_low}"


def download_rdh_dataset(
    download_url: str,
    dest: Path,
    *,
    dataset_id: str | None = None,
    username: str | None = None,
    password: str | None = None,
    env_file: Path | None = None,
    use_basic_auth: bool = False,
    min_free_gib: float = MIN_FREE_DISK_GIB,
    offline: bool = False,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = DEFAULT_TIMEOUT,
) -> tuple[Path, str, str]:
    """Stream-download one RDH file atomically, returning ``(path, sha256, sanitized_url)``."""
    target = Path(dest)
    safe_url = strip_rdh_secrets_from_url(download_url)
    if target.is_file() and target.stat().st_size > 0:
        return target, file_sha256(target), safe_url
    if offline:
        raise FileNotFoundError(
            f"Offline mode (--skip-downloads): missing cached RDH dataset {target}."
        )

    assert_disk_headroom(target.parent, min_free_gib=min_free_gib)
    user, pwd = load_rdh_credentials(username=username, password=password, env_file=env_file)

    parsed = parse.urlsplit(safe_url)
    base_no_query = parse.urlunsplit(
        (parsed.scheme, parsed.netloc, parsed.path.replace(" ", "%20"), "", "")
    )
    kept_params = dict(parse.parse_qsl(parsed.query, keep_blank_values=False))
    if dataset_id and "datasetid" not in {k.lower() for k in kept_params}:
        kept_params["datasetid"] = str(dataset_id)
    req_params = {**kept_params, "username": user, "password": pwd}
    req_auth = httpx.BasicAuth(user, pwd) if use_basic_auth else None

    own_client = client is None
    active_client = (
        httpx.Client(
            headers={"User-Agent": DEFAULT_USER_AGENT},
            follow_redirects=True,
            timeout=timeout,
            transport=transport,
        )
        if own_client
        else client
    )
    assert active_client is not None

    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Path | None = None
    hasher = sha256()
    try:
        logger.info(f"Streaming RDH dataset ({safe_url}) -> {target}")
        with active_client.stream(
            "GET",
            base_no_query,
            params=req_params,
            auth=req_auth,
            timeout=timeout,
        ) as resp:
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
                    hasher.update(chunk)
        assert tmp_path is not None
        if tmp_path.stat().st_size == 0:
            raise ValueError(f"Downloaded empty 0-byte RDH payload for {safe_url}.")
        with tmp_path.open("rb") as fh:
            head = fh.read(512)
        head_low = head.lstrip().lower()
        if head_low.startswith((b"<html", b"<!doctype html")):
            raise ValueError(f"RDH download returned HTML/WAF error page for {safe_url}.")
        if target.suffix.lower() == ".zip" and not head.startswith(b"PK\x03\x04"):
            raise ValueError(
                f"Expected ZIP magic PK\\x03\\x04 for {target.name}, got {head[:24]!r}."
            )
        apply_default_file_mode(tmp_path)
        os.replace(tmp_path, target)
        tmp_path = None
        return target, hasher.hexdigest(), safe_url
    except httpx.HTTPError as exc:
        if tmp_path is not None:
            tmp_path.unlink(missing_ok=True)
        raise RuntimeError(
            f"RDH file download failed ({safe_url}): "
            f"{sanitize_rdh_text(str(exc), secrets=(user, pwd))}"
        ) from None
    except BaseException:
        if tmp_path is not None:
            tmp_path.unlink(missing_ok=True)
        raise
    finally:
        if own_client:
            active_client.close()


def _iter_dbf_records(dbf_stream: io.BufferedIOBase | Any) -> Iterator[dict[str, str]]:
    """Pure-stdlib streaming dBASE III/IV (`.dbf`) tabular record reader (no pyshp needed)."""
    header = dbf_stream.read(32)
    if len(header) < 32:
        return
    num_records, header_len, record_len = struct.unpack("<IHH", header[4:12])
    if header_len < 33 or record_len < 2:
        return
    field_block = dbf_stream.read(header_len - 32)
    fields: list[tuple[str, str, int]] = []
    pos_hdr = 0
    while pos_hdr < len(field_block):
        if field_block[pos_hdr] == 0x0D:
            break
        desc = field_block[pos_hdr : pos_hdr + 32]
        if len(desc) < 32:
            break
        name = desc[:11].split(b"\x00", 1)[0].decode("ascii", errors="ignore").strip()
        ftype = chr(desc[11])
        flen = desc[16]
        fields.append((name, ftype, flen))
        pos_hdr += 32

    for _ in range(num_records):
        rec_bytes = dbf_stream.read(record_len)
        if not rec_bytes or len(rec_bytes) < record_len:
            break
        if rec_bytes[0:1] == b"*":  # deleted record flag
            continue
        pos = 1
        row: dict[str, str] = {}
        for fname, _ftype, flen in fields:
            raw_val = rec_bytes[pos : pos + flen].decode("latin-1", errors="ignore").strip()
            row[fname] = raw_val
            pos += flen
        yield row


def _classify_rdh_metric_column(col_name: str) -> tuple[str | None, str | None] | None:
    """Return ``(office_code, party_code)`` if `col_name` is an election/VAP metric column."""
    clean = col_name.strip()
    low = clean.lower()
    if not clean or low in _NON_METRIC_COLS:
        return None
    m = _VEST_ELECTION_COL_RE.match(clean)
    if m:
        return m.group("office").upper(), m.group("party").upper()
    if _RDH_METRIC_COL_RE.match(clean):
        up = clean.upper()
        if "CVAP" in up:
            return "CVAP", None
        if "VAP" in up:
            return "VAP", None
        if "REG" in up:
            return "REG", None
        if "POP" in up:
            return "POP", None
        return up[:12], None
    return None


def _derive_rdh_county_fips(
    row: Mapping[str, str],
    col_map: Mapping[str, str],
    state_abbr: str,
) -> str | None:
    st_fips = STATE_ABBR_TO_FIPS.get(state_abbr.upper())
    # Check 5-digit county FIPS / GEOID first
    for key in ("county_fips", "county_fips_2022", "countyfips", "geoid20", "geoid", "geoid10"):
        col = col_map.get(key)
        if not col:
            continue
        val = re.sub(r"\D", "", str(row.get(col) or "").strip())
        if len(val) >= 5 and (st_fips is None or val.startswith(st_fips)):
            return val[:5]
    # Check 3-digit COUNTYFP + state FIPS
    for key in ("countyfp20", "countyfp", "countyfp10", "cntyfp"):
        col = col_map.get(key)
        if not col:
            continue
        digits = re.sub(r"\D", "", str(row.get(col) or "").strip())
        if digits and len(digits) <= 3 and st_fips:
            return f"{st_fips}{digits.zfill(3)}"
        if len(digits) == 5:
            return digits
    return None


def _iter_archive_rows(archive_path: Path) -> tuple[Iterator[dict[str, str]], str]:
    """Yield tabular rows from a raw CSV or a ZIP containing a CSV (or DBF fallback)."""
    target = Path(archive_path)
    if target.suffix.lower() == ".csv":

        def _csv_gen() -> Iterator[dict[str, str]]:
            with target.open("r", encoding="utf-8-sig", errors="replace", newline="") as fh:
                yield from csv.DictReader(fh)

        return _csv_gen(), target.name

    if not zipfile.is_zipfile(target):
        raise ValueError(f"Unsupported RDH archive format (not CSV or ZIP): {target}")

    with zipfile.ZipFile(target, "r") as zf:
        names = [n for n in sorted(zf.namelist()) if not n.endswith("/")]
        csv_members = [
            n for n in names if n.lower().endswith(".csv") and not Path(n).name.startswith("._")
        ]
        dbf_members = [
            n for n in names if n.lower().endswith(".dbf") and not Path(n).name.startswith("._")
        ]

    if csv_members:
        member = csv_members[0]

        def _zip_csv_gen() -> Iterator[dict[str, str]]:
            with zipfile.ZipFile(target, "r") as zf:
                with zf.open(member, "r") as raw_fh:
                    text_fh = io.TextIOWrapper(raw_fh, encoding="utf-8-sig", errors="replace")
                    yield from csv.DictReader(text_fh)

        return _zip_csv_gen(), Path(member).name

    if dbf_members:
        member = dbf_members[0]

        def _zip_dbf_gen() -> Iterator[dict[str, str]]:
            with zipfile.ZipFile(target, "r") as zf:
                with zf.open(member, "r") as raw_fh:
                    yield from _iter_dbf_records(raw_fh)

        return _zip_dbf_gen(), Path(member).name

    raise ValueError(f"RDH ZIP archive {target.name} contains neither CSV nor DBF tabular files.")


def summarize_rdh_tabular_archive(
    archive_path: Path,
    *,
    state_abbr: str,
    year: int,
    dataset_filename: str | None = None,
    max_precinct_rows: int | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Stream-summarize an RDH CSV/ZIP/DBF dataset into precinct returns & county rollup."""
    st = state_abbr.strip().upper()
    ds_name = dataset_filename or Path(archive_path).name
    is_disagg = any(tok in ds_name.lower() for tok in ("block", "disagg", "bg_", "tract"))

    row_iter, _member = _iter_archive_rows(archive_path)
    precinct_rows: list[dict[str, Any]] = []
    county_agg: dict[tuple[str, str, str], dict[str, Any]] = {}
    county_precinct_sets: dict[str, set[str]] = {}

    col_map: dict[str, str] | None = None
    metric_cols: list[tuple[str, str | None, str | None]] = []

    for row_idx, rec in enumerate(row_iter):
        if col_map is None:
            col_map = {str(k).strip().lower(): str(k) for k in rec.keys() if k is not None}
            for raw_col in rec.keys():
                if raw_col is None:
                    continue
                meta = _classify_rdh_metric_column(str(raw_col))
                if meta is not None:
                    metric_cols.append((str(raw_col), meta[0], meta[1]))
            if not metric_cols:
                break

        cfips = _derive_rdh_county_fips(rec, col_map, st)
        cname_col = next(
            (
                col_map[k]
                for k in ("county_name", "cnty_name", "countyname", "county")
                if k in col_map
            ),
            None,
        )
        geoid_col = next(
            (col_map[k] for k in ("geoid20", "geoid", "geoid10") if k in col_map), None
        )
        pid_col = next(
            (
                col_map[k]
                for k in (
                    "unique_id",
                    "precinct_id",
                    "prec_id",
                    "vtdst20",
                    "vtdst",
                    "geoid20",
                    "geoid",
                )
                if k in col_map
            ),
            None,
        )
        pname_col = next(
            (
                col_map[k]
                for k in ("precinct_name", "pct_name", "precinct", "name20", "name")
                if k in col_map
            ),
            None,
        )

        cname = clean_opt_str_scalar(rec.get(cname_col)) if cname_col else None
        geoid = clean_opt_str_scalar(rec.get(geoid_col)) if geoid_col else None
        pid = (clean_opt_str_scalar(rec.get(pid_col)) if pid_col else None) or f"row_{row_idx}"
        pname = clean_opt_str_scalar(rec.get(pname_col)) if pname_col else None
        county_key = cfips or cname or "UNKNOWN"
        county_precinct_sets.setdefault(county_key, set()).add(pid)

        for mcol, office_code, party_code in metric_cols:
            raw_v = str(rec.get(mcol) or "").strip().replace(",", "")
            if not raw_v:
                continue
            try:
                fval = float(raw_v)
            except ValueError:
                continue
            if not np.isfinite(fval):
                continue

            agg_key = (county_key, mcol, office_code or "")
            agg = county_agg.get(agg_key)
            if agg is None:
                agg = {
                    "Year": int(year),
                    "State_Abbr": st,
                    "dataset_filename": ds_name,
                    "county_fips_2022": cfips,
                    "county_name": cname,
                    "contest_column": mcol,
                    "office_code": office_code,
                    "party_code": party_code,
                    "total_votes": 0.0,
                    "_county_key": county_key,
                }
                county_agg[agg_key] = agg
            agg["total_votes"] += fval

            if max_precinct_rows is None or len(precinct_rows) < max_precinct_rows:
                precinct_rows.append(
                    {
                        "Year": int(year),
                        "State_Abbr": st,
                        "dataset_filename": ds_name,
                        "county_fips_2022": cfips,
                        "county_name": cname,
                        "geoid": geoid,
                        "precinct_id": pid,
                        "precinct_name": pname,
                        "contest_column": mcol,
                        "office_code": office_code,
                        "party_code": party_code,
                        "votes": fval,
                        "is_disaggregated": is_disagg,
                    }
                )

    if precinct_rows:
        p_df = pd.DataFrame(precinct_rows)
        p_df["State_Abbr"] = normalize_state_abbr(p_df["State_Abbr"])
        p_df["county_fips_2022"] = normalize_county_fips(p_df["county_fips_2022"])
        p_pk = ["Year", "State_Abbr", "dataset_filename", "precinct_id", "contest_column"]
        p_df = (
            p_df.drop_duplicates(subset=p_pk, keep="last")
            .sort_values(p_pk, kind="mergesort")
            .reset_index(drop=True)
        )
        precinct_df = apply_arrow_schema(p_df, RDH_PRECINCT_RETURNS_SCHEMA)
    else:
        precinct_df = apply_arrow_schema(pd.DataFrame(), RDH_PRECINCT_RETURNS_SCHEMA)

    if county_agg:
        c_rows: list[dict[str, Any]] = []
        for entry in county_agg.values():
            ck = entry.pop("_county_key")
            entry["precinct_count"] = len(county_precinct_sets.get(ck, ()))
            c_rows.append(entry)
        c_df = pd.DataFrame(c_rows)
        c_df["State_Abbr"] = normalize_state_abbr(c_df["State_Abbr"])
        c_df["county_fips_2022"] = normalize_county_fips(c_df["county_fips_2022"])
        c_df = (
            c_df.drop_duplicates(
                subset=[
                    "Year",
                    "State_Abbr",
                    "dataset_filename",
                    "county_fips_2022",
                    "county_name",
                    "contest_column",
                ],
                keep="last",
            )
            .sort_values(
                [
                    "Year",
                    "State_Abbr",
                    "dataset_filename",
                    "county_fips_2022",
                    "county_name",
                    "contest_column",
                ],
                kind="mergesort",
                na_position="last",
            )
            .reset_index(drop=True)
        )
        county_df = apply_arrow_schema(c_df, RDH_COUNTY_SUMMARY_SCHEMA)
    else:
        county_df = apply_arrow_schema(pd.DataFrame(), RDH_COUNTY_SUMMARY_SCHEMA)

    return precinct_df, county_df


def run_rdh_api(
    data_dir: Path | None = None,
    *,
    states: Sequence[str] = ("DE",),
    keywords: str | None = "2026",
    download_matching: bool = False,
    prefer_csv_only: bool = True,
    max_downloads: int | None = None,
    shred_raw_after_summarize: bool = False,
    min_free_gib: float = MIN_FREE_DISK_GIB,
    username: str | None = None,
    password: str | None = None,
    env_file: Path | None = None,
    use_basic_auth: bool = False,
    out_dir: Path | None = None,
    offline: bool = False,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = DEFAULT_TIMEOUT,
) -> dict[str, Path]:
    """Query RDH catalog (Tier B), optionally stream-download & summarize matching archives."""
    cpaths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    target_dir = Path(out_dir) if out_dir is not None else cpaths.external_dir
    raw_dir = cpaths.raw_dir

    catalog_df, cat_urls, cat_shas = fetch_rdh_catalog(
        states,
        keywords=keywords,
        username=username,
        password=password,
        env_file=env_file,
        use_basic_auth=use_basic_auth,
        cache_dir=raw_dir / "catalog",
        offline=offline,
        client=client,
        transport=transport,
        timeout=timeout,
    )

    cat_pq, cat_rec = write_parquet_with_receipt(
        catalog_df,
        target_dir / "rdh_catalog.parquet",
        source_urls=[strip_rdh_secrets_from_url(u) for u in cat_urls],
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=cat_shas,
        extra_meta={
            "connector": CONNECTOR_NAME,
            "states": _normalize_state_list(states),
            "keywords": keywords,
            "dataset_count": int(len(catalog_df)),
        },
    )
    outputs: dict[str, Path] = {
        "catalog_parquet": cat_pq,
        "catalog_receipt": cat_rec,
    }

    if not download_matching or catalog_df.empty:
        return outputs

    # Select candidate datasets (prefer CSV tabular files unless prefer_csv_only=False)
    candidates = catalog_df.copy()
    if prefer_csv_only and candidates["is_tabular_csv"].any():
        candidates = candidates.loc[candidates["is_tabular_csv"]].copy()
    if max_downloads is not None:
        candidates = candidates.head(int(max_downloads))

    precinct_frames: list[pd.DataFrame] = []
    county_frames: list[pd.DataFrame] = []
    dl_urls: list[str] = []
    dl_shas: dict[str, str] = {}
    shred_targets: list[Path] = []

    for row in candidates.itertuples(index=False):
        url = str(row.download_url_sanitized or "")
        if not url:
            continue
        fname = disambiguate_rdh_filename(str(row.filename), str(row.format))
        dest = raw_dir / "downloads" / str(row.State_Abbr).lower() / fname
        dl_path, raw_sha, safe_url = download_rdh_dataset(
            url,
            dest,
            dataset_id=clean_opt_str_scalar(row.dataset_id),
            username=username,
            password=password,
            env_file=env_file,
            use_basic_auth=use_basic_auth,
            min_free_gib=min_free_gib,
            offline=offline,
            client=client,
            transport=transport,
            timeout=timeout,
        )
        dl_urls.append(safe_url)
        dl_shas[fname] = raw_sha
        yr = int(row.Year) if pd.notna(row.Year) else 2026
        p_df, c_df = summarize_rdh_tabular_archive(
            dl_path,
            state_abbr=str(row.State_Abbr),
            year=yr,
            dataset_filename=fname,
        )
        if not p_df.empty:
            precinct_frames.append(p_df)
        if not c_df.empty:
            county_frames.append(c_df)
        if shred_raw_after_summarize:
            shred_targets.append(dl_path)

    if precinct_frames:
        all_p = apply_arrow_schema(
            pd.concat(precinct_frames, ignore_index=True),
            RDH_PRECINCT_RETURNS_SCHEMA,
        )
        p_pq, p_rec = write_parquet_with_receipt(
            all_p,
            target_dir / "rdh_precinct_returns.parquet",
            source_urls=[strip_rdh_secrets_from_url(u) for u in dl_urls],
            entity_grain=ENTITY_GRAIN,
            tier=CONNECTOR_TIER,
            raw_sha256=dl_shas,
            extra_meta={
                "connector": CONNECTOR_NAME,
                "dataset_count": len(dl_shas),
                "shredded_raw": bool(shred_raw_after_summarize),
            },
        )
        outputs["precinct_parquet"] = p_pq
        outputs["precinct_receipt"] = p_rec

    if county_frames:
        all_c = apply_arrow_schema(
            pd.concat(county_frames, ignore_index=True),
            RDH_COUNTY_SUMMARY_SCHEMA,
        )
        c_pq, c_rec = write_parquet_with_receipt(
            all_c,
            target_dir / "rdh_county_summary.parquet",
            source_urls=[strip_rdh_secrets_from_url(u) for u in dl_urls],
            entity_grain=ENTITY_GRAIN,
            tier=CONNECTOR_TIER,
            raw_sha256=dl_shas,
            extra_meta={"connector": CONNECTOR_NAME, "dataset_count": len(dl_shas)},
        )
        outputs["county_parquet"] = c_pq
        outputs["county_receipt"] = c_rec

    if shred_raw_after_summarize and (precinct_frames or county_frames):
        for raw_file in shred_targets:
            raw_file.unlink(missing_ok=True)
            logger.info(f"Shredded raw RDH archive after Parquet + receipt write: {raw_file.name}")

    logger.success(
        f"RDH API run complete: {len(catalog_df):,} catalog items, {len(dl_shas)} downloaded."
    )
    return outputs


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Query and stream-summarize Redistricting Data Hub Bulk API datasets (Tier B)."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument("--out-dir", type=Path, default=None, help="Direct output directory.")
    parser.add_argument(
        "--states",
        nargs="+",
        default=["DE"],
        help="Required 2-letter US state abbreviations.",
    )
    parser.add_argument(
        "--keywords",
        type=str,
        default="2026",
        help="Optional RDH keyword filter (e.g. '2026', '2024').",
    )
    parser.add_argument(
        "--download",
        action="store_true",
        help="Download and stream-summarize matching datasets.",
    )
    parser.add_argument(
        "--include-shp",
        action="store_true",
        help="Also download SHP/DBF ZIPs even when CSV archives exist.",
    )
    parser.add_argument(
        "--max-downloads",
        type=int,
        default=None,
        help="Optional cap on downloaded files.",
    )
    parser.add_argument(
        "--shred-raw",
        action="store_true",
        help="Delete raw ZIP archives after writing verified Parquet + receipt.",
    )
    parser.add_argument(
        "--env-file",
        type=Path,
        default=None,
        help="Optional .env file containing RDH_USERNAME and RDH_PASSWORD.",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Fail-closed offline mode using cached files only.",
    )
    args = parser.parse_args(argv)
    out = run_rdh_api(
        args.data_dir,
        states=args.states,
        keywords=args.keywords,
        download_matching=args.download,
        prefer_csv_only=not args.include_shp,
        max_downloads=args.max_downloads,
        shred_raw_after_summarize=args.shred_raw,
        env_file=args.env_file,
        out_dir=args.out_dir,
        offline=args.skip_downloads,
    )
    print(json.dumps({k: str(v) for k, v in out.items()}, indent=2))


__all__ = [
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "RDH_CATALOG_SCHEMA",
    "RDH_COUNTY_SUMMARY_SCHEMA",
    "RDH_FILE_BASE_URL",
    "RDH_LIST_URL",
    "RDH_PASSWORD_ENV_VAR",
    "RDH_PRECINCT_RETURNS_SCHEMA",
    "RDH_USERNAME_ENV_VAR",
    "disambiguate_rdh_filename",
    "download_rdh_dataset",
    "fetch_rdh_catalog",
    "load_rdh_credentials",
    "parse_rdh_catalog_entries",
    "run_rdh_api",
    "sanitize_rdh_text",
    "strip_rdh_secrets_from_url",
    "summarize_rdh_tabular_archive",
]


if __name__ == "__main__":
    main()
