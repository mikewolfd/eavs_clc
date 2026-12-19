"""Tier A Verified Voting Post-Election Audit Laws connector (2022-2026, 56/56 jurisdictions).

Fetches cycle-specific state audit law classifications from Verified Voting's Verifier map API:
``api_sandbox.php?db_year={year}&map=auditLaw&map_type=audit`` for ``2022``, ``2024``, and ``2026``.

Key guardrails:
- Skips ``2020`` cleanly: Verified Voting's 2020 ``auditLaw`` response has ``legend_codes=[]`` and
  null ``audit_main``/``audit_binding``/``audit_comprehensiveness`` across all 56 jurisdictions.
- **CRITICAL PII GUARD:** Strips ``"user_ip"`` (and any IP-address metadata keys) from the JSON
  payload **in memory** before writing the raw JSON capture to disk, and fails closed if a cached
  on-disk JSON still contains ``"user_ip"``.
- Enforces Tier A URL guard, soft-200 HTML/WAF rejection, ``voter_aggregate`` entity-grain PII
  guard, and sibling ``.sha256.json`` Parquet provenance receipt.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable, Sequence
import json
from pathlib import Path
import re
import time
from typing import Any

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa

from companions.common import (
    CompanionPaths,
    ConnectorTier,
    EntityGrain,
    assert_tier_a_url_safe,
    normalize_state_abbr,
    paths_for,
    write_parquet_with_receipt,
)
from eavs.download import build_http_client
from eavs.fips import STATE_FIPS_TO_ABBR
from eavs.io import apply_arrow_schema, clean_opt_str_scalar, file_sha256, write_text_atomic
from verified_voting.config import AUDIT_LAW_YEARS

CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
COMPANION_SUBDIR: str = "verified_voting/audit_laws"

AUDIT_LAW_URL_TEMPLATE: str = (
    "https://verifiedvoting.org/wp-content/themes/dt-the7-child/"
    "verifier/api/api_sandbox.php?db_year={year}&map=auditLaw&map_type=audit"
)
SKIPPED_AUDIT_LAW_YEARS: frozenset[int] = frozenset({2020})
DEFAULT_TIMEOUT_SECONDS: float = 60.0
DEFAULT_PACING_SECONDS: float = 1.0

_PII_JSON_KEY_RE: re.Pattern[str] = re.compile(
    r"^(user_?ip|ip_?addr|ip_?address|remote_?addr|client_?ip)$",
    re.IGNORECASE,
)
_HTML_WAF_MARKERS: tuple[bytes, ...] = (
    b"<html",
    b"<!doctype html",
    b"cf-mitigated",
    b"incapsula",
    b"radware captcha",
    b"access denied",
    b"just a moment...",
)

_AUDIT_LAWS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("state_fips", pa.string()),
    ("state_name", pa.string()),
    ("audit_main_code", pa.string()),
    ("audit_main_text", pa.string()),
    ("audit_binding_code", pa.string()),
    ("audit_binding_text", pa.string()),
    ("audit_comprehensiveness_code", pa.string()),
    ("audit_comprehensiveness_text", pa.string()),
    ("has_audit_law", pa.bool_()),
    ("has_rla", pa.bool_()),
    ("is_binding", pa.bool_()),
    ("all_ballots_audited", pa.bool_()),
    ("source_timestamp", pa.string()),
)


def build_audit_law_url(year: int) -> str:
    """Build and Tier-A-validate the Verified Voting Audit Laws API URL for ``year``."""
    year_int = int(year)
    if year_int in SKIPPED_AUDIT_LAW_YEARS:
        raise ValueError(
            f"Verified Voting Audit Laws year={year_int} is unsupported "
            "(upstream returns legend_codes=[] and empty audit law fields)."
        )
    if year_int not in AUDIT_LAW_YEARS:
        raise ValueError(
            f"Unsupported Verified Voting Audit Laws year={year_int}; "
            f"supported years: {list(AUDIT_LAW_YEARS)}."
        )
    url = AUDIT_LAW_URL_TEMPLATE.format(year=year_int)
    assert_tier_a_url_safe(url)
    return url


def _contains_pii_json_key(obj: Any) -> bool:
    """Return True if any nested dict inside ``obj`` contains a blocked IP/PII key."""
    if isinstance(obj, dict):
        for k, v in obj.items():
            if isinstance(k, str) and _PII_JSON_KEY_RE.match(k.strip()):
                return True
            if _contains_pii_json_key(v):
                return True
    elif isinstance(obj, list):
        return any(_contains_pii_json_key(item) for item in obj)
    return False


def scrub_audit_law_payload(payload: Any) -> tuple[Any, int]:
    """Recursively strip ``user_ip`` / IP-address keys from a JSON object in memory.

    Returns ``(scrubbed_object, removed_key_count)``.
    """
    if isinstance(payload, dict):
        cleaned: dict[str, Any] = {}
        removed = 0
        for key, value in payload.items():
            if isinstance(key, str) and _PII_JSON_KEY_RE.match(key.strip()):
                removed += 1
                continue
            sub_val, sub_removed = scrub_audit_law_payload(value)
            cleaned[key] = sub_val
            removed += sub_removed
        return cleaned, removed
    if isinstance(payload, list):
        out_list: list[Any] = []
        removed = 0
        for item in payload:
            sub_val, sub_removed = scrub_audit_law_payload(item)
            out_list.append(sub_val)
            removed += sub_removed
        return out_list, removed
    return payload, 0


def _validate_raw_json_bytes(raw_bytes: bytes, *, context: str) -> dict[str, Any]:
    """Reject empty payloads, HTML/WAF challenges, and non-object JSON in memory."""
    if not raw_bytes:
        raise ValueError(f"Empty 0-byte Audit Laws payload ({context}).")
    head = raw_bytes[:512]
    head_nobom = head[3:] if head.startswith(b"\xef\xbb\xbf") else head
    head_low = head_nobom.lstrip().lower()
    if any(marker in head_low for marker in _HTML_WAF_MARKERS):
        raise ValueError(f"Rejected soft-200 HTML/WAF challenge while expecting JSON ({context}).")
    if not head_low.startswith(b"{"):
        raise ValueError(f"Expected JSON object for Audit Laws ({context}), got {head[:32]!r}.")
    parsed = json.loads(raw_bytes.decode("utf-8-sig"))
    if not isinstance(parsed, dict):
        raise ValueError(f"Expected top-level JSON dict for Audit Laws ({context}).")
    return parsed


def download_audit_law_year(
    year: int,
    *,
    paths: CompanionPaths,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    refresh: bool = False,
    offline: bool = False,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
) -> tuple[Path, str, str]:
    """Fetch, scrub ``user_ip`` in memory, and atomically store raw Audit Laws JSON for ``year``.

    Returns ``(raw_json_path, raw_sha256, source_url)``.
    """
    if offline and refresh:
        raise ValueError(
            "Cannot combine offline=True (--skip-downloads) with refresh=True (--refresh)."
        )
    year_int = int(year)
    url = build_audit_law_url(year_int)
    dest = paths.raw_dir / f"audit_laws_{year_int}.json"

    if dest.is_file() and dest.stat().st_size > 0 and not refresh:
        cached_payload = _validate_raw_json_bytes(dest.read_bytes(), context=str(dest))
        if _contains_pii_json_key(cached_payload):
            raise ValueError(
                f"Cached Audit Laws JSON {dest} contains unscrubbed PII key ('user_ip'); "
                "delete the file or re-run with refresh=True to scrub in memory before disk write."
            )
        return dest, file_sha256(dest), url

    if offline:
        raise FileNotFoundError(
            f"Offline mode (--skip-downloads): missing cached Audit Laws JSON {dest}."
        )

    own_client = client is None
    active_client = build_http_client(transport=transport) if own_client else client
    assert active_client is not None
    try:
        logger.info(f"Fetching Verified Voting Audit Laws {year_int}: {url}")
        resp = active_client.get(url, timeout=timeout)
        resp.raise_for_status()
        payload = _validate_raw_json_bytes(resp.content, context=url)
    finally:
        if own_client:
            active_client.close()

    scrubbed, removed = scrub_audit_law_payload(payload)
    if _contains_pii_json_key(scrubbed):
        raise RuntimeError(f"PII scrubber failed to remove IP metadata for Audit Laws {year_int}.")
    if removed:
        logger.info(
            f"Scrubbed {removed} PII key(s) ('user_ip') in memory before saving {dest.name}."
        )

    serialized = json.dumps(scrubbed, ensure_ascii=False, sort_keys=True) + "\n"
    write_text_atomic(serialized, dest)
    return dest, file_sha256(dest), url


def _extract_code_and_text(entry: Any) -> tuple[str | None, str | None]:
    if not isinstance(entry, dict):
        return None, None
    return clean_opt_str_scalar(entry.get("code")), clean_opt_str_scalar(entry.get("text"))


def parse_audit_law_payload(
    payload: dict[str, Any],
    *,
    expected_year: int,
) -> pd.DataFrame:
    """Parse one Verified Voting ``auditLaw`` JSON response into a 56-jurisdiction DataFrame."""
    year_int = int(expected_year)
    if year_int in SKIPPED_AUDIT_LAW_YEARS:
        raise ValueError(
            f"Verified Voting Audit Laws year={year_int} has no populated audit law data."
        )

    payload_year = clean_opt_str_scalar(payload.get("year"))
    if payload_year is not None and payload_year.isdigit() and int(payload_year) != year_int:
        raise ValueError(
            f"Audit Laws payload year mismatch: expected {year_int}, got {payload_year!r}."
        )

    map_meta = payload.get("map")
    if isinstance(map_meta, dict):
        legend_codes = map_meta.get("legend_codes")
        if isinstance(legend_codes, list) and len(legend_codes) == 0:
            raise ValueError(
                f"Audit Laws payload for year={year_int} has empty legend_codes=[]; "
                "skip unpopulated cycle."
            )
        source_timestamp = clean_opt_str_scalar(map_meta.get("timestamp"))
    else:
        source_timestamp = None

    raw_area = payload.get("area")
    if isinstance(raw_area, str):
        area_obj = json.loads(raw_area)
    elif isinstance(raw_area, dict):
        area_obj = raw_area
    else:
        raise ValueError(f"Audit Laws payload for year={year_int} is missing GeoJSON 'area'.")

    features = area_obj.get("features")
    if not isinstance(features, list) or not features:
        raise ValueError(f"Audit Laws GeoJSON 'area' for year={year_int} has no features.")

    records: list[dict[str, Any]] = []
    seen_abbrs: set[str] = set()
    for feat in features:
        if not isinstance(feat, dict):
            continue
        props = feat.get("properties")
        if not isinstance(props, dict):
            continue
        raw_fips = clean_opt_str_scalar(props.get("STATE") or feat.get("FIPS"))
        if raw_fips is None or not raw_fips.isdigit():
            continue
        state_fips = raw_fips.zfill(2)
        state_abbr = STATE_FIPS_TO_ABBR.get(state_fips)
        if state_abbr is None:
            # Skip any non-U.S. sovereign entities (e.g. FSM 64, Marshall Islands 68).
            continue
        if state_abbr in seen_abbrs:
            raise ValueError(
                f"Duplicate State_Abbr={state_abbr!r} (FIPS={state_fips}) in Audit Laws {year_int}."
            )
        seen_abbrs.add(state_abbr)

        main_code, main_text = _extract_code_and_text(props.get("audit_main"))
        bind_code, bind_text = _extract_code_and_text(props.get("audit_binding"))
        comp_code, comp_text = _extract_code_and_text(props.get("audit_comprehensiveness"))

        records.append(
            {
                "Year": year_int,
                "State_Abbr": state_abbr,
                "state_fips": state_fips,
                "state_name": clean_opt_str_scalar(props.get("NAME")),
                "audit_main_code": main_code,
                "audit_main_text": main_text,
                "audit_binding_code": bind_code,
                "audit_binding_text": bind_text,
                "audit_comprehensiveness_code": comp_code,
                "audit_comprehensiveness_text": comp_text,
                "has_audit_law": None if main_code is None else (main_code.upper() != "ANON"),
                "has_rla": None if main_code is None else (main_code.upper() == "ARLA"),
                "is_binding": None if bind_code is None else (bind_code.upper() == "ABIN"),
                "all_ballots_audited": None if comp_code is None else (comp_code.upper() == "ACOA"),
                "source_timestamp": source_timestamp,
            }
        )

    if not records:
        raise ValueError(f"No U.S. state/territory features extracted for Audit Laws {year_int}.")

    df = apply_arrow_schema(pd.DataFrame(records), _AUDIT_LAWS_SCHEMA)
    if df["audit_main_code"].isna().all():
        raise ValueError(
            f"Audit Laws payload for year={year_int} has null audit_main across all "
            f"{len(df)} jurisdictions; refusing to emit empty year."
        )
    df["State_Abbr"] = normalize_state_abbr(df["State_Abbr"])
    return df.sort_values(["Year", "State_Abbr"], kind="mergesort").reset_index(drop=True)


def build_audit_laws_dataset(
    years: Sequence[int] = AUDIT_LAW_YEARS,
    *,
    data_dir: Path | None = None,
    transport: httpx.BaseTransport | None = None,
    refresh: bool = False,
    offline: bool = False,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
    pacing_seconds: float = DEFAULT_PACING_SECONDS,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> tuple[pd.DataFrame, Path, Path]:
    """Download, scrub, parse, and save Verified Voting Audit Laws (2022-2026) with receipt."""
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=COMPANION_SUBDIR)
    unique_years = list(dict.fromkeys(int(y) for y in years))
    effective_years: list[int] = []
    skipped_years: list[int] = []
    for y in unique_years:
        if y in SKIPPED_AUDIT_LAW_YEARS:
            logger.warning(
                f"Skipping Verified Voting Audit Laws year={y}: upstream returns "
                "legend_codes=[] and empty audit law classifications."
            )
            skipped_years.append(y)
            continue
        effective_years.append(y)
    if not effective_years:
        raise ValueError(
            f"No supported Audit Laws years remained after skipping {skipped_years}; "
            f"supported years: {list(AUDIT_LAW_YEARS)}."
        )

    frames: list[pd.DataFrame] = []
    raw_hashes: dict[str, str] = {}
    source_urls: list[str] = []
    prior_live_fetch = False

    with build_http_client(transport=transport) as client:
        for year_int in effective_years:
            dest = paths.raw_dir / f"audit_laws_{year_int}.json"
            needs_live_fetch = (not offline) and (refresh or not dest.exists())
            if prior_live_fetch and needs_live_fetch and pacing_seconds > 0:
                sleep_fn(float(pacing_seconds))
            raw_path, raw_sha, url = download_audit_law_year(
                year_int,
                paths=paths,
                client=client,
                refresh=refresh,
                offline=offline,
                timeout=timeout,
            )
            if needs_live_fetch:
                prior_live_fetch = True
            raw_hashes[raw_path.name] = raw_sha
            source_urls.append(url)
            payload = json.loads(raw_path.read_text(encoding="utf-8"))
            frames.append(parse_audit_law_payload(payload, expected_year=year_int))

    panel = (
        apply_arrow_schema(pd.concat(frames, ignore_index=True), _AUDIT_LAWS_SCHEMA)
        .sort_values(["Year", "State_Abbr"], kind="mergesort")
        .reset_index(drop=True)
    )
    if panel.duplicated(subset=["Year", "State_Abbr"]).any():
        raise RuntimeError("Audit Laws panel contains duplicate (Year, State_Abbr) keys.")

    out_pq = paths.external_dir / "verified_voting_audit_laws.parquet"
    pq_path, rec_path = write_parquet_with_receipt(
        panel,
        out_pq,
        source_urls=source_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_hashes,
        extra_meta={
            "years": effective_years,
            "skipped_years": skipped_years,
            "jurisdictions_per_year": {
                str(yr): int((panel["Year"] == yr).sum()) for yr in effective_years
            },
        },
    )
    logger.success(
        f"Saved Verified Voting Audit Laws ({len(panel):,} rows across {effective_years}): "
        f"{pq_path} (receipt: {rec_path})"
    )
    return panel, pq_path, rec_path


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Fetch and clean Verified Voting Post-Election Audit Laws (2022-2026)."
    )
    parser.add_argument(
        "--years",
        type=int,
        nargs="+",
        default=list(AUDIT_LAW_YEARS),
        help=f"Audit law years to fetch (default: {list(AUDIT_LAW_YEARS)}; 2020 is skipped).",
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=None,
        help="Optional root data directory override.",
    )
    parser.add_argument(
        "--refresh",
        action="store_true",
        help="Re-download raw JSON even if cached on disk.",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Verify cached scrubbed raw JSON offline with zero HTTP requests.",
    )
    args = parser.parse_args(argv)
    build_audit_laws_dataset(
        years=args.years,
        data_dir=args.data_dir,
        refresh=args.refresh,
        offline=args.skip_downloads,
    )


__all__ = [
    "AUDIT_LAW_URL_TEMPLATE",
    "AUDIT_LAW_YEARS",
    "COMPANION_SUBDIR",
    "CONNECTOR_TIER",
    "ENTITY_GRAIN",
    "SKIPPED_AUDIT_LAW_YEARS",
    "build_audit_law_url",
    "build_audit_laws_dataset",
    "download_audit_law_year",
    "main",
    "parse_audit_law_payload",
    "scrub_audit_law_payload",
]


if __name__ == "__main__":
    main()
