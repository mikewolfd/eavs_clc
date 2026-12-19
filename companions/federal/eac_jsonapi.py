"""Tier A EAC Drupal JSON:API connector (voting systems, VSTLs, HAVA/CARES & ES funds).

Fetches public U.S. Election Assistance Commission collections from ``https://www.eac.gov/jsonapi``:
- ``node--voting_system`` (national grain; sideloads ``field_manufacturer``, ``field_testing_lab``,
  ``field_certification_status``, ``field_testing_standard`` across ``links.next.href`` pages).
- ``node--voting_system_test_lab`` (VSTL directory; strips HTML from Drupal rich-text
  ``field_address`` / ``field_city`` objects using stdlib ``html.unescape`` + regex).
- ``node--state_funds`` and ``node--es_funds`` (state/territory grant nodes, handling Drupal
  double-underscore field names like ``field__total_payment`` and ``field__dec_financial_report``).
- Guards known empty 0-item collections (``paragraph/eavs_data``, ``node/jurisdiction_data``)
  without crashing.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
import html
import json
from pathlib import Path
import re
from typing import Any
from urllib import parse

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa

from companions.common import (
    ConnectorTier,
    EntityGrain,
    assert_tier_a_url_safe,
    normalize_state_abbr,
    paths_for,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from eavs.download import build_http_client
from eavs.fips import EAVS_STATE_ABBRS
from eavs.io import apply_arrow_schema, clean_opt_str_scalar, file_sha256, write_text_atomic

CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "election_office"
COMPANION_SUBDIR: str = "federal/eac_jsonapi"

EAC_JSONAPI_ROOT: str = "https://www.eac.gov/jsonapi"
VOTING_SYSTEM_INCLUDES: tuple[str, ...] = (
    "field_manufacturer",
    "field_testing_lab",
    "field_certification_status",
    "field_testing_standard",
)
TESTING_LAB_INCLUDES: tuple[str, ...] = (
    "field_state",
    "field_status",
)
DEFAULT_COLLECTIONS: tuple[str, ...] = (
    "voting_system",
    "voting_system_test_lab",
    "state_funds",
    "es_funds",
)
EMPTY_GUARDED_COLLECTIONS: frozenset[str] = frozenset(
    {
        "paragraph/eavs_data",
        "node/jurisdiction_data",
    }
)
DEFAULT_PAGE_LIMIT: int = 50
DEFAULT_MAX_PAGES: int = 200
DEFAULT_TIMEOUT_SECONDS: float = 60.0

_COLLECTION_SPECS: dict[str, dict[str, Any]] = {
    "voting_system": {
        "endpoint": "node/voting_system",
        "fallback_endpoints": (),
        "include": VOTING_SYSTEM_INCLUDES,
        "parquet_name": "eac_voting_systems.parquet",
    },
    "voting_system_test_lab": {
        "endpoint": "node/voting_system_test_lab",
        "fallback_endpoints": ("node/testing_lab",),
        "include": TESTING_LAB_INCLUDES,
        "parquet_name": "eac_testing_labs.parquet",
    },
    "state_funds": {
        "endpoint": "node/state_funds",
        "fallback_endpoints": (),
        "include": (),
        "parquet_name": "eac_state_funds.parquet",
    },
    "es_funds": {
        "endpoint": "node/es_funds",
        "fallback_endpoints": (),
        "include": (),
        "parquet_name": "eac_es_funds.parquet",
    },
    "eavs_data": {
        "endpoint": "paragraph/eavs_data",
        "fallback_endpoints": (),
        "include": (),
        "parquet_name": "eac_eavs_data.parquet",
    },
    "jurisdiction_data": {
        "endpoint": "node/jurisdiction_data",
        "fallback_endpoints": (),
        "include": (),
        "parquet_name": "eac_jurisdiction_data.parquet",
    },
}

_COLLECTION_ALIASES: dict[str, str] = {
    "node--voting_system": "voting_system",
    "node/voting_system": "voting_system",
    "voting_system": "voting_system",
    "node--voting_system_test_lab": "voting_system_test_lab",
    "node/voting_system_test_lab": "voting_system_test_lab",
    "voting_system_test_lab": "voting_system_test_lab",
    "node--testing_lab": "voting_system_test_lab",
    "node/testing_lab": "voting_system_test_lab",
    "testing_lab": "voting_system_test_lab",
    "node--state_funds": "state_funds",
    "node/state_funds": "state_funds",
    "state_funds": "state_funds",
    "node--es_funds": "es_funds",
    "node/es_funds": "es_funds",
    "es_funds": "es_funds",
    "paragraph--eavs_data": "eavs_data",
    "paragraph/eavs_data": "eavs_data",
    "eavs_data": "eavs_data",
    "node--jurisdiction_data": "jurisdiction_data",
    "node/jurisdiction_data": "jurisdiction_data",
    "jurisdiction_data": "jurisdiction_data",
}

_HTML_WAF_MARKERS: tuple[bytes, ...] = (
    b"<html",
    b"<!doctype html",
    b"cf-mitigated",
    b"incapsula",
    b"radware captcha",
    b"access denied",
    b"just a moment...",
)
_BLOCK_BREAK_TAG_RE: re.Pattern[str] = re.compile(
    r"<\s*(?:br\s*/?|/\s*(?:p|div|li|tr))\s*>", re.IGNORECASE
)
_HTML_TAG_RE: re.Pattern[str] = re.compile(r"<[^>]+>")
_WS_RE: re.Pattern[str] = re.compile(r"\s+")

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
    "WASHINGTON, D.C.": "DC",
    "WASHINGTON DC": "DC",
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
    "AMERICAN SAOMOA": "AS",
    "GUAM": "GU",
    "NORTHERN MARIANAS": "MP",
    "NORTHERN MARIANA ISLANDS": "MP",
    "COMMONWEALTH OF THE NORTHERN MARIANA ISLANDS": "MP",
    "PUERTO RICO": "PR",
    "VIRGIN ISLANDS": "VI",
    "U.S. VIRGIN ISLANDS": "VI",
    "US VIRGIN ISLANDS": "VI",
}

_VOTING_SYSTEM_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("node_id", pa.string()),
    ("drupal_nid", pa.int64()),
    ("system_title", pa.string()),
    ("version", pa.string()),
    ("manufacturer_name", pa.string()),
    ("testing_lab_name", pa.string()),
    ("certification_status", pa.string()),
    ("testing_standard", pa.string()),
    ("application_accepted_date", pa.string()),
    ("testing_application_date", pa.string()),
    ("certification_date", pa.string()),
    ("rescinded_date", pa.string()),
    ("terminated_date", pa.string()),
    ("withdrawn_decertified_date", pa.string()),
    ("testing_status", pa.string()),
    ("published", pa.bool_()),
    ("created_at", pa.string()),
    ("changed_at", pa.string()),
    ("path_alias", pa.string()),
)

_TESTING_LAB_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("node_id", pa.string()),
    ("drupal_nid", pa.int64()),
    ("office_name", pa.string()),
    ("accreditation_status", pa.string()),
    ("office_address", pa.string()),
    ("office_city", pa.string()),
    ("State_Abbr", pa.string()),
    ("office_state", pa.string()),
    ("office_zip", pa.string()),
    ("office_phone", pa.string()),
    ("office_website", pa.string()),
    ("official_title", pa.string()),
    ("published", pa.bool_()),
    ("created_at", pa.string()),
    ("changed_at", pa.string()),
    ("path_alias", pa.string()),
)

_STATE_FUNDS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("node_id", pa.string()),
    ("drupal_nid", pa.int64()),
    ("fund_program", pa.string()),
    ("State_Abbr", pa.string()),
    ("state_name", pa.string()),
    ("total_payment", pa.float64()),
    ("federal_share", pa.float64()),
    ("state_share_20_percent", pa.float64()),
    ("total_award", pa.float64()),
    ("dec_financial_report_url", pa.string()),
    ("report_url_count", pa.int64()),
    ("report_urls_json", pa.string()),
    ("published", pa.bool_()),
    ("created_at", pa.string()),
    ("changed_at", pa.string()),
)

_GENERIC_EMPTY_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("node_id", pa.string()),
    ("resource_type", pa.string()),
    ("title", pa.string()),
)

_STATE_DIM_REL = RelationshipSpec(
    from_columns=("State_Abbr",),
    to_dataset="dim_state",
    to_columns=("State_Abbr",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="Foreign key to single-PK dim_state (56 EAVS states, DC, and territories).",
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "eac_voting_systems": DatasetSpec(
        dataset_id="federal_eac_voting_systems",
        table_name="eac_voting_systems",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("node_id",),
        relationships=(),
        caveats=(
            "National-grain EAC voting system certification catalog from Drupal JSON:API "
            "(node--voting_system); not keyed by state or county.",
        ),
        description=(
            "U.S. Election Assistance Commission (EAC) certified voting systems catalog with "
            "sideloaded manufacturer, testing lab, certification status, and VVSG standard."
        ),
        physical_name="eac_voting_systems.parquet",
        tags=("federal", "eac", "voting-systems", "equipment"),
    ),
    "eac_testing_labs": DatasetSpec(
        dataset_id="federal_eac_testing_labs",
        table_name="eac_testing_labs",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("node_id",),
        relationships=(_STATE_DIM_REL,),
        caveats=(
            "Accredited Voting System Test Laboratories (VSTLs) directory from EAC Drupal "
            "JSON:API; office contact fields describe institutional test facilities, not "
            "voter PII.",
        ),
        description=(
            "EAC Voting System Test Laboratory (VSTL) directory with accreditation status and "
            "institutional office location metadata."
        ),
        physical_name="eac_testing_labs.parquet",
        tags=("federal", "eac", "vstl", "testing-labs"),
    ),
    "eac_state_funds": DatasetSpec(
        dataset_id="federal_eac_state_funds",
        table_name="eac_state_funds",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("node_id",),
        relationships=(_STATE_DIM_REL,),
        caveats=(
            "State and territory HAVA/CARES grant award summary nodes published via EAC Drupal "
            "JSON:API (node--state_funds); dollar amounts are cumulative program allocations.",
        ),
        description=(
            "EAC HAVA/CARES state and territory election grant allocations and financial report "
            "links from Drupal JSON:API."
        ),
        physical_name="eac_state_funds.parquet",
        tags=("federal", "eac", "hava", "grants"),
    ),
    "eac_es_funds": DatasetSpec(
        dataset_id="federal_eac_es_funds",
        table_name="eac_es_funds",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("node_id",),
        relationships=(_STATE_DIM_REL,),
        caveats=(
            "State and territory Election Security grant award nodes from EAC Drupal JSON:API "
            "(node--es_funds).",
        ),
        description=(
            "EAC Election Security grant allocations, state match shares, and financial report "
            "links by state/territory."
        ),
        physical_name="eac_es_funds.parquet",
        tags=("federal", "eac", "election-security", "grants"),
    ),
    "eac_eavs_data": DatasetSpec(
        dataset_id="federal_eac_eavs_data",
        table_name="eac_eavs_data",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        visibility="internal",
        primary_key=("node_id",),
        relationships=(),
        caveats=(
            "Optional EAC Drupal JSON:API paragraph/eavs_data endpoint; typically returns 0 items "
            "and is retained as an internal empty-guarded probe table.",
        ),
        description="Empty-guarded EAC Drupal JSON:API paragraph/eavs_data collection table.",
        physical_name="eac_eavs_data.parquet",
        tags=("federal", "eac", "internal"),
    ),
    "eac_jurisdiction_data": DatasetSpec(
        dataset_id="federal_eac_jurisdiction_data",
        table_name="eac_jurisdiction_data",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        visibility="internal",
        primary_key=("node_id",),
        relationships=(),
        caveats=(
            "Optional EAC Drupal JSON:API node/jurisdiction_data endpoint; typically returns 0 "
            "items and is retained as an internal empty-guarded probe table.",
        ),
        description="Empty-guarded EAC Drupal JSON:API node/jurisdiction_data collection table.",
        physical_name="eac_jurisdiction_data.parquet",
        tags=("federal", "eac", "internal"),
    ),
}


def strip_html_text(value: Any) -> str | None:
    """Strip HTML tags and decode entities from plain strings or Drupal rich-text dicts."""
    raw: Any = value
    if isinstance(raw, Mapping):
        raw = raw.get("processed") if raw.get("processed") is not None else raw.get("value")
    if raw is None:
        return None
    text = str(raw)
    if not text.strip():
        return None
    text = _BLOCK_BREAK_TAG_RE.sub(" ", text)
    text = _HTML_TAG_RE.sub("", text)
    text = html.unescape(text)
    cleaned = _WS_RE.sub(" ", text).strip()
    return clean_opt_str_scalar(cleaned)


def resolve_state_abbr(raw_state: Any) -> str | None:
    """Resolve a full state/territory name or 2-letter abbreviation to canonical EAVS State_Abbr."""
    text = clean_opt_str_scalar(raw_state)
    if text is None:
        return None
    upper = _WS_RE.sub(" ", text).strip().upper()
    if upper in EAVS_STATE_ABBRS:
        return upper
    return STATE_NAME_TO_ABBR.get(upper)


def _extract_uri(value: Any) -> str | None:
    if isinstance(value, Mapping):
        return clean_opt_str_scalar(value.get("resolvable_uri") or value.get("uri"))
    return clean_opt_str_scalar(value)


def _extract_path_alias(attrs: Mapping[str, Any]) -> str | None:
    path_obj = attrs.get("path")
    if isinstance(path_obj, Mapping):
        return clean_opt_str_scalar(path_obj.get("alias"))
    return clean_opt_str_scalar(path_obj)


def _parse_optional_amount(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    text = clean_opt_str_scalar(value)
    if text is None:
        return None
    normalized = text.replace("$", "").replace(",", "").strip()
    if not normalized:
        return None
    try:
        return float(normalized)
    except ValueError:
        return None


def _validate_json_response(resp: httpx.Response, *, url: str) -> dict[str, Any]:
    raw = resp.content
    if not raw:
        raise ValueError(f"Empty 0-byte JSON:API payload from {url}.")
    head_nobom = raw[3:512] if raw.startswith(b"\xef\xbb\xbf") else raw[:512]
    head_low = head_nobom.lstrip().lower()
    if any(marker in head_low for marker in _HTML_WAF_MARKERS):
        raise ValueError(f"Rejected soft-200 HTML/WAF challenge from {url}.")
    if not head_low.startswith(b"{"):
        raise ValueError(f"Expected JSON:API object from {url}, got {raw[:32]!r}.")
    payload = resp.json()
    if not isinstance(payload, dict):
        raise ValueError(f"Expected JSON object from {url}, got {type(payload).__name__}.")
    return payload


def _extract_next_href(links: Any) -> str | None:
    if not isinstance(links, Mapping):
        return None
    nxt = links.get("next")
    if isinstance(nxt, Mapping):
        return clean_opt_str_scalar(nxt.get("href"))
    return clean_opt_str_scalar(nxt)


def _index_included(
    included: Sequence[Mapping[str, Any]],
) -> dict[tuple[str, str], dict[str, Any]]:
    index: dict[tuple[str, str], dict[str, Any]] = {}
    for obj in included:
        obj_type = clean_opt_str_scalar(obj.get("type"))
        obj_id = clean_opt_str_scalar(obj.get("id"))
        if obj_type and obj_id:
            index[(obj_type, obj_id)] = dict(obj)
    return index


def _resolve_rel_labels(
    relationships: Mapping[str, Any],
    field_name: str,
    included_index: Mapping[tuple[str, str], Mapping[str, Any]],
) -> str | None:
    rel = relationships.get(field_name)
    if not isinstance(rel, Mapping):
        return None
    rel_data = rel.get("data")
    if rel_data is None:
        return None
    refs = rel_data if isinstance(rel_data, list) else [rel_data]
    labels: list[str] = []
    for ref in refs:
        if not isinstance(ref, Mapping):
            continue
        r_type = clean_opt_str_scalar(ref.get("type"))
        r_id = clean_opt_str_scalar(ref.get("id"))
        if not r_type or not r_id:
            continue
        inc = included_index.get((r_type, r_id))
        if inc is None:
            continue
        attrs = inc.get("attributes")
        if not isinstance(attrs, Mapping):
            continue
        label = clean_opt_str_scalar(attrs.get("title") or attrs.get("name"))
        if label and label not in labels:
            labels.append(label)
    return "; ".join(labels) if labels else None


def discover_jsonapi_collections(
    *,
    root_url: str = EAC_JSONAPI_ROOT,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
) -> dict[str, str]:
    """Fetch ``/jsonapi`` root and return ``{resource_type: href}`` links."""
    assert_tier_a_url_safe(root_url)
    own_client = client is None
    active_client = build_http_client(transport=transport) if own_client else client
    assert active_client is not None
    try:
        resp = active_client.get(root_url, timeout=timeout)
        resp.raise_for_status()
        payload = _validate_json_response(resp, url=root_url)
    finally:
        if own_client:
            active_client.close()

    links = payload.get("links")
    if not isinstance(links, Mapping):
        raise ValueError(f"EAC JSON:API root {root_url} missing 'links' object.")
    discovered: dict[str, str] = {}
    for key, val in links.items():
        if key == "self":
            continue
        href = (
            clean_opt_str_scalar(val.get("href"))
            if isinstance(val, Mapping)
            else clean_opt_str_scalar(val)
        )
        if href:
            discovered[str(key)] = href
    return discovered


def fetch_jsonapi_collection(
    endpoint_url: str,
    *,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    include: Sequence[str] = (),
    page_limit: int = DEFAULT_PAGE_LIMIT,
    max_pages: int = DEFAULT_MAX_PAGES,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[str]]:
    """Paginate one EAC Drupal JSON:API collection via ``links.next.href``.

    Returns ``(data_items, included_items, fetched_urls)``. Cleanly returns empty lists for
    0-item collections (e.g., ``paragraph/eavs_data``, ``node/jurisdiction_data``).
    """
    parsed = parse.urlparse(endpoint_url)
    query_pairs = parse.parse_qsl(parsed.query, keep_blank_values=True)
    existing_keys = {k for k, _ in query_pairs}
    if "page[limit]" not in existing_keys and page_limit > 0:
        query_pairs.append(("page[limit]", str(int(page_limit))))
    if include and "include" not in existing_keys:
        query_pairs.append(("include", ",".join(include)))
    first_url = parse.urlunparse(parsed._replace(query=parse.urlencode(query_pairs)))

    own_client = client is None
    active_client = build_http_client(transport=transport) if own_client else client
    assert active_client is not None

    all_data: list[dict[str, Any]] = []
    all_included: list[dict[str, Any]] = []
    seen_included_keys: set[tuple[str, str]] = set()
    fetched_urls: list[str] = []
    seen_urls: set[str] = set()
    next_url: str | None = first_url

    try:
        for _ in range(max_pages):
            if next_url is None:
                break
            assert_tier_a_url_safe(next_url)
            if next_url in seen_urls:
                raise RuntimeError(f"EAC JSON:API pagination cycle detected at {next_url}.")
            seen_urls.add(next_url)
            fetched_urls.append(next_url)

            logger.info(f"Fetching EAC JSON:API page: {next_url}")
            resp = active_client.get(next_url, timeout=timeout)
            resp.raise_for_status()
            payload = _validate_json_response(resp, url=next_url)

            batch = payload.get("data", [])
            if batch is None:
                batch = []
            if not isinstance(batch, list):
                raise ValueError(
                    f"Expected JSON:API 'data' list from {next_url}, got {type(batch).__name__}."
                )
            for item in batch:
                if isinstance(item, dict):
                    all_data.append(item)

            inc_batch = payload.get("included", [])
            if isinstance(inc_batch, list):
                for inc in inc_batch:
                    if not isinstance(inc, dict):
                        continue
                    key = (str(inc.get("type") or ""), str(inc.get("id") or ""))
                    if key[0] and key[1] and key not in seen_included_keys:
                        seen_included_keys.add(key)
                        all_included.append(inc)

            next_url = _extract_next_href(payload.get("links"))
            if not batch:
                break
        else:
            if next_url is not None:
                raise RuntimeError(
                    f"EAC JSON:API pagination hit max_pages={max_pages} ({len(all_data)} items) "
                    f"on {endpoint_url}."
                )
    finally:
        if own_client:
            active_client.close()

    return all_data, all_included, fetched_urls


def parse_voting_systems(
    items: Sequence[Mapping[str, Any]],
    included: Sequence[Mapping[str, Any]] = (),
) -> pd.DataFrame:
    """Parse ``node--voting_system`` records (national grain) resolving sideloaded relations."""
    if not items:
        return apply_arrow_schema(pd.DataFrame(), _VOTING_SYSTEM_SCHEMA)

    inc_idx = _index_included(included)
    records: list[dict[str, Any]] = []
    for item in items:
        attrs = item.get("attributes")
        attrs_map = attrs if isinstance(attrs, Mapping) else {}
        rels = item.get("relationships")
        rels_map = rels if isinstance(rels, Mapping) else {}
        records.append(
            {
                "node_id": clean_opt_str_scalar(item.get("id")),
                "drupal_nid": attrs_map.get("drupal_internal__nid"),
                "system_title": clean_opt_str_scalar(attrs_map.get("title")),
                "version": clean_opt_str_scalar(attrs_map.get("field_version")),
                "manufacturer_name": _resolve_rel_labels(rels_map, "field_manufacturer", inc_idx),
                "testing_lab_name": _resolve_rel_labels(rels_map, "field_testing_lab", inc_idx),
                "certification_status": _resolve_rel_labels(
                    rels_map, "field_certification_status", inc_idx
                ),
                "testing_standard": _resolve_rel_labels(
                    rels_map, "field_testing_standard", inc_idx
                ),
                "application_accepted_date": clean_opt_str_scalar(
                    attrs_map.get("field_application_accepted_date")
                ),
                "testing_application_date": clean_opt_str_scalar(
                    attrs_map.get("field_testing_application_date")
                ),
                "certification_date": clean_opt_str_scalar(
                    attrs_map.get("field_certification_date")
                ),
                "rescinded_date": clean_opt_str_scalar(attrs_map.get("field_rescinded_date")),
                "terminated_date": clean_opt_str_scalar(attrs_map.get("field_terminated_date")),
                "withdrawn_decertified_date": clean_opt_str_scalar(
                    attrs_map.get("field_withdrawn_decertified_date")
                ),
                "testing_status": clean_opt_str_scalar(attrs_map.get("field_testing_status")),
                "published": attrs_map.get("status"),
                "created_at": clean_opt_str_scalar(attrs_map.get("created")),
                "changed_at": clean_opt_str_scalar(attrs_map.get("changed")),
                "path_alias": _extract_path_alias(attrs_map),
            }
        )

    df = apply_arrow_schema(pd.DataFrame(records), _VOTING_SYSTEM_SCHEMA)
    if df["node_id"].isna().any() or not df["node_id"].is_unique:
        raise ValueError("EAC voting_system contains null or duplicate node_id values.")
    return df.sort_values(
        ["certification_date", "system_title", "node_id"],
        kind="mergesort",
        na_position="last",
    ).reset_index(drop=True)


def parse_testing_labs(
    items: Sequence[Mapping[str, Any]],
    included: Sequence[Mapping[str, Any]] = (),
) -> pd.DataFrame:
    """Parse VSTL (``node--voting_system_test_lab``) records, stripping rich-text HTML cleanly."""
    if not items:
        return apply_arrow_schema(pd.DataFrame(), _TESTING_LAB_SCHEMA)

    inc_idx = _index_included(included)
    records: list[dict[str, Any]] = []
    for item in items:
        attrs = item.get("attributes")
        attrs_map = attrs if isinstance(attrs, Mapping) else {}
        rels = item.get("relationships")
        rels_map = rels if isinstance(rels, Mapping) else {}

        raw_state = _resolve_rel_labels(rels_map, "field_state", inc_idx) or strip_html_text(
            attrs_map.get("field_state") or attrs_map.get("state")
        )
        raw_addr = (
            attrs_map.get("field_address")
            if attrs_map.get("field_address") is not None
            else attrs_map.get("address")
        )
        raw_city = (
            attrs_map.get("field_city")
            if attrs_map.get("field_city") is not None
            else attrs_map.get("city")
        )
        raw_zip = attrs_map.get("field_zip_code_str")
        if raw_zip is None:
            raw_zip = attrs_map.get("field_zipcode")

        records.append(
            {
                "node_id": clean_opt_str_scalar(item.get("id")),
                "drupal_nid": attrs_map.get("drupal_internal__nid"),
                "office_name": clean_opt_str_scalar(attrs_map.get("title")),
                "accreditation_status": _resolve_rel_labels(rels_map, "field_status", inc_idx),
                "office_address": strip_html_text(raw_addr),
                "office_city": strip_html_text(raw_city),
                "State_Abbr": resolve_state_abbr(raw_state),
                "office_state": clean_opt_str_scalar(raw_state),
                "office_zip": clean_opt_str_scalar(raw_zip),
                "office_phone": clean_opt_str_scalar(
                    attrs_map.get("field_phone") or attrs_map.get("phone")
                ),
                "office_website": _extract_uri(
                    attrs_map.get("field_company_url") or attrs_map.get("website")
                ),
                "official_title": clean_opt_str_scalar(attrs_map.get("field_job_title")),
                "published": attrs_map.get("status"),
                "created_at": clean_opt_str_scalar(attrs_map.get("created")),
                "changed_at": clean_opt_str_scalar(attrs_map.get("changed")),
                "path_alias": _extract_path_alias(attrs_map),
            }
        )

    df = apply_arrow_schema(pd.DataFrame(records), _TESTING_LAB_SCHEMA)
    if df["State_Abbr"].notna().any():
        df["State_Abbr"] = normalize_state_abbr(df["State_Abbr"])
    if df["node_id"].isna().any() or not df["node_id"].is_unique:
        raise ValueError("EAC testing_lab contains null or duplicate node_id values.")
    return df.sort_values(["office_name", "node_id"], kind="mergesort").reset_index(drop=True)


def parse_state_funds(
    items: Sequence[Mapping[str, Any]],
    *,
    fund_program: str = "state_funds",
) -> pd.DataFrame:
    """Parse ``node--state_funds`` or ``node--es_funds``, handling double-underscore fields."""
    if not items:
        return apply_arrow_schema(pd.DataFrame(), _STATE_FUNDS_SCHEMA)

    records: list[dict[str, Any]] = []
    for item in items:
        attrs = item.get("attributes")
        attrs_map = attrs if isinstance(attrs, Mapping) else {}
        title = clean_opt_str_scalar(attrs_map.get("title"))

        # Guard Drupal double-underscore naming (field__total_payment, field__dec_financial_report).
        raw_total_payment = attrs_map.get("field__total_payment")
        if raw_total_payment is None:
            raw_total_payment = attrs_map.get("field_total_payment")

        raw_dec_report = attrs_map.get("field__dec_financial_report")
        if raw_dec_report is None:
            raw_dec_report = attrs_map.get("field_dec_financial_report")

        report_urls: dict[str, str] = {}
        for k, v in sorted(attrs_map.items()):
            if not isinstance(k, str) or not k.startswith("field_"):
                continue
            if isinstance(v, Mapping) and ("uri" in v or "resolvable_uri" in v):
                uri = _extract_uri(v)
                if uri:
                    report_urls[k] = uri

        records.append(
            {
                "node_id": clean_opt_str_scalar(item.get("id")),
                "drupal_nid": attrs_map.get("drupal_internal__nid"),
                "fund_program": fund_program,
                "State_Abbr": resolve_state_abbr(title),
                "state_name": title,
                "total_payment": _parse_optional_amount(raw_total_payment),
                "federal_share": _parse_optional_amount(attrs_map.get("field_federal_share")),
                "state_share_20_percent": _parse_optional_amount(
                    attrs_map.get("field_state_share_20_percent")
                ),
                "total_award": _parse_optional_amount(attrs_map.get("field_total_award")),
                "dec_financial_report_url": _extract_uri(raw_dec_report),
                "report_url_count": len(report_urls),
                "report_urls_json": (
                    json.dumps(report_urls, sort_keys=True) if report_urls else None
                ),
                "published": attrs_map.get("status"),
                "created_at": clean_opt_str_scalar(attrs_map.get("created")),
                "changed_at": clean_opt_str_scalar(attrs_map.get("changed")),
            }
        )

    df = apply_arrow_schema(pd.DataFrame(records), _STATE_FUNDS_SCHEMA)
    if df["State_Abbr"].notna().any():
        df["State_Abbr"] = normalize_state_abbr(df["State_Abbr"])
    if df["node_id"].isna().any() or not df["node_id"].is_unique:
        raise ValueError(f"EAC {fund_program} contains null or duplicate node_id values.")
    return df.sort_values(
        ["State_Abbr", "state_name", "node_id"],
        kind="mergesort",
        na_position="last",
    ).reset_index(drop=True)


def parse_generic_collection(items: Sequence[Mapping[str, Any]]) -> pd.DataFrame:
    """Safely parse optional/empty EAC collections (e.g. eavs_data, jurisdiction_data)."""
    if not items:
        return apply_arrow_schema(pd.DataFrame(), _GENERIC_EMPTY_SCHEMA)
    records = [
        {
            "node_id": clean_opt_str_scalar(item.get("id")),
            "resource_type": clean_opt_str_scalar(item.get("type")),
            "title": clean_opt_str_scalar(
                (item.get("attributes") or {}).get("title")
                if isinstance(item.get("attributes"), Mapping)
                else None
            ),
        }
        for item in items
    ]
    return apply_arrow_schema(pd.DataFrame(records), _GENERIC_EMPTY_SCHEMA)


def canonical_collection_name(name: str) -> str:
    """Normalize a collection alias (e.g. ``node--testing_lab`` -> ``voting_system_test_lab``)."""
    key = str(name).strip().lower()
    if key not in _COLLECTION_ALIASES:
        raise ValueError(
            f"Unsupported EAC JSON:API collection {name!r}; supported: "
            f"{sorted(_COLLECTION_SPECS.keys())}."
        )
    return _COLLECTION_ALIASES[key]


def fetch_and_clean_eac_jsonapi(
    *,
    collections: Sequence[str] = DEFAULT_COLLECTIONS,
    data_dir: Path | None = None,
    root_url: str = EAC_JSONAPI_ROOT,
    transport: httpx.BaseTransport | None = None,
    refresh: bool = False,
    offline: bool = False,
    page_limit: int = DEFAULT_PAGE_LIMIT,
    max_pages: int = DEFAULT_MAX_PAGES,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
) -> dict[str, tuple[pd.DataFrame, Path, Path]]:
    """Fetch, cache raw JSON, clean, and save EAC JSON:API collections with receipts."""
    if offline and refresh:
        raise ValueError(
            "Cannot combine offline=True (--skip-downloads) with refresh=True (--refresh)."
        )
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=COMPANION_SUBDIR)
    canonical_cols = list(dict.fromkeys(canonical_collection_name(c) for c in collections))
    if not canonical_cols:
        raise ValueError("collections must contain at least one EAC JSON:API collection.")

    results: dict[str, tuple[pd.DataFrame, Path, Path]] = {}
    base = root_url.rstrip("/")

    with build_http_client(transport=transport) as client:
        for col_name in canonical_cols:
            spec = _COLLECTION_SPECS[col_name]
            endpoint = str(spec["endpoint"])
            fallbacks: tuple[str, ...] = tuple(spec["fallback_endpoints"])
            include_fields: tuple[str, ...] = tuple(spec["include"])
            raw_path = paths.raw_dir / f"eac_{col_name}.json"

            if raw_path.is_file() and raw_path.stat().st_size > 0 and not refresh:
                bundle = json.loads(raw_path.read_text(encoding="utf-8"))
                data_items = list(bundle.get("data", []))
                included_items = list(bundle.get("included", []))
                source_urls = list(bundle.get("source_urls", [f"{base}/{endpoint}"]))
                raw_sha = file_sha256(raw_path)
            elif offline:
                raise FileNotFoundError(
                    f"Offline mode (--skip-downloads): missing cached raw EAC JSON {raw_path}."
                )
            else:
                candidates = (endpoint, *fallbacks)
                data_items = []
                included_items = []
                source_urls = []
                last_404: httpx.HTTPStatusError | None = None
                for idx, candidate in enumerate(candidates):
                    candidate_url = f"{base}/{candidate}"
                    try:
                        data_items, included_items, source_urls = fetch_jsonapi_collection(
                            candidate_url,
                            client=client,
                            include=include_fields,
                            page_limit=page_limit,
                            max_pages=max_pages,
                            timeout=timeout,
                        )
                        endpoint = candidate
                        last_404 = None
                        break
                    except httpx.HTTPStatusError as exc:
                        if exc.response.status_code == 404 and idx + 1 < len(candidates):
                            last_404 = exc
                            logger.warning(
                                f"EAC endpoint {candidate_url} returned 404; "
                                f"trying fallback {candidates[idx + 1]!r}."
                            )
                            continue
                        raise
                if last_404 is not None:
                    raise last_404

                bundle = {
                    "collection": col_name,
                    "endpoint": endpoint,
                    "source_urls": source_urls,
                    "data": data_items,
                    "included": included_items,
                }
                write_text_atomic(
                    json.dumps(bundle, ensure_ascii=False, sort_keys=True) + "\n",
                    raw_path,
                )
                raw_sha = file_sha256(raw_path)

            if not data_items:
                logger.warning(
                    f"EAC JSON:API collection {col_name!r} ({endpoint}) returned 0 items; "
                    "emitting empty typed Parquet."
                )

            if col_name == "voting_system":
                df = parse_voting_systems(data_items, included_items)
            elif col_name == "voting_system_test_lab":
                df = parse_testing_labs(data_items, included_items)
            elif col_name in {"state_funds", "es_funds"}:
                df = parse_state_funds(data_items, fund_program=col_name)
            else:
                df = parse_generic_collection(data_items)

            out_pq = paths.external_dir / str(spec["parquet_name"])
            pq_path, rec_path = write_parquet_with_receipt(
                df,
                out_pq,
                source_urls=source_urls,
                entity_grain=ENTITY_GRAIN,
                tier=CONNECTOR_TIER,
                raw_sha256=raw_sha,
                extra_meta={
                    "collection": col_name,
                    "endpoint": endpoint,
                    "empty_collection": len(df) == 0,
                    "pages_fetched": len(source_urls),
                },
            )
            results[col_name] = (df, pq_path, rec_path)
            logger.success(
                f"Saved EAC JSON:API {col_name} ({len(df):,} rows): {pq_path} (receipt: {rec_path})"
            )

    return results


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Fetch and clean EAC Drupal JSON:API collections (voting systems, VSTLs, funds)."
        )
    )
    parser.add_argument(
        "--collections",
        nargs="+",
        default=list(DEFAULT_COLLECTIONS),
        help=f"Collections to fetch (default: {list(DEFAULT_COLLECTIONS)}).",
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
        help="Re-fetch raw JSON:API pages even if cached on disk.",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Rebuild Parquets offline from cached raw JSON with zero HTTP requests.",
    )
    args = parser.parse_args(argv)
    fetch_and_clean_eac_jsonapi(
        collections=args.collections,
        data_dir=args.data_dir,
        refresh=args.refresh,
        offline=args.skip_downloads,
    )


__all__ = [
    "COMPANION_SUBDIR",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "DEFAULT_COLLECTIONS",
    "EAC_JSONAPI_ROOT",
    "EMPTY_GUARDED_COLLECTIONS",
    "ENTITY_GRAIN",
    "STATE_NAME_TO_ABBR",
    "TESTING_LAB_INCLUDES",
    "VOTING_SYSTEM_INCLUDES",
    "canonical_collection_name",
    "discover_jsonapi_collections",
    "fetch_and_clean_eac_jsonapi",
    "fetch_jsonapi_collection",
    "main",
    "parse_generic_collection",
    "parse_state_funds",
    "parse_testing_labs",
    "parse_voting_systems",
    "resolve_state_abbr",
    "strip_html_text",
]


if __name__ == "__main__":
    main()
