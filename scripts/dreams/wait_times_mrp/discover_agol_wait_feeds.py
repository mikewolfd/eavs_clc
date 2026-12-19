"""T-14 pre-election ArcGIS Online wait-time FeatureService discovery catalog builder.

Performs a polite, read-only metadata sweep of ArcGIS Online
(``https://www.arcgis.com/sharing/rest/search``) targeting Esri standardized polling wait-time
templates (``ElectionGeography_LocationWaitTimes``, ``VotingLocations_currentwait``) and custom
county polling wait-time FeatureServices, plus reconciles the baseline verified feeds from
``workers/wait_time_poller/feeds.json``.

Operational, legal, and privacy guardrails:
- Read-only metadata probes ONLY: probes ``/0?f=json`` layer schemas and lightweight
  ``returnCountOnly=true`` counts; NEVER downloads bulk geometries or feature attributes,
  and NEVER bypasses HTTP 403/401 or ArcGIS token-required (499) walls.
- Zero personal owner or staff PII: stores only the public ArcGIS Online organization ID
  (``orgId`` extracted from item metadata or service URL host/org segment) in ``owner_org``;
  never reads or emits personal AGOL ``owner`` usernames.
- Detects and records all PII/audit columns in layer schemas (``Editor``, ``Creator``,
  ``last_edited_user``, ``LASTEDITOR``, ``pocname``, ``pocemail``, ``pocphone``, ``CONTACT``,
  ``PHONE``, ``EMAIL``) inside ``pii_columns_detected_and_to_strip`` and builds a minimal
  positive ``projected_out_fields`` allowlist (NEVER ``*``).
- Resolves ``State_Abbr`` and ``county_fips_2022`` deterministically via ``feeds.json`` exact
  URL match, county-scale WGS84 extent intersection against TIGER 2022 county boundaries
  validated against ``dim_county_2022.parquet``, and unambiguous single-county ``owner_org``
  propagation inside the catalog.
- Applies strict ``ready_for_worker_registry`` gating (HTTP 200, latency <=5000ms, active valid
  wait field rejecting checklist fields like ``field_10_review_the_wait_time_t``,
  ``1 <= site_record_count <= 2500``, resolved US ``State_Abbr`` + ``county_fips_2022``,
  ``last_modified_utc >= 2024-01-01`` or verified baseline canary, and exclusion of mock/DEV/
  UAT/training/Survey123/satisfaction/checklist/address-master/district/2016/2018 layers) while
  retaining filtered rows with explicit ``readiness_exclusion_reason`` for full auditability.
- Emits receipt-backed ``agol_wait_time_discovery_catalog.parquet`` plus sibling
  ``agol_wait_time_discovery_catalog.odcs.json`` (``entity_grain="public_facility"``).
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
import hashlib
import json
from pathlib import Path
import re
import time
from typing import Any
from urllib.parse import urlparse

import httpx
from loguru import logger
import pandas as pd

from companions.common import (
    MIN_FREE_DISK_GIB,
    assert_disk_headroom,
    normalize_county_fips,
    normalize_state_abbr,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import build_odcs_contract_from_parquet, write_odcs_contract
from companions.shocks_polls.wait_times_mrp_ingest import (
    _DISCOVERY_BAD_WAIT_FIELD_RE,
    AGOL_WAIT_DISCOVERY_PARQUET_NAME,
    DATASET_SPECS,
    evaluate_agol_feed_readiness,
    is_forbidden_discovery_out_field,
    normalize_agol_wait_time_discovery_catalog,
)
from eavs.fips import STATE_FIPS_TO_ABBR
from eavs.io import write_text_atomic

AGOL_SEARCH_URL: str = "https://www.arcgis.com/sharing/rest/search"
DISCOVERY_SUMMARY_NAME: str = "agol_wait_time_discovery_summary.json"
DISCOVERY_USER_AGENT: str = (
    "eavs-clc-agol-wait-discovery/0.1 (+https://github.com/civictechdc/eavs_clc)"
)
DEFAULT_FEEDS_JSON: Path = (
    Path(__file__).resolve().parents[3] / "workers" / "wait_time_poller" / "feeds.json"
)

DISCOVERY_QUERIES: tuple[tuple[str, str], ...] = (
    (
        "esri_location_wait_times",
        'ElectionGeography_LocationWaitTimes type:"Feature Service"',
    ),
    (
        "esri_voting_locations_currentwait",
        'VotingLocations_currentwait type:"Feature Service"',
    ),
    (
        "esri_custom_wait_layer",
        '("polling" OR "voting" OR "vote center") '
        '("wait time" OR "waittime" OR "wait_time" OR "wait_staus") '
        'type:"Feature Service"',
    ),
)

_ORG_ID_URL_RE = re.compile(
    r"https?://services\d*\.arcgis\.com/([A-Za-z0-9]+)/arcgis/rest/services/",
    re.IGNORECASE,
)
_NUMERIC_ARCGIS_TYPES: frozenset[str] = frozenset(
    {
        "esriFieldTypeInteger",
        "esriFieldTypeSmallInteger",
        "esriFieldTypeDouble",
        "esriFieldTypeSingle",
        "esriFieldTypeBigInteger",
    }
)
_WAIT_FIELD_PRIORITY_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"^wait_?time$", re.I),
    re.compile(r"^wait_?staus$", re.I),  # VMS literal upstream typo
    re.compile(r"^wait_?min(?:ute)?s?$", re.I),
    re.compile(r"^current_?wait(?:_?time)?$", re.I),
    re.compile(r"^est(?:imated)?_?wait(?:_?time)?$", re.I),
    re.compile(r"^line_?wait(?:_?time)?$", re.I),
    re.compile(r"wait_?time|wait_?min|wait_?staus|currentwait", re.I),
    re.compile(r"wait_?status|wait_?cat|wait_?level|wait_?band|wait_?watch", re.I),
)
_WAIT_CAT_RE = re.compile(
    r"wait_?status|wait_?cat|wait_?level|wait_?band|wait_?watch|wait_?desc|wait_?label",
    re.I,
)
_PEOPLE_FIELD_RE = re.compile(
    r"^(?:people|people_?in_?line|line_?count|line_?length|voters_?in_?line|queue_?count|"
    r"num_?in_?line|in_?line)$",
    re.I,
)
_STATUS_FIELD_RE = re.compile(
    r"^(?:publicview|gis_?publication_?status|site_?status|open_?status|status|"
    r"earlyvoting|gen_?elect|is_?open|active|last_?voter|wait_?watch|type|type_?vf)$",
    re.I,
)
_EDIT_DATE_FIELD_RE = re.compile(
    r"^(?:editdate(?:_\d+)?|last_?edited_?date(?:_\d+)?|lastupdate|last_?updated|"
    r"updated_?at|modified_?date)$",
    re.I,
)
_SITE_ID_FIELD_RE = re.compile(
    r"^(?:facilityid|vcid|pollingid|site_?id|loc_?id|location_?id|precinct_?id|poll_?id)$",
    re.I,
)
_FACILITY_NAME_FIELD_RE = re.compile(
    r"^(?:pc_?buildingname|name_?|facility_?name|site_?name|location_?name|polling_?place|"
    r"poll_?name|building_?name|label)$",
    re.I,
)
_RIGHT_CENSORED_DOMAIN_RE = re.compile(
    r"(?:more\s+than|over\s+\d|greater\s+than|\+|\>\s*\d|\d+\s*-\s*\d+\s*min|\d+\s*to\s*\d+\s*min)",
    re.I,
)
_CATEGORICAL_TEXT_NAME_RE = re.compile(
    r"status|cat|level|band|desc|label|text|watch|color|rating",
    re.I,
)
_SLUG_CLEAN_RE = re.compile(r"[^a-z0-9]+")


def _extract_public_org_id(item: Mapping[str, Any], service_url: str) -> str | None:
    """Extract strictly public orgId (never personal AGOL owner username)."""
    raw_org = item.get("orgId")
    if isinstance(raw_org, str) and raw_org.strip():
        return raw_org.strip()
    m = _ORG_ID_URL_RE.search(service_url)
    if m:
        return m.group(1)
    host = (urlparse(service_url).hostname or "").strip().lower()
    return host or None


def _epoch_ms_to_iso_utc(raw: Any) -> str | None:
    if raw is None or isinstance(raw, bool):
        return None
    try:
        val = float(raw)
    except (TypeError, ValueError):
        return None
    if not (946_684_800_000.0 <= val <= 4_102_444_800_000.0):
        return None
    return datetime.fromtimestamp(val / 1000.0, tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _normalize_layer_url(raw_url: str, layer_id: int = 0) -> str:
    url = raw_url.strip().rstrip("/")
    if re.search(r"/(?:FeatureServer|MapServer)/\d+$", url, re.I):
        return url
    if re.search(r"/(?:FeatureServer|MapServer)$", url, re.I):
        return f"{url}/{layer_id}"
    return url


def _classify_schema_template(title: str, service_url: str, query_template: str) -> str:
    combined = f"{title} {service_url}".lower()
    if "electiongeography_locationwaittimes" in combined:
        return "esri_location_wait_times"
    if "votinglocations_currentwait" in combined:
        return "esri_voting_locations_currentwait"
    if query_template in (
        "esri_location_wait_times",
        "esri_voting_locations_currentwait",
        "esri_custom_wait_layer",
        "county_json_hub",
    ):
        return query_template
    return "esri_custom_wait_layer"


def _is_pii_or_audit_field(field_name: str) -> bool:
    return is_forbidden_discovery_out_field(field_name)


def inspect_layer_fields(
    fields: Sequence[Mapping[str, Any]],
    object_id_field: str | None = None,
) -> dict[str, Any]:
    """Classify wait fields, measurement scale, PII columns to strip, and safe outFields."""
    pii_cols: list[str] = []
    safe_fields: list[Mapping[str, Any]] = []
    for fld in fields:
        fname = str(fld.get("name") or "").strip()
        if not fname:
            continue
        if _is_pii_or_audit_field(fname):
            pii_cols.append(fname)
        else:
            safe_fields.append(fld)

    # Detect primary wait field while rejecting poll-worker inspection checklist fields
    # (such as Survey123 `field_10_review_the_wait_time_t`).
    wait_fld: Mapping[str, Any] | None = None
    for pat in _WAIT_FIELD_PRIORITY_PATTERNS:
        for fld in safe_fields:
            fname = str(fld.get("name") or "")
            if _DISCOVERY_BAD_WAIT_FIELD_RE.search(fname):
                continue
            if pat.search(fname):
                wait_fld = fld
                break
        if wait_fld is not None:
            break

    wait_field_name: str | None = str(wait_fld["name"]) if wait_fld is not None else None
    wait_measurement_type = "unknown"
    wait_cat_field: str | None = None

    if wait_fld is not None:
        ftype = str(wait_fld.get("type") or "")
        domain = wait_fld.get("domain")
        coded_names: list[str] = []
        if isinstance(domain, Mapping) and str(domain.get("type") or "").lower() == "codedvalue":
            for cv in domain.get("codedValues") or []:
                if isinstance(cv, Mapping):
                    coded_names.append(str(cv.get("name") or ""))
        joined_coded = " | ".join(coded_names)
        if coded_names and _RIGHT_CENSORED_DOMAIN_RE.search(joined_coded):
            wait_measurement_type = "coded_interval_right_censored"
            wait_cat_field = wait_field_name
        elif coded_names:
            wait_measurement_type = "categorical_text"
            wait_cat_field = wait_field_name
        elif ftype in _NUMERIC_ARCGIS_TYPES:
            wait_measurement_type = "continuous"
        elif ftype == "esriFieldTypeString":
            if wait_field_name and _CATEGORICAL_TEXT_NAME_RE.search(wait_field_name):
                wait_measurement_type = "categorical_text"
                wait_cat_field = wait_field_name
            else:
                wait_measurement_type = "categorical_text"
                wait_cat_field = wait_field_name

    if wait_cat_field is None:
        for fld in safe_fields:
            fname = str(fld.get("name") or "")
            if (
                fname != wait_field_name
                and not _DISCOVERY_BAD_WAIT_FIELD_RE.search(fname)
                and _WAIT_CAT_RE.search(fname)
            ):
                wait_cat_field = fname
                break

    people_field: str | None = None
    status_field: str | None = None
    edit_field: str | None = None
    site_id_field: str | None = None
    facility_name_field: str | None = None

    for fld in safe_fields:
        fname = str(fld.get("name") or "")
        if people_field is None and _PEOPLE_FIELD_RE.match(fname):
            people_field = fname
        if status_field is None and fname != wait_field_name and _STATUS_FIELD_RE.match(fname):
            status_field = fname
        if edit_field is None and _EDIT_DATE_FIELD_RE.match(fname):
            edit_field = fname
        if site_id_field is None and _SITE_ID_FIELD_RE.match(fname):
            site_id_field = fname
        if facility_name_field is None and _FACILITY_NAME_FIELD_RE.match(fname):
            facility_name_field = fname

    oid = (
        object_id_field.strip()
        if isinstance(object_id_field, str)
        and object_id_field.strip()
        and not _is_pii_or_audit_field(object_id_field)
        else None
    )
    if oid is None:
        for fld in safe_fields:
            if str(fld.get("type") or "") == "esriFieldTypeOID":
                oid = str(fld.get("name"))
                break

    ordered_allow: list[str] = []
    for cand in (
        oid,
        site_id_field,
        facility_name_field,
        wait_field_name,
        wait_cat_field,
        people_field,
        status_field,
        edit_field,
    ):
        if cand and cand not in ordered_allow and not _is_pii_or_audit_field(cand):
            ordered_allow.append(cand)

    return {
        "wait_field_detected": wait_field_name,
        "wait_measurement_type": wait_measurement_type,
        "wait_category_field": wait_cat_field,
        "people_in_line_field": people_field,
        "site_status_field": status_field,
        "source_edit_field": edit_field,
        "projected_out_fields": ",".join(ordered_allow) if ordered_allow else None,
        "pii_columns_detected_and_to_strip": json.dumps(sorted(set(pii_cols))),
        "is_active_wait_schema": wait_field_name is not None,
    }


def propagate_unambiguous_owner_org_geography(
    df: pd.DataFrame,
    *,
    valid_county_fips: set[str] | None = None,
) -> pd.DataFrame:
    """Propagate `(State_Abbr, county_fips_2022)` ONLY for single-county `owner_org`s."""
    if df.empty or "owner_org" not in df.columns:
        return df.copy()
    out = df.copy()
    resolved = out.dropna(subset=["owner_org", "State_Abbr", "county_fips_2022"]).copy()
    if resolved.empty:
        return out

    org_stats = resolved.groupby("owner_org", sort=False).agg(
        n_fips=("county_fips_2022", "nunique"),
        n_states=("State_Abbr", "nunique"),
        fips=("county_fips_2022", "first"),
        st=("State_Abbr", "first"),
    )
    unambig = org_stats.loc[(org_stats["n_fips"] == 1) & (org_stats["n_states"] == 1)]
    org_map: dict[str, tuple[str, str]] = {}
    for org_id, row in unambig.iterrows():
        fips = str(row["fips"])
        st = str(row["st"])
        if valid_county_fips is not None and fips not in valid_county_fips:
            continue
        org_map[str(org_id)] = (st, fips)

    for idx, row in out.iterrows():
        if pd.notna(row["county_fips_2022"]) or pd.isna(row["owner_org"]):
            continue
        org_id = str(row["owner_org"])
        if org_id not in org_map:
            continue
        st_prop, fips_prop = org_map[org_id]
        existing_st = row["State_Abbr"]
        if pd.notna(existing_st) and str(existing_st).upper() != st_prop:
            continue
        out.at[idx, "State_Abbr"] = st_prop
        out.at[idx, "county_fips_2022"] = fips_prop
    return out


def apply_strict_worker_readiness_gating(
    df: pd.DataFrame,
    *,
    baseline_urls: set[str] | None = None,
) -> pd.DataFrame:
    """Compute strict `ready_for_worker_registry` and `readiness_exclusion_reason`."""
    out = df.copy()
    base_set = {u.lower() for u in (baseline_urls or set())}
    ready_flags: list[bool] = []
    reasons: list[str | None] = []

    for _, row in out.iterrows():
        surl = None if pd.isna(row["service_url"]) else str(row["service_url"])
        is_base = bool(surl and surl.lower() in base_set)
        ok, reason = evaluate_agol_feed_readiness(
            http_status=None if pd.isna(row["http_status"]) else int(row["http_status"]),
            probe_latency_ms=(
                None if pd.isna(row["probe_latency_ms"]) else float(row["probe_latency_ms"])
            ),
            is_active_wait_schema=bool(row["is_active_wait_schema"]),
            projected_out_fields=(
                None if pd.isna(row["projected_out_fields"]) else str(row["projected_out_fields"])
            ),
            site_record_count=(
                None if pd.isna(row["site_record_count"]) else int(row["site_record_count"])
            ),
            state_abbr=None if pd.isna(row["State_Abbr"]) else str(row["State_Abbr"]),
            county_fips_2022=(
                None if pd.isna(row["county_fips_2022"]) else str(row["county_fips_2022"])
            ),
            wait_field_detected=(
                None if pd.isna(row["wait_field_detected"]) else str(row["wait_field_detected"])
            ),
            jurisdiction_name=(
                None if pd.isna(row["jurisdiction_name"]) else str(row["jurisdiction_name"])
            ),
            service_url=surl,
            last_modified_utc=(
                None if pd.isna(row["last_modified_utc"]) else str(row["last_modified_utc"])
            ),
            is_baseline_canary=is_base,
        )
        ready_flags.append(ok)
        reasons.append(reason)

    out["ready_for_worker_registry"] = ready_flags
    out["readiness_exclusion_reason"] = reasons
    return out


class CountyExtentResolver:
    """Deterministic WGS84 bounding-box resolver against TIGER 2022 county polygons."""

    def __init__(self, tiger_counties_path: Path, dim_county_2022_path: Path) -> None:
        from shapely import wkt as shapely_wkt
        from shapely.strtree import STRtree

        dim = pd.read_parquet(dim_county_2022_path)
        dim["county_fips_2022"] = normalize_county_fips(dim["county_fips_2022"])
        dim["State_Abbr"] = normalize_state_abbr(dim["State_Abbr"])
        self._dim_map: dict[str, tuple[str, str]] = {
            str(r["county_fips_2022"]): (str(r["State_Abbr"]), str(r["county_name"]))
            for _, r in dim.dropna(subset=["county_fips_2022", "State_Abbr"]).iterrows()
        }

        tiger = pd.read_parquet(
            tiger_counties_path,
            columns=["GEOID", "STATE", "NAME", "geom_wkt"],
        )
        tiger["county_fips_2022"] = normalize_county_fips(tiger["GEOID"])
        tiger = tiger.loc[
            tiger["county_fips_2022"].isin(self._dim_map) & tiger["geom_wkt"].notna()
        ].reset_index(drop=True)

        self._geoms: list[Any] = [shapely_wkt.loads(str(w)) for w in tiger["geom_wkt"].tolist()]
        self._fips: list[str] = tiger["county_fips_2022"].tolist()
        self._states: list[str] = [
            STATE_FIPS_TO_ABBR.get(str(s).zfill(2), self._dim_map[f][0])
            for s, f in zip(tiger["STATE"].tolist(), self._fips, strict=True)
        ]
        self._names: list[str] = [self._dim_map[f][1] for f in self._fips]
        self._tree = STRtree(self._geoms)

    @property
    def valid_county_fips(self) -> set[str]:
        return set(self._dim_map.keys())

    def resolve_extent(
        self,
        extent: Any,
    ) -> tuple[str | None, str | None, str | None]:
        """Resolve `(State_Abbr, county_fips_2022, county_name)` deterministically from extent."""
        from shapely.geometry import Point, box

        if not isinstance(extent, list) or len(extent) != 2:
            return None, None, None
        try:
            xmin, ymin = float(extent[0][0]), float(extent[0][1])
            xmax, ymax = float(extent[1][0]), float(extent[1][1])
        except (TypeError, ValueError, IndexError):
            return None, None, None

        if not all(pd.notna([xmin, ymin, xmax, ymax])):
            return None, None, None
        if xmin < -180.0 or xmax > -64.0 or ymin < 17.0 or ymax > 72.0:
            return None, None, None
        dx, dy = abs(xmax - xmin), abs(ymax - ymin)
        if dx > 7.0 or dy > 6.0:
            return None, None, None

        cx, cy = 0.5 * (xmin + xmax), 0.5 * (ymin + ymax)
        pt = Point(cx, cy)
        bbox_geom = box(min(xmin, xmax), min(ymin, ymax), max(xmin, xmax), max(ymin, ymax))

        cand_idxs = list(self._tree.query(pt))
        centroid_idx: int | None = None
        for idx in cand_idxs:
            if self._geoms[int(idx)].contains(pt):
                centroid_idx = int(idx)
                break

        hit_idxs = [
            int(i) for i in self._tree.query(bbox_geom) if self._geoms[int(i)].intersects(bbox_geom)
        ]
        hit_states = sorted({self._states[i] for i in hit_idxs})

        if centroid_idx is not None and dx <= 3.5 and dy <= 3.0:
            c_bounds = self._geoms[centroid_idx].bounds
            if (
                min(xmin, xmax) >= c_bounds[0] - 0.25
                and max(xmin, xmax) <= c_bounds[2] + 0.25
                and min(ymin, ymax) >= c_bounds[1] - 0.25
                and max(ymin, ymax) <= c_bounds[3] + 0.25
            ):
                return (
                    self._states[centroid_idx],
                    self._fips[centroid_idx],
                    self._names[centroid_idx],
                )

        if len(hit_states) == 1:
            return hit_states[0], None, None
        return None, None, None


def _make_feed_slug(
    *,
    state_abbr: str | None,
    jurisdiction_name: str | None,
    agol_item_id: str,
) -> str:
    parts: list[str] = []
    if state_abbr:
        parts.append(state_abbr.lower())
    if jurisdiction_name:
        cleaned = _SLUG_CLEAN_RE.sub("_", jurisdiction_name.lower()).strip("_")
        if cleaned:
            parts.append(cleaned[:32])
    parts.append(agol_item_id[:8].lower())
    return "_".join(parts)


def _search_agol_items(
    client: httpx.Client,
    *,
    max_items_per_query: int = 160,
    pace_seconds: float = 0.15,
) -> dict[str, dict[str, Any]]:
    """Run polite paginated ArcGIS Online metadata searches and deduplicate by item ID."""
    items_by_id: dict[str, dict[str, Any]] = {}
    for query_template, q_str in DISCOVERY_QUERIES:
        start = 1
        fetched_for_q = 0
        while fetched_for_q < max_items_per_query:
            batch_num = min(100, max_items_per_query - fetched_for_q)
            try:
                resp = client.get(
                    AGOL_SEARCH_URL,
                    params={
                        "q": q_str,
                        "num": batch_num,
                        "start": start,
                        "sortField": "modified",
                        "sortOrder": "desc",
                        "f": "json",
                    },
                )
            except httpx.HTTPError as exc:
                logger.warning(f"AGOL search network error on {query_template}: {exc}")
                break
            if resp.status_code != 200:
                logger.warning(
                    f"AGOL search HTTP {resp.status_code} on {query_template}; stopping query."
                )
                break
            payload = resp.json()
            results = payload.get("results") or []
            if not results:
                break
            for raw_item in results:
                item_id = str(raw_item.get("id") or "").strip()
                url = str(raw_item.get("url") or "").strip()
                if not item_id or not url or not url.lower().startswith("https://"):
                    continue
                if item_id not in items_by_id:
                    items_by_id[item_id] = {
                        "agol_item_id": item_id,
                        "title": str(raw_item.get("title") or "").strip(),
                        "url": url,
                        "orgId": raw_item.get("orgId"),
                        "extent": raw_item.get("extent"),
                        "modified": raw_item.get("modified"),
                        "query_template": query_template,
                    }
            fetched_for_q += len(results)
            next_start = payload.get("nextStart", -1)
            if not isinstance(next_start, int) or next_start <= 0:
                break
            start = next_start
            time.sleep(pace_seconds)
        logger.info(
            f"AGOL query {query_template!r}: collected {fetched_for_q} hits "
            f"(cumulative unique items={len(items_by_id)})"
        )
    return items_by_id


def _probe_layer_metadata(
    client: httpx.Client,
    layer_url: str,
    *,
    fetch_count: bool = True,
) -> dict[str, Any]:
    """Probe ArcGIS FeatureServer layer `/0?f=json` metadata and optional count only."""
    t0 = time.perf_counter()
    try:
        resp = client.get(layer_url, params={"f": "json"})
        latency_ms = (time.perf_counter() - t0) * 1000.0
    except httpx.HTTPError:
        return {
            "http_status": 0,
            "probe_latency_ms": round((time.perf_counter() - t0) * 1000.0, 2),
            "fields": [],
            "object_id_field": None,
            "max_record_count": None,
            "last_edit_ms": None,
            "site_record_count": None,
        }

    status = int(resp.status_code)
    if status != 200:
        return {
            "http_status": status,
            "probe_latency_ms": round(latency_ms, 2),
            "fields": [],
            "object_id_field": None,
            "max_record_count": None,
            "last_edit_ms": None,
            "site_record_count": None,
        }

    try:
        meta = resp.json()
    except ValueError:
        return {
            "http_status": 502,
            "probe_latency_ms": round(latency_ms, 2),
            "fields": [],
            "object_id_field": None,
            "max_record_count": None,
            "last_edit_ms": None,
            "site_record_count": None,
        }

    if isinstance(meta, Mapping) and isinstance(meta.get("error"), Mapping):
        err_code = meta["error"].get("code")
        return {
            "http_status": int(err_code) if isinstance(err_code, int) else 403,
            "probe_latency_ms": round(latency_ms, 2),
            "fields": [],
            "object_id_field": None,
            "max_record_count": None,
            "last_edit_ms": None,
            "site_record_count": None,
        }

    fields = meta.get("fields") if isinstance(meta.get("fields"), list) else []
    oid_field = meta.get("objectIdField")
    max_rc = meta.get("maxRecordCount")
    editing_info = meta.get("editingInfo") if isinstance(meta.get("editingInfo"), Mapping) else {}
    last_edit_ms = editing_info.get("lastEditDate")

    site_count: int | None = None
    if fetch_count and fields:
        try:
            c_resp = client.get(
                f"{layer_url}/query",
                params={"where": "1=1", "returnCountOnly": "true", "f": "json"},
            )
            if c_resp.status_code == 200:
                c_json = c_resp.json()
                if isinstance(c_json, Mapping) and isinstance(c_json.get("count"), int):
                    site_count = int(c_json["count"])
        except (httpx.HTTPError, ValueError):
            site_count = None

    return {
        "http_status": status,
        "probe_latency_ms": round(latency_ms, 2),
        "fields": fields,
        "object_id_field": str(oid_field) if oid_field else None,
        "max_record_count": int(max_rc) if isinstance(max_rc, int) else None,
        "last_edit_ms": last_edit_ms,
        "site_record_count": site_count,
    }


def _write_catalog_outputs(
    catalog_df: pd.DataFrame,
    *,
    out_dir: Path,
    run_date: str,
    discovered_iso: str,
) -> dict[str, Any]:
    """Write receipt-backed Parquet, ODCS v3.2.0 contract sidecar, and summary JSON."""
    out_pq = out_dir / AGOL_WAIT_DISCOVERY_PARQUET_NAME
    written_pq, written_rec = write_parquet_with_receipt(
        catalog_df,
        out_pq,
        source_urls=[AGOL_SEARCH_URL],
        entity_grain="public_facility",
        tier="C",
        extra_meta={
            "discovery_run_date": run_date,
            "total_services_probed": int(len(catalog_df)),
            "http_200_count": int((catalog_df["http_status"] == 200).sum()),
            "active_wait_schema_count": int(catalog_df["is_active_wait_schema"].sum()),
            "ready_for_worker_registry_count": int(catalog_df["ready_for_worker_registry"].sum()),
            "county_fips_resolved_count": int(catalog_df["county_fips_2022"].notna().sum()),
            "distinct_states_resolved": int(catalog_df["State_Abbr"].dropna().nunique()),
        },
    )
    verified = verify_parquet_receipt(written_pq)

    # MAJOR-2: Emit ODCS v3.2.0 contract sidecar alongside Parquet.
    odcs_path = written_pq.with_suffix(".odcs.json")
    write_odcs_contract(
        build_odcs_contract_from_parquet(
            written_pq, DATASET_SPECS["agol_wait_time_discovery_catalog"]
        ),
        odcs_path,
    )

    excl_counts = (
        catalog_df["readiness_exclusion_reason"].dropna().value_counts().sort_index().to_dict()
    )
    ready_df = catalog_df.loc[catalog_df["ready_for_worker_registry"]]
    summary = {
        "discovery_run_date": run_date,
        "discovered_at_utc": discovered_iso,
        "parquet_name": written_pq.name,
        "receipt_name": written_rec.name,
        "odcs_name": odcs_path.name,
        "parquet_sha256": verified["parquet_sha256"],
        "total_services_probed": int(len(catalog_df)),
        "http_200_count": int((catalog_df["http_status"] == 200).sum()),
        "http_non200_or_auth_walled_count": int((catalog_df["http_status"] != 200).sum()),
        "active_wait_schema_count": int(catalog_df["is_active_wait_schema"].sum()),
        "ready_for_worker_registry_count": int(len(ready_df)),
        "ready_distinct_counties": int(ready_df["county_fips_2022"].dropna().nunique()),
        "ready_distinct_states": int(ready_df["State_Abbr"].dropna().nunique()),
        "readiness_exclusion_reason_counts": excl_counts,
        "county_fips_resolved_count": int(catalog_df["county_fips_2022"].notna().sum()),
        "state_resolved_count": int(catalog_df["State_Abbr"].notna().sum()),
        "distinct_states_resolved": int(catalog_df["State_Abbr"].dropna().nunique()),
        "wait_measurement_type_counts": (
            catalog_df["wait_measurement_type"].value_counts(dropna=False).to_dict()
        ),
        "ready_wait_measurement_type_counts": (
            ready_df["wait_measurement_type"].value_counts(dropna=False).to_dict()
        ),
        "schema_template_counts": (
            catalog_df["schema_template"].value_counts(dropna=False).to_dict()
        ),
        "feeds_with_pii_columns_detected": int(
            (catalog_df["pii_columns_detected_and_to_strip"] != "[]").sum()
        ),
    }
    write_text_atomic(
        json.dumps(summary, indent=2, sort_keys=True) + "\n",
        out_dir / DISCOVERY_SUMMARY_NAME,
    )
    logger.info(
        f"AGOL discovery complete: probed={summary['total_services_probed']}, "
        f"active_wait={summary['active_wait_schema_count']}, "
        f"ready_for_worker={summary['ready_for_worker_registry_count']} "
        f"({summary['ready_distinct_counties']} counties / {summary['ready_distinct_states']} "
        f"states), odcs={odcs_path.name}."
    )
    return summary


def run_agol_discovery(
    *,
    output_dir: Path,
    tiger_counties_path: Path,
    dim_county_2022_path: Path,
    feeds_json_path: Path = DEFAULT_FEEDS_JSON,
    from_existing_catalog: Path | None = None,
    max_items_per_query: int = 160,
    pace_seconds: float = 0.10,
    timeout_seconds: float = 8.0,
) -> dict[str, Any]:
    """Run polite AGOL metadata sweep (or re-gate existing catalog) and write ODCS outputs."""
    out_dir = Path(output_dir).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    assert_disk_headroom(out_dir, min_free_gib=MIN_FREE_DISK_GIB)

    dim = pd.read_parquet(dim_county_2022_path)
    valid_county_fips = set(normalize_county_fips(dim["county_fips_2022"]).dropna().tolist())

    known_by_url: dict[str, dict[str, Any]] = {}
    if feeds_json_path.is_file():
        feeds_payload = json.loads(feeds_json_path.read_text(encoding="utf-8"))
        for feed in feeds_payload.get("feeds") or []:
            lurl = _normalize_layer_url(str(feed.get("layer_url") or ""), 0)
            known_by_url[lurl.lower()] = dict(feed)

    if from_existing_catalog is not None:
        raw_df = pd.read_parquet(from_existing_catalog)
        run_date = str(raw_df["discovery_run_date"].iloc[0])
        discovered_iso = str(raw_df["discovered_at_utc"].iloc[0])
        # Null forbidden checklist wait fields on existing catalog rows cleanly.
        bad_wf = (
            raw_df["wait_field_detected"]
            .fillna("")
            .map(lambda s: bool(_DISCOVERY_BAD_WAIT_FIELD_RE.search(str(s))))
        )
        if bad_wf.any():
            raw_df.loc[bad_wf, "is_active_wait_schema"] = False
            raw_df.loc[bad_wf, "wait_field_detected"] = None
            raw_df.loc[bad_wf, "wait_measurement_type"] = "unknown"
        raw_df = propagate_unambiguous_owner_org_geography(
            raw_df, valid_county_fips=valid_county_fips
        )
        raw_df = apply_strict_worker_readiness_gating(
            raw_df, baseline_urls=set(known_by_url.keys())
        )
        catalog_df = normalize_agol_wait_time_discovery_catalog(raw_df)
        return _write_catalog_outputs(
            catalog_df, out_dir=out_dir, run_date=run_date, discovered_iso=discovered_iso
        )

    resolver = CountyExtentResolver(tiger_counties_path, dim_county_2022_path)
    now_utc = datetime.now(UTC)
    run_date = now_utc.strftime("%Y-%m-%d")
    discovered_iso = now_utc.strftime("%Y-%m-%dT%H:%M:%SZ")

    headers = {"User-Agent": DISCOVERY_USER_AGENT}
    with httpx.Client(timeout=timeout_seconds, headers=headers, follow_redirects=True) as client:
        items_by_id = _search_agol_items(
            client,
            max_items_per_query=max_items_per_query,
            pace_seconds=pace_seconds,
        )

        seen_layer_urls = {
            _normalize_layer_url(it["url"], 0).lower() for it in items_by_id.values()
        }
        for norm_lurl, feed in known_by_url.items():
            if norm_lurl not in seen_layer_urls:
                det_id = hashlib.sha256(norm_lurl.encode("utf-8")).hexdigest()[:32]
                items_by_id[det_id] = {
                    "agol_item_id": det_id,
                    "title": str(feed.get("jurisdiction_name") or feed.get("feed_id") or ""),
                    "url": str(feed["layer_url"]),
                    "orgId": None,
                    "extent": None,
                    "modified": None,
                    "query_template": "esri_custom_wait_layer",
                }

        logger.info(
            f"Probing /0?f=json metadata (zero bulk geometry downloads) for "
            f"{len(items_by_id)} unique AGOL FeatureServices..."
        )
        rows: list[dict[str, Any]] = []
        for idx, item in enumerate(items_by_id.values(), start=1):
            layer_id = 0
            layer_url = _normalize_layer_url(item["url"], layer_id)
            known = known_by_url.get(layer_url.lower())

            probe = _probe_layer_metadata(client, layer_url, fetch_count=True)
            schema_info = inspect_layer_fields(probe["fields"], probe["object_id_field"])

            if known is not None:
                st_abbr = str(known["state_abbr"])
                fips_22 = str(known["county_fips_2022"])
                jur_name = str(known["jurisdiction_name"])
                slug = str(known["feed_id"])
            else:
                st_abbr, fips_22, jur_name = resolver.resolve_extent(item.get("extent"))
                if jur_name is None:
                    jur_name = item["title"][:80] if item["title"] else None
                slug = _make_feed_slug(
                    state_abbr=st_abbr,
                    jurisdiction_name=jur_name,
                    agol_item_id=item["agol_item_id"],
                )

            last_mod_utc = _epoch_ms_to_iso_utc(probe["last_edit_ms"]) or _epoch_ms_to_iso_utc(
                item.get("modified")
            )
            rows.append(
                {
                    "discovery_run_date": run_date,
                    "agol_item_id": item["agol_item_id"],
                    "layer_id": layer_id,
                    "feed_slug": slug,
                    "owner_org": _extract_public_org_id(item, layer_url),
                    "State_Abbr": st_abbr,
                    "county_fips_2022": fips_22,
                    "jurisdiction_name": jur_name,
                    "schema_template": _classify_schema_template(
                        item["title"], layer_url, item["query_template"]
                    ),
                    "service_url": layer_url,
                    "http_status": int(probe["http_status"]),
                    "probe_latency_ms": float(probe["probe_latency_ms"]),
                    "site_record_count": probe["site_record_count"],
                    "wait_field_detected": schema_info["wait_field_detected"],
                    "wait_measurement_type": schema_info["wait_measurement_type"],
                    "wait_category_field": schema_info["wait_category_field"],
                    "people_in_line_field": schema_info["people_in_line_field"],
                    "site_status_field": schema_info["site_status_field"],
                    "source_edit_field": schema_info["source_edit_field"],
                    "projected_out_fields": schema_info["projected_out_fields"],
                    "pii_columns_detected_and_to_strip": schema_info[
                        "pii_columns_detected_and_to_strip"
                    ],
                    "max_record_count": probe["max_record_count"],
                    "last_modified_utc": last_mod_utc,
                    "is_active_wait_schema": bool(schema_info["is_active_wait_schema"]),
                    "ready_for_worker_registry": False,
                    "readiness_exclusion_reason": None,
                    "discovered_at_utc": discovered_iso,
                }
            )
            if idx % 50 == 0:
                logger.info(f"  Probed {idx}/{len(items_by_id)} AGOL FeatureServices...")
            time.sleep(pace_seconds)

    raw_df = pd.DataFrame(rows)
    raw_df = propagate_unambiguous_owner_org_geography(raw_df, valid_county_fips=valid_county_fips)
    raw_df = apply_strict_worker_readiness_gating(raw_df, baseline_urls=set(known_by_url.keys()))
    catalog_df = normalize_agol_wait_time_discovery_catalog(raw_df)
    return _write_catalog_outputs(
        catalog_df, out_dir=out_dir, run_date=run_date, discovered_iso=discovered_iso
    )


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run T-14 pre-election AGOL wait-time FeatureService discovery metadata sweep."
    )
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--tiger-counties", type=Path, required=True)
    parser.add_argument("--dim-county-2022", type=Path, required=True)
    parser.add_argument("--feeds-json", type=Path, default=DEFAULT_FEEDS_JSON)
    parser.add_argument("--from-existing-catalog", type=Path, default=None)
    parser.add_argument("--max-items-per-query", type=int, default=160)
    parser.add_argument("--pace-seconds", type=float, default=0.10)
    parser.add_argument("--timeout-seconds", type=float, default=8.0)
    args = parser.parse_args(argv)

    run_agol_discovery(
        output_dir=args.output_dir,
        tiger_counties_path=args.tiger_counties,
        dim_county_2022_path=args.dim_county_2022,
        feeds_json_path=args.feeds_json,
        from_existing_catalog=args.from_existing_catalog,
        max_items_per_query=args.max_items_per_query,
        pace_seconds=args.pace_seconds,
        timeout_seconds=args.timeout_seconds,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
