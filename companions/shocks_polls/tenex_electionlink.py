"""Pure 8-dependency Tier C reader, parsers, and ODCS contracts for Tenex ElectionLink feeds.

Consumes immutable, receipt-backed Parquet artifacts produced externally by
``scripts/dreams/wait_tenex/build_w7d_wait_tenex.py`` from the Tenex ElectionLink public widget
network (``updates.electionlink.net``, zero auth, non-Esri) and Internet Archive Wayback snapshots:

1. ``tenex_hourly_checkins_2024_2026.parquet``: Hourly early-voting and Election Day check-in
   volumes across 18 Tenex ElectionLink counties parsed from ``CheckinsPerHourTable.csv`` with
   ``CheckinsPerHourGraph.html`` fallback.
2. ``tenex_wayback_wait_snapshots.parquet``: Historical Wayback Machine snapshots of Tenex
   ``Election Day Voting Dashboard.html`` and ``Early Voting Dashboard.html`` maps parsed from
   Mapbox GL v2 (``mapboxgl.Marker``) and legacy Google Maps (``google.maps.Marker``) payloads
   into geocoded right-censored wait-time buckets.

Methodological and privacy guardrails:
- Strict positive allowlist projection (``project_allowlist_columns``) and PII-scrubbing HTML
  extraction ensure staff contacts, emails, phone numbers, or script injections can never enter
  normalized Parquet tables.
- Tenex dashboard markers report right-censored color-coded intervals (for example ``0-20``,
  ``21-50``, ``>51``, or county-specific ``0-10``, ``10-20``, ``>20``) and are explicitly tagged
  ``wait_measurement_type="coded_interval_right_censored"`` so they are never pooled into
  continuous-minute summary statistics.
- Zero network calls and zero non-allowlisted runtime imports (pure stdlib + 8 pinned deps).
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
import html as html_lib
from pathlib import Path
import re
from typing import Any

from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from companions.common import (
    ConnectorTier,
    EntityGrain,
    assert_entity_grain_pii_clean,
    normalize_county_fips,
    normalize_state_abbr,
    paths_for,
    project_allowlist_columns,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from eavs.io import apply_arrow_schema, clean_opt_str

CONNECTOR_NAME: str = "tenex_electionlink"
CONNECTOR_TIER: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "public_facility"
CONNECTOR_SUBDIR: str = "shocks_polls/tenex_electionlink"

TENEX_HOURLY_PARQUET_NAME: str = "tenex_hourly_checkins_2024_2026.parquet"
TENEX_WAYBACK_PARQUET_NAME: str = "tenex_wayback_wait_snapshots.parquet"

VALID_VOTING_PHASES: frozenset[str] = frozenset({"early_voting", "election_day", "post_election"})
VALID_HOURLY_SOURCE_FORMATS: frozenset[str] = frozenset({"csv_table", "graph_html"})
VALID_MARKER_COLORS: frozenset[str] = frozenset({"green", "yellow", "red", "blue", "unknown"})
VALID_MAP_ENGINES: frozenset[str] = frozenset({"mapbox_gl", "google_maps"})
VALID_DASHBOARD_KINDS: frozenset[str] = frozenset({"election_day", "early_voting"})
VALID_WAIT_MEASUREMENT_TYPES: frozenset[str] = frozenset({"coded_interval_right_censored"})

# Verified county metadata: tenex_slug -> (jurisdiction_name, county_fips_2022, state_abbr)
TENEX_HOURLY_COUNTY_REGISTRY: dict[str, tuple[str, str, str]] = {
    "travistx": ("Travis County", "48453", "TX"),
    "belltx": ("Bell County", "48027", "TX"),
    "montgomerytx": ("Montgomery County", "48339", "TX"),
    "ellistx": ("Ellis County", "48139", "TX"),
    "mclennantx": ("McLennan County", "48309", "TX"),
    "hockleytx": ("Hockley County", "48219", "TX"),
    "madisontx": ("Madison County", "48313", "TX"),
    "hills": ("Hillsborough County", "12057", "FL"),
    "manatee": ("Manatee County", "12081", "FL"),
    "sar": ("Sarasota County", "12115", "FL"),
    "sem": ("Seminole County", "12117", "FL"),
    "pimaaz": ("Pima County", "04019", "AZ"),
    "santabarbaraca": ("Santa Barbara County", "06083", "CA"),
    "yoloca": ("Yolo County", "06113", "CA"),
    "erieny": ("Erie County", "36029", "NY"),
    "blaineid": ("Blaine County", "16013", "ID"),
    "cassiaid": ("Cassia County", "16031", "ID"),
    "latahid": ("Latah County", "16057", "ID"),
}

TENEX_WAIT_COUNTY_REGISTRY: dict[str, tuple[str, str, str]] = {
    **TENEX_HOURLY_COUNTY_REGISTRY,
    "williamsontx": ("Williamson County", "48491", "TX"),
    "williamsontx-special": ("Williamson County", "48491", "TX"),
    "haystx": ("Hays County", "48209", "TX"),
    "tarrant": ("Tarrant County", "48439", "TX"),
    "orangeca": ("Orange County", "06059", "CA"),
    "santaclaraca": ("Santa Clara County", "06085", "CA"),
    "sanmateoca": ("San Mateo County", "06081", "CA"),
    "kernca": ("Kern County", "06029", "CA"),
    "sanluisobispoca": ("San Luis Obispo County", "06079", "CA"),
    "imperialca": ("Imperial County", "06025", "CA"),
    "sanbenitoca": ("San Benito County", "06069", "CA"),
    "yavapai": ("Yavapai County", "04025", "AZ"),
    "franklinoh": ("Franklin County", "39049", "OH"),
    "clarkoh": ("Clark County", "39023", "OH"),
    "burlingtonnj": ("Burlington County", "34005", "NJ"),
    "lakeil": ("Lake County", "17097", "IL"),
    "alleganyny": ("Allegany County", "36003", "NY"),
}

TENEX_HOURLY_SCHEMA: pa.Schema = pa.schema(
    [
        ("tenex_slug", pa.string()),
        ("jurisdiction_name", pa.string()),
        ("county_fips_2022", pa.string()),
        ("state_abbr", pa.string()),
        ("election_date", pa.string()),
        ("voting_date", pa.string()),
        ("voting_phase", pa.string()),
        ("hour_start_local", pa.int64()),
        ("time_window_label", pa.string()),
        ("checkins_count", pa.int64()),
        ("source_format", pa.string()),
    ]
)

TENEX_HOURLY_ALLOWLIST: tuple[str, ...] = tuple(field.name for field in TENEX_HOURLY_SCHEMA)

TENEX_WAYBACK_SCHEMA: pa.Schema = pa.schema(
    [
        ("tenex_slug", pa.string()),
        ("jurisdiction_name", pa.string()),
        ("county_fips_2022", pa.string()),
        ("state_abbr", pa.string()),
        ("election_date", pa.string()),
        ("dashboard_kind", pa.string()),
        ("snapshot_utc", pa.string()),
        ("wayback_timestamp", pa.string()),
        ("site_id", pa.string()),
        ("site_name", pa.string()),
        ("lat", pa.float64()),
        ("lon", pa.float64()),
        ("marker_color", pa.string()),
        ("wait_bucket", pa.string()),
        ("wait_category", pa.string()),
        ("wait_measurement_type", pa.string()),
        ("popup_wait_raw", pa.string()),
        ("map_engine", pa.string()),
    ]
)

TENEX_WAYBACK_ALLOWLIST: tuple[str, ...] = tuple(field.name for field in TENEX_WAYBACK_SCHEMA)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "tenex_hourly_checkins_2024_2026": DatasetSpec(
        dataset_id="shocks_polls_tenex_hourly_checkins_2024_2026",
        table_name="tenex_hourly_checkins_2024_2026",
        tier="C",
        origin="publisher",
        entity_grain="voter_aggregate",
        pii_status="no_pii_aggregate",
        primary_key=("tenex_slug", "election_date", "voting_date", "hour_start_local"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "County 2022-vintage FIPS foreign key to single-PK dim_county_2022 "
                    "for Tenex ElectionLink hourly check-in arrival curves."
                ),
            ),
        ),
        caveats=(
            "Parsed from public Tenex ElectionLink CheckinsPerHourTable.csv widgets with "
            "CheckinsPerHourGraph.html fallback; unofficial real-time e-pollbook check-in totals.",
            "hour_start_local uses 24-hour local jurisdiction wall-clock time (0-23); "
            "voting_phase separates early_voting (voting_date < election_date) from election_day.",
            "County election coverage reflects published live widget folders across 2024-2026 "
            "(with 2025-11-04 fallback for Erie County NY where the 2024 CSV header held 0 rows).",
        ),
        description=(
            "County hourly early-voting and Election Day e-pollbook check-in curves harvested "
            "from 18 Tenex ElectionLink jurisdictions (2024-2026)."
        ),
        physical_name=TENEX_HOURLY_PARQUET_NAME,
        tags=("polling_places", "wait_times", "tenex", "hourly_arrivals", "dream_5"),
    ),
    "tenex_wayback_wait_snapshots": DatasetSpec(
        dataset_id="shocks_polls_tenex_wayback_wait_snapshots",
        table_name="tenex_wayback_wait_snapshots",
        tier="C",
        origin="publisher",
        entity_grain="public_facility",
        pii_status="public_facility_no_voter_pii",
        primary_key=("tenex_slug", "snapshot_utc", "site_id"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "Facility county_fips_2022 foreign key to single-PK dim_county_2022 "
                    "for Wayback-archived Tenex wait-time dashboard markers."
                ),
            ),
        ),
        concept_tags={
            "site_name": "polling-place-site",
        },
        caveats=(
            "Wait buckets are right-censored coded intervals "
            "(wait_measurement_type='coded_interval_right_censored'); cutpoints vary by county "
            "legend (e.g., Travis TX 0-20/21-50/>51 min vs Hays TX 0-10/10-20/>20 min).",
            "Snapshot timestamps reflect Internet Archive Wayback capture UTC times; markers "
            "with color='blue' or popup='NA' denote no wait telemetry reported at capture time.",
            "Parsed from both modern Mapbox GL v2 (mapboxgl.Marker) and 2022 legacy Google Maps "
            "(google.maps.Marker) Tenex dashboard HTML snapshots with strict PII scrubbing.",
        ),
        description=(
            "Historical geocoded polling-place wait-time bucket snapshots recovered from Internet "
            "Archive Wayback captures of Tenex ElectionLink dashboards."
        ),
        physical_name=TENEX_WAYBACK_PARQUET_NAME,
        tags=("polling_places", "wait_times", "tenex", "wayback", "telemetry", "dream_5"),
    ),
}

_DATE_MDY_RE = re.compile(r"^\s*(\d{1,2})/(\d{1,2})/(\d{4})\s*$")
_HOUR_START_RE = re.compile(r"^\s*(\d{1,2})(?::(\d{2}))?\s*(AM|PM)\b", re.IGNORECASE)
_GRAPH_BLOCK_RE = re.compile(
    r"rows\s*=\s*\[\]\s*;(.*?)data\.push\(\s*\{\s*date\s*:\s*['\"](\d{1,2}/\d{1,2}/\d{4})['\"]",
    re.DOTALL | re.IGNORECASE,
)
_GRAPH_ROW_RE = re.compile(r"rows\.push\(\s*\[\s*['\"]([^'\"]+)['\"]\s*,\s*(\d+)\s*\]\s*\)")

_SCRIPT_STYLE_RE = re.compile(r"<(?:script|style)\b[^>]*>.*?</(?:script|style)>", re.I | re.S)
_HTML_TAG_RE = re.compile(r"<[^>]+>")
_EMAIL_RE = re.compile(r"[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}", re.I)
_PHONE_RE = re.compile(r"(?:\+?1[-.\s]?)?(?:\(\d{3}\)|\d{3})[-.\s]\d{3}[-.\s]\d{4}\b")
_WS_RE = re.compile(r"\s+")
_SLUG_RE = re.compile(r"[^a-z0-9]+")
_NO_DATA_RE = re.compile(r"^(?:na|n/a|none|no\s*data(?:\s*available(?:\s*today)?)?|-+)$", re.I)

_LEGEND_RE = re.compile(
    r"Marker(Green|Yellow|Red|Blue)\.png['\"][^>]*>\s*(?:</td>\s*)?<td[^>]*>([^<]+)<",
    re.I,
)
_MAPBOX_POPUP_RE = re.compile(
    r"var\s+popup(\d+)\s*=\s*new\s+mapboxgl\.Popup\([\s\S]*?\)\.setHTML\(\s*"
    r"(?:'((?:\\.|[^'\\])*)'|\"((?:\\.|[^\"\\])*)\")\s*\)",
    re.I,
)
_MAPBOX_CLASS_RE = re.compile(
    r"el(\d+)\.(?:classList\.add\(\s*|className\s*=\s*)['\"](green|yellow|red|blue)-marker['\"]",
    re.I,
)
_MAPBOX_MARKER_RE = re.compile(
    r"new\s+mapboxgl\.Marker\(\s*el(\d+)\s*\)[\s\S]{0,240}?\.setLngLat\(\s*\[\s*"
    r"(-?\d+(?:\.\d+)?)\s*,\s*(-?\d+(?:\.\d+)?)\s*\]\s*\)",
    re.I,
)
_GMAPS_MARKER_RE = re.compile(
    r"var\s+marker(\d+)\s*=\s*new\s+google\.maps\.Marker\(\s*\{([\s\S]*?)\}\s*\)\s*;"
    r"([\s\S]{0,1600}?)(?=var\s+marker\d+\s*=|address\s*=|$)",
    re.I,
)
_GMAPS_LATLNG_RE = re.compile(r"LatLng\(\s*(-?\d+(?:\.\d+)?)\s*,\s*(-?\d+(?:\.\d+)?)\s*\)", re.I)
_GMAPS_ICON_RE = re.compile(r"Marker(Green|Yellow|Red|Blue)\.png", re.I)
_GMAPS_TITLE_RE = re.compile(r"Title\s*:\s*(?:'((?:\\.|[^'\\])*)'|\"((?:\\.|[^\"\\])*)\")", re.I)
_GMAPS_INFO_RE = re.compile(
    r"infowindow\.setContent\(\s*(?:'((?:\\.|[^'\\])*)'|\"((?:\\.|[^\"\\])*)\")\s*\)",
    re.I,
)
_TD_RE = re.compile(r"<td\b([^>]*)>([\s\S]*?)</td>", re.I)


def _unescape_js_str(raw: str) -> str:
    return (
        raw.replace("\\'", "'")
        .replace('\\"', '"')
        .replace("\\n", " ")
        .replace("\\r", " ")
        .replace("\\t", " ")
        .replace("\\/", "/")
        .replace("\\\\", "\\")
    )


def _sanitize_html_text(raw: str, max_len: int = 200) -> str | None:
    cleaned = _SCRIPT_STYLE_RE.sub(" ", raw)
    cleaned = html_lib.unescape(_HTML_TAG_RE.sub(" ", cleaned))
    cleaned = _EMAIL_RE.sub(" ", cleaned)
    cleaned = _PHONE_RE.sub(" ", cleaned)
    cleaned = _WS_RE.sub(" ", cleaned).strip()
    if not cleaned:
        return None
    return cleaned[:max_len]


def _parse_hour_start_24(label: str) -> int | None:
    match = _HOUR_START_RE.match(label.strip())
    if not match:
        return None
    hour = int(match.group(1))
    ampm = match.group(3).upper()
    if hour < 1 or hour > 12:
        return None
    if ampm == "AM":
        return 0 if hour == 12 else hour
    return 12 if hour == 12 else hour + 12


def _parse_mdy_iso(raw_date: str) -> str | None:
    match = _DATE_MDY_RE.match(raw_date.strip())
    if not match:
        return None
    month, day, year = int(match.group(1)), int(match.group(2)), int(match.group(3))
    try:
        return datetime(year, month, day).strftime("%Y-%m-%d")
    except ValueError:
        return None


def _classify_voting_phase(voting_date: str, election_date: str) -> str:
    if voting_date < election_date:
        return "early_voting"
    if voting_date == election_date:
        return "election_day"
    return "post_election"


def parse_tenex_hourly_csv(
    csv_text: str,
    *,
    tenex_slug: str,
    jurisdiction_name: str,
    county_fips_2022: str,
    state_abbr: str,
    election_date: str,
) -> list[dict[str, Any]]:
    """Parse Tenex ``CheckinsPerHourTable.csv`` into structured hourly check-in records."""
    rows: list[dict[str, Any]] = []
    current_date: str | None = None
    cleaned = csv_text.lstrip("\ufeff")

    for raw_line in cleaned.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        date_iso = _parse_mdy_iso(line)
        if date_iso is not None:
            current_date = date_iso
            continue
        if current_date is None:
            continue
        low = line.lower()
        if low.startswith("time,") or low.startswith("total,"):
            continue
        if "," not in line:
            continue
        window_part, count_part = line.rsplit(",", 1)
        window_label = _WS_RE.sub(" ", window_part.strip().strip('"'))
        hour_24 = _parse_hour_start_24(window_label)
        if hour_24 is None:
            continue
        count_text = count_part.strip().strip('"').replace(",", "")
        if not count_text.isdigit():
            continue
        rows.append(
            {
                "tenex_slug": tenex_slug,
                "jurisdiction_name": jurisdiction_name,
                "county_fips_2022": county_fips_2022,
                "state_abbr": state_abbr,
                "election_date": election_date,
                "voting_date": current_date,
                "voting_phase": _classify_voting_phase(current_date, election_date),
                "hour_start_local": hour_24,
                "time_window_label": window_label,
                "checkins_count": int(count_text),
                "source_format": "csv_table",
            }
        )
    return rows


def parse_tenex_hourly_graph_html(
    html_text: str,
    *,
    tenex_slug: str,
    jurisdiction_name: str,
    county_fips_2022: str,
    state_abbr: str,
    election_date: str,
) -> list[dict[str, Any]]:
    """Parse Tenex ``CheckinsPerHourGraph.html`` Google Charts JS blocks as fallback."""
    rows: list[dict[str, Any]] = []
    for block_match in _GRAPH_BLOCK_RE.finditer(html_text):
        body = block_match.group(1)
        date_iso = _parse_mdy_iso(block_match.group(2))
        if date_iso is None:
            continue
        for row_match in _GRAPH_ROW_RE.finditer(body):
            window_label = _WS_RE.sub(" ", row_match.group(1).strip())
            hour_24 = _parse_hour_start_24(window_label)
            if hour_24 is None:
                continue
            rows.append(
                {
                    "tenex_slug": tenex_slug,
                    "jurisdiction_name": jurisdiction_name,
                    "county_fips_2022": county_fips_2022,
                    "state_abbr": state_abbr,
                    "election_date": election_date,
                    "voting_date": date_iso,
                    "voting_phase": _classify_voting_phase(date_iso, election_date),
                    "hour_start_local": hour_24,
                    "time_window_label": window_label,
                    "checkins_count": int(row_match.group(2)),
                    "source_format": "graph_html",
                }
            )
    return rows


def _extract_popup_site_and_wait(popup_html: str) -> tuple[str | None, str | None]:
    first_cell: str | None = None
    second_cell: str | None = None
    wait_cell: str | None = None
    for idx, match in enumerate(_TD_RE.finditer(popup_html)):
        attrs, inner = match.group(1), match.group(2)
        if idx == 0:
            first_cell = inner
        elif idx == 1:
            second_cell = inner
        if re.search(r"font-size\s*:\s*24px", attrs, re.I):
            wait_cell = inner

    site_name: str | None = None
    if first_cell is not None:
        before_br = re.split(r"<br\s*/?>", first_cell, maxsplit=1, flags=re.I)[0]
        site_name = _sanitize_html_text(before_br, max_len=200)
    raw_wait_src = wait_cell if wait_cell is not None else second_cell
    raw_wait = _sanitize_html_text(raw_wait_src, max_len=80) if raw_wait_src is not None else None
    return site_name, raw_wait


def _format_wait_bucket(
    color: str,
    legend: dict[str, str],
    popup_wait_raw: str | None,
) -> tuple[str, str | None]:
    norm_color = color if color in VALID_MARKER_COLORS else "unknown"
    is_no_data = norm_color == "blue" or (
        popup_wait_raw is not None and bool(_NO_DATA_RE.match(popup_wait_raw))
    )
    if is_no_data:
        return "blue no_data", legend.get("blue", "No data available today")
    legend_label = legend.get(norm_color)
    if legend_label:
        compact = re.sub(r"\s*minutes?\b", "m", legend_label, flags=re.I).strip()
        return f"{norm_color} {compact}", legend_label
    if popup_wait_raw:
        compact = re.sub(r"\s*minutes?\b", "m", popup_wait_raw, flags=re.I).strip()
        suffix = compact if compact.endswith("m") else f"{compact}m"
        category = (
            popup_wait_raw
            if re.search(r"min", popup_wait_raw, re.I)
            else f"{popup_wait_raw} minutes"
        )
        return f"{norm_color} {suffix}", category
    defaults = {
        "green": ("green 0-20m", "0-20 minutes"),
        "yellow": ("yellow 21-50m", "21-50 minutes"),
        "red": ("red >51m", ">51 minutes"),
    }
    return defaults.get(norm_color, ("unknown", None))


def parse_tenex_dashboard_html(
    html_text: str,
    *,
    tenex_slug: str,
    jurisdiction_name: str,
    county_fips_2022: str,
    state_abbr: str,
    election_date: str,
    dashboard_kind: str,
    snapshot_utc: str,
    wayback_timestamp: str,
) -> list[dict[str, Any]]:
    """Parse Tenex Mapbox GL or legacy Google Maps dashboard HTML into geocoded wait rows."""
    if not html_text or not html_text.strip():
        return []

    legend: dict[str, str] = {}
    for lm in _LEGEND_RE.finditer(html_text):
        color = lm.group(1).lower()
        label = _sanitize_html_text(lm.group(2), max_len=80)
        if label:
            legend[color] = label

    slug_counts: dict[str, int] = {}

    def _next_site_id(site_name: str | None, fallback_idx: int) -> str:
        base = _SLUG_RE.sub("_", (site_name or "").lower()).strip("_")[:64] or f"m{fallback_idx}"
        seen = slug_counts.get(base, 0)
        slug_counts[base] = seen + 1
        token = base if seen == 0 else f"{base}_{seen + 1}"
        return f"{tenex_slug}:{token}"

    rows: list[dict[str, Any]] = []

    # 1. Modern Tenex Mapbox GL markers
    popups: dict[str, str] = {}
    for pm in _MAPBOX_POPUP_RE.finditer(html_text):
        popups[pm.group(1)] = _unescape_js_str(pm.group(2) or pm.group(3) or "")

    colors: dict[str, str] = {}
    for cm in _MAPBOX_CLASS_RE.finditer(html_text):
        colors[cm.group(1)] = cm.group(2).lower()

    for idx, mm in enumerate(_MAPBOX_MARKER_RE.finditer(html_text)):
        marker_num = mm.group(1)
        lon = float(mm.group(2))
        lat = float(mm.group(3))
        if not (-90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0):
            lat, lon = np.nan, np.nan
        site_name, popup_wait_raw = _extract_popup_site_and_wait(popups.get(marker_num, ""))
        color = colors.get(marker_num, "unknown")
        wait_bucket, wait_category = _format_wait_bucket(color, legend, popup_wait_raw)
        rows.append(
            {
                "tenex_slug": tenex_slug,
                "jurisdiction_name": jurisdiction_name,
                "county_fips_2022": county_fips_2022,
                "state_abbr": state_abbr,
                "election_date": election_date,
                "dashboard_kind": dashboard_kind,
                "snapshot_utc": snapshot_utc,
                "wayback_timestamp": wayback_timestamp,
                "site_id": _next_site_id(site_name, idx),
                "site_name": site_name,
                "lat": round(lat, 6) if np.isfinite(lat) else np.nan,
                "lon": round(lon, 6) if np.isfinite(lon) else np.nan,
                "marker_color": color,
                "wait_bucket": wait_bucket,
                "wait_category": wait_category,
                "wait_measurement_type": "coded_interval_right_censored",
                "popup_wait_raw": popup_wait_raw,
                "map_engine": "mapbox_gl",
            }
        )

    if rows:
        return rows

    # 2. Legacy 2022 Google Maps Tenex markers
    for idx, gm in enumerate(_GMAPS_MARKER_RE.finditer(html_text)):
        body, tail = gm.group(2), gm.group(3)
        latlng = _GMAPS_LATLNG_RE.search(body)
        icon = _GMAPS_ICON_RE.search(body)
        title = _GMAPS_TITLE_RE.search(body)
        info = _GMAPS_INFO_RE.search(tail)

        lat = float(latlng.group(1)) if latlng else np.nan
        lon = float(latlng.group(2)) if latlng else np.nan
        if not (
            np.isfinite(lat)
            and np.isfinite(lon)
            and -90.0 <= lat <= 90.0
            and -180.0 <= lon <= 180.0
        ):
            lat, lon = np.nan, np.nan
        popup_html = _unescape_js_str(info.group(1) or info.group(2) or "") if info else ""
        popup_site, popup_wait_raw = _extract_popup_site_and_wait(popup_html)
        title_text = (
            _sanitize_html_text(_unescape_js_str(title.group(1) or title.group(2) or ""), 200)
            if title
            else None
        )
        site_name = title_text or popup_site
        color = icon.group(1).lower() if icon else "unknown"
        wait_bucket, wait_category = _format_wait_bucket(color, legend, popup_wait_raw)
        rows.append(
            {
                "tenex_slug": tenex_slug,
                "jurisdiction_name": jurisdiction_name,
                "county_fips_2022": county_fips_2022,
                "state_abbr": state_abbr,
                "election_date": election_date,
                "dashboard_kind": dashboard_kind,
                "snapshot_utc": snapshot_utc,
                "wayback_timestamp": wayback_timestamp,
                "site_id": _next_site_id(site_name, idx),
                "site_name": site_name,
                "lat": round(lat, 6) if np.isfinite(lat) else np.nan,
                "lon": round(lon, 6) if np.isfinite(lon) else np.nan,
                "marker_color": color,
                "wait_bucket": wait_bucket,
                "wait_category": wait_category,
                "wait_measurement_type": "coded_interval_right_censored",
                "popup_wait_raw": popup_wait_raw,
                "map_engine": "google_maps",
            }
        )
    return rows


def normalize_tenex_hourly_checkins(df: pd.DataFrame) -> pd.DataFrame:
    """Project, validate, and type-normalize Tenex ElectionLink hourly check-in curves."""
    if df.empty:
        return apply_arrow_schema(pd.DataFrame(), TENEX_HOURLY_SCHEMA)

    out = project_allowlist_columns(df, TENEX_HOURLY_ALLOWLIST, strict=True)
    out["tenex_slug"] = clean_opt_str(out["tenex_slug"]).str.lower()
    out["jurisdiction_name"] = clean_opt_str(out["jurisdiction_name"])
    out["county_fips_2022"] = normalize_county_fips(out["county_fips_2022"])
    out["state_abbr"] = normalize_state_abbr(out["state_abbr"])
    out["election_date"] = clean_opt_str(out["election_date"])
    out["voting_date"] = clean_opt_str(out["voting_date"])
    out["voting_phase"] = clean_opt_str(out["voting_phase"]).str.lower()
    out["time_window_label"] = clean_opt_str(out["time_window_label"])
    out["source_format"] = clean_opt_str(out["source_format"]).str.lower()

    for col in (
        "tenex_slug",
        "county_fips_2022",
        "state_abbr",
        "election_date",
        "voting_date",
        "voting_phase",
        "hour_start_local",
        "checkins_count",
        "source_format",
    ):
        if out[col].isna().any():
            raise ValueError(f"Tenex hourly check-ins contain null required values in {col!r}.")

    bad_phases = sorted(set(out["voting_phase"].dropna().tolist()) - VALID_VOTING_PHASES)
    if bad_phases:
        raise ValueError(f"Unsupported voting_phase value(s): {bad_phases!r}")

    bad_formats = sorted(set(out["source_format"].dropna().tolist()) - VALID_HOURLY_SOURCE_FORMATS)
    if bad_formats:
        raise ValueError(f"Unsupported source_format value(s): {bad_formats!r}")

    hours = pd.to_numeric(out["hour_start_local"], errors="raise")
    if ((hours < 0) | (hours > 23)).any():
        raise ValueError("hour_start_local must lie within 0..23.")
    out["hour_start_local"] = hours.astype("int64")

    counts = pd.to_numeric(out["checkins_count"], errors="raise")
    if (counts < 0).any():
        raise ValueError("checkins_count must be non-negative.")
    out["checkins_count"] = counts.astype("int64")

    # Prefer csv_table over graph_html if both exist for an identical key.
    out["_fmt_rank"] = (out["source_format"] != "csv_table").astype("int64")
    out = out.sort_values(
        ["tenex_slug", "election_date", "voting_date", "hour_start_local", "_fmt_rank"],
        kind="mergesort",
    )
    out = out.drop_duplicates(
        subset=["tenex_slug", "election_date", "voting_date", "hour_start_local"],
        keep="first",
    ).drop(columns=["_fmt_rank"])
    out = out.reset_index(drop=True)
    typed = apply_arrow_schema(out, TENEX_HOURLY_SCHEMA)
    assert_entity_grain_pii_clean(
        typed,
        entity_grain="voter_aggregate",
        context="tenex_hourly_checkins_2024_2026",
    )
    return typed


def normalize_tenex_wayback_snapshots(df: pd.DataFrame) -> pd.DataFrame:
    """Project, validate, and type-normalize Wayback-archived Tenex wait-time snapshots."""
    if df.empty:
        return apply_arrow_schema(pd.DataFrame(), TENEX_WAYBACK_SCHEMA)

    out = project_allowlist_columns(df, TENEX_WAYBACK_ALLOWLIST, strict=True)
    out["tenex_slug"] = clean_opt_str(out["tenex_slug"]).str.lower()
    out["jurisdiction_name"] = clean_opt_str(out["jurisdiction_name"])
    out["county_fips_2022"] = normalize_county_fips(out["county_fips_2022"])
    out["state_abbr"] = normalize_state_abbr(out["state_abbr"])
    out["election_date"] = clean_opt_str(out["election_date"])
    out["dashboard_kind"] = clean_opt_str(out["dashboard_kind"]).str.lower()
    out["snapshot_utc"] = clean_opt_str(out["snapshot_utc"])
    out["wayback_timestamp"] = clean_opt_str(out["wayback_timestamp"])
    out["site_id"] = clean_opt_str(out["site_id"])
    out["site_name"] = clean_opt_str(out["site_name"])
    out["marker_color"] = clean_opt_str(out["marker_color"]).str.lower()
    out["wait_bucket"] = clean_opt_str(out["wait_bucket"])
    out["wait_category"] = clean_opt_str(out["wait_category"])
    out["wait_measurement_type"] = clean_opt_str(out["wait_measurement_type"]).str.lower()
    out["popup_wait_raw"] = clean_opt_str(out["popup_wait_raw"])
    out["map_engine"] = clean_opt_str(out["map_engine"]).str.lower()

    for col in (
        "tenex_slug",
        "county_fips_2022",
        "state_abbr",
        "dashboard_kind",
        "snapshot_utc",
        "wayback_timestamp",
        "site_id",
        "marker_color",
        "wait_measurement_type",
        "map_engine",
    ):
        if out[col].isna().any():
            raise ValueError(f"Tenex Wayback snapshots contain null required values in {col!r}.")

    for col, allowed in (
        ("dashboard_kind", VALID_DASHBOARD_KINDS),
        ("marker_color", VALID_MARKER_COLORS),
        ("wait_measurement_type", VALID_WAIT_MEASUREMENT_TYPES),
        ("map_engine", VALID_MAP_ENGINES),
    ):
        bad = sorted(set(out[col].dropna().tolist()) - allowed)
        if bad:
            raise ValueError(f"Unsupported {col} value(s): {bad!r}")

    for coord_col, lo, hi in (("lat", -90.0, 90.0), ("lon", -180.0, 180.0)):
        vals = pd.to_numeric(out[coord_col], errors="coerce").astype("float64")
        bad_mask = (~np.isfinite(vals)) | (vals < lo) | (vals > hi)
        out[coord_col] = vals.mask(bad_mask, np.nan)

    out = out.drop_duplicates(
        subset=["tenex_slug", "snapshot_utc", "site_id"],
        keep="last",
    )
    out = out.sort_values(
        ["tenex_slug", "snapshot_utc", "site_id"],
        kind="mergesort",
    ).reset_index(drop=True)
    typed = apply_arrow_schema(out, TENEX_WAYBACK_SCHEMA)
    assert_entity_grain_pii_clean(
        typed,
        entity_grain="public_facility",
        context="tenex_wayback_wait_snapshots",
    )
    return typed


def _assert_parquet_schema_matches(
    parquet_path: Path,
    expected_schema: pa.Schema,
    *,
    label: str,
) -> None:
    actual = pq.read_schema(parquet_path)
    expected_pairs = [(f.name, f.type) for f in expected_schema]
    actual_pairs = [(f.name, f.type) for f in actual]
    if actual_pairs != expected_pairs:
        raise ValueError(
            f"Arrow schema mismatch for {label} ({parquet_path.name}): "
            f"expected {len(expected_pairs)} cols, got {len(actual_pairs)} cols."
        )


def load_tenex_hourly_checkins(
    parquet_path: Path,
    *,
    verify_receipt: bool = True,
) -> pd.DataFrame:
    """Load and fail-closed verify a receipt-backed Tenex hourly check-ins Parquet."""
    target = Path(parquet_path)
    if verify_receipt:
        verify_parquet_receipt(target)
    _assert_parquet_schema_matches(
        target,
        TENEX_HOURLY_SCHEMA,
        label="tenex_hourly_checkins_2024_2026",
    )
    return normalize_tenex_hourly_checkins(pd.read_parquet(target))


def load_tenex_wayback_snapshots(
    parquet_path: Path,
    *,
    verify_receipt: bool = True,
) -> pd.DataFrame:
    """Load and fail-closed verify a receipt-backed Tenex Wayback wait snapshots Parquet."""
    target = Path(parquet_path)
    if verify_receipt:
        verify_parquet_receipt(target)
    _assert_parquet_schema_matches(
        target,
        TENEX_WAYBACK_SCHEMA,
        label="tenex_wayback_wait_snapshots",
    )
    return normalize_tenex_wayback_snapshots(pd.read_parquet(target))


def run(
    data_dir: Path | None = None,
    *,
    hourly_path: Path | None = None,
    wayback_path: Path | None = None,
    verify_receipt: bool = True,
) -> dict[str, Path]:
    """Ingest verified Tier C Tenex ElectionLink Parquets into ``companions_local``."""
    cpaths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    written: dict[str, Path] = {}

    if hourly_path is not None:
        src = Path(hourly_path)
        df_hr = load_tenex_hourly_checkins(src, verify_receipt=verify_receipt)
        rec = verify_parquet_receipt(src) if verify_receipt else {}
        out_path = cpaths.external_dir / TENEX_HOURLY_PARQUET_NAME
        write_parquet_with_receipt(
            df_hr,
            out_path,
            source_urls=list(rec.get("source_urls") or [src.name]),
            entity_grain="voter_aggregate",
            tier=CONNECTOR_TIER,
            raw_sha256=rec.get("parquet_sha256"),
        )
        written["tenex_hourly_checkins_2024_2026"] = out_path
        logger.info(f"Staged {len(df_hr)} Tenex hourly rows -> {out_path}")

    if wayback_path is not None:
        src = Path(wayback_path)
        df_wb = load_tenex_wayback_snapshots(src, verify_receipt=verify_receipt)
        rec = verify_parquet_receipt(src) if verify_receipt else {}
        out_path = cpaths.external_dir / TENEX_WAYBACK_PARQUET_NAME
        write_parquet_with_receipt(
            df_wb,
            out_path,
            source_urls=list(rec.get("source_urls") or [src.name]),
            entity_grain="public_facility",
            tier=CONNECTOR_TIER,
            raw_sha256=rec.get("parquet_sha256"),
        )
        written["tenex_wayback_wait_snapshots"] = out_path
        logger.info(f"Staged {len(df_wb)} Tenex Wayback snapshot rows -> {out_path}")

    return written


__all__: Sequence[str] = (
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "TENEX_HOURLY_ALLOWLIST",
    "TENEX_HOURLY_COUNTY_REGISTRY",
    "TENEX_HOURLY_PARQUET_NAME",
    "TENEX_HOURLY_SCHEMA",
    "TENEX_WAIT_COUNTY_REGISTRY",
    "TENEX_WAYBACK_ALLOWLIST",
    "TENEX_WAYBACK_PARQUET_NAME",
    "TENEX_WAYBACK_SCHEMA",
    "load_tenex_hourly_checkins",
    "load_tenex_wayback_snapshots",
    "normalize_tenex_hourly_checkins",
    "normalize_tenex_wayback_snapshots",
    "parse_tenex_dashboard_html",
    "parse_tenex_hourly_csv",
    "parse_tenex_hourly_graph_html",
    "run",
)
