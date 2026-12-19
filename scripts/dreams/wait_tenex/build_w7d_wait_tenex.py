"""Offline W7-D harvest builder for Tenex ElectionLink, wait calibration archives, and NC/Socrata.

Produces 10 immutable, receipt-backed ZSTD Parquet tables plus ``w7d_wait_tenex_receipt.json``:
1. ``tenex_hourly_checkins_2024_2026.parquet`` (18 Tenex ElectionLink hourly counties)
2. ``tenex_wayback_wait_snapshots.parquet`` (Wayback CDX Tenex dashboard snapshots)
3. ``chen_2016_county_wait_times.parquet`` (Chen et al. 2022 doi:10.7910/DVN/RRHANS)
4. ``chen_2016_polling_buildings.parquet`` (Chen et al. 2022 93,658 polling-place buildings)
5. ``chen_2016_site_bg_wait_summary.parquet`` (Chen et al. 2022 PII-free site x BG wait summary)
6. ``ri_2018_ds200_scanner_calibration.parquet`` (RI 2018 DS200 scanner & ballot calibration)
7. ``fl_2012_2016_evid_5min_checkins.parquet`` (FL EViD 2012-2016 PII-free 5-min arrival rollups)
8. ``nc_2020_2026_polling_places.parquet`` (NC SBE 2020-2026 4-cycle polling-place panel)
9. ``nc_2020_2026_early_vote_site_daily.parquet`` (NC SBE 2020-2026 daily site check-ins & SDR)
10. ``socrata_county_polls_dropboxes_w7d.parquet`` (Fulton GA, Montgomery MD, EBR LA, Pierce WA)

Disk & privacy guardrails:
- Enforces ``>= 21.5 GiB`` free headroom before every stage and ``>= 22.5 GiB`` before downloading
  the 1.97 GB ``evid-db.sqlite3`` database.
- Streams every large raw archive inside ``try/finally`` and unlinks raw downloads immediately
  after receipt-backed Parquet conversion.
- Never persists voter IDs, names, addresses, DOBs, or smartphone device IDs (``ID_11_16``).
"""

from __future__ import annotations

import argparse
import csv
from datetime import UTC, datetime
import io
import json
from pathlib import Path
import re
import shutil
import sqlite3
import tempfile
import time
from typing import Any
from urllib.parse import urlsplit, urlunsplit
import zipfile

import httpx
from loguru import logger
import numpy as np
import pandas as pd

from companions.common import (
    assert_disk_headroom,
    fetch_socrata_paginated,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.shocks_polls.tenex_electionlink import (
    TENEX_HOURLY_COUNTY_REGISTRY,
    TENEX_HOURLY_PARQUET_NAME,
    TENEX_WAIT_COUNTY_REGISTRY,
    TENEX_WAYBACK_PARQUET_NAME,
    normalize_tenex_hourly_checkins,
    normalize_tenex_wayback_snapshots,
    parse_tenex_dashboard_html,
    parse_tenex_hourly_csv,
    parse_tenex_hourly_graph_html,
)
from companions.shocks_polls.wait_calibration_archives import (
    CHEN_BUILDINGS_PARQUET_NAME,
    CHEN_COUNTY_PARQUET_NAME,
    CHEN_SITE_BG_PARQUET_NAME,
    FL_EVID_COUNTY_MAP,
    FL_EVID_PARQUET_NAME,
    NC_EV_DAILY_PARQUET_NAME,
    NC_POLLS_PARQUET_NAME,
    RI_DISTRICT_TO_COUNTY,
    RI_DS200_PARQUET_NAME,
    SOCRATA_POLLS_PARQUET_NAME,
    apply_k11_demographic_suppression,
    canonicalize_nc_site_key,
    harmonize_nc_voting_mode,
    normalize_chen_county_wait_times,
    normalize_chen_polling_buildings,
    normalize_chen_site_bg_wait_summary,
    normalize_fl_evid_5min_checkins,
    normalize_nc_early_vote_site_daily,
    normalize_nc_polling_places,
    normalize_ri_ds200_calibration,
    normalize_socrata_county_polls_dropboxes,
)
from eavs.io import file_sha256, write_text_atomic

USER_AGENT: str = "eavs-clc-w7d-wait-tenex/0.1 (+https://github.com/civictechdc/eavs_clc)"
MIN_GENERAL_FREE_GIB: float = 21.5
MIN_EVID_FREE_GIB: float = 22.5

# Verified Dataverse file URLs (all restricted=False, HTTP 200)
CHEN_COUNTY_URL: str = "https://dataverse.harvard.edu/api/access/datafile/4161010"
CHEN_BUILDINGS_URL: str = "https://dataverse.harvard.edu/api/access/datafile/4161004"
CHEN_FILTERED_URL: str = "https://dataverse.harvard.edu/api/access/datafile/4161008"
RI_DS200_URL: str = "https://dataverse.unc.edu/api/access/datafile/7517808"
RI_PRECINCT_URL: str = "https://dataverse.unc.edu/api/access/datafile/7517809"
FL_EVID_SQLITE_URL: str = "https://dataverse.unc.edu/api/access/datafile/7510270"

NC_CYCLES: tuple[tuple[str, str, int], ...] = (
    ("20201103", "2020-11-03", 2020),
    ("20221108", "2022-11-08", 2022),
    ("20241105", "2024-11-05", 2024),
    ("20261103", "2026-11-03", 2026),
)

# Authoritative 100-county North Carolina 2022 FIPS lookup
NC_COUNTY_FIPS: dict[str, str] = {
    "ALAMANCE": "37001",
    "ALEXANDER": "37003",
    "ALLEGHANY": "37005",
    "ANSON": "37007",
    "ASHE": "37009",
    "AVERY": "37011",
    "BEAUFORT": "37013",
    "BERTIE": "37015",
    "BLADEN": "37017",
    "BRUNSWICK": "37019",
    "BUNCOMBE": "37021",
    "BURKE": "37023",
    "CABARRUS": "37025",
    "CALDWELL": "37027",
    "CAMDEN": "37029",
    "CARTERET": "37031",
    "CASWELL": "37033",
    "CATAWBA": "37035",
    "CHATHAM": "37037",
    "CHEROKEE": "37039",
    "CHOWAN": "37041",
    "CLAY": "37043",
    "CLEVELAND": "37045",
    "COLUMBUS": "37047",
    "CRAVEN": "37049",
    "CUMBERLAND": "37051",
    "CURRITUCK": "37053",
    "DARE": "37055",
    "DAVIDSON": "37057",
    "DAVIE": "37059",
    "DUPLIN": "37061",
    "DURHAM": "37063",
    "EDGECOMBE": "37065",
    "FORSYTH": "37067",
    "FRANKLIN": "37069",
    "GASTON": "37071",
    "GATES": "37073",
    "GRAHAM": "37075",
    "GRANVILLE": "37077",
    "GREENE": "37079",
    "GUILFORD": "37081",
    "HALIFAX": "37083",
    "HARNETT": "37085",
    "HAYWOOD": "37087",
    "HENDERSON": "37089",
    "HERTFORD": "37091",
    "HOKE": "37093",
    "HYDE": "37095",
    "IREDELL": "37097",
    "JACKSON": "37099",
    "JOHNSTON": "37101",
    "JONES": "37103",
    "LEE": "37105",
    "LENOIR": "37107",
    "LINCOLN": "37109",
    "MCDOWELL": "37111",
    "MACON": "37113",
    "MADISON": "37115",
    "MARTIN": "37117",
    "MECKLENBURG": "37119",
    "MITCHELL": "37121",
    "MONTGOMERY": "37123",
    "MOORE": "37125",
    "NASH": "37127",
    "NEW HANOVER": "37129",
    "NORTHAMPTON": "37131",
    "ONSLOW": "37133",
    "ORANGE": "37135",
    "PAMLICO": "37137",
    "PASQUOTANK": "37139",
    "PENDER": "37141",
    "PERQUIMANS": "37143",
    "PERSON": "37145",
    "PITT": "37147",
    "POLK": "37149",
    "RANDOLPH": "37151",
    "RICHMOND": "37153",
    "ROBESON": "37155",
    "ROCKINGHAM": "37157",
    "ROWAN": "37159",
    "RUTHERFORD": "37161",
    "SAMPSON": "37163",
    "SCOTLAND": "37165",
    "STANLY": "37167",
    "STOKES": "37169",
    "SURRY": "37171",
    "SWAIN": "37173",
    "TRANSYLVANIA": "37175",
    "TYRRELL": "37177",
    "UNION": "37179",
    "VANCE": "37181",
    "WAKE": "37183",
    "WARREN": "37185",
    "WASHINGTON": "37187",
    "WATAUGA": "37189",
    "WAYNE": "37191",
    "WILKES": "37193",
    "WILSON": "37195",
    "YADKIN": "37197",
    "YANCEY": "37199",
}

_DATE_IN_URL_RE = re.compile(r"/(\d{4}-\d{2}-\d{2})/")
_NON_WIDGET_DATE_RE = re.compile(r"/([a-z]+)-([a-z]+)-(\d{1,2})-(\d{4})/", re.I)
_MMSS_RE = re.compile(r"^\s*(\d+):(\d{1,2})\s*$")
_WS_RE = re.compile(r"\s+")


def _free_gib(path: Path) -> float:
    probe = path.resolve()
    while not probe.exists() and probe.parent != probe:
        probe = probe.parent
    return shutil.disk_usage(probe).free / (1024**3)


def _stream_download(
    client: httpx.Client,
    url: str,
    dest: Path,
    *,
    timeout: float = 300.0,
) -> str:
    """Stream download ``url`` to ``dest`` and return its SHA-256 hex digest."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    with client.stream("GET", url, timeout=timeout) as resp:
        resp.raise_for_status()
        with dest.open("wb") as fh:
            for chunk in resp.iter_bytes(chunk_size=1024 * 1024):
                fh.write(chunk)
    return file_sha256(dest)


def build_tenex_hourly(client: httpx.Client, out_dir: Path) -> dict[str, Any]:
    """Harvest hourly check-in curves across all 18 Tenex ElectionLink counties."""
    assert_disk_headroom(out_dir, min_free_gib=MIN_GENERAL_FREE_GIB)
    all_rows: list[dict[str, Any]] = []
    source_urls: list[str] = []
    county_hits: dict[str, int] = {}

    for slug, (jname, fips, state_abbr) in sorted(TENEX_HOURLY_COUNTY_REGISTRY.items()):
        cycles = ["2024-11-05", "2026-11-03"]
        if slug == "erieny":
            # Erie County NY 2024-11-05 CSV header has 0 rows; 2025-11-04 holds live hourly data.
            cycles.append("2025-11-04")
        slug_total = 0
        for cycle in cycles:
            csv_url = (
                f"https://updates.electionlink.net/widgets/{slug}/{cycle}/CheckinsPerHourTable.csv"
            )
            graph_url = (
                f"https://updates.electionlink.net/widgets/{slug}/{cycle}/CheckinsPerHourGraph.html"
            )
            parsed: list[dict[str, Any]] = []
            try:
                rc = client.get(csv_url, timeout=25.0)
                if rc.status_code == 200 and len(rc.content) > 20:
                    parsed = parse_tenex_hourly_csv(
                        rc.text,
                        tenex_slug=slug,
                        jurisdiction_name=jname,
                        county_fips_2022=fips,
                        state_abbr=state_abbr,
                        election_date=cycle,
                    )
                    if parsed:
                        source_urls.append(csv_url)
            except Exception as exc:
                logger.warning(f"Tenex hourly CSV error for {slug}/{cycle}: {exc}")

            if not parsed:
                try:
                    rg = client.get(graph_url, timeout=25.0)
                    if rg.status_code == 200 and len(rg.content) > 200:
                        parsed = parse_tenex_hourly_graph_html(
                            rg.text,
                            tenex_slug=slug,
                            jurisdiction_name=jname,
                            county_fips_2022=fips,
                            state_abbr=state_abbr,
                            election_date=cycle,
                        )
                        if parsed:
                            source_urls.append(graph_url)
                except Exception as exc:
                    logger.warning(f"Tenex hourly Graph HTML error for {slug}/{cycle}: {exc}")

            if parsed:
                all_rows.extend(parsed)
                slug_total += len(parsed)
        county_hits[slug] = slug_total
        logger.info(f"Tenex hourly {slug} ({fips} {state_abbr}): {slug_total} rows")

    df = normalize_tenex_hourly_checkins(pd.DataFrame(all_rows))
    out_path = out_dir / TENEX_HOURLY_PARQUET_NAME
    write_parquet_with_receipt(
        df,
        out_path,
        source_urls=sorted(set(source_urls)),
        entity_grain="voter_aggregate",
        tier="C",
        extra_meta={
            "counties_observed": int(df["county_fips_2022"].nunique()) if not df.empty else 0,
            "election_dates": sorted(df["election_date"].unique().tolist()) if not df.empty else [],
        },
    )
    verify_parquet_receipt(out_path)
    return {
        "parquet": out_path.name,
        "rows": int(len(df)),
        "counties": int(df["county_fips_2022"].nunique()) if not df.empty else 0,
        "slugs_with_data": sum(1 for v in county_hits.values() if v > 0),
        "total_checkins_sum": int(df["checkins_count"].sum()) if not df.empty else 0,
        "by_slug": county_hits,
    }


def _parse_wayback_url_meta(orig_url: str) -> tuple[str | None, str, str]:
    low = orig_url.lower()
    dash_kind = "early_voting" if "early" in low else "election_day"
    slug: str | None = None
    if "/widgets/" in low:
        idx = low.index("/widgets/") + len("/widgets/")
        slug = low[idx:].split("/")[0]
    else:
        m_nw = _NON_WIDGET_DATE_RE.search(orig_url)
        if m_nw:
            prefix = m_nw.group(1).lower()
            slug = "haystx" if prefix == "hays" else prefix
    m_dt = _DATE_IN_URL_RE.search(orig_url)
    election_date = m_dt.group(1) if m_dt else "unknown"
    if election_date == "unknown":
        m_nw = _NON_WIDGET_DATE_RE.search(orig_url)
        if m_nw:
            try:
                dt = datetime.strptime(
                    f"{m_nw.group(2)[:3]} {m_nw.group(3)} {m_nw.group(4)}",
                    "%b %d %Y",
                )
                election_date = dt.strftime("%Y-%m-%d")
            except ValueError:
                election_date = f"{m_nw.group(4)}-01-01"
    return slug, election_date, dash_kind


def build_tenex_wayback(
    client: httpx.Client,
    out_dir: Path,
    *,
    max_snapshots: int = 30,
) -> dict[str, Any]:
    """Query Wayback CDX and politely harvest archived Tenex wait-time dashboard snapshots."""
    assert_disk_headroom(out_dir, min_free_gib=MIN_GENERAL_FREE_GIB)
    cdx_url = "https://web.archive.org/cdx/search/cdx"
    resp = client.get(
        cdx_url,
        params={
            "url": "updates.electionlink.net/*",
            "output": "json",
            "fl": "timestamp,original,statuscode,digest,length",
            "filter": ["statuscode:200", "original:.*[Dd]ashboard.*\\.html.*"],
            "limit": "2000",
        },
        timeout=45.0,
    )
    resp.raise_for_status()
    raw_cdx = resp.json()
    cdx_rows = raw_cdx[1:] if len(raw_cdx) > 1 else []

    # Deduplicate by (slug, digest) and prioritize 2024-11-05, 2026-11-03, 2022-11-08 & largest HTML
    seen_digests: set[tuple[str, str]] = set()
    by_slug: dict[str, list[dict[str, Any]]] = {}
    for ts, orig, _sc, digest, length_str in cdx_rows:
        slug, edate, dash_kind = _parse_wayback_url_meta(orig)
        if not slug or slug not in TENEX_WAIT_COUNTY_REGISTRY:
            continue
        key = (slug, digest)
        if key in seen_digests:
            continue
        seen_digests.add(key)
        length_int = int(length_str) if str(length_str).isdigit() else 0
        is_peak_general = edate in {"2024-11-05", "2026-11-03", "2022-11-08"}
        is_ed_capture = ts[:8] in {"20241105", "20261103", "20221108", "20221109"}
        priority = (
            1 if is_ed_capture else 0,
            1 if is_peak_general else 0,
            length_int,
        )
        by_slug.setdefault(slug, []).append(
            {
                "timestamp": ts,
                "original": orig,
                "digest": digest,
                "length": length_int,
                "slug": slug,
                "election_date": edate,
                "dashboard_kind": dash_kind,
                "priority": priority,
            }
        )

    # Round-robin pick across discovered slugs so every county gets coverage up to max_snapshots
    for items in by_slug.values():
        items.sort(key=lambda item: item["priority"], reverse=True)

    selected: list[dict[str, Any]] = []
    cursors = {slug: 0 for slug in sorted(by_slug)}
    while len(selected) < max_snapshots:
        added_any = False
        for slug in sorted(by_slug):
            idx = cursors[slug]
            items = by_slug[slug]
            if idx < len(items):
                cand = items[idx]
                cursors[slug] = idx + 1
                # Keep at least 1 probe per county; after first, skip tiny blank shells (<4800B)
                if idx == 0 or cand["length"] >= 4800:
                    selected.append(cand)
                    added_any = True
                    if len(selected) >= max_snapshots:
                        break
        if not added_any:
            break

    logger.info(
        f"Wayback CDX found {len(cdx_rows)} rows across {len(by_slug)} slugs; "
        f"fetching {len(selected)} prioritized unique snapshots (<= 2 req/sec)."
    )

    all_rows: list[dict[str, Any]] = []
    source_urls: list[str] = [cdx_url]
    snaps_fetched = 0
    snaps_with_markers = 0
    snaps_blank = 0
    snaps_failed = 0
    consecutive_rate_limits = 0

    for item in selected:
        if consecutive_rate_limits >= 5:
            logger.warning(
                "Wayback returned 5 consecutive 429/503 responses; stopping early to preserve "
                f"{snaps_with_markers} captured marker snapshots cleanly."
            )
            break
        ts = item["timestamp"]
        orig = item["original"]
        slug = item["slug"]
        jname, fips, state_abbr = TENEX_WAIT_COUNTY_REGISTRY[slug]
        snap_utc = (
            f"{ts[0:4]}-{ts[4:6]}-{ts[6:8]}T{ts[8:10]}:{ts[10:12]}:{ts[12:14]}Z"
            if len(ts) >= 14
            else f"{ts[:8]}T00:00:00Z"
        )
        wb_url = f"https://web.archive.org/web/{ts}id_/{orig}"
        html_text: str | None = None
        hit_rate_limit = False
        for attempt in range(2):
            time.sleep(1.1)
            try:
                r = client.get(wb_url, timeout=30.0)
                if r.status_code in {429, 503, 504}:
                    hit_rate_limit = True
                    wait_s = 3.0 * (2**attempt)
                    logger.warning(
                        f"Wayback HTTP {r.status_code} on {slug}/{ts}; backoff {wait_s}s"
                    )
                    time.sleep(wait_s)
                    continue
                if r.status_code == 200:
                    html_text = r.text
                    hit_rate_limit = False
                    break
                break
            except Exception as exc:
                logger.warning(f"Wayback fetch error on {slug}/{ts} (try {attempt + 1}): {exc}")
                time.sleep(2.0)

        if html_text is None:
            snaps_failed += 1
            if hit_rate_limit:
                consecutive_rate_limits += 1
            continue
        consecutive_rate_limits = 0
        snaps_fetched += 1
        parsed = parse_tenex_dashboard_html(
            html_text,
            tenex_slug=slug,
            jurisdiction_name=jname,
            county_fips_2022=fips,
            state_abbr=state_abbr,
            election_date=item["election_date"],
            dashboard_kind=item["dashboard_kind"],
            snapshot_utc=snap_utc,
            wayback_timestamp=ts,
        )
        if parsed:
            snaps_with_markers += 1
            all_rows.extend(parsed)
            parts = urlsplit(wb_url)
            clean_wb_url = urlunsplit((parts.scheme, parts.netloc, parts.path, "", ""))
            source_urls.append(clean_wb_url)
            logger.info(
                f"Wayback {slug}/{ts} ({item['election_date']}): {len(parsed)} site markers"
            )
        else:
            snaps_blank += 1

    df = normalize_tenex_wayback_snapshots(pd.DataFrame(all_rows))
    out_path = out_dir / TENEX_WAYBACK_PARQUET_NAME
    write_parquet_with_receipt(
        df,
        out_path,
        source_urls=source_urls[:50],
        entity_grain="public_facility",
        tier="C",
        extra_meta={
            "cdx_rows_discovered": len(cdx_rows),
            "snapshots_fetched": snaps_fetched,
            "snapshots_with_markers": snaps_with_markers,
            "snapshots_blank_shell": snaps_blank,
            "snapshots_failed": snaps_failed,
            "counties_with_markers": int(df["county_fips_2022"].nunique()) if not df.empty else 0,
        },
    )
    verify_parquet_receipt(out_path)
    return {
        "parquet": out_path.name,
        "rows": int(len(df)),
        "cdx_rows_discovered": len(cdx_rows),
        "cdx_counties_discovered": len({TENEX_WAIT_COUNTY_REGISTRY[s][1] for s in by_slug}),
        "snapshots_fetched": snaps_fetched,
        "snapshots_with_markers": snaps_with_markers,
        "snapshots_blank_shell": snaps_blank,
        "snapshots_failed": snaps_failed,
        "counties_with_markers": int(df["county_fips_2022"].nunique()) if not df.empty else 0,
        "marker_color_counts": (
            df["marker_color"].value_counts().to_dict() if not df.empty else {}
        ),
    }


def _extract_point_coords(geom: Any) -> tuple[float, float]:
    if isinstance(geom, dict):
        coords = geom.get("coordinates")
        if isinstance(coords, list) and len(coords) >= 2:
            try:
                return float(coords[1]), float(coords[0])
            except (TypeError, ValueError):
                return np.nan, np.nan
    return np.nan, np.nan


def build_socrata_layers(client: httpx.Client, out_dir: Path) -> dict[str, Any]:
    """Harvest five live Socrata county polling-place, drop-box, and early-vote site layers."""
    assert_disk_headroom(out_dir, min_free_gib=MIN_GENERAL_FREE_GIB)
    rows: list[dict[str, Any]] = []
    source_urls: list[str] = []
    counts_by_dataset: dict[str, int] = {}

    # 1. Fulton County GA daily early-vote site counts (escn-jkgw)
    u_escn = "https://data.fultoncountyga.gov/resource/escn-jkgw.json"
    source_urls.append(u_escn)
    escn = fetch_socrata_paginated(u_escn, client=client)
    counts_by_dataset["escn-jkgw"] = len(escn)
    for idx, rec in enumerate(escn):
        obs_dt = str(rec.get("date") or "")[:10] or None
        el_dt = str(rec.get("election_date") or "")[:10] or None
        loc = str(rec.get("location") or "").strip() or None
        rows.append(
            {
                "source_dataset_id": "escn-jkgw",
                "source_portal_host": "data.fultoncountyga.gov",
                "county_fips_2022": "13121",
                "state_abbr": "GA",
                "jurisdiction_name": "Fulton County",
                "record_kind": "early_vote_daily_site_load",
                "record_id": f"{el_dt or 'na'}:{obs_dt or 'na'}:{loc or idx}:{idx}",
                "facility_name": loc,
                "street_address": None,
                "city": None,
                "zip_code": None,
                "precinct_code": None,
                "lat": np.nan,
                "lon": np.nan,
                "site_status": str(rec.get("election") or "").strip() or None,
                "schedule_text": None,
                "election_date": el_dt,
                "observation_date": obs_dt,
                "ballot_count": int(float(rec["ballot"]))
                if rec.get("ballot") not in (None, "")
                else pd.NA,
                "application_count": int(float(rec["app"]))
                if rec.get("app") not in (None, "")
                else pd.NA,
            }
        )

    # 2. Fulton County GA polling places (dawz-t7x4)
    u_dawz = "https://data.fultoncountyga.gov/resource/dawz-t7x4.json"
    source_urls.append(u_dawz)
    dawz = fetch_socrata_paginated(u_dawz, client=client)
    counts_by_dataset["dawz-t7x4"] = len(dawz)
    for idx, rec in enumerate(dawz):
        lat, lon = _extract_point_coords(rec.get("the_geom"))
        rows.append(
            {
                "source_dataset_id": "dawz-t7x4",
                "source_portal_host": "data.fultoncountyga.gov",
                "county_fips_2022": "13121",
                "state_abbr": "GA",
                "jurisdiction_name": "Fulton County",
                "record_kind": "polling_place",
                "record_id": str(rec.get("objectid") or f"row_{idx}"),
                "facility_name": str(rec.get("location") or "").strip() or None,
                "street_address": str(rec.get("address") or "").strip() or None,
                "city": None,
                "zip_code": None,
                "precinct_code": str(rec.get("precinct") or "").strip() or None,
                "lat": lat,
                "lon": lon,
                "site_status": str(rec.get("retirestatus") or rec.get("status") or "").strip()
                or None,
                "schedule_text": None,
                "election_date": None,
                "observation_date": None,
                "ballot_count": pd.NA,
                "application_count": pd.NA,
            }
        )

    # 3. Montgomery County MD polling places (yvec-vdnm)
    u_mcmd = "https://data.montgomerycountymd.gov/resource/yvec-vdnm.json"
    source_urls.append(u_mcmd)
    mcmd = fetch_socrata_paginated(u_mcmd, client=client)
    counts_by_dataset["yvec-vdnm"] = len(mcmd)
    for idx, rec in enumerate(mcmd):
        lat, lon = _extract_point_coords(rec.get("location_1"))
        if not np.isfinite(lat):
            try:
                lat = float(rec.get("point_y"))
                lon = float(rec.get("point_x"))
            except (TypeError, ValueError):
                lat, lon = np.nan, np.nan
        csz = str(rec.get("city_state_zip") or "").strip()
        zmatch = re.search(r"\b(\d{5})\b", csz)
        zip_code = zmatch.group(1) if zmatch else None
        city = re.sub(r"\s+MD\s+\d{5}.*$", "", csz, flags=re.I).strip() or None
        rows.append(
            {
                "source_dataset_id": "yvec-vdnm",
                "source_portal_host": "data.montgomerycountymd.gov",
                "county_fips_2022": "24031",
                "state_abbr": "MD",
                "jurisdiction_name": "Montgomery County",
                "record_kind": "polling_place",
                "record_id": f"{rec.get('district_precinct') or idx}:{idx}",
                "facility_name": str(rec.get("_2022_polling_place") or "").strip() or None,
                "street_address": str(rec.get("street_address") or "").strip() or None,
                "city": city,
                "zip_code": zip_code,
                "precinct_code": str(rec.get("district_precinct") or "").strip() or None,
                "lat": lat,
                "lon": lon,
                "site_status": "active",
                "schedule_text": None,
                "election_date": "2022-11-08",
                "observation_date": None,
                "ballot_count": pd.NA,
                "application_count": pd.NA,
            }
        )

    # 4. East Baton Rouge Parish LA polling places (9g8x-h7ij)
    u_ebr = "https://data.brla.gov/resource/9g8x-h7ij.json"
    source_urls.append(u_ebr)
    ebr = fetch_socrata_paginated(u_ebr, client=client)
    counts_by_dataset["9g8x-h7ij"] = len(ebr)
    for idx, rec in enumerate(ebr):
        lat, lon = _extract_point_coords(rec.get("the_geom"))
        rows.append(
            {
                "source_dataset_id": "9g8x-h7ij",
                "source_portal_host": "data.brla.gov",
                "county_fips_2022": "22033",
                "state_abbr": "LA",
                "jurisdiction_name": "East Baton Rouge Parish",
                "record_kind": "polling_place",
                "record_id": f"{rec.get('precinct') or idx}:{idx}",
                "facility_name": str(rec.get("location") or "").strip() or None,
                "street_address": str(rec.get("full_address") or "").strip() or None,
                "city": str(rec.get("city") or "").strip() or None,
                "zip_code": str(rec.get("zip") or "").strip()[:5] or None,
                "precinct_code": str(rec.get("precinct") or "").strip() or None,
                "lat": lat,
                "lon": lon,
                "site_status": "active",
                "schedule_text": None,
                "election_date": None,
                "observation_date": None,
                "ballot_count": pd.NA,
                "application_count": pd.NA,
            }
        )

    # 5. Pierce County WA ballot drop boxes (9p5t-6fik)
    u_pierce = "https://open.piercecountywa.gov/resource/9p5t-6fik.json"
    source_urls.append(u_pierce)
    pierce = fetch_socrata_paginated(u_pierce, client=client)
    counts_by_dataset["9p5t-6fik"] = len(pierce)
    for idx, rec in enumerate(pierce):
        lat, lon = _extract_point_coords(rec.get("the_geom"))
        sched_parts = [
            str(rec.get("open_schedule") or "").strip(),
            str(rec.get("close_schedule") or "").strip(),
        ]
        sched = "; ".join(p for p in sched_parts if p) or None
        rows.append(
            {
                "source_dataset_id": "9p5t-6fik",
                "source_portal_host": "open.piercecountywa.gov",
                "county_fips_2022": "53053",
                "state_abbr": "WA",
                "jurisdiction_name": "Pierce County",
                "record_kind": "ballot_dropbox",
                "record_id": str(rec.get("objectid") or f"row_{idx}"),
                "facility_name": str(rec.get("name") or "").strip() or None,
                "street_address": str(rec.get("address") or "").strip() or None,
                "city": str(rec.get("city") or "").strip() or None,
                "zip_code": str(rec.get("zip") or "").strip()[:5] or None,
                "precinct_code": None,
                "lat": lat,
                "lon": lon,
                "site_status": str(rec.get("status") or "").strip() or None,
                "schedule_text": sched,
                "election_date": None,
                "observation_date": None,
                "ballot_count": pd.NA,
                "application_count": pd.NA,
            }
        )

    df = normalize_socrata_county_polls_dropboxes(pd.DataFrame(rows))
    out_path = out_dir / SOCRATA_POLLS_PARQUET_NAME
    write_parquet_with_receipt(
        df,
        out_path,
        source_urls=source_urls,
        entity_grain="public_facility",
        tier="C",
        extra_meta={"counts_by_dataset": counts_by_dataset},
    )
    verify_parquet_receipt(out_path)
    return {
        "parquet": out_path.name,
        "rows": int(len(df)),
        "counts_by_dataset": counts_by_dataset,
    }


def build_nc_polling_places(client: httpx.Client, out_dir: Path) -> dict[str, Any]:
    """Harvest NC SBE 2020-2026 UTF-16 TSV polling places and compute 4-cycle continuity."""
    assert_disk_headroom(out_dir, min_free_gib=MIN_GENERAL_FREE_GIB)
    all_rows: list[dict[str, Any]] = []
    source_urls: list[str] = []
    rows_by_year: dict[str, int] = {}

    for compact_dt, iso_dt, year in NC_CYCLES:
        url = (
            f"https://s3.amazonaws.com/dl.ncsbe.gov/ENRS/"
            f"{compact_dt[:4]}_{compact_dt[4:6]}_{compact_dt[6:]}/polling_place_{compact_dt}.csv"
        )
        source_urls.append(url)
        r = client.get(url, timeout=60.0)
        r.raise_for_status()
        raw = r.content
        encoding = "utf-16" if raw[:2] in (b"\xff\xfe", b"\xfe\xff") else "utf-8-sig"
        text = raw.decode(encoding, errors="replace")
        reader = csv.DictReader(io.StringIO(text), delimiter="\t")
        count = 0
        for rec in reader:
            cname = str(rec.get("county_name") or "").strip().upper()
            fips = NC_COUNTY_FIPS.get(cname)
            if not fips:
                continue
            if "street_address" in rec and rec.get("street_address") is not None:
                street = _WS_RE.sub(" ", str(rec.get("street_address") or "").strip())
            else:
                addr_parts = [
                    str(rec.get(col) or "").strip()
                    for col in (
                        "house_num",
                        "half_code",
                        "street_dir",
                        "dir_prefix",
                        "street_name",
                        "street_type",
                        "street_type_cd",
                        "street_suffix",
                        "dir_suffix",
                    )
                ]
                street = _WS_RE.sub(" ", " ".join(p for p in addr_parts if p).strip())
            pp_name = _WS_RE.sub(" ", str(rec.get("polling_place_name") or "").strip())
            pp_id = str(rec.get("polling_place_id") or "").strip()
            prec = str(rec.get("precinct_name") or "").strip()
            city = _WS_RE.sub(" ", str(rec.get("city") or "").strip())
            zcode = str(rec.get("zip") or "").strip()[:5]
            site_key = canonicalize_nc_site_key(fips, street, zcode, city, pp_name)
            all_rows.append(
                {
                    "election_dt": iso_dt,
                    "election_year": year,
                    "state_abbr": "NC",
                    "county_fips_2022": fips,
                    "county_name": cname,
                    "polling_place_id": pp_id or f"prec_{prec}",
                    "polling_place_name": pp_name or None,
                    "precinct_name": prec or f"id_{pp_id}",
                    "street_address": street or None,
                    "city": city or None,
                    "zip_code": zcode or None,
                    "site_key_norm": site_key,
                }
            )
            count += 1
        rows_by_year[str(year)] = count
        logger.info(f"NC polling places {year}: {count} precinct-site rows")

    df = pd.DataFrame(all_rows)
    # Compute 4-cycle physical-site continuity and closure indicators
    site_years = (
        df.groupby("site_key_norm")["election_year"].agg(lambda s: sorted(set(s))).to_dict()
    )
    cycle_order = [2020, 2022, 2024, 2026]
    prev_map = {2022: 2020, 2024: 2022, 2026: 2024}
    next_map = {2020: 2022, 2022: 2024, 2024: 2026}

    df["cycles_observed_for_site"] = df["site_key_norm"].map(lambda k: len(site_years[k]))
    df["first_cycle_year"] = df["site_key_norm"].map(lambda k: site_years[k][0])
    df["last_cycle_year"] = df["site_key_norm"].map(lambda k: site_years[k][-1])
    df["site_present_prev_cycle"] = [
        (prev_map[y] in site_years[k]) if y in prev_map else pd.NA
        for k, y in zip(df["site_key_norm"], df["election_year"], strict=True)
    ]
    df["site_present_next_cycle"] = [
        (next_map[y] in site_years[k]) if y in next_map else pd.NA
        for k, y in zip(df["site_key_norm"], df["election_year"], strict=True)
    ]

    norm_df = normalize_nc_polling_places(df)
    closure_rates_pct: dict[str, float] = {}
    for yr in (2020, 2022, 2024):
        sub = norm_df[norm_df["election_year"] == yr]
        if not sub.empty:
            closure_rates_pct[f"{yr}->{yr + 2}"] = round(
                float((~sub["site_present_next_cycle"].astype(bool)).mean() * 100.0), 2
            )
    out_path = out_dir / NC_POLLS_PARQUET_NAME
    write_parquet_with_receipt(
        norm_df,
        out_path,
        source_urls=source_urls,
        entity_grain="public_facility",
        tier="C",
        extra_meta={
            "rows_by_year": rows_by_year,
            "unique_physical_sites_4cycles": int(norm_df["site_key_norm"].nunique()),
            "site_exit_rates_pct": closure_rates_pct,
            "cycles": cycle_order,
        },
    )
    verify_parquet_receipt(out_path)
    return {
        "parquet": out_path.name,
        "rows": int(len(norm_df)),
        "rows_by_year": rows_by_year,
        "unique_physical_sites_4cycles": int(norm_df["site_key_norm"].nunique()),
        "site_exit_rates_pct": closure_rates_pct,
    }


def build_chen_2016_archives(client: httpx.Client, out_dir: Path, tmp_dir: Path) -> dict[str, Any]:
    """Download, aggregate, and shred Chen et al. (2022) doi:10.7910/DVN/RRHANS archives."""
    assert_disk_headroom(out_dir, min_free_gib=MIN_GENERAL_FREE_GIB)
    summary: dict[str, Any] = {}

    # 1. county_voterwaittimes.tab -> chen_2016_county_wait_times.parquet
    tmp_county = tmp_dir / "chen_county_voterwaittimes.tab"
    try:
        raw_sha = _stream_download(client, CHEN_COUNTY_URL, tmp_county)
        raw_df = pd.read_csv(tmp_county, sep="\t", dtype=str, low_memory=False)
        out_df = pd.DataFrame(
            {
                "county_fips_2020": raw_df["statecountyfips"],
                "state_fips": raw_df["statefips"],
                "state_abbr": raw_df["state_abb"],
                "state_name": raw_df["state_name"],
                "county_name": raw_df["county_name"],
                "election_year": 2016,
                "county_waittime_avg": pd.to_numeric(
                    raw_df["county_waittime_avg"], errors="coerce"
                ),
                "county_waittime_sd": pd.to_numeric(raw_df["county_waittime_sd"], errors="coerce"),
                "county_waittime_n": pd.to_numeric(
                    raw_df["county_waittime_N"], errors="coerce"
                ).round(),
                "county_waittime_avg_ebayes": pd.to_numeric(
                    raw_df["county_waittime_avg_ebayes"], errors="coerce"
                ),
                "county_coef": pd.to_numeric(raw_df["county_coef"], errors="coerce"),
                "county_se": pd.to_numeric(raw_df["county_se"], errors="coerce"),
                "county_coef_ebayes": pd.to_numeric(raw_df["county_coef_ebayes"], errors="coerce"),
                "state_waittime_avg": pd.to_numeric(raw_df["state_waittime_avg"], errors="coerce"),
                "state_waittime_sd": pd.to_numeric(raw_df["state_waittime_sd"], errors="coerce"),
                "state_waittime_n": pd.to_numeric(
                    raw_df["state_waittime_N"], errors="coerce"
                ).round(),
                "county_republican_share_2016": pd.to_numeric(
                    raw_df["county_republican_share2016"], errors="coerce"
                ),
                "county_pop_thousands": pd.to_numeric(raw_df["county_pop"], errors="coerce"),
                "early_voting_law": pd.to_numeric(raw_df["earlyvotinglaw"], errors="coerce"),
                "strict_id_law": pd.to_numeric(raw_df["strictidlaw"], errors="coerce"),
            }
        )
        norm_county = normalize_chen_county_wait_times(out_df)
        p_county = out_dir / CHEN_COUNTY_PARQUET_NAME
        write_parquet_with_receipt(
            norm_county,
            p_county,
            source_urls=[CHEN_COUNTY_URL],
            entity_grain="voter_aggregate",
            tier="C",
            raw_sha256=raw_sha,
        )
        verify_parquet_receipt(p_county)
        summary["chen_2016_county_wait_times"] = {
            "parquet": p_county.name,
            "rows": int(len(norm_county)),
        }
        logger.info(f"Chen county wait times: {len(norm_county)} rows")
    finally:
        tmp_county.unlink(missing_ok=True)

    # 2. PollingPlaces2016_w_TimeZones_and_Buildings.tab -> chen_2016_polling_buildings.parquet
    tmp_polls = tmp_dir / "chen_polling_buildings.tab"
    try:
        raw_sha = _stream_download(client, CHEN_BUILDINGS_URL, tmp_polls)
        raw_df = pd.read_csv(
            tmp_polls,
            sep="\t",
            dtype=str,
            encoding="latin1",
            low_memory=False,
        )
        out_df = pd.DataFrame(
            {
                "polling_place_id": pd.to_numeric(
                    raw_df["PollingPlace_ID"], errors="coerce"
                ).round(),
                "county_fips_2020": raw_df["fips"],
                "state_name": raw_df["state"],
                "county_name": raw_df["county"],
                "facility_name": raw_df["location"].str.replace("\xa0", " ", regex=False),
                "street_address": raw_df["address"].str.replace("\xa0", " ", regex=False),
                "city": raw_df["City_PollingPlaceZip"],
                "zip_code": (
                    raw_df["Zip_PollingPlace"]
                    .str.strip()
                    .str.replace(r"\.0$", "", regex=True)
                    .map(lambda v: v.zfill(5) if isinstance(v, str) and v.isdigit() else None)
                ),
                "lat": pd.to_numeric(raw_df["lat"], errors="coerce"),
                "lon": pd.to_numeric(raw_df["lng"], errors="coerce"),
                "prec_to_poll_type": raw_df["prec_to_poll_type"],
                "precincts_in_poll": pd.to_numeric(
                    raw_df["precincts_in_poll"], errors="coerce"
                ).round(),
                "coord_source": raw_df["coord_source"],
                "building_match": pd.to_numeric(raw_df["building_match"], errors="coerce").round(),
                "dist_nearest_building_m": pd.to_numeric(
                    raw_df["dist_nearest_building_m"], errors="coerce"
                ),
                "building_area_m2": pd.to_numeric(raw_df["building_area_m2"], errors="coerce"),
                "max_building_radius_m": pd.to_numeric(
                    raw_df["max_building_radius_m"], errors="coerce"
                ),
                "building_cent_lat": pd.to_numeric(raw_df["building_cent_lat"], errors="coerce"),
                "building_cent_lng": pd.to_numeric(raw_df["building_cent_lng"], errors="coerce"),
                "pseudo_building": pd.to_numeric(
                    raw_df["Pseudo_Building"], errors="coerce"
                ).round(),
                "utc_offset_ndst": pd.to_numeric(raw_df["UTC_Offset_nDST"], errors="coerce"),
                "utc_offset_dst": pd.to_numeric(raw_df["UTC_Offset_DST"], errors="coerce"),
                "facility_category": raw_df["category"],
                "facility_subcategory": raw_df["subcategory"],
            }
        )
        out_df = out_df.dropna(subset=["polling_place_id"])
        norm_bld = normalize_chen_polling_buildings(out_df)
        p_bld = out_dir / CHEN_BUILDINGS_PARQUET_NAME
        write_parquet_with_receipt(
            norm_bld,
            p_bld,
            source_urls=[CHEN_BUILDINGS_URL],
            entity_grain="public_facility",
            tier="C",
            raw_sha256=raw_sha,
        )
        verify_parquet_receipt(p_bld)
        summary["chen_2016_polling_buildings"] = {
            "parquet": p_bld.name,
            "rows": int(len(norm_bld)),
        }
        logger.info(f"Chen polling buildings: {len(norm_bld)} rows")
    finally:
        tmp_polls.unlink(missing_ok=True)

    # 3. voterwaittimes_filtered.tab -> PII-free site x block-group summary (drops ID_11_16!)
    tmp_filt = tmp_dir / "chen_voterwaittimes_filtered.tab"
    try:
        raw_sha = _stream_download(client, CHEN_FILTERED_URL, tmp_filt)
        usecols = [
            "PollingPlace_ID",
            "statecountyfips",
            "state_abb",
            "bg_fips",
            "waittime",
            "wait_over_30min",
            "building_area_m2",
            "category",
            "race_black",
            "race_hispanic",
            "race_white",
            "pov_under_poverty_line",
            "pop_sqmi",
        ]
        raw_df = pd.read_csv(tmp_filt, sep="\t", usecols=usecols, dtype=str, low_memory=False)
        raw_obs_n = len(raw_df)
        raw_df["polling_place_id"] = pd.to_numeric(
            raw_df["PollingPlace_ID"], errors="coerce"
        ).round()
        raw_df["county_fips_2020"] = (
            raw_df["statecountyfips"]
            .fillna("")
            .str.strip()
            .str.replace(r"\.0$", "", regex=True)
            .str.zfill(5)
        )
        raw_df["state_abbr"] = raw_df["state_abb"].fillna("").str.strip().str.upper()
        raw_df["block_group_fips"] = (
            raw_df["bg_fips"].fillna("").str.strip().str.replace(r"\.0$", "", regex=True)
        )
        raw_df.loc[raw_df["block_group_fips"].isin(["", "nan", "NA"]), "block_group_fips"] = (
            "UNKNOWN"
        )
        raw_df["block_group_fips"] = raw_df["block_group_fips"].map(
            lambda v: v.zfill(12) if v.isdigit() and len(v) <= 12 else v
        )
        for num_col in (
            "waittime",
            "wait_over_30min",
            "building_area_m2",
            "race_black",
            "race_hispanic",
            "race_white",
            "pov_under_poverty_line",
            "pop_sqmi",
        ):
            raw_df[num_col] = pd.to_numeric(raw_df[num_col], errors="coerce")

        valid = raw_df.dropna(subset=["polling_place_id", "waittime"])
        valid = valid[valid["county_fips_2020"].str.match(r"^\d{5}$")]
        valid = valid[valid["state_abbr"].str.match(r"^[A-Z]{2}$")]

        grp = valid.groupby(
            ["polling_place_id", "county_fips_2020", "state_abbr", "block_group_fips"],
            sort=True,
        )
        agg = grp.agg(
            voter_obs_n=("waittime", "count"),
            wait_mean_minutes=("waittime", "mean"),
            wait_median_minutes=("waittime", "median"),
            wait_p90_minutes=("waittime", lambda s: float(np.percentile(s, 90))),
            wait_over_30min_count=("wait_over_30min", lambda s: int(np.nansum(s >= 0.5))),
            wait_over_30min_share=("wait_over_30min", "mean"),
            building_area_m2=("building_area_m2", "first"),
            facility_category=("category", "first"),
            bg_race_black_share=("race_black", "mean"),
            bg_race_hispanic_share=("race_hispanic", "mean"),
            bg_race_white_share=("race_white", "mean"),
            bg_poverty_share=("pov_under_poverty_line", "mean"),
            bg_pop_per_sqmi_thousands=("pop_sqmi", "mean"),
        ).reset_index()
        agg["election_year"] = 2016
        norm_bg = normalize_chen_site_bg_wait_summary(agg)
        p_bg = out_dir / CHEN_SITE_BG_PARQUET_NAME
        write_parquet_with_receipt(
            norm_bg,
            p_bg,
            source_urls=[CHEN_FILTERED_URL],
            entity_grain="voter_aggregate",
            tier="C",
            raw_sha256=raw_sha,
            extra_meta={"raw_voter_dwell_rows_aggregated": raw_obs_n},
        )
        verify_parquet_receipt(p_bg)
        summary["chen_2016_site_bg_wait_summary"] = {
            "parquet": p_bg.name,
            "rows": int(len(norm_bg)),
            "raw_dwell_obs": raw_obs_n,
        }
        logger.info(
            f"Chen site x BG wait summary: {len(norm_bg)} groups from {raw_obs_n} dwell obs"
        )
    finally:
        tmp_filt.unlink(missing_ok=True)

    return summary


def _parse_mmss_seconds(val: Any) -> float:
    if val is None or pd.isna(val):
        return np.nan
    s = str(val).strip().strip('"')
    m = _MMSS_RE.match(s)
    if m:
        return float(int(m.group(1)) * 60 + int(m.group(2)))
    try:
        return float(s)
    except ValueError:
        return np.nan


def build_ri_ds200_calibration(
    client: httpx.Client, out_dir: Path, tmp_dir: Path
) -> dict[str, Any]:
    """Download, aggregate, and shred RI 2018 DS200 scanner & precinct ballot complexity logs."""
    assert_disk_headroom(out_dir, min_free_gib=MIN_GENERAL_FREE_GIB)
    tmp_ds = tmp_dir / "ri_2018_ds200.tab"
    tmp_prec = tmp_dir / "ri_2018_precinct.tab"
    try:
        sha_ds = _stream_download(client, RI_DS200_URL, tmp_ds)
        sha_prec = _stream_download(client, RI_PRECINCT_URL, tmp_prec)

        ds = pd.read_csv(tmp_ds, sep="\t", dtype=str, low_memory=False)
        raw_events = len(ds)
        ds["duration_sec"] = ds["Duration (mm:ss)"].map(_parse_mmss_seconds)
        ds["scan_type"] = ds["Scan Type"].fillna("").str.strip()
        ds["cast_status"] = ds["Ballot Cast Status"].fillna("").str.strip()
        ds["district"] = pd.to_numeric(ds["District"], errors="coerce")
        ds["precinct"] = pd.to_numeric(ds["Precinct"], errors="coerce")
        ds["machine"] = pd.to_numeric(ds["Machine"], errors="coerce")
        ds = ds.dropna(subset=["district", "precinct", "machine"]).copy()
        ds["district"] = ds["district"].astype("int64")
        ds["precinct"] = ds["precinct"].astype("int64")
        ds["machine"] = ds["machine"].astype("int64")

        # Load precinct ballot complexity (pages, sheets, questions, words, bilingual)
        prec_cols = [
            "District",
            "Precinct",
            "Pages",
            "Sheets",
            "Total_Ques",
            "Total_Word",
            "Biling",
            "2018Precinct",
        ]
        prec_df = pd.read_csv(tmp_prec, sep="\t", usecols=prec_cols, dtype=str, low_memory=False)
        prec_df["district"] = pd.to_numeric(prec_df["District"], errors="coerce")
        prec_df["precinct"] = pd.to_numeric(prec_df["Precinct"], errors="coerce")
        prec_df = prec_df.dropna(subset=["district", "precinct"]).copy()
        prec_df["district"] = prec_df["district"].astype("int64")
        prec_df["precinct"] = prec_df["precinct"].astype("int64")
        prec_meta = (
            prec_df.groupby(["district", "precinct"], as_index=False)
            .agg(
                ballot_pages=("Pages", lambda s: pd.to_numeric(s, errors="coerce").median()),
                ballot_sheets=("Sheets", lambda s: pd.to_numeric(s, errors="coerce").median()),
                ballot_total_questions=(
                    "Total_Ques",
                    lambda s: pd.to_numeric(s, errors="coerce").median(),
                ),
                ballot_total_words=(
                    "Total_Word",
                    lambda s: pd.to_numeric(s, errors="coerce").median(),
                ),
                biling_val=("Biling", lambda s: pd.to_numeric(s, errors="coerce").max()),
                precinct_2018_flag=("2018Precinct", "first"),
            )
            .set_index(["district", "precinct"])
            .to_dict("index")
        )

        rows: list[dict[str, Any]] = []
        for (dist, prec, mach), grp in ds.groupby(["district", "precinct", "machine"], sort=True):
            dist_i = int(dist)
            if dist_i not in RI_DISTRICT_TO_COUNTY:
                raise ValueError(f"Unmapped RI municipal district code: {dist_i}")
            muni_name, county_fips = RI_DISTRICT_TO_COUNTY[dist_i]
            total = int(len(grp))
            cast_low = grp["cast_status"].str.lower()
            st_low = grp["scan_type"].str.lower()
            successful = int((cast_low == "successful").sum())
            jam = int(cast_low.str.contains("jam", na=False).sum())
            no_err = int((st_low == "no error").sum())
            non_jam_err = int(
                ((st_low != "no error") & (~cast_low.str.contains("jam", na=False))).sum()
            )
            err_types = grp.loc[st_low != "no error", "scan_type"]
            top_err = str(err_types.value_counts().index[0]) if not err_types.empty else None
            durs = grp["duration_sec"].dropna().to_numpy(dtype=float)

            pm = prec_meta.get((dist_i, int(prec)), {})
            biling = pm.get("biling_val")
            p18_raw = str(pm.get("precinct_2018_flag") or "").strip().lower()
            in_2018_ds: Any = True if p18_raw == "yes" else (False if p18_raw == "no" else pd.NA)
            rows.append(
                {
                    "state_abbr": "RI",
                    "county_fips_2022": county_fips,
                    "municipality_name": muni_name,
                    "election_year": 2018,
                    "district": dist_i,
                    "precinct": int(prec),
                    "machine": int(mach),
                    "in_2018_precinct_dataset": in_2018_ds,
                    "total_scans": total,
                    "successful_scans": successful,
                    "jam_scans": jam,
                    "non_jam_error_scans": non_jam_err,
                    "no_error_scan_type_count": no_err,
                    "jam_rate": float(jam / total) if total else np.nan,
                    "any_error_rate": float((total - no_err) / total) if total else np.nan,
                    "duration_mean_sec": float(np.mean(durs)) if durs.size else np.nan,
                    "duration_median_sec": float(np.median(durs)) if durs.size else np.nan,
                    "duration_p90_sec": float(np.percentile(durs, 90)) if durs.size else np.nan,
                    "duration_p99_sec": float(np.percentile(durs, 99)) if durs.size else np.nan,
                    "duration_max_sec": float(np.max(durs)) if durs.size else np.nan,
                    "ballot_pages": (
                        int(round(pm["ballot_pages"]))
                        if pm.get("ballot_pages") is not None and pd.notna(pm["ballot_pages"])
                        else pd.NA
                    ),
                    "ballot_sheets": (
                        int(round(pm["ballot_sheets"]))
                        if pm.get("ballot_sheets") is not None and pd.notna(pm["ballot_sheets"])
                        else pd.NA
                    ),
                    "ballot_total_questions": (
                        int(round(pm["ballot_total_questions"]))
                        if pm.get("ballot_total_questions") is not None
                        and pd.notna(pm["ballot_total_questions"])
                        else pd.NA
                    ),
                    "ballot_total_words": (
                        int(round(pm["ballot_total_words"]))
                        if pm.get("ballot_total_words") is not None
                        and pd.notna(pm["ballot_total_words"])
                        else pd.NA
                    ),
                    "bilingual_ballot_flag": (
                        bool(biling > 0) if biling is not None and pd.notna(biling) else pd.NA
                    ),
                    "top_error_scan_type": top_err,
                }
            )

        norm_df = normalize_ri_ds200_calibration(pd.DataFrame(rows))
        out_path = out_dir / RI_DS200_PARQUET_NAME
        write_parquet_with_receipt(
            norm_df,
            out_path,
            source_urls=[RI_DS200_URL, RI_PRECINCT_URL],
            entity_grain="public_facility",
            tier="C",
            raw_sha256={"2018MidtermDS200Data.tab": sha_ds, "PrecinctData.tab": sha_prec},
            extra_meta={"raw_scanner_events_aggregated": raw_events},
        )
        verify_parquet_receipt(out_path)
        logger.info(
            f"RI DS200 scanner calibration: {len(norm_df)} machine rows from {raw_events} events"
        )
        return {
            "parquet": out_path.name,
            "rows": int(len(norm_df)),
            "raw_scanner_events": raw_events,
            "total_scans_sum": int(norm_df["total_scans"].sum()),
            "overall_jam_rate": round(
                float(norm_df["jam_scans"].sum() / norm_df["total_scans"].sum()), 6
            ),
        }
    finally:
        tmp_ds.unlink(missing_ok=True)
        tmp_prec.unlink(missing_ok=True)


def _norm_nc_date(raw: str) -> str:
    s = raw.strip()
    if not s:
        return "UNKNOWN"
    for fmt in ("%m/%d/%Y", "%Y-%m-%d", "%m/%d/%y"):
        try:
            return datetime.strptime(s, fmt).strftime("%Y-%m-%d")
        except ValueError:
            continue
    return s


def build_nc_absentee_daily(client: httpx.Client, out_dir: Path, tmp_dir: Path) -> dict[str, Any]:
    """Stream-and-shred NC SBE absentee zips strictly for returned in-person early voting sites."""
    assert_disk_headroom(out_dir, min_free_gib=MIN_GENERAL_FREE_GIB)
    agg: dict[tuple[str, str, str, str, int, str, str, str, str], list[int]] = {}
    source_urls: list[str] = []
    raw_shas: dict[str, str] = {}
    raw_rows_by_year: dict[str, int] = {}
    excluded_mail_rows = 0
    excluded_unreturned_or_missing_site = 0

    for compact_dt, iso_dt, year in NC_CYCLES:
        assert_disk_headroom(out_dir, min_free_gib=MIN_GENERAL_FREE_GIB)
        url = (
            f"https://s3.amazonaws.com/dl.ncsbe.gov/ENRS/"
            f"{compact_dt[:4]}_{compact_dt[4:6]}_{compact_dt[6:]}/absentee_{compact_dt}.zip"
        )
        source_urls.append(url)
        tmp_zip = tmp_dir / f"absentee_{compact_dt}.zip"
        try:
            logger.info(f"Streaming NC absentee_{compact_dt}.zip ...")
            raw_shas[f"absentee_{compact_dt}.zip"] = _stream_download(client, url, tmp_zip)
            cycle_rows = 0
            with zipfile.ZipFile(tmp_zip, "r") as zf:
                csv_members = [n for n in zf.namelist() if n.lower().endswith(".csv")]
                if not csv_members:
                    raise RuntimeError(f"No CSV member in absentee_{compact_dt}.zip")
                with zf.open(csv_members[0], "r") as raw_fh:
                    text_fh = io.TextIOWrapper(raw_fh, encoding="latin1", newline="")
                    reader = csv.reader(text_fh)
                    header = [c.strip().lower() for c in next(reader)]
                    idx_county = header.index("county_desc")
                    idx_site = header.index("site_name")
                    idx_rtn_dt = header.index("ballot_rtn_dt")
                    idx_rtn_status = header.index("ballot_rtn_status")
                    idx_deliv = (
                        header.index("ballot_req_type")
                        if "ballot_req_type" in header
                        else header.index("ballot_req_delivery_type")
                    )
                    idx_sdr = header.index("sdr")

                    for row in reader:
                        if len(row) <= max(
                            idx_county, idx_site, idx_rtn_dt, idx_rtn_status, idx_deliv, idx_sdr
                        ):
                            continue
                        cycle_rows += 1
                        raw_req_type = _WS_RE.sub(" ", row[idx_deliv].strip().upper())
                        voting_mode = harmonize_nc_voting_mode(raw_req_type)
                        if voting_mode != "in_person_early_voting":
                            excluded_mail_rows += 1
                            continue
                        cname = row[idx_county].strip().upper()
                        fips = NC_COUNTY_FIPS.get(cname)
                        if not fips:
                            continue
                        site = _WS_RE.sub(" ", row[idx_site].strip())
                        rtn_dt = _norm_nc_date(row[idx_rtn_dt])
                        if (
                            not site
                            or rtn_dt == "UNKNOWN"
                            or not re.match(r"^\d{4}-\d{2}-\d{2}$", rtn_dt)
                        ):
                            excluded_unreturned_or_missing_site += 1
                            continue
                        is_sdr = (
                            1 if row[idx_sdr].strip().upper() in {"Y", "YES", "1", "TRUE"} else 0
                        )
                        is_acc = 1 if row[idx_rtn_status].strip().upper() == "ACCEPTED" else 0
                        key = (
                            fips,
                            "NC",
                            cname,
                            iso_dt,
                            year,
                            site,
                            rtn_dt,
                            voting_mode,
                            raw_req_type,
                        )
                        bucket = agg.get(key)
                        if bucket is None:
                            agg[key] = [1, is_sdr, is_acc]
                        else:
                            bucket[0] += 1
                            bucket[1] += is_sdr
                            bucket[2] += is_acc
            raw_rows_by_year[str(year)] = cycle_rows
            logger.info(f"NC absentee {year}: scanned {cycle_rows:,} rows -> shredding zip now.")
        finally:
            tmp_zip.unlink(missing_ok=True)

    records = [
        {
            "county_fips_2022": k[0],
            "state_abbr": k[1],
            "county_name": k[2],
            "election_dt": k[3],
            "election_year": k[4],
            "site_name": k[5],
            "ballot_rtn_dt": k[6],
            "voting_mode": k[7],
            "raw_ballot_req_type": k[8],
            "total_checkins": v[0],
            "sdr_checkins": v[1],
            "accepted_checkins": v[2],
        }
        for k, v in agg.items()
    ]
    norm_df = normalize_nc_early_vote_site_daily(pd.DataFrame(records))
    out_path = out_dir / NC_EV_DAILY_PARQUET_NAME
    write_parquet_with_receipt(
        norm_df,
        out_path,
        source_urls=source_urls,
        entity_grain="voter_aggregate",
        tier="C",
        raw_sha256=raw_shas,
        extra_meta={
            "raw_voter_ballot_rows_scanned": raw_rows_by_year,
            "excluded_non_early_voting_rows": excluded_mail_rows,
            "excluded_unreturned_or_missing_site_rows": excluded_unreturned_or_missing_site,
            "voting_modes_retained": ["in_person_early_voting"],
        },
    )
    verify_parquet_receipt(out_path)
    return {
        "parquet": out_path.name,
        "rows": int(len(norm_df)),
        "raw_rows_scanned_by_year": raw_rows_by_year,
        "excluded_non_early_voting_rows": excluded_mail_rows,
        "excluded_unreturned_or_missing_site_rows": excluded_unreturned_or_missing_site,
        "total_checkins_sum": int(norm_df["total_checkins"].sum()) if not norm_df.empty else 0,
        "total_sdr_sum": int(norm_df["sdr_checkins"].sum()) if not norm_df.empty else 0,
    }


def _norm_evid_date(raw_date: str, year: int) -> str:
    s = str(raw_date or "").strip()
    for fmt in ("%m/%d/%y", "%m/%d/%Y", "%Y-%m-%d"):
        try:
            return datetime.strptime(s, fmt).strftime("%Y-%m-%d")
        except ValueError:
            continue
    return f"{year}-01-01"


def build_fl_evid_5min(client: httpx.Client, out_dir: Path, tmp_dir: Path) -> dict[str, Any]:
    """Download evid-db.sqlite3 if >=22.5 GiB free, aggregate in SQLite, and immediately shred."""
    free_before = _free_gib(out_dir)
    if free_before < MIN_EVID_FREE_GIB:
        logger.warning(
            f"Skipping evid-db.sqlite3 download: {free_before:.2f} GiB free < "
            f"{MIN_EVID_FREE_GIB:.2f} GiB required floor."
        )
        return {
            "status": "skipped_disk_floor",
            "free_gib_before": round(free_before, 2),
            "required_free_gib": MIN_EVID_FREE_GIB,
            "rows": 0,
        }

    tmp_db = tmp_dir / "evid-db.sqlite3"
    try:
        logger.info(
            f"Disk check passed ({free_before:.2f} GiB >= {MIN_EVID_FREE_GIB:.2f} GiB). "
            "Downloading evid-db.sqlite3 (1.97 GB) into strict try/finally ..."
        )
        raw_sha = _stream_download(client, FL_EVID_SQLITE_URL, tmp_db, timeout=600.0)
        logger.info("Downloaded evid-db.sqlite3; running PII-free SQLite 5-min aggregate ...")

        conn = sqlite3.connect(f"file:{tmp_db}?mode=ro", uri=True)
        try:
            cols = [row[1] for row in conn.execute("PRAGMA table_info(evid)").fetchall()]
            logger.info(f"evid table columns verified ({len(cols)} cols)")
            total_raw_rows = int(conn.execute("SELECT COUNT(*) FROM evid").fetchone()[0])

            # Pure aggregate SQL: zero voter IDs/names/addresses ever leave SQLite.
            # Drops 00:00 spikes and 2012-11-04 Winter Park bomb scare per author script.
            sql = """
            SELECT
                UPPER(TRIM(county)) AS county_code,
                CAST(year AS INTEGER) AS election_year,
                TRIM(date) AS raw_date,
                TRIM(location) AS polling_location,
                CAST(SUBSTR(TRIM(time), 1, INSTR(TRIM(time), ':') - 1) AS INTEGER) AS hh,
                (CAST(SUBSTR(TRIM(time), INSTR(TRIM(time), ':') + 1, 2) AS INTEGER) / 5) * 5 AS mm5,
                COUNT(*) AS total_n,
                SUM(CASE WHEN CAST(race AS INTEGER) = 5 THEN 1 ELSE 0 END) AS white_n,
                SUM(CASE WHEN CAST(race AS INTEGER) = 3 THEN 1 ELSE 0 END) AS black_n,
                SUM(CASE WHEN CAST(race AS INTEGER) = 4 THEN 1 ELSE 0 END) AS hispanic_n,
                SUM(
                    CASE WHEN CAST(race AS INTEGER) NOT IN (3, 4, 5) OR race IS NULL
                    THEN 1 ELSE 0 END
                ) AS other_n
            FROM evid
            WHERE time IS NOT NULL
              AND TRIM(time) != ''
              AND TRIM(time) != '00:00'
              AND INSTR(TRIM(time), ':') > 1
              AND NOT (UPPER(TRIM(county)) = 'ORA'
                       AND TRIM(location) = 'Winter Park Library'
                       AND CAST(year AS INTEGER) = 2012
                       AND TRIM(date) IN ('11/04/12', '11/4/12', '11/04/2012'))
            GROUP BY county_code, election_year, raw_date, polling_location, hh, mm5
            """
            grouped_raw: dict[tuple[str, str, str, int, str, str, str, int], list[int]] = {}
            for (
                county_code,
                election_year,
                raw_date,
                location,
                hh,
                mm5,
                total_n,
                white_n,
                black_n,
                hispanic_n,
                other_n,
            ) in conn.execute(sql):
                if county_code not in FL_EVID_COUNTY_MAP:
                    continue
                if hh is None or mm5 is None or not (0 <= int(hh) <= 23 and 0 <= int(mm5) <= 55):
                    continue
                cname, fips = FL_EVID_COUNTY_MAP[county_code]
                hh_i = int(hh)
                mm5_i = int(mm5)
                loc_clean = _WS_RE.sub(" ", str(location or "")).strip() or "UNKNOWN"
                vdate = _norm_evid_date(raw_date, int(election_year))
                key = (
                    fips,
                    county_code,
                    cname,
                    int(election_year),
                    vdate,
                    loc_clean,
                    f"{hh_i:02d}:{mm5_i:02d}",
                    hh_i,
                )
                acc = grouped_raw.get(key)
                vals = [
                    int(total_n or 0),
                    int(white_n or 0),
                    int(black_n or 0),
                    int(hispanic_n or 0),
                    int(other_n or 0),
                ]
                if acc is None:
                    grouped_raw[key] = vals
                else:
                    for i in range(5):
                        acc[i] += vals[i]

            agg_rows: list[dict[str, Any]] = []
            suppressed_rows = 0
            after_7pm_total = 0
            for key, vals in grouped_raw.items():
                fips, county_code, cname, election_year, vdate, loc_clean, b5, hh_i = key
                tot_i, w_n, b_n, h_n, o_n = vals
                after_7pm = (hh_i >= 19) or (hh_i <= 2)
                if after_7pm:
                    after_7pm_total += tot_i
                w_k11, b_k11, h_k11, o_k11, is_supp = apply_k11_demographic_suppression(
                    tot_i, w_n, b_n, h_n, o_n
                )
                if is_supp:
                    suppressed_rows += 1
                agg_rows.append(
                    {
                        "county_fips_2022": fips,
                        "state_abbr": "FL",
                        "county_code": county_code,
                        "county_name": cname,
                        "election_year": election_year,
                        "voting_date": vdate,
                        "polling_location": loc_clean,
                        "bucket_5min_local": b5,
                        "bucket_hour_local": hh_i,
                        "after_7pm_flag": after_7pm,
                        "total_checkins": tot_i,
                        "after_7pm_checkins": tot_i if after_7pm else 0,
                        "white_checkins_k11": w_k11 if w_k11 is not None else pd.NA,
                        "black_checkins_k11": b_k11 if b_k11 is not None else pd.NA,
                        "hispanic_checkins_k11": h_k11 if h_k11 is not None else pd.NA,
                        "asian_other_unknown_checkins_k11": o_k11 if o_k11 is not None else pd.NA,
                        "demographic_suppressed_flag": is_supp,
                    }
                )
        finally:
            conn.close()

        norm_df = normalize_fl_evid_5min_checkins(pd.DataFrame(agg_rows))
        out_path = out_dir / FL_EVID_PARQUET_NAME
        write_parquet_with_receipt(
            norm_df,
            out_path,
            source_urls=[FL_EVID_SQLITE_URL],
            entity_grain="voter_aggregate",
            tier="C",
            raw_sha256={"evid-db.sqlite3": raw_sha},
            extra_meta={
                "raw_evid_rows_aggregated": total_raw_rows,
                "k_anonymity_threshold": 11,
                "suppressed_rows": suppressed_rows,
                "after_7pm_checkins_total": after_7pm_total,
            },
        )
        verify_parquet_receipt(out_path)
        logger.info(
            f"FL EViD 5-min aggregate: {len(norm_df):,} buckets from {total_raw_rows:,} raw rows "
            f"(after-7pm checkins={after_7pm_total:,}, k11_suppressed_rows={suppressed_rows:,})."
        )
        return {
            "status": "completed_and_shredded",
            "parquet": out_path.name,
            "rows": int(len(norm_df)),
            "raw_evid_rows": total_raw_rows,
            "counties": int(norm_df["county_fips_2022"].nunique()) if not norm_df.empty else 0,
            "election_years": sorted(int(y) for y in norm_df["election_year"].unique().tolist()),
            "total_checkins_sum": int(norm_df["total_checkins"].sum()),
            "after_7pm_checkins_total": after_7pm_total,
            "k11_suppressed_rows": suppressed_rows,
        }
    finally:
        if tmp_db.exists():
            tmp_db.unlink(missing_ok=True)
            logger.info("Shredded temporary evid-db.sqlite3 immediately in finally block.")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Build W7-D Tenex, Calibration, and NC/Socrata Parquets."
    )
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=Path("data/external/companions_local/w7d_wait_tenex"),
        help="Destination directory for immutable Parquets, receipts, and build receipt.",
    )
    parser.add_argument(
        "--wayback-max-snaps",
        type=int,
        default=30,
        help="Maximum unique Wayback Tenex dashboard snapshots to fetch politely.",
    )
    parser.add_argument(
        "--skip-evid",
        action="store_true",
        help="Skip downloading evid-db.sqlite3 even if disk headroom >= 22.5 GiB.",
    )
    parser.add_argument(
        "--resume",
        action="store_true",
        help="Reuse existing receipt-verified Parquet files in out-dir when already present.",
    )
    args = parser.parse_args()

    out_dir: Path = args.out_dir.resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    assert_disk_headroom(out_dir, min_free_gib=MIN_GENERAL_FREE_GIB)

    def _reuse_if_valid(filename: str) -> dict[str, Any] | None:
        if not args.resume:
            return None
        p = out_dir / filename
        if not p.is_file():
            return None
        try:
            rec = verify_parquet_receipt(p)
            logger.info(f"Reusing receipt-verified {filename} ({rec['row_count']} rows).")
            return {
                "parquet": filename,
                "rows": int(rec["row_count"]),
                "reused_verified": True,
                "extra_meta": rec.get("extra_meta") or {},
            }
        except Exception:
            return None

    tmp_root = Path(tempfile.mkdtemp(prefix="w7d_wait_tenex_tmp_"))
    receipt: dict[str, Any] = {
        "wave": "W7-D",
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "disk_free_gib_start": round(_free_gib(out_dir), 2),
        "datasets": {},
    }

    try:
        with httpx.Client(
            headers={"User-Agent": USER_AGENT},
            follow_redirects=True,
            timeout=60.0,
        ) as client:
            # 1. Fast non-Wayback harvests first
            receipt["datasets"]["tenex_hourly_checkins_2024_2026"] = _reuse_if_valid(
                TENEX_HOURLY_PARQUET_NAME
            ) or build_tenex_hourly(client, out_dir)
            receipt["datasets"]["socrata_county_polls_dropboxes_w7d"] = _reuse_if_valid(
                SOCRATA_POLLS_PARQUET_NAME
            ) or build_socrata_layers(client, out_dir)
            receipt["datasets"]["nc_2020_2026_polling_places"] = _reuse_if_valid(
                NC_POLLS_PARQUET_NAME
            ) or build_nc_polling_places(client, out_dir)

            # 2. Medium Dataverse archives (shredded immediately per file)
            chen_cached = {
                k: _reuse_if_valid(fname)
                for k, fname in (
                    ("chen_2016_county_wait_times", CHEN_COUNTY_PARQUET_NAME),
                    ("chen_2016_polling_buildings", CHEN_BUILDINGS_PARQUET_NAME),
                    ("chen_2016_site_bg_wait_summary", CHEN_SITE_BG_PARQUET_NAME),
                )
            }
            if all(v is not None for v in chen_cached.values()):
                receipt["datasets"].update(chen_cached)
            else:
                receipt["datasets"].update(build_chen_2016_archives(client, out_dir, tmp_root))

            receipt["datasets"]["ri_2018_ds200_scanner_calibration"] = _reuse_if_valid(
                RI_DS200_PARQUET_NAME
            ) or build_ri_ds200_calibration(client, out_dir, tmp_root)

            # 3. NC SBE absentee zips (stream-and-shred one zip at a time)
            receipt["datasets"]["nc_2020_2026_early_vote_site_daily"] = _reuse_if_valid(
                NC_EV_DAILY_PARQUET_NAME
            ) or build_nc_absentee_daily(client, out_dir, tmp_root)

            # 4. Polite bounded Wayback snapshot harvest
            receipt["datasets"]["tenex_wayback_wait_snapshots"] = _reuse_if_valid(
                TENEX_WAYBACK_PARQUET_NAME
            ) or build_tenex_wayback(
                client,
                out_dir,
                max_snapshots=args.wayback_max_snaps,
            )

            # 5. FL EViD SQLite (1.97 GB) strictly gated on >= 22.5 GiB free + try/finally unlink
            if args.skip_evid:
                receipt["datasets"]["fl_2012_2016_evid_5min_checkins"] = {
                    "status": "skipped_by_flag",
                    "rows": 0,
                }
            else:
                receipt["datasets"]["fl_2012_2016_evid_5min_checkins"] = _reuse_if_valid(
                    FL_EVID_PARQUET_NAME
                ) or build_fl_evid_5min(client, out_dir, tmp_root)
    finally:
        shutil.rmtree(tmp_root, ignore_errors=True)

    # Summarize all Parquets present in out_dir without emitting personal host paths.
    parquet_files = sorted(out_dir.glob("*.parquet"))
    receipt["parquet_count"] = len(parquet_files)
    receipt["total_parquet_bytes"] = sum(p.stat().st_size for p in parquet_files)
    receipt["disk_free_gib_end"] = round(_free_gib(out_dir), 2)

    feeds_json_path = (
        Path(__file__).resolve().parents[3] / "workers" / "wait_time_poller" / "feeds.json"
    )
    if feeds_json_path.is_file():
        reg = json.loads(feeds_json_path.read_text(encoding="utf-8"))
        feeds_list = reg.get("feeds", [])
        tenex_cnt = sum(1 for f in feeds_list if f.get("adapter") == "tenex_mapbox_html")
        receipt["worker_registry"] = {
            "path": "workers/wait_time_poller/feeds.json",
            "schema_version": reg.get("schema_version"),
            "arcgis_feeds": len(feeds_list) - tenex_cnt,
            "tenex_feeds": tenex_cnt,
            "total_feeds": len(feeds_list),
            "max_free_tier_feeds": reg.get("max_free_tier_feeds"),
        }

    receipt_path = out_dir / "w7d_wait_tenex_receipt.json"
    write_text_atomic(json.dumps(receipt, indent=2, sort_keys=True) + "\n", receipt_path)
    logger.info(
        f"W7-D build complete: {len(parquet_files)} Parquets, "
        f"disk free={receipt['disk_free_gib_end']:.2f} GiB -> {receipt_path.name}"
    )


if __name__ == "__main__":
    main()
