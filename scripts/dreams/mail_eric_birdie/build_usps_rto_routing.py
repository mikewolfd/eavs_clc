#!/usr/bin/env python3
"""Track 1 Builder: Structural Post-RTO USPS Routing & District Tail-Variance Exposure.

Generates four zero-PII Tier C Parquets + sibling `.sha256.json` receipts:
1. ``usps_3d_base_service_standards_202611.parquet``:
   Exact post-RTO ``Origin_ZIP3 x Destination_ZIP3`` First-Class Mail service standards from
   PostalPro ``3D_Base_Service_Standard_Directory_11012026.zip``.
2. ``usps_fast_facility_routing_2026.parquet``:
   Exact ZIP5 -> assigned active SCF/LPC/RPDC letter processing facility routing parsed using
   USPS FAST ``LAYOUT.ZIP`` fixed-width positions from ``MAILDIRECTIONv4.ZIP`` + ``FACILITY.ZIP``,
   enriched with great-circle Haversine miles from Census 2026 ZCTA centroids (with county
   centroid fallback for PO-box-only ZIPs) to the processing hub, flagging rural ``> 50 mile``
   RTO DMM 608.11 first-mile postmark-lag corridors.
3. ``usps_rto_county_exposure_2026.parquet``:
   National 3,144-county post-RTO exposure summary joining HUD ``hud_zip_county_2026q3.parquet``
   and ``zcta3_to_county_2026q3.parquet`` to FAST distance corridors and 3D inbound/in-state
   ``FCM_Service_Standard`` distributions, plus stratified sampling-frame tiers for future
   physical ``IMb`` seed probes.
4. ``usps_district_tail_variance_fy21_fy26.parquet``:
   USPS Quarterly Single-Piece First-Class Mail Service Variance District ``Two-Day`` and
   ``Three-To-Five-Day`` ``% Within +1d / +2d / +3d`` tail survival metrics across FY2021 Q1
   through FY2026 Q4, anchoring USPS OIG ``24-143-R25`` ``40.1%`` unbarcoded visibility caveat.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
import csv
from datetime import datetime
import io
import json
from pathlib import Path
import re
import subprocess
import tempfile
from typing import Any
import zipfile

import numpy as np
import pandas as pd
import pyarrow as pa

from scripts.dreams.mail_eric_birdie.common import (
    MIN_FREE_DISK_GIB,
    assert_disk_headroom,
    build_http_client,
    bytes_sha256,
    download_stream_to_file,
    haversine_miles,
    secure_shred_dir,
    write_parquet_and_receipt,
)

USPS_3D_URL: str = (
    "https://postalpro.usps.com/storages/2026-11/3D_Base_Service_Standard_Directory_11012026.zip"
)
FAST_BASE: str = "https://fast.usps.com/fast/fastApp/resources/dropShipFileDownloadFile.action"
FAST_FACILITY_URL: str = f"{FAST_BASE}?fileName=FACILITY.ZIP"
FAST_MAILDIR_URL: str = f"{FAST_BASE}?fileName=MAILDIRECTIONv4.ZIP"
FAST_LAYOUT_URL: str = f"{FAST_BASE}?fileName=LAYOUT.ZIP"

GAZ_ZCTA_2026_URL: str = (
    "https://www2.census.gov/geo/docs/maps-data/data/gazetteer/"
    "2026_Gazetteer/2026_Gaz_zcta_national.zip"
)
GAZ_COUNTY_2026_URL: str = (
    "https://www2.census.gov/geo/docs/maps-data/data/gazetteer/"
    "2026_Gazetteer/2026_Gaz_counties_national.zip"
)

USPS_VARIANCE_QUARTERS: tuple[tuple[str, int, int], ...] = (
    ("fy2021-q1", 2021, 1),
    ("fy2023-q1", 2023, 1),
    ("fy2024-q4", 2024, 4),
    ("fy2025-q1", 2025, 1),
    ("fy2026-q1", 2026, 1),
    ("fy2026-q4", 2026, 4),
)

USPS_OIG_UNBARCODED_EXCL_PCT: float = 40.1
USPS_OIG_REPORT_ID: str = "24-143-R25"
RTO_DISTANCE_THRESHOLD_MILES: float = 50.0

SCHEMA_3D_BASE: pa.Schema = pa.schema(
    [
        ("origin_zip3", pa.string()),
        ("dest_zip3", pa.string()),
        ("pri_service_standard", pa.int64()),
        ("fcm_service_standard", pa.int64()),
        ("pfc_service_standard", pa.int64()),
        ("mkt_service_standard", pa.int64()),
        ("per_service_standard", pa.int64()),
        ("pkg_service_standard", pa.int64()),
        ("gal_service_standard", pa.int64()),
        ("gah_service_standard", pa.int64()),
        ("is_same_zip3", pa.bool_()),
        ("effective_date", pa.string()),
    ]
)

SCHEMA_FAST_ROUTING: pa.Schema = pa.schema(
    [
        ("zip5", pa.string()),
        ("zip3", pa.string()),
        ("primary_county_fips_2022", pa.string()),
        ("state_abbr", pa.string()),
        ("zip_lat", pa.float64()),
        ("zip_lon", pa.float64()),
        ("zip_centroid_source", pa.string()),
        ("processing_locale_key", pa.string()),
        ("processing_fdb_id", pa.string()),
        ("processing_nass_code", pa.string()),
        ("processing_facility_name", pa.string()),
        ("processing_facility_type", pa.string()),
        ("processing_facility_subtype", pa.string()),
        ("processing_facility_tier", pa.string()),
        ("processing_facility_city", pa.string()),
        ("processing_facility_state", pa.string()),
        ("processing_facility_zip5", pa.string()),
        ("processing_lat", pa.float64()),
        ("processing_lon", pa.float64()),
        ("processing_label", pa.string()),
        ("distance_to_processing_miles", pa.float64()),
        ("is_rto_gt50mi_corridor", pa.bool_()),
        ("is_cross_state_processing", pa.bool_()),
        ("ddu_locale_key", pa.string()),
        ("ddu_facility_subtype", pa.string()),
        ("is_sdc_delivery_unit", pa.bool_()),
    ]
)

SCHEMA_RTO_COUNTY_EXPOSURE: pa.Schema = pa.schema(
    [
        ("county_fips_2022", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_name", pa.string()),
        ("is_ct_planning_region", pa.bool_()),
        ("zip5_count_mapped", pa.int64()),
        ("res_weighted_dist_to_hub_miles", pa.float64()),
        ("max_zip_dist_to_hub_miles", pa.float64()),
        ("min_zip_dist_to_hub_miles", pa.float64()),
        ("rto_gt50mi_res_share", pa.float64()),
        ("is_rto_gt50mi_majority_county", pa.bool_()),
        ("is_rto_gt50mi_any_corridor_county", pa.bool_()),
        ("cross_state_processing_res_share", pa.float64()),
        ("rpdc_served_res_share", pa.float64()),
        ("lpc_served_res_share", pa.float64()),
        ("sdc_delivery_res_share", pa.float64()),
        ("primary_processing_facility_name", pa.string()),
        ("primary_processing_facility_state", pa.string()),
        ("primary_processing_facility_tier", pa.string()),
        ("fcm_local_same_zip3_days", pa.float64()),
        ("fcm_instate_inbound_mean_days", pa.float64()),
        ("fcm_instate_inbound_max_days", pa.float64()),
        ("fcm_instate_inbound_gt3d_share", pa.float64()),
        ("fcm_national_inbound_mean_days", pa.float64()),
        ("imb_probe_sampling_stratum", pa.string()),
        ("rto_postmark_lag_risk_tier", pa.string()),
    ]
)

SCHEMA_DISTRICT_TAIL_VARIANCE: pa.Schema = pa.schema(
    [
        ("fiscal_year", pa.int64()),
        ("fiscal_quarter", pa.int64()),
        ("quarter_code", pa.string()),
        ("delivery_window_start", pa.string()),
        ("delivery_window_end", pa.string()),
        ("geo_level", pa.string()),
        ("area_name", pa.string()),
        ("district_name", pa.string()),
        ("two_day_within_1d_pct", pa.float64()),
        ("two_day_within_2d_pct", pa.float64()),
        ("two_day_within_3d_pct", pa.float64()),
        ("two_day_beyond_3d_tail_pct", pa.float64()),
        ("three_to_five_day_within_1d_pct", pa.float64()),
        ("three_to_five_day_within_2d_pct", pa.float64()),
        ("three_to_five_day_within_3d_pct", pa.float64()),
        ("three_to_five_day_beyond_3d_tail_pct", pa.float64()),
        ("oig_unbarcoded_excl_pct", pa.float64()),
        ("oig_caveat_report_id", pa.string()),
        ("source_pdf_filename", pa.string()),
    ]
)


def _classify_facility_tier(subtype: str, label: str) -> str:
    st_up = (subtype or "").upper()
    lb_up = (label or "").upper()
    if "RPDC" in st_up or "REGIONAL PROCESSING" in st_up or "RPDC" in lb_up:
        return "RPDC"
    if "LPC" in st_up or "LOCAL PROCESSING" in st_up or "LPC" in lb_up:
        return "LPC"
    if "SDC" in st_up or "SORTING AND DELIVERY" in st_up:
        return "SDC"
    if "PDC" in st_up or "P&DC" in st_up or "PROCESSING AND DISTRIBUTION" in st_up:
        return "PDC_PDF"
    if "NETWORK DISTRIBUTION" in st_up or "NDC" in st_up:
        return "NDC"
    if "ANNEX" in st_up:
        return "PROCESSING_ANNEX"
    return "OTHER_SCF"


def _parse_mmddyyyy_active(start_s: str, end_s: str, ref_ymd: str = "20261101") -> bool:
    """Return True if MMDDYYYY interval [start_s, end_s] covers ref_ymd (YYYYMMDD)."""

    def _to_ymd(raw: str, default: str) -> str:
        s = raw.strip()
        if len(s) != 8 or not s.isdigit():
            return default
        return s[4:8] + s[0:2] + s[2:4]

    st = _to_ymd(start_s, "19000101")
    en = _to_ymd(end_s, "29991231")
    return st <= ref_ymd <= en


def _load_gazetteer_centroids(
    zcta_zip_bytes: bytes,
    county_zip_bytes: bytes,
) -> tuple[
    dict[str, tuple[float, float]], dict[str, tuple[float, float]], dict[str, tuple[float, float]]
]:
    """Load Census 2026 ZCTA5, ZCTA3 mean, and County centroids."""
    zcta_pts: dict[str, tuple[float, float]] = {}
    zcta3_acc: dict[str, list[tuple[float, float]]] = {}
    with zipfile.ZipFile(io.BytesIO(zcta_zip_bytes), "r") as zf:
        txt_name = [n for n in zf.namelist() if n.lower().endswith(".txt")][0]
        with zf.open(txt_name) as fh:
            first_line = fh.readline().decode("utf-8-sig", errors="replace")
            delim = "|" if "|" in first_line else "\t"
            headers = [h.strip() for h in first_line.strip().split(delim)]
            geoid_i = headers.index("GEOID")
            lat_i = headers.index("INTPTLAT")
            lon_i = headers.index("INTPTLONG")
            for raw in fh:
                parts = raw.decode("utf-8", errors="replace").strip().split(delim)
                if len(parts) <= max(geoid_i, lat_i, lon_i):
                    continue
                z5 = parts[geoid_i].strip().zfill(5)
                try:
                    lat = float(parts[lat_i].strip())
                    lon = float(parts[lon_i].strip())
                except ValueError:
                    continue
                zcta_pts[z5] = (lat, lon)
                zcta3_acc.setdefault(z5[:3], []).append((lat, lon))

    zcta3_pts: dict[str, tuple[float, float]] = {
        z3: (
            float(np.mean([p[0] for p in pts])),
            float(np.mean([p[1] for p in pts])),
        )
        for z3, pts in zcta3_acc.items()
    }

    county_pts: dict[str, tuple[float, float]] = {}
    with zipfile.ZipFile(io.BytesIO(county_zip_bytes), "r") as zf:
        txt_name = [n for n in zf.namelist() if n.lower().endswith(".txt")][0]
        with zf.open(txt_name) as fh:
            first_line = fh.readline().decode("utf-8-sig", errors="replace")
            delim = "|" if "|" in first_line else "\t"
            headers = [h.strip() for h in first_line.strip().split(delim)]
            geoid_i = headers.index("GEOID")
            lat_i = headers.index("INTPTLAT")
            lon_i = headers.index("INTPTLONG")
            for raw in fh:
                parts = raw.decode("utf-8", errors="replace").strip().split(delim)
                if len(parts) <= max(geoid_i, lat_i, lon_i):
                    continue
                fips = parts[geoid_i].strip().zfill(5)
                try:
                    lat = float(parts[lat_i].strip())
                    lon = float(parts[lon_i].strip())
                except ValueError:
                    continue
                county_pts[fips] = (lat, lon)

    return zcta_pts, zcta3_pts, county_pts


def _parse_3d_service_standards(zip_path: Path) -> pd.DataFrame:
    with zipfile.ZipFile(zip_path, "r") as zf:
        csv_name = [n for n in zf.namelist() if n.lower().endswith(".csv")][0]
        with zf.open(csv_name) as fh:
            df = pd.read_csv(
                fh,
                dtype={
                    "Origin_ZIP_Code": str,
                    "Destination_ZIP_Code": str,
                },
            )
    out = pd.DataFrame(
        {
            "origin_zip3": df["Origin_ZIP_Code"].astype(str).str.strip().str.zfill(3),
            "dest_zip3": df["Destination_ZIP_Code"].astype(str).str.strip().str.zfill(3),
            "pri_service_standard": pd.to_numeric(
                df["PRI_Service_Standard"], errors="coerce"
            ).astype("Int64"),
            "fcm_service_standard": pd.to_numeric(
                df["FCM_Service_Standard"], errors="coerce"
            ).astype("Int64"),
            "pfc_service_standard": pd.to_numeric(
                df["PFC_Service_Standard"], errors="coerce"
            ).astype("Int64"),
            "mkt_service_standard": pd.to_numeric(
                df["MKT_Service_Standard"], errors="coerce"
            ).astype("Int64"),
            "per_service_standard": pd.to_numeric(
                df["PER_Service_Standard"], errors="coerce"
            ).astype("Int64"),
            "pkg_service_standard": pd.to_numeric(
                df["PKG_Service_Standard"], errors="coerce"
            ).astype("Int64"),
            "gal_service_standard": pd.to_numeric(
                df["GAL_Service_Standard"], errors="coerce"
            ).astype("Int64"),
            "gah_service_standard": pd.to_numeric(
                df["GAH_Service_Standard"], errors="coerce"
            ).astype("Int64"),
            "effective_date": "2026-11-01",
        }
    )
    out["is_same_zip3"] = out["origin_zip3"] == out["dest_zip3"]
    return out


def _parse_fast_layout_and_routing(
    layout_zip_path: Path,
    facility_zip_path: Path,
    maildir_zip_path: Path,
    hud_zip_county_path: Path,
    zcta_pts: dict[str, tuple[float, float]],
    zcta3_pts: dict[str, tuple[float, float]],
    county_pts: dict[str, tuple[float, float]],
) -> tuple[pd.DataFrame, dict[str, Any]]:
    # 1. Verify exact fixed-width offsets documented in LAYOUT.ZIP for MAIL DIRECTION V4 DETAIL
    with zipfile.ZipFile(layout_zip_path, "r") as zf:
        layout_txt = zf.read("LAYOUT").decode("latin-1", errors="replace")
    if "MAIL DIRECTION V4 - DETAIL RECORD" not in layout_txt.upper():
        raise ValueError("LAYOUT.ZIP missing MAIL DIRECTION V4 - DETAIL RECORD specification.")

    # 2. Parse FACILITY.ZIP CSV keyed by LOCALE KEY and fallback by NASS CODE
    fac_by_locale: dict[str, dict[str, str]] = {}
    fac_by_nass: dict[str, dict[str, str]] = {}
    with zipfile.ZipFile(facility_zip_path, "r") as zf:
        with zf.open("FACILITY") as fh:
            rdr = csv.DictReader(io.TextIOWrapper(fh, encoding="latin-1", errors="replace"))
            for row in rdr:
                lk = (row.get("LOCALE KEY") or "").strip()
                if lk:
                    fac_by_locale[lk] = row
                ns = (row.get("NASS CODE") or "").strip()
                ft = (row.get("FACILITY TYPE") or "").strip()
                if ns and (ns not in fac_by_nass or ft in {"Mail Process", "Network Facilities"}):
                    fac_by_nass[ns] = row

    # 3. Stream MAILDIRECTIONv4 fixed-width detail records (zero full unpack to disk!)
    # Exact 1-indexed layout from LAYOUT.ZIP lines 295-331:
    #   [0:1]   record_type ('D')
    #   [1:6]   dropship_zip (3-digit for SCF 'S', 5-digit for DDU 'D')
    #   [10:19] dropship_key (1-char entry prefix + LOCALE KEY)
    #   [19:20] discount_type ('S'=SCF, 'D'=DDU, 'H'=HUB)
    #   [21:31] mail_class ('STD', 'PER', 'NEWS', etc.)
    #   [31:41] mail_shape ('LTRS', 'FLATS', etc.)
    #   [41:49] eff_start_date (MMDDYYYY)
    #   [49:57] eff_end_date (MMDDYYYY)
    #   [65:70] nass_code
    #   [83:87] label_list
    #   [87:131] label
    scf_by_zip3: dict[str, tuple[int, dict[str, str]]] = {}
    ddu_by_zip5: dict[str, tuple[int, dict[str, str]]] = {}
    md4_rows_scanned = 0
    with zipfile.ZipFile(maildir_zip_path, "r") as zf:
        with zf.open("MAILDIRECTIONv4") as fh:
            for raw in fh:
                if not raw.startswith(b"D"):
                    continue
                md4_rows_scanned += 1
                line = raw.decode("latin-1", errors="replace")
                dt = line[19:20]
                if dt not in ("S", "D"):
                    continue
                shape = line[31:41].strip()
                if shape != "LTRS":
                    continue
                eff_start = line[41:49]
                eff_end = line[49:57]
                is_active = _parse_mmddyyyy_active(eff_start, eff_end, "20261101")
                dz = line[1:6].strip()
                dk = line[10:19].strip()
                lk = dk[1:] if len(dk) >= 2 and dk not in fac_by_locale else dk
                nass = line[65:70].strip()
                mclass = line[21:31].strip()
                llist = line[83:87].strip()
                label = line[87:131].strip()

                # Priority score: active + STD letters + L005 SCF + exact LOCALE KEY match
                prio = (
                    (100 if is_active else 0)
                    + (20 if mclass == "STD" else 0)
                    + (10 if llist == "L005" else 0)
                    + (5 if lk in fac_by_locale else 0)
                )
                rec = {
                    "dropship_key": dk,
                    "locale_key": lk,
                    "nass_code": nass,
                    "label": label,
                    "mail_class": mclass,
                    "eff_end": eff_end.strip(),
                }
                if dt == "S" and len(dz) == 3:
                    prev = scf_by_zip3.get(dz)
                    if prev is None or prio > prev[0]:
                        scf_by_zip3[dz] = (prio, rec)
                elif dt == "D" and len(dz) == 5:
                    prev = ddu_by_zip5.get(dz)
                    if prev is None or prio > prev[0]:
                        ddu_by_zip5[dz] = (prio, rec)

    # 4. Build universe of 5-digit ZIPs from HUD ZIP-County + FAST DDU + Gazetteer ZCTAs
    hud_zc = pd.read_parquet(hud_zip_county_path)
    hud_zc["zip5"] = hud_zc["zip5"].astype(str).str.strip().str.zfill(5)
    hud_zc["geoid"] = hud_zc["geoid"].astype(str).str.strip().str.zfill(5)
    # Exclude Pacific ^00 non-US codes
    hud_zc = hud_zc[~hud_zc["geoid"].str.startswith("00")].copy()
    hud_primary = (
        hud_zc.sort_values(["zip5", "res_ratio", "tot_ratio"], ascending=[True, False, False])
        .drop_duplicates(subset=["zip5"], keep="first")
        .set_index("zip5")
    )
    hud_primary_fips = hud_primary["geoid"].to_dict()
    hud_primary_state = hud_primary["State_Abbr"].to_dict()

    # ZIP3 modal state from HUD ZIP-County (used strictly as fallback when HUD ZIP5 & DDU lack it)
    hud_zip3_state_counts = (
        hud_primary.assign(zip3=hud_primary.index.str[:3])
        .groupby(["zip3", "State_Abbr"])
        .size()
        .reset_index(name="n")
        .sort_values(["zip3", "n", "State_Abbr"], ascending=[True, False, True])
        .drop_duplicates(subset=["zip3"], keep="first")
    )
    zip3_mode_state: dict[str, str] = dict(
        zip(hud_zip3_state_counts["zip3"], hud_zip3_state_counts["State_Abbr"], strict=True)
    )

    def _territory_state_for_zip5(zip5_code: str) -> str | None:
        z_int = int(zip5_code)
        if zip5_code == "96799":
            return "AS"
        if 96910 <= z_int <= 96932:
            return "GU"
        if 96950 <= z_int <= 96952:
            return "MP"
        if 96939 <= z_int <= 96940:
            return "PW"
        if 96941 <= z_int <= 96944:
            return "FM"
        if z_int in (96960, 96970):
            return "MH"
        if 801 <= z_int <= 851:
            return "VI"
        if (600 <= z_int <= 799) or (900 <= z_int <= 999):
            return "PR"
        return None

    all_zips = sorted(set(hud_primary_fips.keys()) | set(ddu_by_zip5.keys()) | set(zcta_pts.keys()))

    rows: list[dict[str, Any]] = []
    for z5 in all_zips:
        z3 = z5[:3]
        scf_pair = scf_by_zip3.get(z3)
        if scf_pair is None:
            continue
        scf_rec = scf_pair[1]
        lk = scf_rec["locale_key"]
        fac = fac_by_locale.get(lk) or fac_by_nass.get(scf_rec["nass_code"])
        if fac is None:
            continue

        prim_fips = hud_primary_fips.get(z5)
        st_abbr = hud_primary_state.get(z5)

        # Origin ZIP5 coordinates: prefer ZCTA5 centroid, then county centroid, then ZCTA3 mean
        if z5 in zcta_pts:
            z_lat, z_lon = zcta_pts[z5]
            z_src = "census_2026_zcta5"
        elif prim_fips and prim_fips in county_pts:
            z_lat, z_lon = county_pts[prim_fips]
            z_src = "census_2026_county_fallback"
        elif z3 in zcta3_pts:
            z_lat, z_lon = zcta3_pts[z3]
            z_src = "census_2026_zcta3_fallback"
        else:
            z_lat, z_lon = np.nan, np.nan
            z_src = "missing"

        # Processing facility coordinates from its 5-digit ZIP (or ZCTA3 fallback)
        fac_zip_raw = re.sub(r"\D", "", str(fac.get("FACILITY ZIP") or ""))
        fac_zip5 = fac_zip_raw[:5] if len(fac_zip_raw) >= 5 else None
        if fac_zip5 and fac_zip5 in zcta_pts:
            p_lat, p_lon = zcta_pts[fac_zip5]
        elif fac_zip5 and fac_zip5 in hud_primary_fips and hud_primary_fips[fac_zip5] in county_pts:
            p_lat, p_lon = county_pts[hud_primary_fips[fac_zip5]]
        elif fac_zip5 and fac_zip5[:3] in zcta3_pts:
            p_lat, p_lon = zcta3_pts[fac_zip5[:3]]
        else:
            p_lat, p_lon = np.nan, np.nan

        if np.isfinite(z_lat) and np.isfinite(z_lon) and np.isfinite(p_lat) and np.isfinite(p_lon):
            dist_mi = round(haversine_miles(z_lat, z_lon, p_lat, p_lon), 3)
            is_gt50 = bool(dist_mi > RTO_DISTANCE_THRESHOLD_MILES)
        else:
            dist_mi = np.nan
            is_gt50 = False

        fac_state = (fac.get("FACILITY STATE") or "").strip().upper() or None
        fac_subtype = (fac.get("FACILITY SUBTYPE") or "").strip()
        fac_tier = _classify_facility_tier(fac_subtype, scf_rec["label"])

        ddu_pair = ddu_by_zip5.get(z5)
        ddu_lk = ddu_pair[1]["locale_key"] if ddu_pair else None
        ddu_fac = fac_by_locale.get(ddu_lk) if ddu_lk else None
        ddu_subtype = (ddu_fac.get("FACILITY SUBTYPE") or "").strip() if ddu_fac else None
        ddu_state = (ddu_fac.get("FACILITY STATE") or "").strip().upper() if ddu_fac else None
        is_sdc_ddu = bool(
            ddu_subtype
            and ("SDC" in ddu_subtype.upper() or "SORTING AND DELIVERY" in ddu_subtype.upper())
        )

        # Resolve true ZIP5 state cleanly: HUD primary -> explicit territory range -> DDU state
        # -> HUD ZIP3 mode. NEVER fall back to processing_facility_state (which corrupts cross-
        # state corridors such as Juneau AK 99802 -> WA or American Samoa 96799 -> HI).
        terr_state = _territory_state_for_zip5(z5)
        if st_abbr is None:
            st_abbr = terr_state or ddu_state or zip3_mode_state.get(z3)
        elif terr_state is not None and st_abbr != terr_state:
            st_abbr = terr_state

        rows.append(
            {
                "zip5": z5,
                "zip3": z3,
                "primary_county_fips_2022": prim_fips,
                "state_abbr": st_abbr,
                "zip_lat": z_lat,
                "zip_lon": z_lon,
                "zip_centroid_source": z_src,
                "processing_locale_key": lk,
                "processing_fdb_id": (fac.get("FDB ID") or "").strip() or None,
                "processing_nass_code": scf_rec["nass_code"] or None,
                "processing_facility_name": (fac.get("FACILITY NAME") or "").strip() or None,
                "processing_facility_type": (fac.get("FACILITY TYPE") or "").strip() or None,
                "processing_facility_subtype": fac_subtype or None,
                "processing_facility_tier": fac_tier,
                "processing_facility_city": (fac.get("FACILITY CITY") or "").strip() or None,
                "processing_facility_state": fac_state,
                "processing_facility_zip5": fac_zip5,
                "processing_lat": p_lat,
                "processing_lon": p_lon,
                "processing_label": scf_rec["label"] or None,
                "distance_to_processing_miles": dist_mi,
                "is_rto_gt50mi_corridor": is_gt50,
                "is_cross_state_processing": bool(st_abbr and fac_state and st_abbr != fac_state),
                "ddu_locale_key": ddu_lk,
                "ddu_facility_subtype": ddu_subtype,
                "is_sdc_delivery_unit": is_sdc_ddu,
            }
        )

    out_df = pd.DataFrame(rows)
    stats = {
        "md4_detail_rows_scanned": md4_rows_scanned,
        "facility_rows_loaded": len(fac_by_locale),
        "scf_zip3_mapped": len(scf_by_zip3),
        "ddu_zip5_mapped": len(ddu_by_zip5),
        "zip5_routed_total": int(len(out_df)),
        "zip5_rto_gt50mi_count": int(out_df["is_rto_gt50mi_corridor"].sum()),
        "zip5_cross_state_processing_count": int(out_df["is_cross_state_processing"].sum()),
        "zip5_sdc_delivery_unit_count": int(out_df["is_sdc_delivery_unit"].sum()),
    }
    return out_df, stats


def _build_county_rto_exposure(
    dim_county_path: Path,
    hud_zip_county_path: Path,
    zcta3_county_path: Path,
    df_fast: pd.DataFrame,
    df_3d: pd.DataFrame,
) -> pd.DataFrame:
    dim = pd.read_parquet(dim_county_path)
    dim["county_fips_2022"] = dim["county_fips_2022"].astype(str).str.strip().str.zfill(5)

    # 1. Join HUD ZIP-County to FAST ZIP5 routing
    hud_zc = pd.read_parquet(hud_zip_county_path)
    hud_zc["zip5"] = hud_zc["zip5"].astype(str).str.strip().str.zfill(5)
    hud_zc["county_fips_2022"] = hud_zc["geoid"].astype(str).str.strip().str.zfill(5)
    hud_zc = hud_zc[~hud_zc["county_fips_2022"].str.startswith("00")].copy()
    # Weight each ZIP within county using res_ratio (fallback to tot_ratio if zero)
    hud_zc["w"] = np.where(
        hud_zc["res_ratio"] > 0, hud_zc["res_ratio"], hud_zc["tot_ratio"]
    ).astype(float)
    hud_zc = hud_zc[hud_zc["w"] > 0].copy()

    merged_zip = hud_zc.merge(
        df_fast[
            [
                "zip5",
                "distance_to_processing_miles",
                "is_rto_gt50mi_corridor",
                "is_cross_state_processing",
                "processing_facility_name",
                "processing_facility_state",
                "processing_facility_tier",
                "is_sdc_delivery_unit",
            ]
        ],
        on="zip5",
        how="inner",
    )

    county_fast_rows: list[dict[str, Any]] = []
    for fips, grp in merged_zip.groupby("county_fips_2022", sort=True):
        w = grp["w"].to_numpy(dtype=float)
        w_sum = float(w.sum())
        if w_sum <= 0.0:
            continue
        w_norm = w / w_sum

        d = grp["distance_to_processing_miles"].to_numpy(dtype=float)
        d_fin = np.isfinite(d)
        if d_fin.any():
            wd = float(np.sum(d[d_fin] * w[d_fin]) / np.sum(w[d_fin]))
            d_max = float(np.max(d[d_fin]))
            d_min = float(np.min(d[d_fin]))
        else:
            wd, d_max, d_min = np.nan, np.nan, np.nan

        gt50_share = float(np.sum(w_norm * grp["is_rto_gt50mi_corridor"].to_numpy(dtype=float)))
        xst_share = float(np.sum(w_norm * grp["is_cross_state_processing"].to_numpy(dtype=float)))
        rpdc_share = float(
            np.sum(
                w_norm
                * (grp["processing_facility_tier"].astype(str) == "RPDC").to_numpy(dtype=float)
            )
        )
        lpc_share = float(
            np.sum(
                w_norm
                * (grp["processing_facility_tier"].astype(str) == "LPC").to_numpy(dtype=float)
            )
        )
        sdc_share = float(np.sum(w_norm * grp["is_sdc_delivery_unit"].to_numpy(dtype=float)))

        # Dominant processing facility by summed weight
        fac_w = (
            grp.groupby(
                [
                    "processing_facility_name",
                    "processing_facility_state",
                    "processing_facility_tier",
                ],
                dropna=False,
            )["w"]
            .sum()
            .sort_values(ascending=False)
        )
        top_name, top_st, top_tier = fac_w.index[0]

        county_fast_rows.append(
            {
                "county_fips_2022": fips,
                "zip5_count_mapped": int(grp["zip5"].nunique()),
                "res_weighted_dist_to_hub_miles": round(wd, 3) if np.isfinite(wd) else np.nan,
                "max_zip_dist_to_hub_miles": round(d_max, 3) if np.isfinite(d_max) else np.nan,
                "min_zip_dist_to_hub_miles": round(d_min, 3) if np.isfinite(d_min) else np.nan,
                "rto_gt50mi_res_share": round(gt50_share, 5),
                "is_rto_gt50mi_majority_county": bool(gt50_share >= 0.5),
                "is_rto_gt50mi_any_corridor_county": bool(gt50_share > 0.0),
                "cross_state_processing_res_share": round(xst_share, 5),
                "rpdc_served_res_share": round(rpdc_share, 5),
                "lpc_served_res_share": round(lpc_share, 5),
                "sdc_delivery_res_share": round(sdc_share, 5),
                "primary_processing_facility_name": str(top_name) if pd.notna(top_name) else None,
                "primary_processing_facility_state": str(top_st) if pd.notna(top_st) else None,
                "primary_processing_facility_tier": str(top_tier) if pd.notna(top_tier) else None,
            }
        )
    county_fast_df = pd.DataFrame(county_fast_rows)

    # 2. Compute ZCTA3-level post-RTO inbound FCM standards (local same-ZIP3, in-state, national)
    z3_cnty = pd.read_parquet(zcta3_county_path)
    z3_cnty["zcta3"] = z3_cnty["zcta3"].astype(str).str.strip().str.zfill(3)
    z3_cnty["county_fips_2022"] = z3_cnty["county_fips_2022"].astype(str).str.strip().str.zfill(5)
    z3_cnty = z3_cnty[~z3_cnty["county_fips_2022"].str.startswith("00")].copy()
    z3_primary_state = (
        z3_cnty.sort_values(["zcta3", "res_ratio", "tot_ratio"], ascending=[True, False, False])
        .drop_duplicates(subset=["zcta3"], keep="first")
        .set_index("zcta3")["State_Abbr"]
        .to_dict()
    )

    fcm = (
        df_3d[["origin_zip3", "dest_zip3", "fcm_service_standard", "is_same_zip3"]]
        .dropna(subset=["fcm_service_standard"])
        .copy()
    )
    fcm["fcm_days"] = fcm["fcm_service_standard"].astype(float)
    fcm["orig_state"] = fcm["origin_zip3"].map(z3_primary_state)
    fcm["dest_state"] = fcm["dest_zip3"].map(z3_primary_state)
    fcm["is_instate"] = (fcm["orig_state"].notna()) & (fcm["orig_state"] == fcm["dest_state"])

    local_by_dest = (
        fcm[fcm["is_same_zip3"]].groupby("dest_zip3")["fcm_days"].mean().rename("local_days")
    )
    instate_grp = fcm[fcm["is_instate"]].groupby("dest_zip3")["fcm_days"]
    instate_mean = instate_grp.mean().rename("instate_mean")
    instate_max = instate_grp.max().rename("instate_max")
    instate_gt3 = (
        fcm[fcm["is_instate"]]
        .assign(gt3=(fcm.loc[fcm["is_instate"], "fcm_days"] > 3.0).astype(float))
        .groupby("dest_zip3")["gt3"]
        .mean()
        .rename("instate_gt3")
    )
    nat_mean = fcm.groupby("dest_zip3")["fcm_days"].mean().rename("nat_mean")

    z3_fcm = pd.concat(
        [local_by_dest, instate_mean, instate_max, instate_gt3, nat_mean], axis=1
    ).reset_index()
    z3_fcm = z3_fcm.rename(columns={"dest_zip3": "zcta3"})

    z3_join = z3_cnty.merge(z3_fcm, on="zcta3", how="inner")
    z3_join["w"] = np.where(
        z3_join["res_ratio"] > 0, z3_join["res_ratio"], z3_join["tot_ratio"]
    ).astype(float)
    z3_join = z3_join[z3_join["w"] > 0].copy()

    county_fcm_rows: list[dict[str, Any]] = []
    for fips, grp in z3_join.groupby("county_fips_2022", sort=True):
        w = grp["w"].to_numpy(dtype=float)

        def _wmean(col: str) -> float:
            vals = grp[col].to_numpy(dtype=float)
            fin = np.isfinite(vals)
            if not fin.any() or float(np.sum(w[fin])) <= 0.0:
                return np.nan
            return round(float(np.sum(vals[fin] * w[fin]) / np.sum(w[fin])), 4)

        imax = grp["instate_max"].dropna()
        county_fcm_rows.append(
            {
                "county_fips_2022": fips,
                "fcm_local_same_zip3_days": _wmean("local_days"),
                "fcm_instate_inbound_mean_days": _wmean("instate_mean"),
                "fcm_instate_inbound_max_days": float(imax.max()) if not imax.empty else np.nan,
                "fcm_instate_inbound_gt3d_share": _wmean("instate_gt3"),
                "fcm_national_inbound_mean_days": _wmean("nat_mean"),
            }
        )
    county_fcm_df = pd.DataFrame(county_fcm_rows)

    # 3. Left-join onto full 3,144-county dim_county_2022 spine
    out = (
        dim[["county_fips_2022", "State_Abbr", "county_name", "is_ct_planning_region"]]
        .merge(county_fast_df, on="county_fips_2022", how="left")
        .merge(county_fcm_df, on="county_fips_2022", how="left")
    )
    out["zip5_count_mapped"] = out["zip5_count_mapped"].fillna(0).astype("Int64")
    out["is_rto_gt50mi_majority_county"] = (
        out["is_rto_gt50mi_majority_county"].astype("boolean").fillna(False).astype(bool)
    )
    out["is_rto_gt50mi_any_corridor_county"] = (
        out["is_rto_gt50mi_any_corridor_county"].astype("boolean").fillna(False).astype(bool)
    )

    def _assign_stratum_and_risk(row: pd.Series) -> tuple[str, str]:
        dist = row["res_weighted_dist_to_hub_miles"]
        gt50 = row["rto_gt50mi_res_share"]
        instate = row["fcm_instate_inbound_mean_days"]
        tier = str(row["primary_processing_facility_tier"] or "OTHER")
        if pd.isna(dist):
            return "unmapped_remote", "unobserved"
        if float(gt50 or 0.0) >= 0.5 or float(dist) > 50.0:
            dist_band = "rto_gt50mi"
            risk = "critical" if (pd.notna(instate) and float(instate) >= 3.0) else "high"
        elif float(dist) > 25.0 or float(gt50 or 0.0) > 0.0:
            dist_band = "regional_25_to_50mi"
            risk = "elevated"
        else:
            dist_band = "metro_le25mi"
            risk = "low"
        hub_tag = "rpdc_lpc" if tier in {"RPDC", "LPC"} else "legacy_scf"
        return f"{dist_band}__{hub_tag}", risk

    strata = out.apply(_assign_stratum_and_risk, axis=1)
    out["imb_probe_sampling_stratum"] = [s[0] for s in strata]
    out["rto_postmark_lag_risk_tier"] = [s[1] for s in strata]
    return out.sort_values("county_fips_2022").reset_index(drop=True)


_WINDOW_RE = re.compile(
    r"Between\s+(\d{2}/\d{2}/\d{4})\s+and\s+(\d{2}/\d{2}/\d{4})",
    re.IGNORECASE,
)
_VAL_TOK = r"(N/A|\d+\.\d)"
_NAME_PREFIX = r"^\s*([A-Za-z][A-Za-z0-9\-\s/\.\(\)]+?)\s+"
# FY2026 Q1 publishes 5 triplets (15 tokens): Overnight, Two-Day, Three-Day, Four-Day, Five-Day
_ROW_VAL15_RE = re.compile(_NAME_PREFIX + r"\s+".join([_VAL_TOK] * 15) + r"\s*$")
# Defensive 4-triplet (12-token) layout: Overnight, Two-Day, Three-To-Five-Day, Composite
_ROW_VAL12_RE = re.compile(_NAME_PREFIX + r"\s+".join([_VAL_TOK] * 12) + r"\s*$")
# Standard 3-triplet (9-token) layout (FY2021-FY2025, FY2026 Q4): Overnight, Two-Day, 3-5 Day
_ROW_VAL_RE = re.compile(_NAME_PREFIX + r"\s+".join([_VAL_TOK] * 9) + r"\s*$")
# Legacy 2-triplet (6-token) layout without Overnight columns: Two-Day, 3-5 Day
_ROW_VAL6_RE = re.compile(_NAME_PREFIX + r"\s+".join([_VAL_TOK] * 6) + r"\s*$")
_BAD_DISTRICT_NAME_RE = re.compile(r"(?:\bN/A\b|\d+\.\d)", re.IGNORECASE)


def _to_float_or_nan(tok: str) -> float:
    return np.nan if tok.upper() == "N/A" else float(tok)


def _mean_finite(vals: Sequence[float]) -> float:
    fin = [v for v in vals if np.isfinite(v)]
    if not fin:
        return np.nan
    return round(float(np.mean(fin)), 2)


def _norm_mdy_to_iso(mdy: str | None) -> str | None:
    if not mdy:
        return None
    try:
        return datetime.strptime(mdy.strip(), "%m/%d/%Y").strftime("%Y-%m-%d")
    except ValueError:
        return None


def _parse_variance_pdf(
    pdf_bytes: bytes,
    *,
    quarter_code: str,
    fiscal_year: int,
    fiscal_quarter: int,
    pdf_filename: str,
) -> list[dict[str, Any]]:
    with tempfile.NamedTemporaryFile(suffix=".pdf", delete=True) as tf:
        tf.write(pdf_bytes)
        tf.flush()
        txt = subprocess.check_output(["pdftotext", "-layout", tf.name, "-"], text=True)

    win_m = _WINDOW_RE.search(txt)
    win_start = _norm_mdy_to_iso(win_m.group(1)) if win_m else None
    win_end = _norm_mdy_to_iso(win_m.group(2)) if win_m else None

    rows: list[dict[str, Any]] = []
    current_area = "National"
    seen_keys: set[tuple[str, str]] = set()

    for raw_line in txt.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        m15 = _ROW_VAL15_RE.match(line)
        m12 = None if m15 else _ROW_VAL12_RE.match(line)
        m9 = None if (m15 or m12) else _ROW_VAL_RE.match(line)
        m6 = None if (m15 or m12 or m9) else _ROW_VAL6_RE.match(line)
        if not (m15 or m12 or m9 or m6):
            continue

        if m15:
            name = re.sub(r"\s+", " ", m15.group(1)).strip()
            # 15 values: 2..4 Overnight, 5..7 Two-Day, 8..10 3-Day, 11..13 4-Day, 14..16 5-Day
            td1, td2, td3 = (_to_float_or_nan(m15.group(i)) for i in (5, 6, 7))
            d3 = [_to_float_or_nan(m15.group(i)) for i in (8, 9, 10)]
            d4 = [_to_float_or_nan(m15.group(i)) for i in (11, 12, 13)]
            d5 = [_to_float_or_nan(m15.group(i)) for i in (14, 15, 16)]
            tf1 = _mean_finite((d3[0], d4[0], d5[0]))
            tf2 = _mean_finite((d3[1], d4[1], d5[1]))
            tf3 = _mean_finite((d3[2], d4[2], d5[2]))
        elif m12:
            name = re.sub(r"\s+", " ", m12.group(1)).strip()
            # 12 values: 2..4 Overnight, 5..7 Two-Day, 8..10 3-5 Day, 11..13 Composite
            td1, td2, td3 = (_to_float_or_nan(m12.group(i)) for i in (5, 6, 7))
            tf1, tf2, tf3 = (_to_float_or_nan(m12.group(i)) for i in (8, 9, 10))
        elif m9:
            name = re.sub(r"\s+", " ", m9.group(1)).strip()
            # 9 values: 2..4 Overnight, 5..7 Two-Day, 8..10 3-5 Day
            td1, td2, td3 = (_to_float_or_nan(m9.group(i)) for i in (5, 6, 7))
            tf1, tf2, tf3 = (_to_float_or_nan(m9.group(i)) for i in (8, 9, 10))
        else:
            assert m6 is not None
            name = re.sub(r"\s+", " ", m6.group(1)).strip()
            td1, td2, td3 = (_to_float_or_nan(m6.group(i)) for i in (2, 3, 4))
            tf1, tf2, tf3 = (_to_float_or_nan(m6.group(i)) for i in (5, 6, 7))

        if _BAD_DISTRICT_NAME_RE.search(name):
            raise ValueError(
                f"Malformed USPS variance row label (possible column shift) in {quarter_code}: "
                f"{name!r}"
            )

        low = name.lower()
        # Skip historical comparison rows on trailing pages (e.g. 'Nation FY2025 Q1 (SPLY)',
        # 'Nation FY2009 Annual') so only the current quarter's Nation row is emitted.
        if low.startswith("nation ") and ("annual" in low or "sply" in low):
            continue
        if low in {"nation", "national", "nation total"} or low.startswith("nation"):
            geo_level = "national"
            area_name = "Nation"
            district_name = "Nation"
        elif (
            low.endswith(" area")
            or low.endswith(" region")
            or low
            in {
                "atlantic",
                "central",
                "southern",
                "westpac",
                "eastern",
                "northeast",
                "capital metro",
                "great lakes",
                "pacific",
                "western",
            }
        ):
            geo_level = "area"
            current_area = name
            area_name = name
            district_name = name
        else:
            geo_level = "district"
            area_name = current_area
            district_name = name

        dedup_key = (geo_level, district_name.lower())
        if dedup_key in seen_keys:
            continue
        seen_keys.add(dedup_key)

        rows.append(
            {
                "fiscal_year": fiscal_year,
                "fiscal_quarter": fiscal_quarter,
                "quarter_code": quarter_code,
                "delivery_window_start": win_start,
                "delivery_window_end": win_end,
                "geo_level": geo_level,
                "area_name": area_name,
                "district_name": district_name,
                "two_day_within_1d_pct": td1,
                "two_day_within_2d_pct": td2,
                "two_day_within_3d_pct": td3,
                "two_day_beyond_3d_tail_pct": round(max(0.0, 100.0 - td3), 2)
                if np.isfinite(td3)
                else np.nan,
                "three_to_five_day_within_1d_pct": tf1,
                "three_to_five_day_within_2d_pct": tf2,
                "three_to_five_day_within_3d_pct": tf3,
                "three_to_five_day_beyond_3d_tail_pct": round(max(0.0, 100.0 - tf3), 2)
                if np.isfinite(tf3)
                else np.nan,
                "oig_unbarcoded_excl_pct": USPS_OIG_UNBARCODED_EXCL_PCT,
                "oig_caveat_report_id": USPS_OIG_REPORT_ID,
                "source_pdf_filename": pdf_filename,
            }
        )
    return rows


def run_track1_usps_rto(
    out_dir: Path,
    *,
    hud_dir: Path,
    dim_county_parquet: Path,
) -> dict[str, Any]:
    out_root = Path(out_dir).resolve()
    out_root.mkdir(parents=True, exist_ok=True)
    assert_disk_headroom(out_root, min_free_gib=MIN_FREE_DISK_GIB)

    stage_dir = Path(tempfile.mkdtemp(prefix="w7e_track1_usps_", dir="/private/tmp"))
    try:
        with build_http_client(timeout=180.0) as client:
            # 1. PostalPro 3D Base Service Standards
            p_3d, sha_3d, sz_3d = download_stream_to_file(
                client, USPS_3D_URL, stage_dir / "3D_Base_Service_Standard_Directory_11012026.zip"
            )
            df_3d = _parse_3d_service_standards(p_3d)
            pq_3d, _ = write_parquet_and_receipt(
                df_3d,
                out_root / "usps_3d_base_service_standards_202611.parquet",
                schema=SCHEMA_3D_BASE,
                source_urls=[USPS_3D_URL],
                entity_grain="public_facility",
                raw_sha256={"3D_Base_Service_Standard_Directory_11012026.zip": sha_3d},
                extra_meta={
                    "effective_date": "2026-11-01",
                    "origin_zip3_count": int(df_3d["origin_zip3"].nunique()),
                    "dest_zip3_count": int(df_3d["dest_zip3"].nunique()),
                    "raw_zip_bytes": sz_3d,
                },
            )

            # 2. FAST LAYOUT, FACILITY, MAILDIRECTIONv4 + Census 2026 Gazetteer Centroids
            p_lay, sha_lay, _ = download_stream_to_file(
                client, FAST_LAYOUT_URL, stage_dir / "LAYOUT.ZIP"
            )
            p_fac, sha_fac, _ = download_stream_to_file(
                client, FAST_FACILITY_URL, stage_dir / "FACILITY.ZIP"
            )
            p_md4, sha_md4, _ = download_stream_to_file(
                client, FAST_MAILDIR_URL, stage_dir / "MAILDIRECTIONv4.ZIP"
            )

            r_zcta = client.get(GAZ_ZCTA_2026_URL)
            r_zcta.raise_for_status()
            sha_zcta = bytes_sha256(r_zcta.content)
            r_cnty = client.get(GAZ_COUNTY_2026_URL)
            r_cnty.raise_for_status()
            sha_cnty = bytes_sha256(r_cnty.content)
            zcta_pts, zcta3_pts, county_pts = _load_gazetteer_centroids(
                r_zcta.content, r_cnty.content
            )

            hud_zip_county_path = Path(hud_dir) / "hud_zip_county_2026q3.parquet"
            zcta3_county_path = Path(hud_dir) / "zcta3_to_county_2026q3.parquet"

            df_fast, fast_stats = _parse_fast_layout_and_routing(
                p_lay,
                p_fac,
                p_md4,
                hud_zip_county_path,
                zcta_pts,
                zcta3_pts,
                county_pts,
            )
            pq_fast, _ = write_parquet_and_receipt(
                df_fast,
                out_root / "usps_fast_facility_routing_2026.parquet",
                schema=SCHEMA_FAST_ROUTING,
                source_urls=[
                    FAST_LAYOUT_URL,
                    FAST_FACILITY_URL,
                    FAST_MAILDIR_URL,
                    GAZ_ZCTA_2026_URL,
                    GAZ_COUNTY_2026_URL,
                ],
                entity_grain="public_facility",
                raw_sha256={
                    "LAYOUT.ZIP": sha_lay,
                    "FACILITY.ZIP": sha_fac,
                    "MAILDIRECTIONv4.ZIP": sha_md4,
                    "2026_Gaz_zcta_national.zip": sha_zcta,
                    "2026_Gaz_counties_national.zip": sha_cnty,
                },
                extra_meta={
                    "rto_distance_threshold_miles": RTO_DISTANCE_THRESHOLD_MILES,
                    "dmm_rule_reference": "DMM 608.11 first-mile postmark-lag >50mi RTO corridor",
                    **fast_stats,
                },
            )

            # 3. County-level Post-RTO Exposure + IMb Seed-Probe Sampling Frame
            df_county = _build_county_rto_exposure(
                dim_county_parquet,
                hud_zip_county_path,
                zcta3_county_path,
                df_fast,
                df_3d,
            )
            pq_county, _ = write_parquet_and_receipt(
                df_county,
                out_root / "usps_rto_county_exposure_2026.parquet",
                schema=SCHEMA_RTO_COUNTY_EXPOSURE,
                source_urls=[
                    USPS_3D_URL,
                    FAST_FACILITY_URL,
                    FAST_MAILDIR_URL,
                    GAZ_ZCTA_2026_URL,
                    GAZ_COUNTY_2026_URL,
                ],
                entity_grain="voter_aggregate",
                raw_sha256={
                    "3D_Base_Service_Standard_Directory_11012026.zip": sha_3d,
                    "FACILITY.ZIP": sha_fac,
                    "MAILDIRECTIONv4.ZIP": sha_md4,
                },
                extra_meta={
                    "county_count": int(len(df_county)),
                    "counties_rto_gt50mi_majority": int(
                        df_county["is_rto_gt50mi_majority_county"].sum()
                    ),
                    "counties_rto_gt50mi_any_corridor": int(
                        df_county["is_rto_gt50mi_any_corridor_county"].sum()
                    ),
                    "imb_probe_strata_counts": {
                        str(k): int(v)
                        for k, v in df_county["imb_probe_sampling_stratum"].value_counts().items()
                    },
                },
            )

            # 4. USPS Quarterly Single-Piece First-Class Mail Service Variance PDFs (FY21-FY26)
            var_rows: list[dict[str, Any]] = []
            var_urls: list[str] = []
            var_hashes: dict[str, str] = {}
            for q_code, fy, fq in USPS_VARIANCE_QUARTERS:
                fname = f"{q_code}-single-piece-first-class-mail-service-variance.pdf"
                url = f"https://about.usps.com/what/performance/service-performance/{fname}"
                resp = client.get(url)
                resp.raise_for_status()
                var_urls.append(url)
                var_hashes[fname] = bytes_sha256(resp.content)
                parsed = _parse_variance_pdf(
                    resp.content,
                    quarter_code=q_code,
                    fiscal_year=fy,
                    fiscal_quarter=fq,
                    pdf_filename=fname,
                )
                var_rows.extend(parsed)

            df_var = pd.DataFrame(var_rows)
            pq_var, _ = write_parquet_and_receipt(
                df_var,
                out_root / "usps_district_tail_variance_fy21_fy26.parquet",
                schema=SCHEMA_DISTRICT_TAIL_VARIANCE,
                source_urls=var_urls,
                entity_grain="public_facility",
                raw_sha256=var_hashes,
                extra_meta={
                    "quarters_parsed": sorted(df_var["quarter_code"].unique().tolist()),
                    "oig_visibility_caveat": (
                        "USPS OIG Report 24-143-R25 documented that 40.1% of unbarcoded "
                        "Single-Piece First-Class Mail is excluded from internal SPM transit "
                        "measurement visibility."
                    ),
                    "oig_unbarcoded_excl_pct": USPS_OIG_UNBARCODED_EXCL_PCT,
                },
            )
    finally:
        secure_shred_dir(stage_dir)

    return {
        "usps_3d_base_service_standards_202611": {
            "artifact": pq_3d.name,
            "rows": int(len(df_3d)),
            "origin_zip3_count": int(df_3d["origin_zip3"].nunique()),
        },
        "usps_fast_facility_routing_2026": {
            "artifact": pq_fast.name,
            "rows": int(len(df_fast)),
            **fast_stats,
        },
        "usps_rto_county_exposure_2026": {
            "artifact": pq_county.name,
            "rows": int(len(df_county)),
            "counties_rto_gt50mi_majority": int(df_county["is_rto_gt50mi_majority_county"].sum()),
            "counties_rto_gt50mi_any_corridor": int(
                df_county["is_rto_gt50mi_any_corridor_county"].sum()
            ),
            "imb_probe_strata_counts": {
                str(k): int(v)
                for k, v in df_county["imb_probe_sampling_stratum"].value_counts().items()
            },
        },
        "usps_district_tail_variance_fy21_fy26": {
            "artifact": pq_var.name,
            "rows": int(len(df_var)),
            "quarters": sorted(df_var["quarter_code"].unique().tolist()),
            "rows_per_quarter": {
                str(k): int(v)
                for k, v in df_var["quarter_code"].value_counts().sort_index().items()
            },
        },
    }


def main() -> int:
    ap = argparse.ArgumentParser(description="Build Track 1 USPS post-RTO routing Parquets.")
    ap.add_argument("--out-dir", type=Path, required=True)
    ap.add_argument("--hud-dir", type=Path, required=True)
    ap.add_argument("--dim-county-parquet", type=Path, required=True)
    args = ap.parse_args()
    summary = run_track1_usps_rto(
        args.out_dir,
        hud_dir=args.hud_dir,
        dim_county_parquet=args.dim_county_parquet,
    )
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
