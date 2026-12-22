"""Checkpointed Tier C USPS SPM ZCTA3 harvester with 10-ZCTA3 live probe, HUD & modernization join.

Reads USPS SPM constants/helpers read-only from ``companions.shocks_polls.polling_registry_30``
without modifying Tier A connectors. Runs a 10-ZCTA3 live probe checking ``low_volume_ind``
sparsity and ``returned_geo_level`` widening across 2024 and 2026 Election Mail vs. Single-Piece
First-Class Mail, then executes a checkpointed, bounded-concurrency (<= 8 workers, polite
retry/backoff) harvest joined against HUD 2026 Q3 ZIP-to-County weights and our 956 USPS
modernization facility records (Suspended POs, S&DCs, SCFs, MPFR/LPCs).
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, timedelta
from hashlib import sha256
import json
import os
from pathlib import Path
import random
import threading
import time
from typing import Any

import httpx
from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa

from companions.common import (
    MIN_FREE_DISK_GIB,
    assert_disk_headroom,
    assert_entity_grain_pii_clean,
    project_allowlist_columns,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import (
    DatasetSpec,
    RelationshipSpec,
    _sql_zero_rule,
    assert_odcs_arrow_parity,
    build_odcs_contract_from_parquet,
    write_odcs_contract,
)
from companions.shocks_polls.polling_registry_30 import (
    USPS_MAIL_CLASS_TO_PRODT,
    USPS_SPM_ENDPOINT,
    USPS_SPM_ZIP_LOOKUP_URL,
    pre_election_usps_weeks,
)
from eavs.download import DEFAULT_USER_AGENT
from eavs.io import apply_arrow_schema, file_sha256

MAX_ALLOWED_WORKERS: int = 8
DEFAULT_MAIL_CLASSES: tuple[str, ...] = ("election_mail", "single_piece_first_class")
PROBE_10_ZIP5S: tuple[str, ...] = (
    "27601",  # Raleigh / Wake NC (metro)
    "28202",  # Charlotte / Mecklenburg NC (metro + S&DC)
    "28701",  # Asheville / Western NC (mountain/rural corridor)
    "89501",  # Reno / Washoe NV (mail-panel anchor)
    "04401",  # Bangor / Penobscot ME (rural New England)
    "30303",  # Atlanta / Fulton GA (RPDC/modernization stress corridor)
    "19102",  # Philadelphia PA (urban VBM anchor)
    "33130",  # Miami-Dade FL (metro VBM anchor)
    "94102",  # San Francisco CA (universal mail metro)
    "59001",  # Billings / rural MT (low-density plains corridor)
)

USPS_SPM_ZCTA3_SCHEMA: pa.Schema = pa.schema(
    [
        pa.field("Year", pa.int64(), nullable=False),
        pa.field("week", pa.string(), nullable=False),
        pa.field("rptg_start_date", pa.string(), nullable=False),
        pa.field("rptg_end_date", pa.string(), nullable=False),
        pa.field("time_period", pa.string(), nullable=False),
        pa.field("zcta3", pa.string(), nullable=False),
        pa.field("mail_class", pa.string(), nullable=False),
        pa.field("prodt", pa.string(), nullable=False),
        pa.field("requested_area", pa.string(), nullable=False),
        pa.field("requested_district", pa.string(), nullable=False),
        pa.field("district_name", pa.string(), nullable=True),
        pa.field("returned_geo_level", pa.string(), nullable=False),
        pa.field("returned_geo_id", pa.string(), nullable=False),
        pa.field("geo_widened_flag", pa.bool_(), nullable=False),
        pa.field("on_time_pct", pa.float64(), nullable=True),
        pa.field("on_time_plus1_pct", pa.float64(), nullable=True),
        pa.field("avg_days_to_deliver", pa.float64(), nullable=True),
        pa.field("overall_moe_pct", pa.float64(), nullable=True),
        pa.field("low_volume_ind", pa.bool_(), nullable=True),
        pa.field("force_majeure", pa.bool_(), nullable=False),
        pa.field("primary_county_fips_2022", pa.string(), nullable=True),
        pa.field("primary_county_res_share", pa.float64(), nullable=True),
        pa.field("hud_county_count", pa.int64(), nullable=True),
        pa.field("hud_zip5_count", pa.int64(), nullable=True),
        pa.field("usps_mod_suspended_po_count", pa.int64(), nullable=False),
        pa.field("usps_mod_active_sdc_count", pa.int64(), nullable=False),
        pa.field("usps_mod_active_scf_count", pa.int64(), nullable=False),
        pa.field("usps_mod_mpfr_lpc_count", pa.int64(), nullable=False),
        pa.field("usps_mod_lpc_count", pa.int64(), nullable=False),
        pa.field("usps_mod_total_facilities", pa.int64(), nullable=False),
        pa.field("usps_mod_has_sdc_or_mpfr", pa.bool_(), nullable=False),
        pa.field("usps_mod_has_suspended_po", pa.bool_(), nullable=False),
        pa.field("usps_mod_risk_tier", pa.string(), nullable=False),
    ]
)

USPS_SPM_COUNTY_ROLLUP_SCHEMA: pa.Schema = pa.schema(
    [
        pa.field("Year", pa.int64(), nullable=True),
        pa.field("week", pa.string(), nullable=True),
        pa.field("rptg_start_date", pa.string(), nullable=True),
        pa.field("rptg_end_date", pa.string(), nullable=True),
        pa.field("county_fips_2022", pa.string(), nullable=True),
        pa.field("mail_class", pa.string(), nullable=True),
        pa.field("zcta3_count", pa.int64(), nullable=True),
        pa.field("native_zcta3_weight_share", pa.float64(), nullable=True),
        pa.field("low_volume_weight_share", pa.float64(), nullable=True),
        pa.field("weighted_on_time_pct", pa.float64(), nullable=True),
        pa.field("weighted_on_time_plus1_pct", pa.float64(), nullable=True),
        pa.field("weighted_avg_days_to_deliver", pa.float64(), nullable=True),
        pa.field("usps_mod_suspended_po_count", pa.int64(), nullable=True),
        pa.field("usps_mod_active_sdc_count", pa.int64(), nullable=True),
        pa.field("usps_mod_active_scf_count", pa.int64(), nullable=True),
        pa.field("usps_mod_mpfr_lpc_count", pa.int64(), nullable=True),
        pa.field("usps_mod_has_sdc_or_mpfr", pa.bool_(), nullable=True),
    ]
)

USPS_SPM_ZCTA3_SPEC = DatasetSpec(
    dataset_id="d4_usps_spm_zcta3",
    table_name="usps_spm_zcta3",
    tier="C",
    origin="publisher",
    entity_grain="voter_aggregate",
    primary_key=("Year", "week", "zcta3", "mail_class"),
    relationships=(
        RelationshipSpec(
            from_columns=("primary_county_fips_2022",),
            to_dataset="dim_county_2022",
            to_columns=("county_fips_2022",),
            relationship_type="foreignKey",
            description="Foreign key to dim_county_2022 via HUD 2026 Q3 primary county mapping.",
        ),
    ),
    caveats=(
        "USPS SPM returns native zip3 granularity for 2026 weekly windows and automatically widens "
        "2024 historical windows to USPS District granularity (returned_geo_level='district', "
        "geo_widened_flag=True).",
        "USPS SPM returns low_volume_ind=null on 2024 district-widened records and "
        "low_volume_ind=False on 2026 records; low-volume 2026 ZCTA3s surface via automatic "
        "district widening (geo_widened_flag=True). Election Mail scores reflect tagged Official "
        "Election Mail handling and are faster than stamped First-Class single-piece transit.",
    ),
    description=(
        "Checkpointed USPS Service Performance Measurement (SPM) ZCTA3 scores across 2024 and 2026 "
        "election windows enriched with HUD 2026 Q3 ZCTA3->County crosswalk and 956 USPS "
        "modernization facilities."
    ),
    physical_name="usps_spm_zcta3.parquet",
    tags=("usps", "spm", "zcta3", "mail_lifecycle", "modernization", "dream4"),
)

USPS_SPM_COUNTY_ROLLUP_SPEC = DatasetSpec(
    dataset_id="state_admin_usps_spm_county_rollup",
    table_name="usps_spm_county_rollup",
    tier="C",
    origin="rule",
    entity_grain="voter_aggregate",
    visibility="public",
    primary_key=("Year", "week", "mail_class", "county_fips_2022"),
    relationships=(
        RelationshipSpec(
            from_columns=("county_fips_2022",),
            to_dataset="dim_county_2022",
            to_columns=("county_fips_2022",),
            relationship_type="foreignKey",
            cardinality="many_to_one",
            description=(
                "Foreign key to single-PK dim_county_2022 via HUD 2026 Q3 COUNTY->ZIP rollup."
            ),
        ),
    ),
    concept_tags={
        "Year": "election-year",
        "county_fips_2022": "county-fips-2022",
    },
    quality=(
        _sql_zero_rule(
            "usps-spm-no-00xxx-pseudo-county",
            '"county_fips_2022" IS NULL OR "county_fips_2022" LIKE \'00%\'',
            "usps_spm_county_rollup county_fips_2022 must be non-null and never a HUD 00xxx "
            "Pacific/FAS pseudo-county.",
        ),
    ),
    caveats=(
        "County scores are weighted by true county residential address share P(zcta3 | county) "
        "from HUD 2026 Q3 COUNTY->ZIP crosswalk (tot_ratio fallback when res_ratio sums to 0); "
        "check native_zcta3_weight_share to distinguish native 2026 ZCTA3 coverage from 2024 "
        "district-widened coverage.",
        "low_volume_weight_share is null for 2024 historical rows where USPS SPM omits lowVolInd; "
        "use 1 - native_zcta3_weight_share to identify 2026 district-widened low-volume exposure.",
        "HUD 000xx Pacific/FAS pseudo-counties (00060/00064/00068/00070) outside Census "
        "dim_county_2022 are stripped deterministically so every county_fips_2022 resolves to "
        "dim_county_2022 with zero orphans.",
    ),
    description=(
        "HUD 2026 Q3 residential-weighted county-level USPS SPM Election Mail and Single-Piece "
        "First-Class performance rollup joined with county USPS modernization exposure."
    ),
    physical_name="usps_spm_county_rollup.parquet",
    tags=("usps", "spm", "county_rollup", "mail_lifecycle", "dream4"),
)


def election_window_usps_weeks(
    year: int,
    *,
    num_pre_weeks: int = 3,
    include_election_week: bool = True,
) -> list[tuple[str, str]]:
    """Return USPS Saturday-Friday weeks spanning pre-election run-up and Election Day week."""
    pre = pre_election_usps_weeks(year, num_weeks=num_pre_weeks)
    if not include_election_week:
        return pre
    last_end = date.fromisoformat(pre[-1][1])
    ew_start = last_end + timedelta(days=1)
    ew_end = ew_start + timedelta(days=6)
    return [*pre, (ew_start.isoformat(), ew_end.isoformat())]


def _week_label(start_iso: str) -> tuple[int, str]:
    dt = date.fromisoformat(start_iso)
    iso_yr, iso_wk, _ = dt.isocalendar()
    return dt.year, f"{iso_yr}-W{iso_wk:02d}"


def _opt_float(val: object) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        out = float(str(val).strip())
    except ValueError:
        return None
    return None if pd.isna(out) else out


def _detect_pct_multiplier(score: object, score_plus1: object) -> float:
    vals = [v for v in (_opt_float(score), _opt_float(score_plus1)) if v is not None]
    if any(v > 1.0 for v in vals):
        return 1.0
    return 100.0


def parse_usps_spm_response_item(
    body: Any,
    *,
    requested_zcta3: str,
    requested_area: str,
    requested_dist: str,
    fallback_dist_name: str | None,
    mail_class: str,
    prodt: str,
    start_iso: str,
    end_iso: str,
    time_period: str = "Weekly",
) -> dict[str, Any] | None:
    """Parse one USPS SPM JSON response payload, explicitly detecting geo widening."""
    items = body if isinstance(body, list) else ([body] if isinstance(body, dict) else [])
    if not items:
        return None
    chosen = next(
        (it for it in items if isinstance(it, Mapping) and not bool(it.get("forceMajeure"))),
        items[0],
    )
    if not isinstance(chosen, Mapping):
        return None

    key_obj = chosen.get("officialScoresToDateKey")
    key_map = key_obj if isinstance(key_obj, Mapping) else {}

    def _valid(v: object) -> str | None:
        if v is None:
            return None
        s = str(v).strip()
        return None if (not s or s == "-1") else s

    ret_z5 = _valid(key_map.get("destnZip5"))
    ret_z3 = _valid(key_map.get("destnZip3"))
    ret_dist = _valid(key_map.get("destnDist"))
    ret_area = _valid(key_map.get("destnArea"))

    if ret_z5:
        ret_level, ret_id = "zip5", ret_z5.zfill(5)
    elif ret_z3:
        ret_level, ret_id = "zip3", ret_z3.zfill(3)
    elif ret_dist:
        ret_level, ret_id = "district", ret_dist
    elif ret_area:
        ret_level, ret_id = "area", ret_area
    else:
        ret_level, ret_id = "nation", "US"

    req_z3 = str(requested_zcta3).strip().zfill(3)
    widened = not (ret_level == "zip3" and ret_id == req_z3)

    yr_val, wk_label = _week_label(start_iso)
    mult = _detect_pct_multiplier(chosen.get("score"), chosen.get("scorePlus1"))
    score = _opt_float(chosen.get("score"))
    score_p1 = _opt_float(chosen.get("scorePlus1"))
    moe = _opt_float(chosen.get("overallMoe"))
    avg_days = _opt_float(chosen.get("avgDaysToDelr"))
    if avg_days is not None and (avg_days < 0 or avg_days > 365.0):
        avg_days = None

    dist_name = _valid(chosen.get("destnDistName")) or _valid(fallback_dist_name)
    low_vol_raw = chosen.get("lowVolInd")
    low_vol = bool(low_vol_raw) if low_vol_raw is not None else None

    return {
        "Year": yr_val,
        "week": wk_label,
        "rptg_start_date": _valid(key_map.get("rptgStartDate")) or start_iso,
        "rptg_end_date": _valid(key_map.get("rptgEndDate")) or end_iso,
        "time_period": time_period,
        "zcta3": req_z3,
        "mail_class": mail_class,
        "prodt": prodt,
        "requested_area": str(requested_area).strip(),
        "requested_district": str(requested_dist).strip(),
        "district_name": dist_name,
        "returned_geo_level": ret_level,
        "returned_geo_id": ret_id,
        "geo_widened_flag": bool(widened),
        "on_time_pct": round(score * mult, 6) if score is not None else None,
        "on_time_plus1_pct": round(score_p1 * mult, 6) if score_p1 is not None else None,
        "avg_days_to_deliver": round(avg_days, 6) if avg_days is not None else None,
        "overall_moe_pct": round(moe * mult, 6) if moe is not None else None,
        "low_volume_ind": low_vol,
        "force_majeure": bool(chosen.get("forceMajeure", False)),
    }


def _request_with_backoff(
    client: httpx.Client,
    method: str,
    url: str,
    *,
    json_payload: Mapping[str, Any] | None = None,
    max_retries: int = 4,
    timeout: float = 20.0,
) -> httpx.Response:
    """Execute HTTP GET/POST with polite exponential backoff on 429/5xx/transport errors."""
    last_exc: Exception | None = None
    for attempt in range(max_retries):
        try:
            if method == "GET":
                resp = client.get(url, timeout=timeout)
            else:
                resp = client.post(url, json=json_payload, timeout=timeout)
            if resp.status_code in {429, 500, 502, 503, 504}:
                wait_s = min(12.0, (0.5 * (2**attempt)) + random.uniform(0.05, 0.3))
                time.sleep(wait_s)
                continue
            resp.raise_for_status()
            return resp
        except (httpx.HTTPError, httpx.TimeoutException) as exc:
            last_exc = exc
            if attempt + 1 < max_retries:
                wait_s = min(12.0, (0.5 * (2**attempt)) + random.uniform(0.05, 0.3))
                time.sleep(wait_s)
    assert last_exc is not None
    raise last_exc


def run_ten_zcta3_probe(
    *,
    probe_zip5s: Sequence[str] = PROBE_10_ZIP5S,
    years: Sequence[int] = (2024, 2026),
    mail_classes: Sequence[str] = DEFAULT_MAIL_CLASSES,
    endpoint: str = USPS_SPM_ENDPOINT,
    zip_lookup_url: str = USPS_SPM_ZIP_LOOKUP_URL,
    transport: httpx.BaseTransport | None = None,
) -> dict[str, Any]:
    """Run 10-ZCTA3 live probe measuring low_volume_ind sparsity and geo_widened_flag behavior."""
    headers = {
        "User-Agent": DEFAULT_USER_AGENT,
        "Content-Type": "application/json",
        "Accept": "application/json",
    }
    geo_map: dict[str, dict[str, str]] = {}
    probe_rows: list[dict[str, Any]] = []
    summary_by_yr_class: dict[str, dict[str, Any]] = {}

    with httpx.Client(headers=headers, timeout=20.0, transport=transport) as client:
        for z5 in probe_zip5s:
            z5_clean = str(z5).strip().zfill(5)
            resp = _request_with_backoff(client, "GET", f"{zip_lookup_url.rstrip('/')}/{z5_clean}")
            data = resp.json()
            geo_map[z5_clean[:3]] = {
                "area": str(data["area"]),
                "dist": str(data["dist"]),
                "distName": str(data.get("distName") or ""),
                "sample_zip5": z5_clean,
            }

        for yr in years:
            # Test peak pre-election week (last week ending before Election Day)
            start_iso, end_iso = pre_election_usps_weeks(yr, num_weeks=4)[-1]
            for mc in mail_classes:
                prodt = USPS_MAIL_CLASS_TO_PRODT[mc]
                native_z3 = widened = low_vol = missing = 0
                for z3, info in geo_map.items():
                    payload = {
                        "timePer": "Weekly",
                        "orgnArea": "-1",
                        "orgnDist": "-1",
                        "orgnZip3": "-1",
                        "orgnZip5": "-1",
                        "destnArea": info["area"],
                        "destnDist": info["dist"],
                        "destnZip3": z3,
                        "destnZip5": "-1",
                        "prodt": prodt,
                        "rptgStartDate": start_iso,
                        "rptgEndDate": end_iso,
                    }
                    resp = _request_with_backoff(client, "POST", endpoint, json_payload=payload)
                    parsed = parse_usps_spm_response_item(
                        resp.json(),
                        requested_zcta3=z3,
                        requested_area=info["area"],
                        requested_dist=info["dist"],
                        fallback_dist_name=info["distName"],
                        mail_class=mc,
                        prodt=prodt,
                        start_iso=start_iso,
                        end_iso=end_iso,
                    )
                    if parsed is None:
                        missing += 1
                        continue
                    probe_rows.append(parsed)
                    if parsed["geo_widened_flag"]:
                        widened += 1
                    else:
                        native_z3 += 1
                    if parsed["low_volume_ind"] is True:
                        low_vol += 1
                key = f"{yr}_{mc}"
                summary_by_yr_class[key] = {
                    "year": yr,
                    "mail_class": mc,
                    "window": [start_iso, end_iso],
                    "probed_zcta3": len(geo_map),
                    "native_zcta3_count": native_z3,
                    "widened_count": widened,
                    "low_volume_count": low_vol,
                    "missing_count": missing,
                }

    return {
        "probe_zcta3s": sorted(geo_map.keys()),
        "summary": summary_by_yr_class,
        "sample_rows": probe_rows[:20],
    }


def build_hud_zcta3_summaries(hud_df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Aggregate HUD 2026 Q3 ZIP->County crosswalk to ZCTA3 primary county and county weights."""
    work = hud_df.copy()
    work["zip"] = work["zip"].astype(str).str.strip().str.zfill(5)
    work["zcta3"] = work["zip"].str[:3]
    work["county_fips_2022"] = work["county_fips_2022"].astype(str).str.strip().str.zfill(5)
    # Exclude HUD Pacific/FAS 000xx pseudo-county codes outside Census dim_county_2022.
    work = work[~work["county_fips_2022"].str.startswith("00")].copy()
    work["res_ratio"] = pd.to_numeric(work["res_ratio"], errors="coerce").fillna(0.0)

    # Aggregate ZCTA3 -> county weights by summing ZIP residential ratios per county and normalizing
    z3_cty = (
        work.groupby(["zcta3", "county_fips_2022"], as_index=False)["res_ratio"]
        .sum()
        .rename(columns={"res_ratio": "zcta3_county_weight_raw"})
    )
    z3_tot = (
        z3_cty.groupby("zcta3", as_index=False)["zcta3_county_weight_raw"]
        .sum()
        .rename(columns={"zcta3_county_weight_raw": "z3_weight_sum"})
    )
    z3_cty = z3_cty.merge(z3_tot, on="zcta3", how="left")
    z3_cty["zcta3_county_share"] = np.where(
        z3_cty["z3_weight_sum"] > 0,
        z3_cty["zcta3_county_weight_raw"] / z3_cty["z3_weight_sum"],
        0.0,
    )

    zip_cnt = (
        work.groupby("zcta3", as_index=False)["zip"]
        .nunique()
        .rename(columns={"zip": "hud_zip5_count"})
    )
    cty_cnt = (
        z3_cty.groupby("zcta3", as_index=False)["county_fips_2022"]
        .nunique()
        .rename(columns={"county_fips_2022": "hud_county_count"})
    )
    primary = (
        z3_cty.sort_values(
            ["zcta3", "zcta3_county_share", "county_fips_2022"],
            ascending=[True, False, True],
            kind="mergesort",
        )
        .drop_duplicates(subset=["zcta3"], keep="first")
        .rename(
            columns={
                "county_fips_2022": "primary_county_fips_2022",
                "zcta3_county_share": "primary_county_res_share",
            }
        )[["zcta3", "primary_county_fips_2022", "primary_county_res_share"]]
    )
    primary = primary.merge(cty_cnt, on="zcta3", how="left").merge(zip_cnt, on="zcta3", how="left")
    primary["primary_county_res_share"] = primary["primary_county_res_share"].round(6)
    return primary, z3_cty[
        ["zcta3", "county_fips_2022", "zcta3_county_weight_raw", "zcta3_county_share"]
    ]


def summarize_usps_modernization(
    mod_df: pd.DataFrame,
    *,
    group_col: str = "zcta3",
) -> pd.DataFrame:
    """Summarize our 956 USPS modernization facility rows by ZCTA3 or county_fips_2022."""
    work = mod_df.copy()
    if group_col == "zcta3":
        work[group_col] = work[group_col].astype(str).str.strip().str.zfill(3)
        work = work[work[group_col].str.match(r"^\d{3}$", na=False)]
    else:
        work[group_col] = work[group_col].astype(str).str.strip().str.zfill(5)
        work = work[work[group_col].str.match(r"^\d{5}$", na=False)]

    ftype = work["facility_type"].astype(str).str.strip()
    status = work["status"].astype(str).str.strip()

    work["is_suspended_po"] = (ftype == "Post Office") & (status == "Suspended")
    work["is_active_sdc"] = ftype == "S&DC"
    work["is_active_scf"] = ftype == "SCF_PDC"
    work["is_mpfr_lpc"] = ftype == "MPFR_LPC"
    work["is_lpc"] = ftype == "LPC"

    agg = work.groupby(group_col, as_index=False).agg(
        usps_mod_suspended_po_count=("is_suspended_po", "sum"),
        usps_mod_active_sdc_count=("is_active_sdc", "sum"),
        usps_mod_active_scf_count=("is_active_scf", "sum"),
        usps_mod_mpfr_lpc_count=("is_mpfr_lpc", "sum"),
        usps_mod_lpc_count=("is_lpc", "sum"),
        usps_mod_total_facilities=("facility_id", "count"),
    )
    agg["usps_mod_has_sdc_or_mpfr"] = (
        (agg["usps_mod_active_sdc_count"] > 0)
        | (agg["usps_mod_mpfr_lpc_count"] > 0)
        | (agg["usps_mod_lpc_count"] > 0)
    )
    agg["usps_mod_has_suspended_po"] = agg["usps_mod_suspended_po_count"] > 0
    return agg


def _assign_modernization_risk_tier(df: pd.DataFrame) -> pd.Series:
    tiers: list[str] = []
    for has_sm, has_po, scf_n in zip(
        df["usps_mod_has_sdc_or_mpfr"].tolist(),
        df["usps_mod_has_suspended_po"].tolist(),
        df["usps_mod_active_scf_count"].tolist(),
        strict=True,
    ):
        if has_sm:
            tiers.append("high_sdc_mpfr")
        elif has_po:
            tiers.append("elevated_suspended_po")
        elif int(scf_n or 0) > 0:
            tiers.append("baseline_scf_only")
        else:
            tiers.append("no_modernization_facility")
    return pd.Series(tiers, index=df.index, dtype=pd.ArrowDtype(pa.string()))


def build_hud_county_to_zcta3_weights(hud_county_zip_df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate HUD 2026 Q3 COUNTY->ZIP crosswalk to true P(zcta3 | county) address shares."""
    work = hud_county_zip_df.copy()
    fips_col = "geoid" if "geoid" in work.columns else "county_fips_2022"
    zip_col = "zip5" if "zip5" in work.columns else "zip"
    work["county_fips_2022"] = work[fips_col].astype(str).str.strip().str.zfill(5)
    # Exclude HUD Pacific/FAS 000xx pseudo-county codes (e.g. 00060/00064/00068/00070)
    # outside Census dim_county_2022.
    work = work[~work["county_fips_2022"].str.startswith("00")].copy()
    if "zcta3" in work.columns:
        work["zcta3"] = work["zcta3"].astype(str).str.strip().str.zfill(3)
    else:
        work["zcta3"] = work[zip_col].astype(str).str.strip().str.zfill(5).str[:3]
    work["res_ratio"] = pd.to_numeric(work["res_ratio"], errors="coerce").fillna(0.0)
    work["tot_ratio"] = (
        pd.to_numeric(work["tot_ratio"], errors="coerce").fillna(0.0)
        if "tot_ratio" in work.columns
        else work["res_ratio"]
    )

    agg = work.groupby(["county_fips_2022", "zcta3"], as_index=False).agg(
        res_share=("res_ratio", "sum"),
        tot_share=("tot_ratio", "sum"),
    )
    cty_res_sum = (
        agg.groupby("county_fips_2022", as_index=False)["res_share"]
        .sum()
        .rename(columns={"res_share": "cty_res_sum"})
    )
    agg = agg.merge(cty_res_sum, on="county_fips_2022", how="left")
    # Use residential address share P(zcta3 | county); fall back to tot_ratio for non-res counties
    agg["county_zcta3_weight"] = np.where(
        agg["cty_res_sum"] > 0, agg["res_share"], agg["tot_share"]
    )
    return agg[["zcta3", "county_fips_2022", "county_zcta3_weight"]]


def enrich_spm_with_hud_and_modernization(
    spm_df: pd.DataFrame,
    hud_df: pd.DataFrame,
    mod_df: pd.DataFrame,
    *,
    hud_county_zip_df: pd.DataFrame | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Join raw USPS SPM ZCTA3 rows with HUD 2026 Q3 crosswalks and USPS modernization rows."""
    hud_primary, z3_cty_fallback = build_hud_zcta3_summaries(hud_df)
    if hud_county_zip_df is not None and not hud_county_zip_df.empty:
        cty_weights = build_hud_county_to_zcta3_weights(hud_county_zip_df)
    else:
        cty_weights = z3_cty_fallback.rename(
            columns={"zcta3_county_weight_raw": "county_zcta3_weight"}
        )[["zcta3", "county_fips_2022", "county_zcta3_weight"]]
    mod_z3 = summarize_usps_modernization(mod_df, group_col="zcta3")
    mod_cty = summarize_usps_modernization(mod_df, group_col="county_fips_2022")

    enriched = spm_df.merge(hud_primary, on="zcta3", how="left").merge(
        mod_z3, on="zcta3", how="left"
    )
    for int_col in (
        "usps_mod_suspended_po_count",
        "usps_mod_active_sdc_count",
        "usps_mod_active_scf_count",
        "usps_mod_mpfr_lpc_count",
        "usps_mod_lpc_count",
        "usps_mod_total_facilities",
    ):
        enriched[int_col] = enriched[int_col].fillna(0).astype("int64")
    enriched["usps_mod_has_sdc_or_mpfr"] = (
        enriched["usps_mod_has_sdc_or_mpfr"].astype("boolean").fillna(False).astype(bool)
    )
    enriched["usps_mod_has_suspended_po"] = (
        enriched["usps_mod_has_suspended_po"].astype("boolean").fillna(False).astype(bool)
    )
    enriched["usps_mod_risk_tier"] = _assign_modernization_risk_tier(enriched)

    enriched = (
        enriched.sort_values(
            ["Year", "week", "zcta3", "mail_class"],
            kind="mergesort",
            na_position="last",
        )
        .drop_duplicates(subset=["Year", "week", "zcta3", "mail_class"], keep="first")
        .reset_index(drop=True)
    )
    enriched = project_allowlist_columns(
        enriched, [f.name for f in USPS_SPM_ZCTA3_SCHEMA], strict=True
    )
    enriched = apply_arrow_schema(enriched, USPS_SPM_ZCTA3_SCHEMA)

    # Build HUD P(zcta3 | county)-weighted county rollup
    joined = enriched[
        [
            "Year",
            "week",
            "rptg_start_date",
            "rptg_end_date",
            "zcta3",
            "mail_class",
            "geo_widened_flag",
            "low_volume_ind",
            "on_time_pct",
            "on_time_plus1_pct",
            "avg_days_to_deliver",
        ]
    ].merge(cty_weights, on="zcta3", how="inner")

    county_rows: list[dict[str, Any]] = []
    grp_cols = [
        "Year",
        "week",
        "rptg_start_date",
        "rptg_end_date",
        "county_fips_2022",
        "mail_class",
    ]
    for keys, g in joined.groupby(grp_cols, sort=True):
        w = g["county_zcta3_weight"].to_numpy(dtype=float)
        w_sum = float(w.sum())
        if w_sum <= 0:
            w = np.ones(len(g), dtype=float)
            w_sum = float(len(g))

        def _wavg(col: str) -> float | None:
            vals = pd.to_numeric(g[col], errors="coerce").to_numpy(dtype=float)
            mask = ~np.isnan(vals)
            if not mask.any() or w[mask].sum() <= 0:
                return None
            return round(float(np.average(vals[mask], weights=w[mask])), 6)

        native_mask = (~g["geo_widened_flag"].fillna(True).to_numpy(dtype=bool)).astype(float)
        lv_series = g["low_volume_ind"]
        if lv_series.notna().any():
            lv_mask = lv_series.notna().to_numpy(dtype=bool)
            lv_vals = lv_series[lv_mask].astype(float).to_numpy()
            lv_share = (
                round(float(np.average(lv_vals, weights=w[lv_mask])), 6)
                if w[lv_mask].sum() > 0
                else None
            )
        else:
            lv_share = None

        yr_k, wk_k, rs_k, re_k, cfips_k, mc_k = keys
        county_rows.append(
            {
                "Year": int(yr_k),
                "week": str(wk_k),
                "rptg_start_date": str(rs_k),
                "rptg_end_date": str(re_k),
                "county_fips_2022": str(cfips_k),
                "mail_class": str(mc_k),
                "zcta3_count": int(g["zcta3"].nunique()),
                "native_zcta3_weight_share": round(float(np.average(native_mask, weights=w)), 6),
                "low_volume_weight_share": lv_share,
                "weighted_on_time_pct": _wavg("on_time_pct"),
                "weighted_on_time_plus1_pct": _wavg("on_time_plus1_pct"),
                "weighted_avg_days_to_deliver": _wavg("avg_days_to_deliver"),
            }
        )

    cty_df = pd.DataFrame(county_rows)
    if not cty_df.empty:
        cty_df = cty_df.merge(
            mod_cty[
                [
                    "county_fips_2022",
                    "usps_mod_suspended_po_count",
                    "usps_mod_active_sdc_count",
                    "usps_mod_active_scf_count",
                    "usps_mod_mpfr_lpc_count",
                    "usps_mod_has_sdc_or_mpfr",
                ]
            ],
            on="county_fips_2022",
            how="left",
        )
        for ic in (
            "usps_mod_suspended_po_count",
            "usps_mod_active_sdc_count",
            "usps_mod_active_scf_count",
            "usps_mod_mpfr_lpc_count",
        ):
            cty_df[ic] = cty_df[ic].fillna(0).astype("int64")
        cty_df["usps_mod_has_sdc_or_mpfr"] = (
            cty_df["usps_mod_has_sdc_or_mpfr"].astype("boolean").fillna(False).astype(bool)
        )
    else:
        cty_df = pd.DataFrame(columns=[f.name for f in USPS_SPM_COUNTY_ROLLUP_SCHEMA])
    cty_df = project_allowlist_columns(
        cty_df, [f.name for f in USPS_SPM_COUNTY_ROLLUP_SCHEMA], strict=True
    )
    cty_df = apply_arrow_schema(cty_df, USPS_SPM_COUNTY_ROLLUP_SCHEMA)
    return enriched, cty_df


def _resolve_all_zcta3_area_dist(
    hud_df: pd.DataFrame,
    cache_path: Path,
    *,
    zip_lookup_url: str = USPS_SPM_ZIP_LOOKUP_URL,
    max_workers: int = MAX_ALLOWED_WORKERS,
) -> dict[str, dict[str, str]]:
    """Resolve authoritative USPS SPM (area, dist, distName) for every HUD ZCTA3 with caching."""
    cached: dict[str, dict[str, str]] = {}
    if cache_path.is_file():
        cached = json.loads(cache_path.read_text(encoding="utf-8"))

    work = hud_df.copy()
    work["zip"] = work["zip"].astype(str).str.strip().str.zfill(5)
    work["zcta3"] = work["zip"].str[:3]
    work["res_ratio"] = pd.to_numeric(work["res_ratio"], errors="coerce").fillna(0.0)
    work = work.sort_values(["zcta3", "res_ratio"], ascending=[True, False], kind="mergesort")

    candidates_by_z3: dict[str, list[str]] = {}
    for z3, grp in work.groupby("zcta3", sort=True):
        if z3 not in cached:
            candidates_by_z3[str(z3)] = grp["zip"].drop_duplicates().head(5).tolist()

    if not candidates_by_z3:
        return cached

    logger.info(
        f"Resolving USPS SPM area/district for {len(candidates_by_z3)} uncached ZCTA3s "
        f"(workers={min(max_workers, MAX_ALLOWED_WORKERS)})..."
    )
    lock = threading.Lock()
    headers = {"User-Agent": DEFAULT_USER_AGENT, "Accept": "application/json"}

    def _lookup_one(z3: str, zip5s: list[str]) -> tuple[str, dict[str, str] | None]:
        with httpx.Client(headers=headers, timeout=15.0) as client:
            for z5 in zip5s:
                try:
                    resp = _request_with_backoff(
                        client, "GET", f"{zip_lookup_url.rstrip('/')}/{z5}", max_retries=3
                    )
                    data = resp.json()
                    if isinstance(data, Mapping) and data.get("area") and data.get("dist"):
                        return z3, {
                            "area": str(data["area"]),
                            "dist": str(data["dist"]),
                            "distName": str(data.get("distName") or ""),
                            "sample_zip5": z5,
                        }
                except Exception:
                    continue
        return z3, None

    eff_workers = max(1, min(int(max_workers), MAX_ALLOWED_WORKERS))
    with ThreadPoolExecutor(max_workers=eff_workers) as pool:
        futs = [pool.submit(_lookup_one, z3, z5s) for z3, z5s in candidates_by_z3.items()]
        done = 0
        for fut in as_completed(futs):
            z3, info = fut.result()
            if info is not None:
                with lock:
                    cached[z3] = info
            done += 1
            if done % 200 == 0 or done == len(futs):
                cache_path.parent.mkdir(parents=True, exist_ok=True)
                cache_path.write_text(
                    json.dumps(cached, indent=2, sort_keys=True), encoding="utf-8"
                )
                logger.info(f"Resolved {done}/{len(futs)} ZCTA3 area/district mappings...")

    return cached


def _load_checkpoint_jsonl(path: Path) -> dict[str, dict[str, Any]]:
    records: dict[str, dict[str, Any]] = {}
    if not path.is_file():
        return records
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            obj = json.loads(line)
            ck = str(obj["checkpoint_key"])
            records[ck] = obj
        except (ValueError, KeyError):
            continue
    return records


def run_harvest_usps_spm_zcta3(
    *,
    hud_parquet: Path,
    hud_county_zip_parquet: Path | None = None,
    modernization_parquet: Path,
    out_dir: Path,
    years: Sequence[int] = (2024, 2026),
    mail_classes: Sequence[str] = DEFAULT_MAIL_CLASSES,
    max_workers: int = MAX_ALLOWED_WORKERS,
    probe_only: bool = False,
    from_checkpoints_only: bool = False,
    force_2024_zcta3: bool = False,
    endpoint: str = USPS_SPM_ENDPOINT,
    zip_lookup_url: str = USPS_SPM_ZIP_LOOKUP_URL,
) -> dict[str, Any]:
    """Run 10-ZCTA3 probe and checkpointed bounded-concurrency USPS SPM ZCTA3 harvest."""
    out_root = Path(out_dir).resolve()
    out_root.mkdir(parents=True, exist_ok=True)
    assert_disk_headroom(out_root, min_free_gib=MIN_FREE_DISK_GIB)

    eff_workers = max(1, min(int(max_workers), MAX_ALLOWED_WORKERS))
    if max_workers > MAX_ALLOWED_WORKERS:
        logger.warning(
            f"Clamping max_workers={max_workers} to guardrail cap {MAX_ALLOWED_WORKERS}."
        )

    probe_path = out_root / "usps_spm_10_zcta3_probe.json"
    if from_checkpoints_only and probe_path.is_file():
        probe_report = json.loads(probe_path.read_text(encoding="utf-8"))
    else:
        logger.info("Running 10-ZCTA3 live probe against USPS SPM API...")
        probe_report = run_ten_zcta3_probe(
            years=years,
            mail_classes=mail_classes,
            endpoint=endpoint,
            zip_lookup_url=zip_lookup_url,
        )
        probe_path.write_text(
            json.dumps(probe_report, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
        logger.info(f"10-ZCTA3 probe written to {probe_path.name}: {probe_report['summary']}")
        if probe_only:
            return {"probe_report": probe_report}

    hud_df = pd.read_parquet(hud_parquet)
    hud_cz_df = (
        pd.read_parquet(hud_county_zip_parquet)
        if hud_county_zip_parquet is not None and hud_county_zip_parquet.is_file()
        else None
    )
    mod_df = pd.read_parquet(modernization_parquet)
    ckpt_dir = out_root / ".spm_checkpoints"
    ckpt_dir.mkdir(parents=True, exist_ok=True)

    # Step 2: Resolve authoritative area/dist for all HUD ZCTA3s
    z3_geo_map = _resolve_all_zcta3_area_dist(
        hud_df,
        ckpt_dir / "usps_zcta3_area_dist_cache.json",
        zip_lookup_url=zip_lookup_url,
        max_workers=eff_workers,
    )
    logger.info(f"Loaded {len(z3_geo_map)} USPS ZCTA3 area/district mappings.")

    # Step 3: Build checkpointed task list
    # For years where the 10-ZCTA3 probe showed 100% widening to district (e.g., 2024), query once
    # per unique (area, dist) and project honestly to member ZCTA3s with geo_widened_flag=True.
    z3s_by_area_dist: dict[tuple[str, str], list[str]] = {}
    dist_names: dict[tuple[str, str], str] = {}
    for z3, info in sorted(z3_geo_map.items()):
        ad = (info["area"], info["dist"])
        z3s_by_area_dist.setdefault(ad, []).append(z3)
        if info.get("distName"):
            dist_names[ad] = info["distName"]

    ckpt_jsonl = ckpt_dir / "usps_spm_harvest.jsonl"
    completed = _load_checkpoint_jsonl(ckpt_jsonl)
    tasks: list[dict[str, Any]] = []

    for yr in years:
        probe_native = sum(
            probe_report["summary"].get(f"{yr}_{mc}", {}).get("native_zcta3_count", 0)
            for mc in mail_classes
        )
        district_mode = (probe_native == 0) and not force_2024_zcta3
        windows = election_window_usps_weeks(yr, num_pre_weeks=3, include_election_week=True)
        for start_iso, end_iso in windows:
            for mc in mail_classes:
                prodt = USPS_MAIL_CLASS_TO_PRODT[mc]
                if district_mode:
                    for (area, dist), member_z3s in sorted(z3s_by_area_dist.items()):
                        ck = f"{yr}|{start_iso}|{mc}|DIST|{area}|{dist}"
                        if ck not in completed:
                            tasks.append(
                                {
                                    "checkpoint_key": ck,
                                    "mode": "district",
                                    "year": yr,
                                    "start_iso": start_iso,
                                    "end_iso": end_iso,
                                    "mail_class": mc,
                                    "prodt": prodt,
                                    "area": area,
                                    "dist": dist,
                                    "dist_name": dist_names.get((area, dist), ""),
                                    "zcta3": "-1",
                                    "member_z3s": member_z3s,
                                }
                            )
                else:
                    for z3, info in sorted(z3_geo_map.items()):
                        ck = f"{yr}|{start_iso}|{mc}|Z3|{z3}"
                        if ck not in completed:
                            tasks.append(
                                {
                                    "checkpoint_key": ck,
                                    "mode": "zip3",
                                    "year": yr,
                                    "start_iso": start_iso,
                                    "end_iso": end_iso,
                                    "mail_class": mc,
                                    "prodt": prodt,
                                    "area": info["area"],
                                    "dist": info["dist"],
                                    "dist_name": info.get("distName", ""),
                                    "zcta3": z3,
                                    "member_z3s": [z3],
                                }
                            )

    logger.info(
        f"USPS SPM harvest queue: {len(tasks):,} remaining requests "
        f"({len(completed):,} already checkpointed), workers={eff_workers}."
    )

    headers = {
        "User-Agent": DEFAULT_USER_AGENT,
        "Content-Type": "application/json",
        "Accept": "application/json",
    }
    write_lock = threading.Lock()
    tls = threading.local()

    def _get_client() -> httpx.Client:
        cli = getattr(tls, "client", None)
        if cli is None:
            cli = httpx.Client(headers=headers, timeout=20.0)
            tls.client = cli
        return cli

    def _fetch_task(task: dict[str, Any]) -> dict[str, Any]:
        payload = {
            "timePer": "Weekly",
            "orgnArea": "-1",
            "orgnDist": "-1",
            "orgnZip3": "-1",
            "orgnZip5": "-1",
            "destnArea": task["area"],
            "destnDist": task["dist"],
            "destnZip3": task["zcta3"],
            "destnZip5": "-1",
            "prodt": task["prodt"],
            "rptgStartDate": task["start_iso"],
            "rptgEndDate": task["end_iso"],
        }
        try:
            resp = _request_with_backoff(_get_client(), "POST", endpoint, json_payload=payload)
            body = resp.json()
            sample_z3 = task["member_z3s"][0] if task["mode"] == "district" else task["zcta3"]
            parsed = parse_usps_spm_response_item(
                body,
                requested_zcta3=sample_z3,
                requested_area=task["area"],
                requested_dist=task["dist"],
                fallback_dist_name=task["dist_name"],
                mail_class=task["mail_class"],
                prodt=task["prodt"],
                start_iso=task["start_iso"],
                end_iso=task["end_iso"],
            )
            return {
                "checkpoint_key": task["checkpoint_key"],
                "mode": task["mode"],
                "member_z3s": task["member_z3s"],
                "row": parsed,
                "error": None,
            }
        except Exception as exc:
            return {
                "checkpoint_key": task["checkpoint_key"],
                "mode": task["mode"],
                "member_z3s": task["member_z3s"],
                "row": None,
                "error": f"{type(exc).__name__}: {exc}",
            }

    errors = 0
    if tasks:
        with ckpt_jsonl.open("a", encoding="utf-8") as ckpt_fh:
            with ThreadPoolExecutor(max_workers=eff_workers) as pool:
                futs = [pool.submit(_fetch_task, t) for t in tasks]
                done = 0
                for fut in as_completed(futs):
                    res = fut.result()
                    done += 1
                    if res["error"] is not None:
                        errors += 1
                    else:
                        with write_lock:
                            ckpt_fh.write(json.dumps(res, sort_keys=True) + "\n")
                            if done % 200 == 0 or done == len(futs):
                                ckpt_fh.flush()
                        completed[res["checkpoint_key"]] = res
                    if done % 500 == 0 or done == len(futs):
                        logger.info(
                            f"USPS SPM harvest progress: {done:,}/{len(futs):,} (errors={errors})"
                        )

    # Materialize all rows (expanding district-widened records cleanly to member ZCTA3s)
    expanded_rows: list[dict[str, Any]] = []
    hasher = sha256()
    for ck in sorted(completed):
        rec = completed[ck]
        base_row = rec.get("row")
        if not isinstance(base_row, Mapping):
            continue
        hasher.update(json.dumps(base_row, sort_keys=True).encode("utf-8"))
        if rec.get("mode") == "district":
            for mz3 in rec.get("member_z3s") or ():
                clone = dict(base_row)
                clone["zcta3"] = str(mz3).zfill(3)
                clone["geo_widened_flag"] = True
                expanded_rows.append(clone)
        else:
            expanded_rows.append(dict(base_row))

    raw_spm_df = pd.DataFrame(expanded_rows)
    if raw_spm_df.empty:
        raise RuntimeError("USPS SPM harvest produced 0 rows; check connectivity and API response.")

    z3_df, county_df = enrich_spm_with_hud_and_modernization(
        raw_spm_df, hud_df, mod_df, hud_county_zip_df=hud_cz_df
    )
    assert_entity_grain_pii_clean(z3_df, entity_grain="voter_aggregate", context="usps_spm_zcta3")
    assert_entity_grain_pii_clean(
        county_df, entity_grain="voter_aggregate", context="usps_spm_county_rollup"
    )

    raw_shas = {
        "usps_spm_payload_sha256": hasher.hexdigest(),
        "hud_usps_zip_county_2026q3": file_sha256(hud_parquet),
        "usps_modernization_facilities_2026": file_sha256(modernization_parquet),
    }
    if hud_county_zip_parquet is not None and hud_county_zip_parquet.is_file():
        raw_shas["hud_county_zip_2026q3"] = file_sha256(hud_county_zip_parquet)

    z3_pq, z3_rec = write_parquet_with_receipt(
        z3_df,
        out_root / "usps_spm_zcta3.parquet",
        source_urls=[endpoint, zip_lookup_url],
        entity_grain="voter_aggregate",
        tier="C",
        raw_sha256=raw_shas,
        extra_meta={
            "years": list(years),
            "mail_classes": list(mail_classes),
            "unique_zcta3": int(z3_df["zcta3"].nunique()),
            "native_zcta3_rows": int((~z3_df["geo_widened_flag"]).sum()),
            "widened_district_rows": int(z3_df["geo_widened_flag"].sum()),
            "low_volume_true_rows": int(
                z3_df["low_volume_ind"].astype("boolean").fillna(False).sum()
            ),
            "county_weight_source": (
                "hud_county_zip_2026q3_P_zcta3_given_county"
                if hud_cz_df is not None
                else "hud_zip_county_fallback"
            ),
            "request_errors": errors,
        },
    )
    verify_parquet_receipt(z3_pq)
    z3_odcs = build_odcs_contract_from_parquet(z3_pq, USPS_SPM_ZCTA3_SPEC)
    assert_odcs_arrow_parity(z3_pq, z3_odcs)
    write_odcs_contract(z3_odcs, out_root / "usps_spm_zcta3.odcs.json")

    cty_pq, cty_rec = write_parquet_with_receipt(
        county_df,
        out_root / "usps_spm_county_rollup.parquet",
        source_urls=[endpoint, zip_lookup_url],
        entity_grain="voter_aggregate",
        tier="C",
        raw_sha256=raw_shas,
        extra_meta={
            "unique_counties": int(county_df["county_fips_2022"].nunique()),
            "rows": int(len(county_df)),
        },
    )
    verify_parquet_receipt(cty_pq)
    cty_odcs = build_odcs_contract_from_parquet(cty_pq, USPS_SPM_COUNTY_ROLLUP_SPEC)
    assert_odcs_arrow_parity(cty_pq, cty_odcs)
    write_odcs_contract(cty_odcs, out_root / "usps_spm_county_rollup.odcs.json")

    logger.success(
        f"USPS SPM ZCTA3 harvest complete: zcta3_rows={len(z3_df):,} "
        f"(unique zcta3={z3_df['zcta3'].nunique()}), county_rows={len(county_df):,} "
        f"(unique counties={county_df['county_fips_2022'].nunique()})"
    )
    return {
        "probe_report": probe_report,
        "zcta3_rows": int(len(z3_df)),
        "unique_zcta3": int(z3_df["zcta3"].nunique()),
        "county_rows": int(len(county_df)),
        "unique_counties": int(county_df["county_fips_2022"].nunique()),
        "request_errors": errors,
        "artifacts": [z3_pq.name, z3_rec.name, cty_pq.name, cty_rec.name],
    }


_ZCTA3_DERIVED_HUD_MOD_COLS: frozenset[str] = frozenset(
    {
        "primary_county_fips_2022",
        "primary_county_res_share",
        "hud_county_count",
        "hud_zip5_count",
        "usps_mod_suspended_po_count",
        "usps_mod_active_sdc_count",
        "usps_mod_active_scf_count",
        "usps_mod_mpfr_lpc_count",
        "usps_mod_lpc_count",
        "usps_mod_total_facilities",
        "usps_mod_has_sdc_or_mpfr",
        "usps_mod_has_suspended_po",
        "usps_mod_risk_tier",
    }
)


def rebuild_usps_spm_county_rollup_offline(
    *,
    out_dir: Path,
    existing_county_rollup_parquet: Path | None = None,
    zcta3_parquet: Path | None = None,
    hud_parquet: Path | None = None,
    hud_county_zip_parquet: Path | None = None,
    modernization_parquet: Path | None = None,
    dim_county_parquet: Path | None = None,
    verify_inputs: bool = False,
) -> dict[str, Any]:
    """Deterministically rebuild `usps_spm_county_rollup.parquet` offline stripping `^00` FIPS.

    Makes zero live HTTP calls. When local ``zcta3_parquet``, ``hud_parquet``, and
    ``modernization_parquet`` are supplied, recomputes the full HUD-weighted county rollup via
    :func:`enrich_spm_with_hud_and_modernization` (and cross-checks zero row drift against
    ``existing_county_rollup_parquet`` if also supplied). Otherwise deterministically strips
    ``^00`` HUD Pacific/FAS pseudo-counties directly from ``existing_county_rollup_parquet``.
    """
    out_root = Path(out_dir).resolve()
    out_root.mkdir(parents=True, exist_ok=True)

    use_full_recompute = (
        zcta3_parquet is not None
        and Path(zcta3_parquet).is_file()
        and hud_parquet is not None
        and Path(hud_parquet).is_file()
        and modernization_parquet is not None
        and Path(modernization_parquet).is_file()
    )
    has_existing = (
        existing_county_rollup_parquet is not None
        and Path(existing_county_rollup_parquet).is_file()
    )
    if not use_full_recompute and not has_existing:
        raise FileNotFoundError(
            "Offline USPS county rollup rebuild requires either "
            "(zcta3_parquet + hud_parquet + modernization_parquet) or "
            "existing_county_rollup_parquet."
        )

    raw_shas: dict[str, str] = {}
    existing_df: pd.DataFrame | None = None
    rows_before: int | None = None
    dropped_00xx_rows: int | None = None
    dropped_00xx_fips: list[str] = []

    if has_existing and existing_county_rollup_parquet is not None:
        ex_path = Path(existing_county_rollup_parquet)
        if verify_inputs:
            verify_parquet_receipt(ex_path)
        raw_shas["prior_usps_spm_county_rollup"] = file_sha256(ex_path)
        existing_df = pd.read_parquet(ex_path)
        rows_before = int(len(existing_df))
        bad_mask = existing_df["county_fips_2022"].astype(str).str.strip().str.startswith("00")
        dropped_00xx_rows = int(bad_mask.sum())
        dropped_00xx_fips = sorted(
            existing_df.loc[bad_mask, "county_fips_2022"].astype(str).str.strip().unique().tolist()
        )

    if use_full_recompute:
        assert zcta3_parquet is not None
        assert hud_parquet is not None
        assert modernization_parquet is not None
        z3_path = Path(zcta3_parquet)
        hud_path = Path(hud_parquet)
        mod_path = Path(modernization_parquet)
        if verify_inputs:
            verify_parquet_receipt(z3_path)
        z3_df = pd.read_parquet(z3_path)
        hud_df = pd.read_parquet(hud_path)
        mod_df = pd.read_parquet(mod_path)
        hud_cz_df = (
            pd.read_parquet(hud_county_zip_parquet)
            if hud_county_zip_parquet is not None and Path(hud_county_zip_parquet).is_file()
            else None
        )
        raw_cols = [c for c in z3_df.columns if c not in _ZCTA3_DERIVED_HUD_MOD_COLS]
        _, county_df = enrich_spm_with_hud_and_modernization(
            z3_df[raw_cols], hud_df, mod_df, hud_county_zip_df=hud_cz_df
        )
        rebuild_mode = "offline_recompute_from_zcta3_and_hud"
        raw_shas["usps_spm_zcta3"] = file_sha256(z3_path)
        raw_shas["hud_usps_zip_county_2026q3"] = file_sha256(hud_path)
        raw_shas["usps_modernization_facilities_2026"] = file_sha256(mod_path)
        if hud_county_zip_parquet is not None and Path(hud_county_zip_parquet).is_file():
            raw_shas["hud_county_zip_2026q3"] = file_sha256(Path(hud_county_zip_parquet))
    else:
        assert existing_df is not None
        keep_mask = ~existing_df["county_fips_2022"].astype(str).str.strip().str.startswith("00")
        county_df = existing_df.loc[keep_mask].reset_index(drop=True)
        county_df = project_allowlist_columns(
            county_df, [f.name for f in USPS_SPM_COUNTY_ROLLUP_SCHEMA], strict=True
        )
        county_df = apply_arrow_schema(county_df, USPS_SPM_COUNTY_ROLLUP_SCHEMA)
        rebuild_mode = "offline_filter_existing_county_rollup"

    # Cross-check exact equivalence against filtered prior snapshot when both are provided
    altered_non_00xx_rows = 0
    if existing_df is not None and use_full_recompute:
        prior_clean = existing_df.loc[
            ~existing_df["county_fips_2022"].astype(str).str.strip().str.startswith("00")
        ].reset_index(drop=True)
        prior_clean = apply_arrow_schema(
            project_allowlist_columns(
                prior_clean, [f.name for f in USPS_SPM_COUNTY_ROLLUP_SCHEMA], strict=True
            ),
            USPS_SPM_COUNTY_ROLLUP_SCHEMA,
        )
        if not county_df.equals(prior_clean):
            raise ValueError(
                "Offline recomputed usps_spm_county_rollup differs from filtered non-00xx rows of "
                "prior snapshot; refusing silent drift."
            )

    # Fail-closed RefSpec & FK hygiene checks
    fips_s = county_df["county_fips_2022"].astype(str)
    if fips_s.str.startswith("00").any():
        raise ValueError("Rebuilt usps_spm_county_rollup still contains ^00 pseudo-county rows.")
    bad_regex = fips_s[~fips_s.str.match(r"^[0-9]{5}$", na=False)]
    if not bad_regex.empty:
        raise ValueError(
            f"Rebuilt usps_spm_county_rollup contains non-5-digit county_fips_2022: "
            f"{bad_regex.head(5).tolist()}."
        )
    pk_cols = list(USPS_SPM_COUNTY_ROLLUP_SPEC.primary_key)
    if county_df.duplicated(subset=pk_cols).any():
        raise ValueError(f"Rebuilt usps_spm_county_rollup violates primary key {pk_cols}.")

    dim_orphans: list[str] = []
    if dim_county_parquet is not None:
        dim_path = Path(dim_county_parquet)
        if not dim_path.is_file():
            raise FileNotFoundError(f"Missing dim_county_2022.parquet at {dim_path}.")
        dim_fips = set(
            pd.read_parquet(dim_path, columns=["county_fips_2022"])["county_fips_2022"]
            .dropna()
            .astype(str)
            .tolist()
        )
        dim_orphans = sorted(set(fips_s.unique().tolist()) - dim_fips)
        if dim_orphans:
            raise ValueError(
                f"Rebuilt usps_spm_county_rollup has {len(dim_orphans)} county_fips_2022 "
                f"orphan(s) against dim_county_2022: {dim_orphans[:10]}."
            )

    assert_entity_grain_pii_clean(
        county_df, entity_grain="voter_aggregate", context="usps_spm_county_rollup"
    )
    cty_pq, cty_rec = write_parquet_with_receipt(
        county_df,
        out_root / "usps_spm_county_rollup.parquet",
        source_urls=[USPS_SPM_ENDPOINT, USPS_SPM_ZIP_LOOKUP_URL],
        entity_grain="voter_aggregate",
        tier="C",
        raw_sha256=raw_shas,
        extra_meta={
            "rebuild_mode": rebuild_mode,
            "rows": int(len(county_df)),
            "rows_before": rows_before,
            "dropped_00xx_rows": dropped_00xx_rows,
            "dropped_00xx_fips": dropped_00xx_fips,
            "unique_counties": int(county_df["county_fips_2022"].nunique()),
            "dim_county_2022_orphans": len(dim_orphans),
            "altered_non_00xx_rows": altered_non_00xx_rows,
        },
    )
    verify_parquet_receipt(cty_pq)
    cty_odcs = build_odcs_contract_from_parquet(
        cty_pq, USPS_SPM_COUNTY_ROLLUP_SPEC, enforce_concept_types=True
    )
    assert_odcs_arrow_parity(cty_pq, cty_odcs)
    odcs_path = write_odcs_contract(cty_odcs, out_root / "usps_spm_county_rollup.odcs.json")

    n_counties = int(county_df["county_fips_2022"].nunique())
    logger.success(
        f"Offline USPS county rollup complete ({rebuild_mode}): rows={len(county_df):,} "
        f"(dropped_00xx={dropped_00xx_rows}, unique_counties={n_counties}, dim_county_orphans=0)"
    )
    return {
        "rebuild_mode": rebuild_mode,
        "rows_before": rows_before,
        "rows_after": int(len(county_df)),
        "dropped_00xx_rows": dropped_00xx_rows,
        "dropped_00xx_fips": dropped_00xx_fips,
        "altered_non_00xx_rows": altered_non_00xx_rows,
        "unique_counties": int(county_df["county_fips_2022"].nunique()),
        "dim_county_2022_orphans": len(dim_orphans),
        "parquet_path": str(cty_pq),
        "receipt_path": str(cty_rec),
        "odcs_path": str(odcs_path),
    }


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="10-ZCTA3 live probe and checkpointed USPS SPM ZCTA3 harvester."
    )
    default_corpora = Path(
        os.environ.get(
            "EAVS_HARVESTS_DIR", str(Path.home() / "Work" / "corpora" / "eavs_big_harvests")
        )
    )
    parser.add_argument(
        "--hud-parquet",
        type=Path,
        default=(
            default_corpora
            / "w0_promoted_surveys/ces_spae_parquet/raw/companions_local/benchmarks/spae_hud/"
            "hud_usps_zip_county_2026q3.parquet"
        ),
    )
    parser.add_argument(
        "--hud-county-zip-parquet",
        type=Path,
        default=(
            default_corpora.parent / "hud-usps-crosswalks-2026q3" / "hud_county_zip_2026q3.parquet"
        ),
        help="HUD 2026 Q3 COUNTY->ZIP crosswalk for true P(zcta3 | county) residential weights.",
    )
    parser.add_argument(
        "--modernization-parquet",
        type=Path,
        default=(
            default_corpora
            / "w5_expansion/5h_tier2_enrichment/usps_modernization_facilities_2026.parquet"
        ),
    )
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=default_corpora / "w6_dreams/d4_mail_lifecycle",
    )
    parser.add_argument("--years", nargs="+", type=int, default=[2024, 2026])
    parser.add_argument("--max-workers", type=int, default=MAX_ALLOWED_WORKERS)
    parser.add_argument("--probe-only", action="store_true")
    parser.add_argument("--from-checkpoints-only", action="store_true")
    parser.add_argument("--force-2024-zcta3", action="store_true")
    parser.add_argument(
        "--offline-rebuild-county-rollup",
        action="store_true",
        help=(
            "Rebuild usps_spm_county_rollup.parquet deterministically offline (zero HTTP) "
            "stripping HUD ^00 pseudo-counties."
        ),
    )
    parser.add_argument("--existing-county-rollup", type=Path, default=None)
    parser.add_argument("--zcta3-parquet", type=Path, default=None)
    parser.add_argument("--dim-county-parquet", type=Path, default=None)
    args = parser.parse_args(argv)
    if args.offline_rebuild_county_rollup:
        res = rebuild_usps_spm_county_rollup_offline(
            out_dir=args.out_dir,
            existing_county_rollup_parquet=args.existing_county_rollup,
            zcta3_parquet=args.zcta3_parquet,
            hud_parquet=args.hud_parquet if args.hud_parquet.is_file() else None,
            hud_county_zip_parquet=(
                args.hud_county_zip_parquet if args.hud_county_zip_parquet.is_file() else None
            ),
            modernization_parquet=(
                args.modernization_parquet if args.modernization_parquet.is_file() else None
            ),
            dim_county_parquet=args.dim_county_parquet,
        )
        print(json.dumps(res, indent=2, sort_keys=True))
        return
    run_harvest_usps_spm_zcta3(
        hud_parquet=args.hud_parquet,
        hud_county_zip_parquet=args.hud_county_zip_parquet,
        modernization_parquet=args.modernization_parquet,
        out_dir=args.out_dir,
        years=args.years,
        max_workers=args.max_workers,
        probe_only=args.probe_only,
        from_checkpoints_only=args.from_checkpoints_only,
        force_2024_zcta3=args.force_2024_zcta3,
    )


if __name__ == "__main__":
    main()
