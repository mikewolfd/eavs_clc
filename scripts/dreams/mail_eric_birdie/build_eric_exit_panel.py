#!/usr/bin/env python3
"""Track 3 Builder: Zero-PII Multi-State ERIC-Exit Natural Experiment Panel & Academic Benchmarks.

Generates three zero-PII Tier C Parquets + sibling `.sha256.json` receipts:
1. ``eric_exit_multistate_panel_2009_2026.parquet``:
   Harmonized multi-state panel straddling Florida (March 2023) and Virginia (May 2023) ERIC
   exits alongside active-ERIC control states Maryland and Colorado:
   - FL (2017-2026): County x month ``New Valid Voters``, ``Removed - Active``,
     ``Removed - Inactive`` from FL DOS annual archives + live 2026 workbook.
   - VA (2018-2025): Annual statewide list-maintenance cancellations by statutory cause
     (deceased, felony, mental, non-citizen, moved out-of-state, NVRA inactive) parsed cleanly
     via ``pdftotext -layout`` from official VA ELECT maintenance report PDFs.
   - MD (2018-2026): Monthly statewide ``MSR-YYYY_MM.pdf`` removals by statutory reason
     (including ``ERIC REPORT`` registrations, ``MAIL VERIFICATION (NVRA)``, ``DEATH NOTICE``,
     ``MOVED OUT OF STATE``, ``CRIMINAL CONVICTION``) AND county x month active registration
     and address/name/party change counts across all 24 Maryland counties.
   - CO (2026): County Active/Inactive/Prereg totals (``NovemberStatistics2026.xlsx``),
     county x month registration transactions (``MonthlyTransSourceCounts2026.xlsx``), and
     county x month AVR registrations (``AVRCounts2026.xlsx``).
2. ``jansa_dori_2004_2024.parquet`` (doi:10.7910/DVN/LZNTJS, CC0-1.0):
   50-state 2004-2024 Date of Registration Index (DORI) & ERIC membership indicators.
3. ``mcdonald_eric_ebu_rct_summary.parquet`` (doi:10.7910/DVN/YDQ7WH, CC0-1.0):
   Zero-PII aggregate treatment vs control summary of the PA and NV ERIC Eligible-But-
   Unregistered (EBU) mailing field experiments; raw individual-row data files are streamed
   and immediately zero-overwritten/unlinked inside ``try/finally``.
"""

from __future__ import annotations

import argparse
import io
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
from typing import Any
from urllib.parse import urljoin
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
    load_dim_county_lookup,
    norm_county_name,
    secure_shred_dir,
    secure_shred_file,
    state_to_abbr,
    write_parquet_and_receipt,
)

DV_FILE_BASE: str = "https://dataverse.harvard.edu/api/access/datafile"
JANSA_DORI_FID: int = 14058369
MCDONALD_NV_FID: int = 13168078
MCDONALD_PA_FID: int = 13168080

FL_2026_XLSX_URL: str = "https://dos.fl.gov/media/711630/new-and-removed-voters-by-county-2026.xlsx"
FL_ARCHIVE_ZIPS: tuple[tuple[int, str], ...] = (
    (2025, "https://dos.fl.gov/media/709951/2025-archived.zip"),
    (2024, "https://dos.fl.gov/media/708905/voter-registration-report-archive-2024.zip"),
    (2023, "https://dos.fl.gov/media/707680/voter-registration-report-archive-2023.zip"),
    (2022, "https://dos.fl.gov/media/709149/2022-archived.zip"),
    (2021, "https://dos.fl.gov/media/705461/voter-registration-report-archive-2021.zip"),
    (
        2020,
        "https://fldoswebumbracoprod.blob.core.windows.net/media/703988/voter-registration-report-archive-2020.zip",
    ),
    (2019, "https://dos.fl.gov/media/702662/voter-registration-report-archive-2019.zip"),
    (2018, "https://dos.fl.gov/media/700784/voter-registration-report-archive-2018.zip"),
    (2017, "https://dos.fl.gov/media/699962/voter-registration-report-archive-2017.zip"),
)

VA_MAINT_PDFS: tuple[tuple[int, str], ...] = (
    (
        2018,
        "https://www.elections.virginia.gov/media/formswarehouse/maintenance-reports/2018SBEListMaintenancereport.pdf",
    ),
    (
        2019,
        "https://www.elections.virginia.gov/media/formswarehouse/maintenance-reports/2019SBEListMaintenancereport.pdf",
    ),
    (
        2020,
        "https://www.elections.virginia.gov/media/formswarehouse/maintenance-reports/2020-List-Maintenance-Report-Final.pdf",
    ),
    (
        2021,
        "https://www.elections.virginia.gov/media/formswarehouse/maintenance-reports/ELECT-Annual-List-Maintenance-Report-2021-Final.pdf",
    ),
    (
        2022,
        "https://www.elections.virginia.gov/media/formswarehouse/maintenance-reports/2022-List-Maintenance-Report_final.pdf",
    ),
    (
        2023,
        "https://www.elections.virginia.gov/media/formswarehouse/maintenance-reports/2023-List-Maintenance-Report.pdf",
    ),
    (
        2024,
        "https://www.elections.virginia.gov/media/formswarehouse/maintenance-reports/2024-Annual-List-Maintenance-Report.pdf",
    ),
    (
        2025,
        "https://www.elections.virginia.gov/media/formswarehouse/maintenance-reports/2025-Annual-List-Maintenance-Report.pdf",
    ),
)

MD_VR_STATS_URL: str = "https://elections.maryland.gov/voter_registration/stats.html"

CO_NOV_2026_URL: str = (
    "https://www.sos.state.co.us/pubs/elections/VoterRegNumbers/2026/NovemberStatistics2026.xlsx"
)
CO_TRANS_2026_URL: str = "https://www.sos.state.co.us/pubs/elections/VoterRegNumbers/2026/MonthlyTransSourceCounts2026.xlsx"
CO_AVR_2026_URL: str = (
    "https://www.sos.state.co.us/pubs/elections/VoterRegNumbers/2026/AVRCounts2026.xlsx"
)

MONTH_NAME_TO_NUM: dict[str, int] = {
    "january": 1,
    "jan": 1,
    "february": 2,
    "feb": 2,
    "march": 3,
    "mar": 3,
    "april": 4,
    "apr": 4,
    "may": 5,
    "june": 6,
    "jun": 6,
    "july": 7,
    "jul": 7,
    "august": 8,
    "aug": 8,
    "september": 9,
    "sep": 9,
    "sept": 9,
    "october": 10,
    "oct": 10,
    "november": 11,
    "nov": 11,
    "december": 12,
    "dec": 12,
}

SCHEMA_ERIC_PANEL: pa.Schema = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("geo_level", pa.string()),
        ("county_fips_2022", pa.string()),
        ("geo_name", pa.string()),
        ("Year", pa.int64()),
        ("Month", pa.int64()),
        ("period_granularity", pa.string()),
        ("period_start_date", pa.string()),
        ("period_end_date", pa.string()),
        ("eric_treatment_group", pa.string()),
        ("eric_membership_status", pa.string()),
        ("eric_exit_date", pa.string()),
        ("post_eric_exit_flag", pa.bool_()),
        ("active_registered", pa.int64()),
        ("inactive_registered", pa.int64()),
        ("total_registered", pa.int64()),
        ("new_registrations", pa.int64()),
        ("eric_report_new_registrations", pa.int64()),
        ("avr_registrations", pa.int64()),
        ("address_changes", pa.int64()),
        ("removed_active", pa.int64()),
        ("removed_inactive", pa.int64()),
        ("removed_total", pa.int64()),
        ("removed_deceased", pa.int64()),
        ("removed_felony", pa.int64()),
        ("removed_mental", pa.int64()),
        ("removed_noncitizen", pa.int64()),
        ("removed_moved_oos", pa.int64()),
        ("removed_nvra_mail_verif", pa.int64()),
        ("removed_duplicate", pa.int64()),
        ("removed_voter_request", pa.int64()),
        ("removed_other", pa.int64()),
        ("marked_inactive", pa.int64()),
        ("source_artifact", pa.string()),
    ]
)

SCHEMA_JANSA_DORI: pa.Schema = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("Year", pa.int64()),
        ("online_reg", pa.int64()),
        ("edr", pa.int64()),
        ("prereg", pa.int64()),
        ("portability", pa.int64()),
        ("deadline_days", pa.float64()),
        ("avr", pa.int64()),
        ("opt_out_avr", pa.int64()),
        ("eric_member", pa.int64()),
        ("ord_deadline", pa.float64()),
        ("fdori", pa.float64()),
        ("odori", pa.float64()),
        ("data_license", pa.string()),
    ]
)

SCHEMA_MCDONALD_RCT: pa.Schema = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("stratum_name", pa.string()),
        ("treatment_arm", pa.string()),
        ("eligible_n", pa.int64()),
        ("registered_n", pa.int64()),
        ("registration_rate", pa.float64()),
        ("turnout_n", pa.int64()),
        ("turnout_rate_all", pa.float64()),
        ("turnout_among_registered_denom_n", pa.int64()),
        ("turnout_among_registered_n", pa.int64()),
        ("turnout_among_registered_rate", pa.float64()),
        ("dem_registered_n", pa.int64()),
        ("rep_registered_n", pa.int64()),
        ("other_registered_n", pa.int64()),
        ("rep_two_party_reg_share", pa.float64()),
        ("is_k11_suppressed", pa.bool_()),
        ("data_license", pa.string()),
    ]
)


def _eric_status_for(state: str, year: int, month: int | None) -> tuple[str, str, str | None, bool]:
    """Return (eric_treatment_group, eric_membership_status, eric_exit_date, post_eric_exit).

    Aligned with ``eavs/assets/eric_membership_timeline.csv``:
    - FL: joined 2019-08-01 (operational onboarding Jan 2020), exit announced 2023-03-06
      (91-day bylaw effective 2023-06-05).
    - VA: founding member 2012-06-01, exit announced 2023-05-11 (effective 2023-08-10).
      The 2023 annual maintenance report (2022-09-01 to 2023-08-31) had 8.3/12 months pre-exit
      and is tagged ``transition_exit_year`` with ``post_eric_exit_flag=False``.
    - MD, CO: founding 2012-06-01 active ERIC control states.
    """
    ym = (year, month if month is not None else 8)
    if state == "FL":
        if ym < (2019, 8):
            return ("eric_exit_2023", "pre_eric_join", "2023-03-06", False)
        if ym <= (2023, 3):
            return ("eric_exit_2023", "active_eric", "2023-03-06", False)
        return ("eric_exit_2023", "ex_eric", "2023-03-06", True)
    if state == "VA":
        if year <= 2022:
            return ("eric_exit_2023", "active_eric", "2023-05-11", False)
        if year == 2023:
            # 2022-09-01 to 2023-08-31: 8.3/12 months preceded May 11 announced exit
            return ("eric_exit_2023", "transition_exit_year", "2023-05-11", False)
        return ("eric_exit_2023", "ex_eric", "2023-05-11", True)
    if state in {"MD", "CO"}:
        return ("eric_active_control", "active_eric", None, False)
    return ("other", "unknown", None, False)


def _lookup_fips(state: str, raw_name: str, lookup: dict[tuple[str, str], str]) -> str | None:
    nm = str(raw_name or "").strip()
    if not nm:
        return None
    up = re.sub(r"\s+", " ", re.sub(r"[.'`’]", "", nm.upper())).strip()
    aliases = {
        ("FL", "MIAMI DADE"): "12086",
        ("FL", "MIAMI-DADE"): "12086",
        ("FL", "DESOTO"): "12027",
        ("FL", "DE SOTO"): "12027",
        ("FL", "ST JOHNS"): "12109",
        ("FL", "SAINT JOHNS"): "12109",
        ("FL", "ST LUCIE"): "12111",
        ("FL", "SAINT LUCIE"): "12111",
        ("MD", "BALTIMORE CITY"): "24510",
        ("MD", "BALTIMORE CO"): "24005",
        ("MD", "BALTIMORE COUNTY"): "24005",
        ("MD", "PR GEORGES"): "24033",
        ("MD", "PRINCE GEORGES"): "24033",
        ("MD", "QUEEN ANNES"): "24035",
        ("MD", "ST MARYS"): "24037",
        ("MD", "SAINT MARYS"): "24037",
        ("MD", "WORCESTER"): "24047",
        ("CO", "BROOMFIELD"): "08014",
        ("CO", "DENVER"): "08031",
    }
    if (state, up) in aliases:
        return aliases[(state, up)]
    if (state, up) in lookup:
        return lookup[(state, up)]
    normed = norm_county_name(nm)
    return aliases.get((state, normed)) or lookup.get((state, normed))


def _blank_panel_row() -> dict[str, Any]:
    return {
        "State_Abbr": None,
        "geo_level": None,
        "county_fips_2022": None,
        "geo_name": None,
        "Year": None,
        "Month": None,
        "period_granularity": None,
        "period_start_date": None,
        "period_end_date": None,
        "eric_treatment_group": None,
        "eric_membership_status": None,
        "eric_exit_date": None,
        "post_eric_exit_flag": False,
        "active_registered": None,
        "inactive_registered": None,
        "total_registered": None,
        "new_registrations": None,
        "eric_report_new_registrations": None,
        "avr_registrations": None,
        "address_changes": None,
        "removed_active": None,
        "removed_inactive": None,
        "removed_total": None,
        "removed_deceased": None,
        "removed_felony": None,
        "removed_mental": None,
        "removed_noncitizen": None,
        "removed_moved_oos": None,
        "removed_nvra_mail_verif": None,
        "removed_duplicate": None,
        "removed_voter_request": None,
        "removed_other": None,
        "marked_inactive": None,
        "source_artifact": None,
    }


def _parse_fl_workbook(
    xlsx_bytes: bytes,
    *,
    year: int,
    source_name: str,
    county_lookup: dict[tuple[str, str], str],
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    with pd.ExcelFile(io.BytesIO(xlsx_bytes), engine="calamine") as xf:
        for sheet in xf.sheet_names:
            s_low = str(sheet).strip().lower()
            # Match month name (ignore YTD / Total sheets)
            month_num = None
            for mk, mv in MONTH_NAME_TO_NUM.items():
                if s_low == mk or s_low.startswith(mk + " ") or s_low.startswith(mk + "_"):
                    month_num = mv
                    break
            if month_num is None:
                continue

            raw = pd.read_excel(xf, sheet_name=sheet, header=None)
            hdr_idx = None
            for ri in range(min(12, len(raw))):
                vals = [str(v).strip().lower() for v in raw.iloc[ri].tolist() if pd.notna(v)]
                if (
                    len(vals) >= 2
                    and any("county" in v for v in vals[:2])
                    and any("removed" in v or "new" in v for v in vals[1:])
                ):
                    hdr_idx = ri
                    break
            if hdr_idx is None:
                continue

            headers = [
                str(v).strip().lower() if pd.notna(v) else "" for v in raw.iloc[hdr_idx].tolist()
            ]
            c_idx = next((i for i, h in enumerate(headers) if "county" in h), 0)
            new_idx = next((i for i, h in enumerate(headers) if "new" in h), None)
            rem_act_idx = next(
                (
                    i
                    for i, h in enumerate(headers)
                    if "removed" in h and "active" in h and "inactive" not in h
                ),
                None,
            )
            rem_inact_idx = next(
                (i for i, h in enumerate(headers) if "removed" in h and "inactive" in h), None
            )
            rem_tot_idx = next(
                (i for i, h in enumerate(headers) if "removed" in h and "total" in h), None
            )
            if rem_act_idx is None and rem_inact_idx is None and rem_tot_idx is None:
                # Older sheets have columns: County, New Valid Voters, Removed Voters (1 col)
                rem_tot_idx = next((i for i, h in enumerate(headers) if "removed" in h), None)

            t_grp, e_stat, e_exit, post_flag = _eric_status_for("FL", year, month_num)
            p_start = f"{year:04d}-{month_num:02d}-01"
            p_end_dt = pd.Timestamp(year=year, month=month_num, day=1) + pd.offsets.MonthEnd(0)
            p_end = p_end_dt.strftime("%Y-%m-%d")

            for ri in range(hdr_idx + 1, len(raw)):
                vals = raw.iloc[ri].tolist()
                cname = str(
                    vals[c_idx] if c_idx < len(vals) and pd.notna(vals[c_idx]) else ""
                ).strip()
                if (
                    not cname
                    or cname.lower() in {"total", "statewide", "grand total", "nan"}
                    or cname.lower().startswith("total")
                ):
                    continue
                fips = _lookup_fips("FL", cname, county_lookup)
                if not fips:
                    continue

                def _gint(idx: int | None) -> int | None:
                    if idx is None or idx >= len(vals):
                        return None
                    v = pd.to_numeric(vals[idx], errors="coerce")
                    return int(round(float(v))) if pd.notna(v) else None

                new_v = _gint(new_idx)
                ra = _gint(rem_act_idx)
                ri_v = _gint(rem_inact_idx)
                rt = _gint(rem_tot_idx)
                if rt is None and (ra is not None or ri_v is not None):
                    rt = (ra or 0) + (ri_v or 0)
                if new_v is None and rt is None:
                    continue

                rec = _blank_panel_row()
                rec.update(
                    {
                        "State_Abbr": "FL",
                        "geo_level": "county",
                        "county_fips_2022": fips,
                        "geo_name": cname.upper(),
                        "Year": year,
                        "Month": month_num,
                        "period_granularity": "monthly",
                        "period_start_date": p_start,
                        "period_end_date": p_end,
                        "eric_treatment_group": t_grp,
                        "eric_membership_status": e_stat,
                        "eric_exit_date": e_exit,
                        "post_eric_exit_flag": post_flag,
                        "new_registrations": new_v,
                        "removed_active": ra,
                        "removed_inactive": ri_v,
                        "removed_total": rt,
                        "source_artifact": source_name,
                    }
                )
                rows.append(rec)
    return rows


def _extract_first_int(text: str, patterns: list[str]) -> int | None:
    for pat in patterns:
        m = re.search(pat, text, re.IGNORECASE)
        if m:
            raw = m.group(1).replace(",", "").replace(" ", "").strip()
            if raw.isdigit():
                return int(raw)
    return None


def _parse_va_annual_pdf(pdf_bytes: bytes, *, year: int, source_name: str) -> dict[str, Any]:
    with tempfile.NamedTemporaryFile(suffix=".pdf", delete=True) as tf:
        tf.write(pdf_bytes)
        tf.flush()
        txt = subprocess.check_output(["pdftotext", "-layout", tf.name, "-"], text=True)
    flat = re.sub(r"\s+", " ", txt)

    reg_tot = _extract_first_int(
        flat,
        [
            r"total of\s+([\d,]+)\s+(?:individuals|voters)\s+(?:were|are)\s+registered",
            r"([\d,]+)\s+(?:individuals|voters)\s+(?:were|are)\s+registered\s+to\s+vote",
        ],
    )
    new_reg = _extract_first_int(
        flat,
        [
            r"([\d,]+)\s+individuals\s+(?:were\s+newly\s+registered|registered\s+to\s+vote)",
            r"newly\s+registered\s+([\d,]+)",
        ],
    )
    rem_tot = _extract_first_int(
        flat,
        [
            r"list maintenance activities,\s*([\d,]+)\s+voter\s+registrations\s+were\s+cancell?ed",
            r"and\s+([\d,]+)\s+voter\s+registrations\s+were\s+cancell?ed",
            r"a total of\s+([\d,]+)\s+voter\s+registrations\s+were\s+cancell?ed",
            r"([\d,]+)\s+voter\s+registrations\s+were\s+cancell?ed\s+(?:after|during|in\s+the)",
        ],
    )
    felon = _extract_first_int(
        flat,
        [
            r"([\d,]+)\s+(?:voters|voter\s+registrations|registrations)\s+were\s+cancell?ed\s+(?:after\s+a\s+felony|due\s+to\s+(?:a\s+)?felony|for\s+(?:a\s+)?felony)",
            r"Felon\s+([\d,]+)",
        ],
    )
    mental = _extract_first_int(
        flat,
        [
            r"([\d,]+)\s+(?:voters|voter\s+registrations|registrations)\s+were\s+cancell?ed\s+(?:after\s+a\s+mentally|due\s+to\s+mental|for\s+mental)",
        ],
    )
    noncit = _extract_first_int(
        flat,
        [
            r"([\d,]+)\s+(?:voters|voter\s+registrations|registrations)\s+were\s+cancell?ed\s+(?:after\s+(?:declaring|identifying)|as\s+non-?citizen|due\s+to\s+non-?citizen)",
            r"Non-?Citizen\s+Records\s+([\d,]+)",
        ],
    )
    deceased = _extract_first_int(
        flat,
        [
            r"([\d,]+)\s+deceased\s+voters\s+were\s+removed",
            r"([\d,]+)\s+(?:voters|voter\s+registrations)\s+were\s+cancell?ed\s+due\s+to\s+(?:having\s+been\s+)?(?:identified\s+as\s+)?(?:reported\s+)?deceased",
        ],
    )
    moved_oos = _extract_first_int(
        flat,
        [
            r"(?:Approximately\s+)?([\d,]+)\s+voters\s+were\s+cancell?ed\s+after\s+registering\s+to\s+vote\s+in\s+another\s+state",
            r"ERIC\s+OOS\s+([\d,]+)",
        ],
    )
    nvra_inact = _extract_first_int(
        flat,
        [
            r"([\d,]+)\s+(?:voter\s+registrations|inactive\s+records|voters)\s+(?:were\s+)?cancell?ed\s+(?:due\s+to\s+that\s+process|from\s+the\s+voter\s+rolls)",
            r"SBE\s+cancell?ed\s+(?:approximately\s+)?([\d,]+)\s+inactive\s+records",
        ],
    )
    # Sum all "marked/classified 'Inactive'" mentions for the period
    inact_matches = re.findall(
        r"(?:marked|classified\s+as)\s+[‘'\"`]?Inactive[’'\"`]?\s*(?:in\s+[A-Za-z]+\s+\d{4})?|([\d,]+)\s+(?:voters|registrations)\s+(?:were\s+)?(?:classified\s+as|marked)\s+[‘'\"`]?Inactive",
        flat,
        re.IGNORECASE,
    )
    marked_inact = _extract_first_int(
        flat,
        [
            r"total\s+number\s+of\s+voters\s+classified\s+as\s+[‘'\"]?Inactive[’'\"]?.*?were\s+([\d,]+)",
            r"(?:approximately\s+)?([\d,]+)\s+voters\s+were\s+classified\s+as\s+[‘'\"]?Inactive",
            r"ELECT\s+marked\s+([\d,]+)\s+registrations\s+[‘'\"]?Inactive",
            r"Marked\s+Inactive\s+([\d,]+)",
        ],
    )
    _ = inact_matches
    if rem_tot is None:
        parts = [
            v for v in (felon, mental, noncit, deceased, moved_oos, nvra_inact) if v is not None
        ]
        if parts:
            rem_tot = sum(parts)

    t_grp, e_stat, e_exit, post_flag = _eric_status_for("VA", year, None)
    rec = _blank_panel_row()
    rec.update(
        {
            "State_Abbr": "VA",
            "geo_level": "state",
            "county_fips_2022": None,
            "geo_name": "VIRGINIA STATEWIDE",
            "Year": year,
            "Month": None,
            "period_granularity": "annual_sep_aug",
            "period_start_date": f"{year - 1:04d}-09-01",
            "period_end_date": f"{year:04d}-08-31",
            "eric_treatment_group": t_grp,
            "eric_membership_status": e_stat,
            "eric_exit_date": e_exit,
            "post_eric_exit_flag": post_flag,
            "total_registered": reg_tot,
            "new_registrations": new_reg,
            "removed_total": rem_tot,
            "removed_deceased": deceased,
            "removed_felony": felon,
            "removed_mental": mental,
            "removed_noncitizen": noncit,
            "removed_moved_oos": moved_oos,
            "removed_nvra_mail_verif": nvra_inact,
            "marked_inactive": marked_inact,
            "source_artifact": source_name,
        }
    )
    return rec


_MD_COUNTY_LINE_RE = re.compile(
    r"^\s*([A-Z][A-Z\.\'\s\-]+?)\s+"
    r"([\d,]+)\s+([\d,]+)\s+"  # ADDRESS, NAME
    r"([\d,]+)\s+([\d,]+)\s+([\d,]+)\s+"
    r"(?:[\d,]+\s+)?([\d,]+)\s+([\d,]+)\s+([\d,]+)\s+"  # PARTY CHANGES + TOTAL
    r"(?:[\d,]+\s+){4,7}([\d,]+)\s*$"  # ACTIVE REG ending in TOTAL
)


def _parse_md_msr_pdf(
    pdf_bytes: bytes,
    *,
    year: int,
    month: int,
    source_name: str,
    county_lookup: dict[tuple[str, str], str],
) -> list[dict[str, Any]]:
    with tempfile.NamedTemporaryFile(suffix=".pdf", delete=True) as tf:
        tf.write(pdf_bytes)
        tf.flush()
        txt = subprocess.check_output(["pdftotext", "-layout", tf.name, "-"], text=True)
    pages = txt.split("\x0c")
    t_grp, e_stat, e_exit, post_flag = _eric_status_for("MD", year, month)
    p_start = f"{year:04d}-{month:02d}-01"
    p_end = (pd.Timestamp(year=year, month=month, day=1) + pd.offsets.MonthEnd(0)).strftime(
        "%Y-%m-%d"
    )

    out_rows: list[dict[str, Any]] = []

    # Dynamically identify county page vs statewide summary (order flipped between 2020 and 2021)
    county_pages = [p for p in pages if "TOTAL ACTIVE REGISTRATION" in p.upper()]
    summary_pages = [
        p for p in pages if "NEW REGISTRATION BY PARTY" in p.upper() and "REMOVALS" in p.upper()
    ]

    printed_active_tot: int | None = None
    printed_inactive_tot: int | None = None
    _CONT_NUMS_RE = re.compile(r"^\s*[\d,]+(?:\s+[\d,]+)+\s*$")

    for cp in county_pages:
        has_inactive_tail = "INACTIVE" in cp.upper() and "CONF" in cp.upper()
        lines = cp.splitlines()
        idx = 0
        while idx < len(lines):
            ln = lines[idx]
            idx += 1
            s = ln.strip()
            if not s:
                continue
            up_s = s.upper()
            if up_s.startswith("TOTAL"):
                t_nums = [int(t.replace(",", "")) for t in re.findall(r"\b\d[\d,]*\b", s)]
                if len(t_nums) >= 6:
                    if has_inactive_tail and len(t_nums) >= 10:
                        printed_active_tot = t_nums[-3]
                        printed_inactive_tot = t_nums[-1]
                    else:
                        printed_active_tot = t_nums[-1]
                continue
            if up_s.startswith(
                ("MARYLAND", "CHANGES", "ADDRESS", "COUNTY", "STATEWIDE", "6 ", "CONF")
            ):
                continue
            parts = re.split(r"\s{2,}", s)
            if len(parts) < 4:
                continue
            cname_cand = parts[0].strip()
            fips = _lookup_fips("MD", cname_cand, county_lookup)
            if not fips:
                continue
            nums = [
                int(t.replace(",", "")) for t in re.findall(r"\b\d[\d,]*\b", s[len(cname_cand) :])
            ]
            if len(nums) < 6:
                continue

            # Detect 2-line wrapped county rows (e.g. MSR-2026_06.pdf Washington/Wicomico/Worcester
            # where line 1 ends with active_total and line 2 has party counts + conf + inactive).
            cont_nums: list[int] | None = None
            peek = idx
            while peek < len(lines) and not lines[peek].strip():
                peek += 1
            if peek < len(lines) and _CONT_NUMS_RE.match(lines[peek]):
                cont_nums = [
                    int(t.replace(",", "")) for t in re.findall(r"\b\d[\d,]*\b", lines[peek])
                ]
                idx = peek + 1

            addr_chg = nums[0]
            if cont_nums is not None:
                active_tot = nums[-1]
                inactive_tot = (
                    cont_nums[-1] if (has_inactive_tail and len(cont_nums) >= 2) else None
                )
            elif has_inactive_tail and len(nums) >= 10:
                active_tot = nums[-3]
                inactive_tot = nums[-1]
            else:
                active_tot = nums[-1]
                inactive_tot = None

            if inactive_tot is not None and inactive_tot > active_tot:
                raise ValueError(
                    f"MD MSR column-shift detected in {source_name} for {cname_cand}: "
                    f"active={active_tot}, inactive={inactive_tot}."
                )

            rec = _blank_panel_row()
            rec.update(
                {
                    "State_Abbr": "MD",
                    "geo_level": "county",
                    "county_fips_2022": fips,
                    "geo_name": cname_cand.upper(),
                    "Year": year,
                    "Month": month,
                    "period_granularity": "monthly",
                    "period_start_date": p_start,
                    "period_end_date": p_end,
                    "eric_treatment_group": t_grp,
                    "eric_membership_status": e_stat,
                    "eric_exit_date": e_exit,
                    "post_eric_exit_flag": post_flag,
                    "active_registered": active_tot,
                    "inactive_registered": inactive_tot,
                    "address_changes": addr_chg,
                    "source_artifact": source_name,
                }
            )
            out_rows.append(rec)

    # Reconcile parsed MD county totals against printed statewide TOTAL line
    county_rows_md = [r for r in out_rows if r["geo_level"] == "county"]
    if county_rows_md and printed_active_tot is not None:
        sum_act = sum(
            int(r["active_registered"])
            for r in county_rows_md
            if r["active_registered"] is not None
        )
        if sum_act != printed_active_tot:
            raise ValueError(
                f"MD MSR active total mismatch in {source_name}: "
                f"sum(counties)={sum_act} != printed_total={printed_active_tot}."
            )
    if county_rows_md and printed_inactive_tot is not None:
        inacts = [
            int(r["inactive_registered"])
            for r in county_rows_md
            if r["inactive_registered"] is not None
        ]
        if len(inacts) == len(county_rows_md) and sum(inacts) != printed_inactive_tot:
            raise ValueError(
                f"MD MSR inactive total mismatch in {source_name}: "
                f"sum(counties)={sum(inacts)} != printed_total={printed_inactive_tot}."
            )

    if summary_pages:
        p2 = summary_pages[0]
        st_rec = _blank_panel_row()
        st_rec.update(
            {
                "State_Abbr": "MD",
                "geo_level": "state",
                "county_fips_2022": None,
                "geo_name": "MARYLAND STATEWIDE",
                "Year": year,
                "Month": month,
                "period_granularity": "monthly",
                "period_start_date": p_start,
                "period_end_date": p_end,
                "eric_treatment_group": t_grp,
                "eric_membership_status": e_stat,
                "eric_exit_date": e_exit,
                "post_eric_exit_flag": post_flag,
                "source_artifact": source_name,
            }
        )
        # Split side-by-side table lines on Removal reason keywords
        reason_map = {
            "DEATH NOTICE": "removed_deceased",
            "CRIMINAL CONVICTION": "removed_felony",
            "MENTAL INCOMPETENCY": "removed_mental",
            "MOVED OUT OF STATE": "removed_moved_oos",
            "MAIL VERIFICATION (NVRA)": "removed_nvra_mail_verif",
            "CONFIRMATION MAIL": "removed_nvra_mail_verif",
            "DUPLICATE": "removed_duplicate",
            "VOTER REQUEST": "removed_voter_request",
            "BOARD ACTION": "removed_other",
            "OTHER": "removed_other",
        }
        other_acc = 0
        nvra_acc = 0
        has_any_p2 = False
        for ln in p2.splitlines():
            up = ln.upper()
            # Left side: ERIC REPORT or TOTAL new registrations
            if up.strip().startswith("ERIC REPORT"):
                # Take numbers before any removal reason token
                left_seg = re.split(
                    r"(?:DEATH NOTICE|BOARD ACTION|CONFIRMATION|COUNTY TRANSFER|CRIMINAL|"
                    r"DUPLICATE|MAIL VERIF|MENTAL|MOVED OUT|OTHER\s+\d|VOTER REQUEST)",
                    ln,
                    maxsplit=1,
                    flags=re.IGNORECASE,
                )[0]
                nums = [int(t.replace(",", "")) for t in re.findall(r"\b\d[\d,]*\b", left_seg)]
                if len(nums) >= 2:
                    # Second-to-last is TOTAL (last is DUPS)
                    st_rec["eric_report_new_registrations"] = nums[-2]
                    has_any_p2 = True
            if up.strip().startswith("TOTAL"):
                segs = re.split(r"\bTOTAL\b", ln, flags=re.IGNORECASE)
                if len(segs) >= 2:
                    l_nums = [int(t.replace(",", "")) for t in re.findall(r"\b\d[\d,]*\b", segs[1])]
                    if len(l_nums) >= 2:
                        st_rec["new_registrations"] = l_nums[-2]
                        has_any_p2 = True
                if len(segs) >= 3:
                    r_nums = [int(t.replace(",", "")) for t in re.findall(r"\b\d[\d,]*\b", segs[2])]
                    if r_nums:
                        st_rec["removed_total"] = r_nums[-1]
                        has_any_p2 = True

            # Right side: statutory removal reasons
            for kw, target_col in reason_map.items():
                m_kw = re.search(
                    re.escape(kw) + r"\s+((?:[\d,]+\s+)*[\d,]+)\s*$", ln, re.IGNORECASE
                )
                if m_kw:
                    r_nums = [
                        int(t.replace(",", "")) for t in re.findall(r"\b\d[\d,]*\b", m_kw.group(1))
                    ]
                    if r_nums:
                        val = r_nums[-1]
                        if target_col == "removed_other":
                            other_acc += val
                            st_rec["removed_other"] = other_acc
                        elif target_col == "removed_nvra_mail_verif":
                            nvra_acc += val
                            st_rec["removed_nvra_mail_verif"] = nvra_acc
                        else:
                            st_rec[target_col] = val
                        has_any_p2 = True
        if has_any_p2:
            # Sum county active_registered & inactive_registered for statewide totals
            cnty_act = [
                r["active_registered"]
                for r in out_rows
                if r["geo_level"] == "county" and r["active_registered"] is not None
            ]
            if cnty_act:
                st_rec["active_registered"] = int(sum(cnty_act))
            cnty_inact = [
                r["inactive_registered"]
                for r in out_rows
                if r["geo_level"] == "county" and r["inactive_registered"] is not None
            ]
            if cnty_inact and len(cnty_inact) == len(cnty_act):
                st_rec["inactive_registered"] = int(sum(cnty_inact))
            out_rows.append(st_rec)

    return out_rows


def _parse_co_2026_workbooks(
    client: Any,
    county_lookup: dict[tuple[str, str], str],
) -> tuple[list[dict[str, Any]], dict[str, str], list[str]]:
    urls = [CO_NOV_2026_URL, CO_TRANS_2026_URL, CO_AVR_2026_URL]
    hashes: dict[str, str] = {}

    r_nov = client.get(CO_NOV_2026_URL)
    r_nov.raise_for_status()
    hashes["NovemberStatistics2026.xlsx"] = bytes_sha256(r_nov.content)

    r_tr = client.get(CO_TRANS_2026_URL)
    r_tr.raise_for_status()
    hashes["MonthlyTransSourceCounts2026.xlsx"] = bytes_sha256(r_tr.content)

    r_avr = client.get(CO_AVR_2026_URL)
    r_avr.raise_for_status()
    hashes["AVRCounts2026.xlsx"] = bytes_sha256(r_avr.content)

    # Index county x month dicts for CO 2026
    by_cm: dict[tuple[str, int], dict[str, Any]] = {}

    def _ensure_cm(fips: str, cname: str, month_num: int, src: str) -> dict[str, Any]:
        key = (fips, month_num)
        if key not in by_cm:
            t_grp, e_stat, e_exit, post_flag = _eric_status_for("CO", 2026, month_num)
            p_start = f"2026-{month_num:02d}-01"
            p_end = (
                pd.Timestamp(year=2026, month=month_num, day=1) + pd.offsets.MonthEnd(0)
            ).strftime("%Y-%m-%d")
            rec = _blank_panel_row()
            rec.update(
                {
                    "State_Abbr": "CO",
                    "geo_level": "county",
                    "county_fips_2022": fips,
                    "geo_name": cname.upper(),
                    "Year": 2026,
                    "Month": month_num,
                    "period_granularity": "monthly",
                    "period_start_date": p_start,
                    "period_end_date": p_end,
                    "eric_treatment_group": t_grp,
                    "eric_membership_status": e_stat,
                    "eric_exit_date": e_exit,
                    "post_eric_exit_flag": post_flag,
                    "source_artifact": src,
                }
            )
            by_cm[key] = rec
        return by_cm[key]

    # 1. NovemberStatistics2026.xlsx (Status sheet -> Month=11 active/inactive/total)
    with pd.ExcelFile(io.BytesIO(r_nov.content), engine="calamine") as xf:
        df_s = pd.read_excel(xf, sheet_name="Status", header=1)
        for rec_in in df_s.to_dict("records"):
            cname = str(rec_in.get("County") or "").strip()
            if not cname or cname.lower() in {"total", "statewide", "nan"}:
                continue
            fips = _lookup_fips("CO", cname, county_lookup)
            if not fips:
                continue
            row = _ensure_cm(fips, cname, 11, "CO_2026_Nov_Trans_AVR")
            act = pd.to_numeric(rec_in.get("Active"), errors="coerce")
            inact = pd.to_numeric(rec_in.get("Inactive"), errors="coerce")
            tot = pd.to_numeric(rec_in.get("Total"), errors="coerce")
            row["active_registered"] = int(act) if pd.notna(act) else None
            row["inactive_registered"] = int(inact) if pd.notna(inact) else None
            row["total_registered"] = int(tot) if pd.notna(tot) else None

    # 2. MonthlyTransSourceCounts2026.xlsx (11 monthly tabs -> new voter-eligible regs + updates)
    with pd.ExcelFile(io.BytesIO(r_tr.content), engine="calamine") as xf:
        for sname in xf.sheet_names:
            m_tok = str(sname).strip().split("_")[0].split(" ")[0].lower()
            m_num = MONTH_NAME_TO_NUM.get(m_tok)
            if m_num is None:
                continue
            df_t = pd.read_excel(xf, sheet_name=sname)
            first_col = df_t.columns[0]
            # The last column, Grand Total, adds up the others.
            *num_cols, total_col = df_t.columns[1:]
            if str(total_col).strip().lower() != "grand total":
                raise ValueError(f"Colorado {sname}: the last column is {total_col}, not a total.")
            cur_fips = None
            cur_cname = ""
            for _, r in df_t.iterrows():
                lbl = str(r[first_col] if pd.notna(r[first_col]) else "").strip()
                if not lbl or lbl.upper() in {"TOTAL", "GRAND TOTAL", "STATEWIDE"}:
                    continue
                if lbl.upper() in {
                    "PREREG NEW",
                    "PREREG UPDATE",
                    "VOTER ELIGIBLE NEW",
                    "VOTER ELIGIBLE UPDATE",
                }:
                    if cur_fips is None:
                        continue
                    vals = [pd.to_numeric(r[c], errors="coerce") for c in num_cols]
                    row_sum = int(sum(int(v) for v in vals if pd.notna(v)))
                    if row_sum != r[total_col]:
                        raise ValueError(
                            f"Colorado {sname}, {cur_cname}, {lbl}: the sources add up to "
                            f"{row_sum}, but the total is {r[total_col]}."
                        )
                    rec = _ensure_cm(cur_fips, cur_cname, m_num, "CO_2026_Nov_Trans_AVR")
                    if lbl.upper() == "VOTER ELIGIBLE NEW":
                        rec["new_registrations"] = row_sum
                    elif lbl.upper() == "VOTER ELIGIBLE UPDATE":
                        rec["address_changes"] = row_sum
                else:
                    fips = _lookup_fips("CO", lbl, county_lookup)
                    cur_fips = fips
                    cur_cname = lbl

    # 3. AVRCounts2026.xlsx (11 monthly tabs -> sum daily AVR registrations per county)
    with pd.ExcelFile(io.BytesIO(r_avr.content), engine="calamine") as xf:
        for sname in xf.sheet_names:
            m_tok = str(sname).strip().split(" ")[0].split("_")[0].lower()
            m_num = MONTH_NAME_TO_NUM.get(m_tok)
            if m_num is None:
                continue
            raw = pd.read_excel(xf, sheet_name=sname, header=None)
            hdr_i = 1
            for ri in range(min(5, len(raw))):
                if any(
                    str(v).strip().lower() == "county"
                    for v in raw.iloc[ri].tolist()[:3]
                    if pd.notna(v)
                ):
                    hdr_i = ri
                    break
            # Find first block (county in col 0, daily counts until blank col)
            hdr_vals = raw.iloc[hdr_i].tolist()
            end_col = len(hdr_vals)
            for ci in range(1, len(hdr_vals)):
                if pd.isna(hdr_vals[ci]) or str(hdr_vals[ci]).strip().lower() == "county":
                    end_col = ci
                    break
            for ri in range(hdr_i + 1, len(raw)):
                vals = raw.iloc[ri].tolist()
                cname = str(vals[0] if pd.notna(vals[0]) else "").strip()
                if not cname or cname.lower() in {"total", "grand total", "statewide", "nan"}:
                    continue
                fips = _lookup_fips("CO", cname, county_lookup)
                if not fips:
                    continue
                day_nums = [pd.to_numeric(vals[ci], errors="coerce") for ci in range(1, end_col)]
                # Exclude a trailing "Total" column if present
                if end_col > 2 and str(hdr_vals[end_col - 1]).strip().lower() == "total":
                    avr_tot = int(day_nums[-1]) if pd.notna(day_nums[-1]) else 0
                else:
                    avr_tot = int(sum(int(v) for v in day_nums if pd.notna(v)))
                rec = _ensure_cm(fips, cname, m_num, "CO_2026_Nov_Trans_AVR")
                rec["avr_registrations"] = avr_tot

    return list(by_cm.values()), hashes, urls


def _build_jansa_dori(client: Any) -> tuple[pd.DataFrame, str, str]:
    url = f"{DV_FILE_BASE}/{JANSA_DORI_FID}"
    r = client.get(url)
    r.raise_for_status()
    sha = bytes_sha256(r.content)
    raw = pd.read_csv(io.BytesIO(r.content), sep="\t")
    df = pd.DataFrame(
        {
            "State_Abbr": raw["state"].map(state_to_abbr),
            "Year": pd.to_numeric(raw["year"], errors="coerce").astype("Int64"),
            "online_reg": pd.to_numeric(raw["online"], errors="coerce").astype("Int64"),
            "edr": pd.to_numeric(raw["edr"], errors="coerce").astype("Int64"),
            "prereg": pd.to_numeric(raw["prereg"], errors="coerce").astype("Int64"),
            "portability": pd.to_numeric(raw["port"], errors="coerce").astype("Int64"),
            "deadline_days": pd.to_numeric(raw["deadline"], errors="coerce"),
            "avr": pd.to_numeric(raw["avr"], errors="coerce").astype("Int64"),
            "opt_out_avr": pd.to_numeric(raw["oo_avr"], errors="coerce").astype("Int64"),
            "eric_member": pd.to_numeric(raw["eric"], errors="coerce").astype("Int64"),
            "ord_deadline": pd.to_numeric(raw["ord_deadline"], errors="coerce"),
            "fdori": pd.to_numeric(raw["fdori"], errors="coerce"),
            "odori": pd.to_numeric(raw["odori"], errors="coerce"),
            "data_license": "CC0-1.0",
        }
    )
    df = df[df["State_Abbr"].notna() & df["Year"].notna()].copy()
    return df, sha, url


def _summarize_mcdonald_arm(
    state: str,
    stratum: str,
    arm_label: str,
    stats: dict[str, int],
) -> dict[str, Any]:
    n_elig = stats["n_elig"]
    n_reg = stats["n_reg"]
    n_turn = stats["n_turn"]
    n_tar_den = stats["n_tar_den"]
    n_tar_num = stats["n_tar_num"]
    n_dem = stats["n_dem"]
    n_rep = stats["n_rep"]
    n_oth = stats["n_oth"]
    two_p = n_dem + n_rep
    all_counts = (n_elig, n_reg, n_turn, n_tar_den, n_tar_num, n_dem, n_rep, n_oth)
    # Fail-closed k >= 11 check across ALL count columns (suppress full arm if any cell 1..10)
    sup = any(0 < c < 11 for c in all_counts)
    return {
        "State_Abbr": state,
        "stratum_name": stratum,
        "treatment_arm": arm_label,
        "eligible_n": None if sup else n_elig,
        "registered_n": None if sup else n_reg,
        "registration_rate": np.nan if (sup or n_elig <= 0) else round(n_reg / n_elig, 6),
        "turnout_n": None if sup else n_turn,
        "turnout_rate_all": np.nan if (sup or n_elig <= 0) else round(n_turn / n_elig, 6),
        "turnout_among_registered_denom_n": None if sup else n_tar_den,
        "turnout_among_registered_n": None if sup else n_tar_num,
        "turnout_among_registered_rate": (
            np.nan if (sup or n_tar_den <= 0) else round(n_tar_num / n_tar_den, 6)
        ),
        "dem_registered_n": None if sup else n_dem,
        "rep_registered_n": None if sup else n_rep,
        "other_registered_n": None if sup else n_oth,
        "rep_two_party_reg_share": np.nan if (sup or two_p <= 0) else round(n_rep / two_p, 6),
        "is_k11_suppressed": sup,
        "data_license": "CC0-1.0",
    }


def _build_mcdonald_rct_summary(
    client: Any,
) -> tuple[pd.DataFrame, dict[str, str], list[str], list[str]]:
    """Stream NV tab (15 MB) + PA dta (244 MB), aggregate to zero-PII RCT arm totals, shred."""
    stage = Path(tempfile.mkdtemp(prefix="w7e_mcdonald_rct_", dir="/private/tmp"))
    os.chmod(stage, 0o700)
    hashes: dict[str, str] = {}
    urls: list[str] = []
    shredded: list[str] = []
    rows: list[dict[str, Any]] = []

    def _empty_acc() -> dict[str, int]:
        return {
            "n_elig": 0,
            "n_reg": 0,
            "n_turn": 0,
            "n_tar_den": 0,
            "n_tar_num": 0,
            "n_dem": 0,
            "n_rep": 0,
            "n_oth": 0,
        }

    def _accum_chunk(acc: dict[str, int], chunk: pd.DataFrame) -> None:
        if chunk.empty:
            return
        acc["n_elig"] += int(len(chunk))
        reg = pd.to_numeric(chunk["registration"], errors="coerce")
        trn = pd.to_numeric(chunk["turnout"], errors="coerce")
        tar = pd.to_numeric(chunk["turnoutamongregistered"], errors="coerce")
        rep = pd.to_numeric(chunk["republican"], errors="coerce")
        acc["n_reg"] += int((reg == 1).sum())
        acc["n_turn"] += int((trn == 1).sum())
        acc["n_tar_den"] += int(tar.notna().sum())
        acc["n_tar_num"] += int((tar == 1).sum())
        # Two-party republican indicator (1=Rep, 0=Dem among registered two-party)
        acc["n_rep"] += int((rep == 1).sum())
        acc["n_dem"] += int((rep == 0).sum())
        if "party3cats" in chunk.columns:
            p3 = chunk["party3cats"].astype(str).str.lower()
            n_reg_c = int((reg == 1).sum())
            n_2p = int((rep == 1).sum()) + int((rep == 0).sum())
            acc["n_oth"] += max(0, n_reg_c - n_2p)
            _ = p3

    try:
        # 1. NV data.tab (15 MB)
        nv_url = f"{DV_FILE_BASE}/{MCDONALD_NV_FID}"
        urls.append(nv_url)
        nv_path = stage / "NV_data.tab"
        _, sha_nv, _ = download_stream_to_file(client, nv_url, nv_path, mode=0o600)
        hashes["NV data.tab"] = sha_nv
        try:
            nv_acc: dict[int, dict[str, int]] = {0: _empty_acc(), 1: _empty_acc()}
            for chunk in pd.read_csv(
                nv_path,
                sep="\t",
                usecols=[
                    "control_or_treat_allcases",
                    "registration",
                    "turnout",
                    "turnoutamongregistered",
                    "republican",
                    "party3cats",
                ],
                chunksize=100_000,
            ):
                t_col = pd.to_numeric(chunk["control_or_treat_allcases"], errors="coerce")
                for arm_val in (0, 1):
                    _accum_chunk(nv_acc[arm_val], chunk[t_col == arm_val])
            for arm_val, arm_lbl in ((0, "control"), (1, "treatment")):
                rows.append(_summarize_mcdonald_arm("NV", "statewide", arm_lbl, nv_acc[arm_val]))
        finally:
            secure_shred_file(nv_path)
            shredded.append("NV data.tab")
            assert not nv_path.exists()

        # 2. PA data.dta (244 MB) -> stream-and-shred inside try/finally
        assert_disk_headroom(stage, min_free_gib=MIN_FREE_DISK_GIB)
        pa_url = f"{DV_FILE_BASE}/{MCDONALD_PA_FID}"
        urls.append(pa_url)
        pa_path = stage / "PA_data.dta"
        _, sha_pa, _ = download_stream_to_file(client, pa_url, pa_path, mode=0o600)
        hashes["PA data.dta"] = sha_pa
        try:
            pa_strata = ("all_pa", "philly", "lehigh", "berks", "restofstate")
            pa_acc: dict[tuple[str, int], dict[str, int]] = {
                (st_n, arm_v): _empty_acc() for st_n in pa_strata for arm_v in (0, 1)
            }
            pa_cols = [
                "control_or_treat_allcases",
                "registration",
                "turnout",
                "turnoutamongregistered",
                "republican",
                "party3cats",
                "philly",
                "lehigh",
                "berks",
                "restofstate",
            ]
            reader = pd.read_stata(
                pa_path, columns=pa_cols, chunksize=150_000, convert_categoricals=False
            )
            for chunk in reader:
                t_col = pd.to_numeric(chunk["control_or_treat_allcases"], errors="coerce")
                for arm_val in (0, 1):
                    sub = chunk[t_col == arm_val]
                    if sub.empty:
                        continue
                    _accum_chunk(pa_acc[("all_pa", arm_val)], sub)
                    for st_n in ("philly", "lehigh", "berks", "restofstate"):
                        s_mask = pd.to_numeric(sub[st_n], errors="coerce") == 1
                        if s_mask.any():
                            _accum_chunk(pa_acc[(st_n, arm_val)], sub[s_mask])
            for st_n in pa_strata:
                for arm_val, arm_lbl in ((0, "control"), (1, "treatment")):
                    rows.append(
                        _summarize_mcdonald_arm("PA", st_n, arm_lbl, pa_acc[(st_n, arm_val)])
                    )
        finally:
            secure_shred_file(pa_path)
            shredded.append("PA data.dta")
            assert not pa_path.exists()
    finally:
        secure_shred_dir(stage)

    return pd.DataFrame(rows), hashes, urls, shredded


def run_track3_eric_exit(
    out_dir: Path,
    *,
    dim_county_parquet: Path,
) -> dict[str, Any]:
    out_root = Path(out_dir).resolve()
    out_root.mkdir(parents=True, exist_ok=True)
    assert_disk_headroom(out_root, min_free_gib=MIN_FREE_DISK_GIB)
    _, county_lookup = load_dim_county_lookup(dim_county_parquet)

    panel_rows: list[dict[str, Any]] = []
    panel_hashes: dict[str, str] = {}
    panel_urls: list[str] = []
    state_row_counts: dict[str, int] = {}

    with build_http_client(timeout=180.0) as client:
        # 1. Florida 2017-2026 county x month New & Removed Voters
        fl_rows: list[dict[str, Any]] = []
        r_fl26 = client.get(FL_2026_XLSX_URL)
        r_fl26.raise_for_status()
        panel_urls.append(FL_2026_XLSX_URL)
        panel_hashes["fl_new_removed_2026.xlsx"] = bytes_sha256(r_fl26.content)
        fl_rows.extend(
            _parse_fl_workbook(
                r_fl26.content,
                year=2026,
                source_name="new-and-removed-voters-by-county-2026.xlsx",
                county_lookup=county_lookup,
            )
        )
        for yr, zurl in FL_ARCHIVE_ZIPS:
            rz = client.get(zurl)
            rz.raise_for_status()
            panel_urls.append(zurl)
            panel_hashes[f"fl_archive_{yr}.zip"] = bytes_sha256(rz.content)
            with zipfile.ZipFile(io.BytesIO(rz.content)) as zf:
                cand = [
                    n
                    for n in zf.namelist()
                    if ("new" in n.lower() and "remov" in n.lower())
                    and n.lower().endswith((".xlsx", ".xls"))
                ]
                if cand:
                    fl_rows.extend(
                        _parse_fl_workbook(
                            zf.read(cand[0]),
                            year=yr,
                            source_name=Path(cand[0]).name,
                            county_lookup=county_lookup,
                        )
                    )
        panel_rows.extend(fl_rows)
        state_row_counts["FL"] = len(fl_rows)

        # 2. Virginia 2018-2025 Annual List Maintenance Reports
        va_rows: list[dict[str, Any]] = []
        for yr, vurl in VA_MAINT_PDFS:
            rv = client.get(vurl)
            rv.raise_for_status()
            panel_urls.append(vurl)
            fname = vurl.split("/")[-1]
            panel_hashes[fname] = bytes_sha256(rv.content)
            va_rows.append(_parse_va_annual_pdf(rv.content, year=yr, source_name=fname))
        panel_rows.extend(va_rows)
        state_row_counts["VA"] = len(va_rows)

        # 3. Maryland 2018-2026 Monthly MSR PDFs (active ERIC control straddling FL/VA 2023 exits)
        md_rows: list[dict[str, Any]] = []
        r_md_idx = client.get(MD_VR_STATS_URL)
        r_md_idx.raise_for_status()
        panel_urls.append(MD_VR_STATS_URL)
        md_links: dict[tuple[int, int], str] = {}
        for href in re.findall(r'href="([^"]+)"', r_md_idx.text):
            m = re.search(r"MSR[-_](20\d{2})[-_](\d{2})\.pdf$", href, re.IGNORECASE)
            if m:
                yr_m, mo_m = int(m.group(1)), int(m.group(2))
                if 2018 <= yr_m <= 2026 and 1 <= mo_m <= 12:
                    md_links[(yr_m, mo_m)] = urljoin(MD_VR_STATS_URL, href)
        md_months_parsed = 0
        for (yr_m, mo_m), pdf_url in sorted(md_links.items()):
            try:
                rp = client.get(pdf_url, timeout=45.0)
                if rp.status_code != 200 or not rp.content.startswith(b"%PDF"):
                    continue
                fname = pdf_url.split("/")[-1]
                panel_hashes[fname] = bytes_sha256(rp.content)
                parsed_md = _parse_md_msr_pdf(
                    rp.content,
                    year=yr_m,
                    month=mo_m,
                    source_name=fname,
                    county_lookup=county_lookup,
                )
                if parsed_md:
                    md_rows.extend(parsed_md)
                    md_months_parsed += 1
            except Exception:
                continue
        panel_rows.extend(md_rows)
        state_row_counts["MD"] = len(md_rows)

        # 4. Colorado 2026 active ERIC control workbooks
        co_rows, co_hashes, co_urls = _parse_co_2026_workbooks(client, county_lookup)
        panel_urls.extend(co_urls)
        panel_hashes.update(co_hashes)
        panel_rows.extend(co_rows)
        state_row_counts["CO"] = len(co_rows)

        df_panel = pd.DataFrame(panel_rows)
        int_cols = [
            "Year",
            "Month",
            "active_registered",
            "inactive_registered",
            "total_registered",
            "new_registrations",
            "eric_report_new_registrations",
            "avr_registrations",
            "address_changes",
            "removed_active",
            "removed_inactive",
            "removed_total",
            "removed_deceased",
            "removed_felony",
            "removed_mental",
            "removed_noncitizen",
            "removed_moved_oos",
            "removed_nvra_mail_verif",
            "removed_duplicate",
            "removed_voter_request",
            "removed_other",
            "marked_inactive",
        ]
        for ic in int_cols:
            df_panel[ic] = pd.to_numeric(df_panel[ic], errors="coerce").astype("Int64")
        df_panel["post_eric_exit_flag"] = df_panel["post_eric_exit_flag"].astype(bool)

        pq_panel, _ = write_parquet_and_receipt(
            df_panel,
            out_root / "eric_exit_multistate_panel_2009_2026.parquet",
            schema=SCHEMA_ERIC_PANEL,
            source_urls=panel_urls,
            entity_grain="voter_aggregate",
            raw_sha256=panel_hashes,
            extra_meta={
                "states": sorted(df_panel["State_Abbr"].dropna().unique().tolist()),
                "state_row_counts": state_row_counts,
                "md_months_parsed": md_months_parsed,
                "year_min": int(df_panel["Year"].min()),
                "year_max": int(df_panel["Year"].max()),
                "eric_exit_dates": {"FL": "2023-03-06", "VA": "2023-05-11"},
                "eric_controls": ["MD", "CO"],
            },
        )

        # 5. Jansa (2026) DORI 2004-2024
        df_dori, sha_dori, url_dori = _build_jansa_dori(client)
        pq_dori, _ = write_parquet_and_receipt(
            df_dori,
            out_root / "jansa_dori_2004_2024.parquet",
            schema=SCHEMA_JANSA_DORI,
            source_urls=[url_dori],
            entity_grain="voter_aggregate",
            raw_sha256={"Registration_Indicators_and_DORI_Estimates_2004-2024.tab": sha_dori},
            extra_meta={
                "doi": "doi:10.7910/DVN/LZNTJS",
                "data_license": "CC0-1.0",
                "states": int(df_dori["State_Abbr"].nunique()),
                "year_min": int(df_dori["Year"].min()),
                "year_max": int(df_dori["Year"].max()),
            },
        )

        # 6. McDonald et al. (2026) PA/NV ERIC EBU RCT Summary
        df_rct, rct_hashes, rct_urls, rct_shredded = _build_mcdonald_rct_summary(client)
        pq_rct, _ = write_parquet_and_receipt(
            df_rct,
            out_root / "mcdonald_eric_ebu_rct_summary.parquet",
            schema=SCHEMA_MCDONALD_RCT,
            source_urls=rct_urls,
            entity_grain="voter_aggregate",
            raw_sha256=rct_hashes,
            extra_meta={
                "doi": "doi:10.7910/DVN/YDQ7WH",
                "data_license": "CC0-1.0",
                "raw_individual_files_shredded": rct_shredded,
                "raw_individual_files_retained": 0,
            },
        )

    return {
        "eric_exit_multistate_panel_2009_2026": {
            "artifact": pq_panel.name,
            "rows": int(len(df_panel)),
            "state_row_counts": state_row_counts,
            "md_months_parsed": md_months_parsed,
            "year_min": int(df_panel["Year"].min()),
            "year_max": int(df_panel["Year"].max()),
        },
        "jansa_dori_2004_2024": {
            "artifact": pq_dori.name,
            "rows": int(len(df_dori)),
            "states": int(df_dori["State_Abbr"].nunique()),
            "year_min": int(df_dori["Year"].min()),
            "year_max": int(df_dori["Year"].max()),
        },
        "mcdonald_eric_ebu_rct_summary": {
            "artifact": pq_rct.name,
            "rows": int(len(df_rct)),
            "shredded_raw_files": rct_shredded,
        },
    }


def main() -> int:
    ap = argparse.ArgumentParser(description="Build Track 3 ERIC-exit natural experiment Parquets.")
    ap.add_argument("--out-dir", type=Path, required=True)
    ap.add_argument("--dim-county-parquet", type=Path, required=True)
    args = ap.parse_args()
    summary = run_track3_eric_exit(args.out_dir, dim_county_parquet=args.dim_county_parquet)
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
