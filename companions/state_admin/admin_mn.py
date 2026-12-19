"""Dual-tier connector for Minnesota GIS results (Tier A) and local MN SOS workbooks (Tier C).

Strict tier isolation:
- **Tier A** (``paths_for(data_dir, tier="A", subdir="state_admin/admin_mn")``):
  Zero-WAF ArcGIS REST feeds covering all 87 MN counties (``27001``-``27173``):
  1. MN Enterprise GIS ``bdry_electionresults_2022_2030/FeatureServer/0`` (2024G) & ``/1`` (2022G),
     carrying rich administrative fields (``tabmodel``, ``reg7am``, ``edr``, ``signatures``,
     ``ab_mb``, ``fedonlyab``, ``presonlyab``, ``totvoting``).
  2. MN 2026G Precinct Results GIS ``election2026_results/FeatureServer/0`` (contest totals
     ``MNGOVTOT``/``USSENTOT``/``USREPTOT``/``MNSENTOT``/``MNLEGTOT``; omits 2022/2024 admin
     fields, flagged explicitly via ``has_admin_fields=False``).
- **Tier C** (``paths_for(data_dir, tier="C", subdir="state_admin/admin_mn")``):
  Local reader (via ``python-calamine``, zero network requests) for browser-harvested MN SOS
  Excel workbooks behind the Radware CAPTCHA portal:
  - ``statewide-absentee-voting-statistics-2014-to-2026.xlsx``
  - ``minnesota-voter-registration-by-county-since-2000.xlsx``
  - ``june-1-2026-registered-voter-counts-by-precinct.xlsx``
  - ``minnesota-election-statistics-1950-to-2024.xlsx``
  - ``2024-general-federal-state-results-by-precinct-official.xlsx`` (county voting equipment)
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
import json
import os
from pathlib import Path
import re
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
    fetch_arcgis_paginated,
    paths_for,
    receipt_path_for,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from companions.state_admin._helpers import (
    build_state_admin_spec,
    list_excel_sheets_calamine,
    normalize_county_name,
    read_excel_calamine,
    strip_staff_pii_columns,
)
from eavs.download import blocked_network_transport
from eavs.io import apply_arrow_schema, clean_opt_str_scalar, file_sha256, write_text_atomic

CONNECTOR_NAME: str = "state_admin_mn"
CONNECTOR_TIER_GIS: ConnectorTier = "A"
CONNECTOR_TIER_LOCAL: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "state_admin/admin_mn"

STATE_ABBR: str = "MN"
STATE_FIPS: str = "27"

MN_GIS_2024_URL: str = (
    "https://enterprise.gisdata.mn.gov/aghost/rest/services/us_mn_state_sos/"
    "bdry_electionresults_2022_2030/FeatureServer/0"
)
MN_GIS_2022_URL: str = (
    "https://enterprise.gisdata.mn.gov/aghost/rest/services/us_mn_state_sos/"
    "bdry_electionresults_2022_2030/FeatureServer/1"
)
MN_GIS_2026_URL: str = (
    "https://services2.arcgis.com/BLy9fHcJU1W8LU8M/arcgis/rest/services/"
    "election2026_results/FeatureServer/0"
)
MN_GIS_LAYER_URLS: dict[int, str] = {
    2022: MN_GIS_2022_URL,
    2024: MN_GIS_2024_URL,
    2026: MN_GIS_2026_URL,
}

MN_GIS_2022_OUT_FIELDS: str = (
    "vtdid,pctname,pctcode,mcdname,mcdfips,countyname,countycode,countyfips,"
    "congdist,mnsendist,mnlegdist,tabmodel,mailballot,reg7am,edr,signatures,"
    "ab_mb,fedonlyab,totvoting,mngovtotal,usreptotal"
)
MN_GIS_2024_OUT_FIELDS: str = (
    "vtdid,pctname,pctcode,mcdname,mcdfips,countyname,countycode,countyfips,"
    "congdist,mnsendist,mnlegdist,tabmodel,mailballot,reg7am,edr,signatures,"
    "ab_mb,fedonlyab,presonlyab,totvoting,usprstotal,ussentotal"
)
MN_GIS_2026_OUT_FIELDS: str = (
    "vtdid,pctname,pctcode,mcdname,mcdfips,countyname,countycode,countyfips,"
    "congdist,mnsendist,mnlegdist,MNGOVTOT,USSENTOT,USREPTOT,MNSENTOT,MNLEGTOT"
)
MN_GIS_YEAR_OUT_FIELDS: dict[int, str] = {
    2022: MN_GIS_2022_OUT_FIELDS,
    2024: MN_GIS_2024_OUT_FIELDS,
    2026: MN_GIS_2026_OUT_FIELDS,
}

# Official 87 Minnesota counties in exact Census alphabetical order (27001, 27003, ..., 27173).
MN_COUNTIES_ORDERED: tuple[str, ...] = (
    "AITKIN",
    "ANOKA",
    "BECKER",
    "BELTRAMI",
    "BENTON",
    "BIG STONE",
    "BLUE EARTH",
    "BROWN",
    "CARLTON",
    "CARVER",
    "CASS",
    "CHIPPEWA",
    "CHISAGO",
    "CLAY",
    "CLEARWATER",
    "COOK",
    "COTTONWOOD",
    "CROW WING",
    "DAKOTA",
    "DODGE",
    "DOUGLAS",
    "FARIBAULT",
    "FILLMORE",
    "FREEBORN",
    "GOODHUE",
    "GRANT",
    "HENNEPIN",
    "HOUSTON",
    "HUBBARD",
    "ISANTI",
    "ITASCA",
    "JACKSON",
    "KANABEC",
    "KANDIYOHI",
    "KITTSON",
    "KOOCHICHING",
    "LAC QUI PARLE",
    "LAKE",
    "LAKE OF THE WOODS",
    "LE SUEUR",
    "LINCOLN",
    "LYON",
    "MCLEOD",
    "MAHNOMEN",
    "MARSHALL",
    "MARTIN",
    "MEEKER",
    "MILLE LACS",
    "MORRISON",
    "MOWER",
    "MURRAY",
    "NICOLLET",
    "NOBLES",
    "NORMAN",
    "OLMSTED",
    "OTTER TAIL",
    "PENNINGTON",
    "PINE",
    "PIPESTONE",
    "POLK",
    "POPE",
    "RAMSEY",
    "RED LAKE",
    "REDWOOD",
    "RENVILLE",
    "RICE",
    "ROCK",
    "ROSEAU",
    "ST LOUIS",
    "SCOTT",
    "SHERBURNE",
    "SIBLEY",
    "STEARNS",
    "STEELE",
    "STEVENS",
    "SWIFT",
    "TODD",
    "TRAVERSE",
    "WABASHA",
    "WADENA",
    "WASECA",
    "WASHINGTON",
    "WATONWAN",
    "WILKIN",
    "WINONA",
    "WRIGHT",
    "YELLOW MEDICINE",
)
MN_COUNTY_NAME_TO_FIPS: dict[str, str] = {
    name: f"27{2 * idx + 1:03d}" for idx, name in enumerate(MN_COUNTIES_ORDERED)
}
MN_COUNTY_NAME_TO_FIPS["SAINT LOUIS"] = "27137"
MN_COUNTY_CODE_TO_FIPS: dict[int, str] = {
    idx + 1: f"27{2 * idx + 1:03d}" for idx in range(len(MN_COUNTIES_ORDERED))
}

MN_GIS_PRECINCT_SCHEMA: pa.Schema = pa.schema(
    [
        ("election_year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_code", pa.int64()),
        ("county_name", pa.string()),
        ("vtd_id", pa.string()),
        ("precinct_code", pa.string()),
        ("precinct_name", pa.string()),
        ("mcd_name", pa.string()),
        ("mcd_fips", pa.string()),
        ("cong_dist", pa.string()),
        ("mn_sen_dist", pa.string()),
        ("mn_leg_dist", pa.string()),
        ("tabmodel", pa.string()),
        ("mail_ballot_flag", pa.string()),
        ("reg_7am", pa.int64()),
        ("edr", pa.int64()),
        ("signatures", pa.int64()),
        ("ab_mb", pa.int64()),
        ("fed_only_ab", pa.int64()),
        ("pres_only_ab", pa.int64()),
        ("tot_voting", pa.int64()),
        ("top_contest_total", pa.int64()),
        ("has_admin_fields", pa.bool_()),
    ]
)

MN_SOS_ABSENTEE_SCHEMA: pa.Schema = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("election_label", pa.string()),
        ("election_year", pa.int64()),
        ("election_type", pa.string()),
        ("category", pa.string()),
        ("ballot_count", pa.int64()),
    ]
)

MN_SOS_COUNTY_VR_SCHEMA: pa.Schema = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("snapshot_date", pa.string()),
        ("registered_voters", pa.int64()),
    ]
)

MN_SOS_PRECINCT_VR_SCHEMA: pa.Schema = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("snapshot_date", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_id", pa.int64()),
        ("county_name", pa.string()),
        ("precinct_code", pa.string()),
        ("precinct_name", pa.string()),
        ("registered_voters", pa.int64()),
    ]
)

MN_SOS_TURNOUT_HISTORY_SCHEMA: pa.Schema = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("election_year", pa.int64()),
        ("election_type", pa.string()),
        ("eligible_voters_est", pa.int64()),
        ("voters_count", pa.int64()),
        ("turnout_pct", pa.float64()),
        ("edr_count", pa.int64()),
        ("edr_pct", pa.float64()),
    ]
)

MN_SOS_EQUIPMENT_SCHEMA: pa.Schema = pa.schema(
    [
        ("election_year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_code", pa.int64()),
        ("county_name", pa.string()),
        ("absentee_mail_equipment", pa.string()),
        ("assistive_equipment", pa.string()),
    ]
)

_MN_BRIDGE_REL = (
    RelationshipSpec(
        from_columns=("county_fips_2022",),
        to_dataset="dim_county_2022",
        to_columns=("county_fips_2022",),
        relationship_type="foreignKey",
        cardinality="many_to_one",
        description="Minnesota 87-county FIPS join (27001-27173).",
    ),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "mn_gis_precinct_results": build_state_admin_spec(
        dataset_id="state_admin_mn_gis_precinct_results",
        table_name="mn_gis_precinct_results",
        tier="A",
        primary_key=("election_year", "vtd_id"),
        relationships=_MN_BRIDGE_REL,
        caveats=(
            "2022G and 2024G layers come from MN Enterprise GIS with full admin fields "
            "(reg7am, edr, signatures, ab_mb, tabmodel); 2026G ArcGIS layer provides contest "
            "totals only (has_admin_fields=False).",
        ),
        description=(
            "Minnesota zero-WAF ArcGIS precinct election results and 2022/2024 admin metrics."
        ),
    ),
    "mn_sos_absentee_statewide": build_state_admin_spec(
        dataset_id="state_admin_mn_sos_absentee_statewide",
        table_name="mn_sos_absentee_statewide",
        tier="C",
        primary_key=("election_label", "category"),
        caveats=("Tier C local reader for Radware-WAF harvested MN SOS Excel workbooks.",),
        description="Minnesota SOS statewide absentee ballot statistics (2014-2026).",
    ),
    "mn_sos_county_vr_history": build_state_admin_spec(
        dataset_id="state_admin_mn_sos_county_vr_history",
        table_name="mn_sos_county_vr_history",
        tier="C",
        primary_key=("county_fips_2022", "snapshot_date"),
        relationships=_MN_BRIDGE_REL,
        caveats=("Tier C local reader for MN SOS county voter registration history since 2000.",),
        description="Minnesota SOS county-level registered voter snapshots since 2000.",
    ),
    "mn_sos_precinct_vr_2026": build_state_admin_spec(
        dataset_id="state_admin_mn_sos_precinct_vr_2026",
        table_name="mn_sos_precinct_vr_2026",
        tier="C",
        primary_key=("snapshot_date", "county_fips_2022", "precinct_code"),
        relationships=_MN_BRIDGE_REL,
        caveats=("Tier C local reader for June 1, 2026 precinct registered voter counts.",),
        description="Minnesota SOS precinct registered voter counts (June 2026 snapshot).",
    ),
    "mn_sos_turnout_history": build_state_admin_spec(
        dataset_id="state_admin_mn_sos_turnout_history",
        table_name="mn_sos_turnout_history",
        tier="C",
        primary_key=("election_year", "election_type"),
        caveats=("'No data' cells in early years (1950-1972 EDR) are parsed as null.",),
        description="Minnesota SOS statewide turnout and Election Day Registration (1950-2024).",
    ),
    "mn_sos_county_equipment_2024": build_state_admin_spec(
        dataset_id="state_admin_mn_sos_county_equipment_2024",
        table_name="mn_sos_county_equipment_2024",
        tier="C",
        primary_key=("election_year", "county_fips_2022"),
        relationships=_MN_BRIDGE_REL,
        caveats=("Tier C local reader for MN SOS 2024G Voting-Equipment-by-County sheet.",),
        description="Minnesota SOS 2024 county absentee/mail and assistive voting equipment.",
    ),
}


@dataclass(frozen=True)
class MnGisBuildResult:
    """Outputs from Tier A :func:`run_admin_mn_gis`."""

    paths: CompanionPaths
    parquet_path: Path
    receipt_path: Path
    row_count: int
    years_built: tuple[int, ...]


@dataclass(frozen=True)
class MnLocalSosBuildResult:
    """Outputs from Tier C :func:`run_admin_mn_local_sos`."""

    paths: CompanionPaths
    parquets: dict[str, Path]
    receipts: dict[str, Path]
    row_counts: dict[str, int]


def resolve_mn_county_fips(
    county_name: str | None = None,
    *,
    county_code: int | None = None,
    raw_fips: object = None,
) -> str | None:
    """Resolve an MN county name, 1..87 county code, or raw county FIPS to ``27xxx``."""
    raw_s = clean_opt_str_scalar(raw_fips)
    if raw_s is not None:
        digits = re.sub(r"\D", "", raw_s.removesuffix(".0"))
        if len(digits) == 5 and digits.startswith("27"):
            return digits
        if len(digits) in (1, 2, 3) and digits.isdigit():
            cand = f"27{int(digits):03d}"
            if cand in MN_COUNTY_CODE_TO_FIPS.values():
                return cand
    if county_name:
        norm = normalize_county_name(county_name, state_abbr=STATE_ABBR)
        if norm in MN_COUNTY_NAME_TO_FIPS:
            return MN_COUNTY_NAME_TO_FIPS[norm]
    if county_code is not None and county_code in MN_COUNTY_CODE_TO_FIPS:
        return MN_COUNTY_CODE_TO_FIPS[county_code]
    return None


def _opt_int(raw: object) -> int | None:
    text = clean_opt_str_scalar(raw)
    if text is None or text.lower() in {"no data", "n/a", "na", "-"}:
        return None
    cleaned = text.replace(",", "").strip()
    if not cleaned:
        return None
    try:
        val = float(cleaned)
    except ValueError:
        return None
    return int(round(val)) if abs(val - round(val)) < 1e-6 else None


def _opt_float(raw: object) -> float | None:
    text = clean_opt_str_scalar(raw)
    if text is None or text.lower() in {"no data", "n/a", "na", "-"}:
        return None
    cleaned = text.replace(",", "").replace("%", "").strip()
    if not cleaned:
        return None
    try:
        return float(cleaned)
    except ValueError:
        return None


def _is_end_of_worksheet(val: object) -> bool:
    txt = clean_opt_str_scalar(val)
    return txt is not None and "end of worksheet" in txt.lower()


def parse_mn_gis_features(
    features: Sequence[Mapping[str, Any]],
    *,
    election_year: int,
) -> pd.DataFrame:
    """Normalize MN ArcGIS precinct features across 2022/2024 (with admin) and 2026 (results)."""
    attrs = [dict(f.get("attributes") or {}) for f in features if isinstance(f, Mapping)]
    if not attrs:
        return apply_arrow_schema(pd.DataFrame(), MN_GIS_PRECINCT_SCHEMA)

    raw_df = strip_staff_pii_columns(pd.DataFrame(attrs))
    rows: list[dict[str, Any]] = []
    for rec in raw_df.to_dict("records"):
        ci = {str(k).strip().lower(): v for k, v in rec.items()}
        ccode = _opt_int(ci.get("countycode"))
        cname = clean_opt_str_scalar(ci.get("countyname"))
        fips = resolve_mn_county_fips(cname, county_code=ccode, raw_fips=ci.get("countyfips"))
        has_admin = any(k in ci and ci.get(k) is not None for k in ("reg7am", "edr", "ab_mb"))
        top_tot = (
            _opt_int(ci.get("usprstotal"))
            or _opt_int(ci.get("mngovtotal"))
            or _opt_int(ci.get("mngovtot"))
            or _opt_int(ci.get("ussentotal"))
            or _opt_int(ci.get("ussentot"))
            or _opt_int(ci.get("usreptot"))
        )
        rows.append(
            {
                "election_year": int(election_year),
                "State_Abbr": STATE_ABBR,
                "county_fips_2022": fips,
                "county_code": ccode,
                "county_name": cname,
                "vtd_id": clean_opt_str_scalar(ci.get("vtdid")),
                "precinct_code": clean_opt_str_scalar(ci.get("pctcode")),
                "precinct_name": clean_opt_str_scalar(ci.get("pctname")),
                "mcd_name": clean_opt_str_scalar(ci.get("mcdname")),
                "mcd_fips": clean_opt_str_scalar(ci.get("mcdfips")),
                "cong_dist": clean_opt_str_scalar(ci.get("congdist")),
                "mn_sen_dist": clean_opt_str_scalar(ci.get("mnsendist")),
                "mn_leg_dist": clean_opt_str_scalar(ci.get("mnlegdist")),
                "tabmodel": clean_opt_str_scalar(ci.get("tabmodel")),
                "mail_ballot_flag": clean_opt_str_scalar(ci.get("mailballot")),
                "reg_7am": _opt_int(ci.get("reg7am")),
                "edr": _opt_int(ci.get("edr")),
                "signatures": _opt_int(ci.get("signatures")),
                "ab_mb": _opt_int(ci.get("ab_mb")),
                "fed_only_ab": _opt_int(ci.get("fedonlyab")),
                "pres_only_ab": _opt_int(ci.get("presonlyab")),
                "tot_voting": _opt_int(ci.get("totvoting")),
                "top_contest_total": top_tot,
                "has_admin_fields": bool(has_admin),
            }
        )
    return apply_arrow_schema(pd.DataFrame(rows), MN_GIS_PRECINCT_SCHEMA)


def parse_mn_sos_absentee_xlsx(xlsx_path: Path) -> pd.DataFrame:
    """Parse ``statewide-absentee-voting-statistics-2014-to-2026.xlsx`` via ``calamine``."""
    raw = read_excel_calamine(Path(xlsx_path), sheet_name=0, header=None)
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), MN_SOS_ABSENTEE_SCHEMA)

    hdr_idx = 0
    for idx in range(min(len(raw), 8)):
        c0 = (clean_opt_str_scalar(raw.iloc[idx, 0]) or "").lower()
        if "statistical" in c0 or "categor" in c0:
            hdr_idx = idx
            break
    headers = [clean_opt_str_scalar(v) for v in raw.iloc[hdr_idx].tolist()]
    election_cols = [(i, h) for i, h in enumerate(headers[1:], start=1) if h is not None]

    rows: list[dict[str, Any]] = []
    for r_idx in range(hdr_idx + 1, len(raw)):
        cat = clean_opt_str_scalar(raw.iloc[r_idx, 0])
        if cat is None or _is_end_of_worksheet(cat):
            continue
        for c_idx, elabel in election_cols:
            cnt = _opt_int(raw.iloc[r_idx, c_idx])
            if cnt is None:
                continue
            m_yr = re.search(r"(20\d{2}|19\d{2})", elabel)
            yr = int(m_yr.group(1)) if m_yr else None
            etype = re.sub(r"\b(?:20\d{2}|19\d{2})\b", "", elabel).strip() or "Unknown"
            rows.append(
                {
                    "State_Abbr": STATE_ABBR,
                    "election_label": elabel,
                    "election_year": yr,
                    "election_type": etype,
                    "category": cat,
                    "ballot_count": cnt,
                }
            )
    return apply_arrow_schema(pd.DataFrame(rows), MN_SOS_ABSENTEE_SCHEMA)


def _parse_mn_snapshot_header(raw_header: object) -> str | None:
    if isinstance(raw_header, (datetime, pd.Timestamp)):
        return raw_header.strftime("%Y-%m-%d")
    text = clean_opt_str_scalar(raw_header)
    if text is None:
        return None
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d", "%m/%d/%Y", "%m/%d/%y"):
        try:
            return datetime.strptime(text, fmt).strftime("%Y-%m-%d")
        except ValueError:
            continue
    return None


def parse_mn_sos_county_vr_xlsx(xlsx_path: Path) -> pd.DataFrame:
    """Parse ``minnesota-voter-registration-by-county-since-2000.xlsx`` via ``calamine``."""
    raw = read_excel_calamine(Path(xlsx_path), sheet_name=0, header=None)
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), MN_SOS_COUNTY_VR_SCHEMA)

    hdr_idx = 0
    for idx in range(min(len(raw), 8)):
        c0 = (clean_opt_str_scalar(raw.iloc[idx, 0]) or "").lower()
        if c0 == "county":
            hdr_idx = idx
            break
    headers = raw.iloc[hdr_idx].tolist()
    date_cols: list[tuple[int, str]] = []
    for c_idx in range(1, len(headers)):
        iso = _parse_mn_snapshot_header(headers[c_idx])
        if iso is not None:
            date_cols.append((c_idx, iso))

    rows: list[dict[str, Any]] = []
    for r_idx in range(hdr_idx + 1, len(raw)):
        cname = clean_opt_str_scalar(raw.iloc[r_idx, 0])
        if cname is None or _is_end_of_worksheet(cname):
            continue
        fips = resolve_mn_county_fips(cname)
        if fips is None:
            continue
        for c_idx, snap_dt in date_cols:
            cnt = _opt_int(raw.iloc[r_idx, c_idx])
            if cnt is None:
                continue
            rows.append(
                {
                    "State_Abbr": STATE_ABBR,
                    "county_fips_2022": fips,
                    "county_name": cname,
                    "snapshot_date": snap_dt,
                    "registered_voters": cnt,
                }
            )
    return apply_arrow_schema(pd.DataFrame(rows), MN_SOS_COUNTY_VR_SCHEMA)


def parse_mn_sos_precinct_vr_xlsx(
    xlsx_path: Path,
    *,
    snapshot_date: str = "2026-06-01",
) -> pd.DataFrame:
    """Parse ``june-1-2026-registered-voter-counts-by-precinct.xlsx`` via ``calamine``."""
    raw = read_excel_calamine(Path(xlsx_path), sheet_name=0, header=None)
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), MN_SOS_PRECINCT_VR_SCHEMA)

    hdr_idx = 0
    for idx in range(min(len(raw), 8)):
        c0 = (clean_opt_str_scalar(raw.iloc[idx, 0]) or "").lower()
        if "county" in c0:
            hdr_idx = idx
            break
    headers = [str(v or "").strip().lower() for v in raw.iloc[hdr_idx].tolist()]
    col_map = {h: i for i, h in enumerate(headers) if h}

    rows: list[dict[str, Any]] = []
    for r_idx in range(hdr_idx + 1, len(raw)):
        row = raw.iloc[r_idx].tolist()
        if _is_end_of_worksheet(row[0]):
            break
        cid = _opt_int(row[col_map.get("county id", 0)])
        cname = clean_opt_str_scalar(row[col_map.get("county name", 1)])
        pcode_raw = clean_opt_str_scalar(row[col_map.get("precinct code", 2)])
        pname = clean_opt_str_scalar(row[col_map.get("precinct name", 3)])
        reg = _opt_int(row[col_map.get("number of registered voters", 4)])
        fips = resolve_mn_county_fips(cname, county_code=cid)
        if fips is None or pcode_raw is None:
            continue
        pcode = (
            pcode_raw.removesuffix(".0").zfill(4)
            if pcode_raw.removesuffix(".0").isdigit()
            else pcode_raw
        )
        rows.append(
            {
                "State_Abbr": STATE_ABBR,
                "snapshot_date": snapshot_date,
                "county_fips_2022": fips,
                "county_id": cid,
                "county_name": cname,
                "precinct_code": pcode,
                "precinct_name": pname,
                "registered_voters": reg,
            }
        )
    return apply_arrow_schema(pd.DataFrame(rows), MN_SOS_PRECINCT_VR_SCHEMA)


def parse_mn_sos_turnout_history_xlsx(xlsx_path: Path) -> pd.DataFrame:
    """Parse ``minnesota-election-statistics-1950-to-2024.xlsx`` primary & general sheets."""
    path = Path(xlsx_path)
    sheets = list_excel_sheets_calamine(path)
    rows: list[dict[str, Any]] = []
    for sh in sheets:
        low = sh.strip().lower()
        if "primary" in low:
            etype = "primary"
        elif "general" in low:
            etype = "general"
        else:
            continue
        raw = read_excel_calamine(path, sheet_name=sh, header=None)
        hdr_idx = None
        for idx in range(min(len(raw), 8)):
            if (clean_opt_str_scalar(raw.iloc[idx, 0]) or "").lower() == "year":
                hdr_idx = idx
                break
        if hdr_idx is None:
            continue
        for r_idx in range(hdr_idx + 1, len(raw)):
            row = raw.iloc[r_idx].tolist()
            if _is_end_of_worksheet(row[0]):
                break
            yr = _opt_int(row[0])
            if yr is None:
                continue
            rows.append(
                {
                    "State_Abbr": STATE_ABBR,
                    "election_year": yr,
                    "election_type": etype,
                    "eligible_voters_est": _opt_int(row[1]) if len(row) > 1 else None,
                    "voters_count": _opt_int(row[2]) if len(row) > 2 else None,
                    "turnout_pct": _opt_float(row[3]) if len(row) > 3 else None,
                    "edr_count": _opt_int(row[4]) if len(row) > 4 else None,
                    "edr_pct": _opt_float(row[5]) if len(row) > 5 else None,
                }
            )
    return apply_arrow_schema(pd.DataFrame(rows), MN_SOS_TURNOUT_HISTORY_SCHEMA)


def parse_mn_sos_equipment_xlsx(
    xlsx_path: Path,
    *,
    election_year: int = 2024,
) -> pd.DataFrame:
    """Parse ``Voting-Equipment-by-County`` sheet from MN SOS 2024G precinct workbook."""
    path = Path(xlsx_path)
    sheets = list_excel_sheets_calamine(path)
    target = next((s for s in sheets if "equipment" in s.lower()), None)
    if target is None:
        return apply_arrow_schema(pd.DataFrame(), MN_SOS_EQUIPMENT_SCHEMA)
    raw = read_excel_calamine(path, sheet_name=target, header=0)
    rows: list[dict[str, Any]] = []
    cols = list(raw.columns)
    for rec in raw.to_dict("records"):
        v0 = rec.get(cols[0])
        if _is_end_of_worksheet(v0):
            break
        ccode = _opt_int(v0)
        cname = clean_opt_str_scalar(rec.get(cols[1])) if len(cols) > 1 else None
        fips = resolve_mn_county_fips(cname, county_code=ccode)
        if fips is None:
            continue
        rows.append(
            {
                "election_year": int(election_year),
                "State_Abbr": STATE_ABBR,
                "county_fips_2022": fips,
                "county_code": ccode,
                "county_name": cname,
                "absentee_mail_equipment": clean_opt_str_scalar(rec.get(cols[2]))
                if len(cols) > 2
                else None,
                "assistive_equipment": clean_opt_str_scalar(rec.get(cols[3]))
                if len(cols) > 3
                else None,
            }
        )
    return apply_arrow_schema(pd.DataFrame(rows), MN_SOS_EQUIPMENT_SCHEMA)


def run_admin_mn_gis(
    *,
    data_dir: Path | None = None,
    years: Sequence[int] = (2022, 2024, 2026),
    layer_urls: Mapping[int, str] | None = None,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
    timeout: float = 60.0,
) -> MnGisBuildResult:
    """Tier A zero-WAF Minnesota GIS precinct results builder (strict fail-closed offline)."""
    paths = paths_for(data_dir, tier=CONNECTOR_TIER_GIS, subdir=CONNECTOR_SUBDIR)
    out_pq = paths.external_dir / "mn_gis_precinct_results.parquet"
    urls = dict(MN_GIS_LAYER_URLS if layer_urls is None else layer_urls)
    selected_years = tuple(sorted(int(y) for y in years))

    parts: list[pd.DataFrame] = []
    raw_shas: dict[str, str] = {}
    used_urls: list[str] = []

    if offline:
        missing_cache = [
            y for y in selected_years if not (paths.raw_dir / f"mn_gis_{y}.json").is_file()
        ]
        if missing_cache:
            if out_pq.is_file() and receipt_path_for(out_pq).is_file():
                rec = verify_parquet_receipt(out_pq)
                return MnGisBuildResult(
                    paths=paths,
                    parquet_path=out_pq,
                    receipt_path=receipt_path_for(out_pq),
                    row_count=int(rec["row_count"]),
                    years_built=selected_years,
                )
            raise FileNotFoundError(
                "Offline mode (--skip-downloads): missing cached MN GIS JSON(s) for years "
                f"{missing_cache} and no receipt-backed Parquet at {out_pq}."
            )

    eff_transport = blocked_network_transport() if offline else transport
    for yr in selected_years:
        if yr not in urls:
            raise ValueError(f"Unsupported MN GIS election year: {yr}")
        url = urls[yr]
        assert_tier_a_url_safe(url)
        raw_json = paths.raw_dir / f"mn_gis_{yr}.json"
        if raw_json.is_file() and raw_json.stat().st_size > 0:
            features = json.loads(raw_json.read_text(encoding="utf-8"))
        else:
            out_fields = MN_GIS_YEAR_OUT_FIELDS.get(
                yr, MN_GIS_2026_OUT_FIELDS if yr >= 2026 else MN_GIS_2024_OUT_FIELDS
            )
            features = fetch_arcgis_paginated(
                url,
                transport=eff_transport,
                out_fields=out_fields,
                page_size=2_000,
                timeout=timeout,
            )
            write_text_atomic(json.dumps(features), raw_json)
        parts.append(parse_mn_gis_features(features, election_year=yr))
        raw_shas[raw_json.name] = file_sha256(raw_json)
        used_urls.append(url)

    combined = (
        apply_arrow_schema(pd.concat(parts, ignore_index=True), MN_GIS_PRECINCT_SCHEMA)
        if parts
        else apply_arrow_schema(pd.DataFrame(), MN_GIS_PRECINCT_SCHEMA)
    )
    pq_p, rec_p = write_parquet_with_receipt(
        combined,
        out_pq,
        source_urls=used_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER_GIS,
        raw_sha256=raw_shas,
        extra_meta={"connector": CONNECTOR_NAME, "years": list(selected_years)},
    )
    verify_parquet_receipt(pq_p)
    logger.success(f"MN Tier A GIS build complete: {len(combined)} rows across {selected_years}")
    return MnGisBuildResult(
        paths=paths,
        parquet_path=pq_p,
        receipt_path=rec_p,
        row_count=len(combined),
        years_built=selected_years,
    )


def run_admin_mn_local_sos(
    *,
    data_dir: Path | None = None,
    harvest_dir: Path | None = None,
    offline: bool = True,
) -> MnLocalSosBuildResult:
    """Tier C local reader for harvested MN SOS ``.xlsx`` workbooks (strictly zero network)."""
    paths = paths_for(data_dir, tier=CONNECTOR_TIER_LOCAL, subdir=CONNECTOR_SUBDIR)
    src_dir = harvest_dir
    if src_dir is None:
        env_dir = os.environ.get("EAVS_HARVEST_DIR", "").strip()
        if env_dir:
            cand = Path(env_dir) / "mn_sos"
            src_dir = cand if cand.is_dir() else Path(env_dir)
        else:
            src_dir = paths.raw_dir

    file_specs: tuple[tuple[str, str, Any], ...] = (
        (
            "mn_sos_absentee_statewide",
            "statewide-absentee-voting-statistics-2014-to-2026.xlsx",
            parse_mn_sos_absentee_xlsx,
        ),
        (
            "mn_sos_county_vr_history",
            "minnesota-voter-registration-by-county-since-2000.xlsx",
            parse_mn_sos_county_vr_xlsx,
        ),
        (
            "mn_sos_precinct_vr_2026",
            "june-1-2026-registered-voter-counts-by-precinct.xlsx",
            parse_mn_sos_precinct_vr_xlsx,
        ),
        (
            "mn_sos_turnout_history",
            "minnesota-election-statistics-1950-to-2024.xlsx",
            parse_mn_sos_turnout_history_xlsx,
        ),
        (
            "mn_sos_county_equipment_2024",
            "2024-general-federal-state-results-by-precinct-official.xlsx",
            parse_mn_sos_equipment_xlsx,
        ),
    )

    parquets: dict[str, Path] = {}
    receipts: dict[str, Path] = {}
    row_counts: dict[str, int] = {}

    for table_key, filename, parser_fn in file_specs:
        src_path = Path(src_dir) / filename
        out_pq = paths.external_dir / f"{table_key}.parquet"
        if src_path.is_file():
            df = parser_fn(src_path)
            raw_sha = file_sha256(src_path)
            pq_p, rec_p = write_parquet_with_receipt(
                df,
                out_pq,
                source_urls=[f"local://mn_sos/{filename}"],
                entity_grain=ENTITY_GRAIN,
                tier=CONNECTOR_TIER_LOCAL,
                raw_sha256={filename: raw_sha},
                extra_meta={"connector": CONNECTOR_NAME, "table": table_key},
            )
            verify_parquet_receipt(pq_p)
            parquets[table_key], receipts[table_key], row_counts[table_key] = pq_p, rec_p, len(df)
        elif offline and out_pq.is_file() and receipt_path_for(out_pq).is_file():
            rec = verify_parquet_receipt(out_pq)
            parquets[table_key] = out_pq
            receipts[table_key] = receipt_path_for(out_pq)
            row_counts[table_key] = int(rec["row_count"])

    if not parquets:
        raise FileNotFoundError(
            f"MN Tier C local reader found no MN SOS workbooks under {src_dir} and no "
            f"receipt-backed Parquet artifacts under {paths.external_dir}."
        )

    logger.success(f"MN Tier C local SOS build complete: {row_counts}")
    return MnLocalSosBuildResult(
        paths=paths,
        parquets=parquets,
        receipts=receipts,
        row_counts=row_counts,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Build Minnesota GIS (Tier A) & SOS (Tier C).")
    parser.add_argument("--data-dir", type=Path, default=None, help="Root data directory.")
    parser.add_argument(
        "--mode",
        choices=("gis", "local_sos", "all"),
        default="all",
        help="Run Tier A GIS, Tier C local MN SOS reader, or both.",
    )
    parser.add_argument(
        "--harvest-dir",
        type=Path,
        default=None,
        help="Local directory containing harvested MN SOS .xlsx workbooks.",
    )
    parser.add_argument(
        "--years",
        nargs="+",
        type=int,
        default=[2022, 2024, 2026],
        help="MN GIS election years to fetch.",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Offline mode: fail closed without cached raw/Parquet artifacts.",
    )
    args = parser.parse_args(argv)
    if args.mode in ("gis", "all"):
        run_admin_mn_gis(data_dir=args.data_dir, years=args.years, offline=args.skip_downloads)
    if args.mode in ("local_sos", "all"):
        run_admin_mn_local_sos(
            data_dir=args.data_dir,
            harvest_dir=args.harvest_dir,
            offline=args.skip_downloads,
        )


__all__ = [
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER_GIS",
    "CONNECTOR_TIER_LOCAL",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "MN_COUNTIES_ORDERED",
    "MN_COUNTY_CODE_TO_FIPS",
    "MN_COUNTY_NAME_TO_FIPS",
    "MN_GIS_2022_OUT_FIELDS",
    "MN_GIS_2022_URL",
    "MN_GIS_2024_OUT_FIELDS",
    "MN_GIS_2024_URL",
    "MN_GIS_2026_OUT_FIELDS",
    "MN_GIS_2026_URL",
    "MN_GIS_LAYER_URLS",
    "MN_GIS_PRECINCT_SCHEMA",
    "MN_GIS_YEAR_OUT_FIELDS",
    "MN_SOS_ABSENTEE_SCHEMA",
    "MN_SOS_COUNTY_VR_SCHEMA",
    "MN_SOS_EQUIPMENT_SCHEMA",
    "MN_SOS_PRECINCT_VR_SCHEMA",
    "MN_SOS_TURNOUT_HISTORY_SCHEMA",
    "MnGisBuildResult",
    "MnLocalSosBuildResult",
    "STATE_ABBR",
    "parse_mn_gis_features",
    "parse_mn_sos_absentee_xlsx",
    "parse_mn_sos_county_vr_xlsx",
    "parse_mn_sos_equipment_xlsx",
    "parse_mn_sos_precinct_vr_xlsx",
    "parse_mn_sos_turnout_history_xlsx",
    "resolve_mn_county_fips",
    "run_admin_mn_gis",
    "run_admin_mn_local_sos",
]

if __name__ == "__main__":
    main()
