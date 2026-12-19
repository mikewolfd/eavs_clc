"""Tier A zero-key connector for Wisconsin WEC NVRA/VR/Absentee/Ward files and LTSB Wards GIS.

Covers all 72 Wisconsin counties (``55001``-``55141``, including Menominee ``55078``) and ~1,850
Wisconsin MCDs (towns, villages, cities):
1. **Direct zero-WAF ``/sites/default/files/documents/`` XLSXs** (read via ``python-calamine``):
   - ``2023 Four Year Voter List Maintenance Statistics.xlsx`` (``State``, ``County``, ``Muni``).
   - ``VoterCountsByMuni_40.xlsx`` (fixes ``HINDI`` float drift ``1002.0`` -> ``'01002'``).
   - ``November 3 2026 General Election Ward by Ward Report.xlsx`` (skips banner r0-8, party r9
     ignoring empty spacer columns, candidate r10 cleaning ``\\r\\n``, forward-filling ``County``
     with trailing whitespace stripped, preserving multi-ward combined strings).
2. **ALL 3 Graduated Zero-WAF 2026G Absentee CSVs**:
   - ``AbsenteeCounts_County_2026 General Election_as-of_2026-11-04.csv``
   - ``AbsenteeCounts_Muni_2026 General Election_as-of_2026-11-04.csv``
   - ``AbsenteeCounts_Muni_2026 General Election_cumulative_long_through_2026-11-04.csv``
3. **LTSB Wards GIS Hub** (``WI_Municipal_Wards_July/FeatureServer/0``):
   - **P0 Staff Email Catch:** Explicitly excludes ``CONTACT`` from ArcGIS ``outFields`` and
     defensively enforces :func:`strip_staff_pii_columns` so zero GIS staff email addresses enter
     raw JSON or Parquet outputs.

CRITICAL HINDI / STATE SCOPING RULE:
Wisconsin's internal 5-digit ``HINDI`` municipality codes (e.g. ``'01002'`` for Town of Adams,
Adams County) collide numerically with Alabama county FIPS (``01xxx``). Every MCD row therefore
enforces ``state_fips="55"``, ``State_Abbr="WI"``, 5-digit zero-padded ``hindi_code``, and
``wi_mcd_key=f"55:{hindi_code}"``, alongside 5-digit ``county_fips_2022`` (``55001``-``55141``).
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
import json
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
    fetch_with_content_guard,
    paths_for,
    receipt_path_for,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from companions.state_admin._helpers import (
    build_state_admin_spec,
    detect_text_encoding,
    forward_fill_ssrs_headers,
    list_excel_sheets_calamine,
    normalize_county_name,
    read_excel_calamine,
    strip_staff_pii_columns,
)
from eavs.download import blocked_network_transport
from eavs.fips import WI_COUNTY_NAME_TO_FIPS, parse_wi_county_fips
from eavs.io import apply_arrow_schema, clean_opt_str_scalar, file_sha256, write_text_atomic

CONNECTOR_NAME: str = "state_admin_wi"
CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "state_admin/admin_wi"

STATE_ABBR: str = "WI"
STATE_FIPS: str = "55"

WI_4YR_MAINT_2023_URL: str = (
    "https://elections.wi.gov/sites/default/files/documents/"
    "2023%20Four%20Year%20Voter%20List%20Maintenance%20Statistics.xlsx"
)
WI_VR_MUNI_URL: str = (
    "https://elections.wi.gov/sites/default/files/documents/VoterCountsByMuni_40.xlsx"
)
WI_WARD_2026G_URL: str = (
    "https://elections.wi.gov/sites/default/files/documents/"
    "November%203%202026%20General%20Election%20Ward%20by%20Ward%20Report.xlsx"
)
WI_ABSENTEE_2026G_COUNTY_URL: str = (
    "https://elections.wi.gov/sites/default/files/documents/"
    "AbsenteeCounts_County_2026%20General%20Election_as-of_2026-11-04.csv"
)
WI_ABSENTEE_2026G_MUNI_URL: str = (
    "https://elections.wi.gov/sites/default/files/documents/"
    "AbsenteeCounts_Muni_2026%20General%20Election_as-of_2026-11-04.csv"
)
WI_ABSENTEE_2026G_MUNI_CUMULATIVE_URL: str = (
    "https://elections.wi.gov/sites/default/files/documents/"
    "AbsenteeCounts_Muni_2026%20General%20Election_cumulative_long_through_2026-11-04.csv"
)
WI_LTSB_WARDS_GIS_URL: str = (
    "https://services1.arcgis.com/FDsAtKBk8Hy4cAH0/arcgis/rest/services/"
    "WI_Municipal_Wards_July/FeatureServer/0"
)

# Explicit safe outFields for WI LTSB Wards GIS: strictly EXCLUDES `CONTACT` staff emails!
WI_LTSB_GIS_SAFE_OUT_FIELDS: str = (
    "OBJECTID,GEOID,WARD_FIPS,WARDID,CNTY_FIPS,CNTY_NAME,MCD_FIPS,COUSUBFP,"
    "MCD_NAME,CTV,SUPER_FIPS,SUPERID,ALDER_FIPS,ALDERID,LABEL,DATE_SUB,"
    "Shape__Area,Shape__Length"
)

# Official 72 Wisconsin counties in exact WEC HINDI alphabetical order (01..72, incl. 40=Menominee).
WI_COUNTIES_HINDI_ORDERED: tuple[tuple[str, str], ...] = (
    ("ADAMS", "55001"),
    ("ASHLAND", "55003"),
    ("BARRON", "55005"),
    ("BAYFIELD", "55007"),
    ("BROWN", "55009"),
    ("BUFFALO", "55011"),
    ("BURNETT", "55013"),
    ("CALUMET", "55015"),
    ("CHIPPEWA", "55017"),
    ("CLARK", "55019"),
    ("COLUMBIA", "55021"),
    ("CRAWFORD", "55023"),
    ("DANE", "55025"),
    ("DODGE", "55027"),
    ("DOOR", "55029"),
    ("DOUGLAS", "55031"),
    ("DUNN", "55033"),
    ("EAU CLAIRE", "55035"),
    ("FLORENCE", "55037"),
    ("FOND DU LAC", "55039"),
    ("FOREST", "55041"),
    ("GRANT", "55043"),
    ("GREEN", "55045"),
    ("GREEN LAKE", "55047"),
    ("IOWA", "55049"),
    ("IRON", "55051"),
    ("JACKSON", "55053"),
    ("JEFFERSON", "55055"),
    ("JUNEAU", "55057"),
    ("KENOSHA", "55059"),
    ("KEWAUNEE", "55061"),
    ("LA CROSSE", "55063"),
    ("LAFAYETTE", "55065"),
    ("LANGLADE", "55067"),
    ("LINCOLN", "55069"),
    ("MANITOWOC", "55071"),
    ("MARATHON", "55073"),
    ("MARINETTE", "55075"),
    ("MARQUETTE", "55077"),
    ("MENOMINEE", "55078"),
    ("MILWAUKEE", "55079"),
    ("MONROE", "55081"),
    ("OCONTO", "55083"),
    ("ONEIDA", "55085"),
    ("OUTAGAMIE", "55087"),
    ("OZAUKEE", "55089"),
    ("PEPIN", "55091"),
    ("PIERCE", "55093"),
    ("POLK", "55095"),
    ("PORTAGE", "55097"),
    ("PRICE", "55099"),
    ("RACINE", "55101"),
    ("RICHLAND", "55103"),
    ("ROCK", "55105"),
    ("RUSK", "55107"),
    ("ST CROIX", "55109"),
    ("SAUK", "55111"),
    ("SAWYER", "55113"),
    ("SHAWANO", "55115"),
    ("SHEBOYGAN", "55117"),
    ("TAYLOR", "55119"),
    ("TREMPEALEAU", "55121"),
    ("VERNON", "55123"),
    ("VILAS", "55125"),
    ("WALWORTH", "55127"),
    ("WASHBURN", "55129"),
    ("WASHINGTON", "55131"),
    ("WAUKESHA", "55133"),
    ("WAUPACA", "55135"),
    ("WAUSHARA", "55137"),
    ("WINNEBAGO", "55139"),
    ("WOOD", "55141"),
)
WI_HINDI_COUNTY_TO_FIPS: dict[str, str] = {
    f"{idx + 1:02d}": fips for idx, (_, fips) in enumerate(WI_COUNTIES_HINDI_ORDERED)
}

WI_LIST_MAINT_MUNI_SCHEMA: pa.Schema = pa.schema(
    [
        ("report_year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("state_fips", pa.string()),
        ("county_fips_2022", pa.string()),
        ("hindi_code", pa.string()),
        ("wi_mcd_key", pa.string()),
        ("municipality_name", pa.string()),
        ("notices_mailed", pa.int64()),
        ("requested_continuation", pa.int64()),
        ("undeliverable", pa.int64()),
        ("requested_deactivation", pa.int64()),
        ("deceased", pa.int64()),
        ("deactivated_other", pa.int64()),
        ("duplicates_merged", pa.int64()),
        ("no_response", pa.int64()),
        ("total_deactivated", pa.int64()),
    ]
)

WI_VR_MUNI_SCHEMA: pa.Schema = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("state_fips", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("hindi_code", pa.string()),
        ("wi_mcd_key", pa.string()),
        ("municipality_name", pa.string()),
        ("registered_voters", pa.int64()),
    ]
)

WI_ABSENTEE_COUNTY_SCHEMA: pa.Schema = pa.schema(
    [
        ("election_label", pa.string()),
        ("as_of_date", pa.string()),
        ("State_Abbr", pa.string()),
        ("state_fips", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_hindi_code", pa.string()),
        ("jurisdiction_name", pa.string()),
        ("absentee_applications", pa.int64()),
        ("ballots_sent", pa.int64()),
        ("ballots_returned", pa.int64()),
        ("in_person_absentee", pa.int64()),
        ("is_statewide_total", pa.bool_()),
    ]
)

WI_ABSENTEE_MUNI_SCHEMA: pa.Schema = pa.schema(
    [
        ("election_label", pa.string()),
        ("as_of_date", pa.string()),
        ("State_Abbr", pa.string()),
        ("state_fips", pa.string()),
        ("county_fips_2022", pa.string()),
        ("hindi_code", pa.string()),
        ("wi_mcd_key", pa.string()),
        ("jurisdiction_name", pa.string()),
        ("absentee_applications", pa.int64()),
        ("ballots_sent", pa.int64()),
        ("ballots_returned", pa.int64()),
        ("in_person_absentee", pa.int64()),
        ("is_statewide_total", pa.bool_()),
    ]
)

WI_WARD_RESULTS_SCHEMA: pa.Schema = pa.schema(
    [
        ("election_year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("state_fips", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("ward_label", pa.string()),
        ("contest_name", pa.string()),
        ("party", pa.string()),
        ("candidate_name", pa.string()),
        ("votes", pa.int64()),
        ("total_votes_cast", pa.int64()),
    ]
)

WI_LTSB_WARDS_GIS_SCHEMA: pa.Schema = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("state_fips", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("geoid", pa.string()),
        ("ward_fips", pa.string()),
        ("ward_id", pa.string()),
        ("mcd_fips", pa.string()),
        ("cousub_fp", pa.string()),
        ("mcd_name", pa.string()),
        ("ctv", pa.string()),
        ("label", pa.string()),
        ("shape_area", pa.float64()),
        ("shape_length", pa.float64()),
    ]
)

_WI_BRIDGE_REL = (
    RelationshipSpec(
        from_columns=("county_fips_2022",),
        to_dataset="dim_county_2022",
        to_columns=("county_fips_2022",),
        relationship_type="foreignKey",
        cardinality="many_to_one",
        description="Wisconsin 72-county FIPS join (55001-55141, incl. 55078 Menominee).",
    ),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "wi_list_maintenance_muni": build_state_admin_spec(
        dataset_id="state_admin_wi_list_maintenance_muni",
        table_name="wi_list_maintenance_muni",
        tier=CONNECTOR_TIER,
        primary_key=("report_year", "wi_mcd_key"),
        relationships=_WI_BRIDGE_REL,
        concept_tags={"no_response": "nvra-removal-nonvoting-a12e"},
        caveats=(
            "Enforces state_fips='55' and 5-digit zero-padded hindi_code ('01002') scoped as "
            "wi_mcd_key='55:01002' so WEC HINDI never collides with Alabama 01xxx FIPS.",
        ),
        description="Wisconsin WEC 4-Year Voter List Maintenance statistics by MCD (~1,850 MCDs).",
    ),
    "wi_vr_by_muni": build_state_admin_spec(
        dataset_id="state_admin_wi_vr_by_muni",
        table_name="wi_vr_by_muni",
        tier=CONNECTOR_TIER,
        primary_key=("wi_mcd_key",),
        relationships=_WI_BRIDGE_REL,
        caveats=(
            "Normalizes float-encoded HINDI values (e.g. 1002.0) to 5-digit text ('01002') "
            "scoped under state_fips='55'.",
        ),
        description="Wisconsin WEC registered voter counts by municipality (MCD).",
    ),
    "wi_absentee_2026g_county": build_state_admin_spec(
        dataset_id="state_admin_wi_absentee_2026g_county",
        table_name="wi_absentee_2026g_county",
        tier=CONNECTOR_TIER,
        primary_key=("as_of_date", "county_hindi_code"),
        relationships=_WI_BRIDGE_REL,
        caveats=("Graduated zero-WAF direct WEC CSV; HINDI '99999' marks statewide TOTAL.",),
        description="Wisconsin WEC 2026G county absentee applications, sent, returned, in-person.",
    ),
    "wi_absentee_2026g_muni": build_state_admin_spec(
        dataset_id="state_admin_wi_absentee_2026g_muni",
        table_name="wi_absentee_2026g_muni",
        tier=CONNECTOR_TIER,
        primary_key=("as_of_date", "wi_mcd_key"),
        relationships=_WI_BRIDGE_REL,
        caveats=("Graduated zero-WAF direct WEC municipal snapshot CSV.",),
        description="Wisconsin WEC 2026G municipal absentee counts snapshot.",
    ),
    "wi_absentee_2026g_muni_cumulative": build_state_admin_spec(
        dataset_id="state_admin_wi_absentee_2026g_muni_cumulative",
        table_name="wi_absentee_2026g_muni_cumulative",
        tier=CONNECTOR_TIER,
        primary_key=("as_of_date", "wi_mcd_key"),
        relationships=_WI_BRIDGE_REL,
        caveats=(
            "Graduated zero-WAF daily cumulative municipal time series (~7.49 MB) normalizing "
            "unpadded HINDI integers (1002 -> '01002') under state_fips='55'.",
        ),
        description="Wisconsin WEC 2026G daily cumulative municipal absentee time series.",
    ),
    "wi_ward_results_2026g": build_state_admin_spec(
        dataset_id="state_admin_wi_ward_results_2026g",
        table_name="wi_ward_results_2026g",
        tier=CONNECTOR_TIER,
        primary_key=(
            "election_year",
            "county_name",
            "ward_label",
            "contest_name",
            "candidate_name",
        ),
        relationships=_WI_BRIDGE_REL,
        caveats=(
            "Forward-fills sparse County column with trailing space trimmed and preserves "
            "multi-ward combined strings (e.g. 'Town of ADAMS Wards 1-3').",
        ),
        description="Wisconsin WEC 2026G Ward-by-Ward canvass election results.",
    ),
    "wi_ltsb_wards_gis": build_state_admin_spec(
        dataset_id="state_admin_wi_ltsb_wards_gis",
        table_name="wi_ltsb_wards_gis",
        tier=CONNECTOR_TIER,
        primary_key=("geoid",),
        relationships=_WI_BRIDGE_REL,
        caveats=(
            "LTSB GIS `CONTACT` column (municipal/county GIS staff email addresses) is strictly "
            "excluded via ArcGIS outFields and defensive strip_staff_pii_columns.",
        ),
        description="Wisconsin LTSB municipal ward GIS attributes crosswalk (CONTACT excluded).",
    ),
}


@dataclass(frozen=True)
class WiAdminBuildResult:
    """Outputs and diagnostics from :func:`run_admin_wi`."""

    paths: CompanionPaths
    parquets: dict[str, Path]
    receipts: dict[str, Path]
    row_counts: dict[str, int]


def normalize_wi_hindi(raw: object, *, width: int = 5) -> str | None:
    """Normalize WI HINDI (text ``'01002'``, int ``1002``, or float ``1002.0``) with ``zfill``."""
    text = clean_opt_str_scalar(raw)
    if text is None:
        return None
    if re.match(r"^\d+\.0+$", text):
        text = text.split(".", 1)[0]
    digits = re.sub(r"\D", "", text)
    if not digits:
        return None
    if digits == "99999":
        return "99999"
    return digits.zfill(width) if len(digits) <= width else digits


def resolve_wi_county_fips(
    county_or_muni_name: str | None = None,
    *,
    hindi_code: str | None = None,
    raw_fips: object = None,
) -> str | None:
    """Resolve WI county FIPS (``55001``-``55141``, incl. ``55078``) from FIPS, name, or HINDI."""
    raw_s = clean_opt_str_scalar(raw_fips)
    if raw_s is not None:
        digits = re.sub(r"\D", "", raw_s.removesuffix(".0"))
        if len(digits) == 5 and digits.startswith("55"):
            return digits
        if len(digits) in (1, 2, 3) and digits.isdigit():
            cand = f"55{int(digits):03d}"
            if cand in WI_HINDI_COUNTY_TO_FIPS.values():
                return cand
    if county_or_muni_name:
        parsed = parse_wi_county_fips(county_or_muni_name)
        if parsed is not None:
            return parsed
        norm = normalize_county_name(county_or_muni_name, state_abbr=STATE_ABBR)
        if norm in WI_COUNTY_NAME_TO_FIPS:
            return WI_COUNTY_NAME_TO_FIPS[norm]
    if hindi_code and hindi_code != "99999":
        prefix = hindi_code[:2]
        if prefix in WI_HINDI_COUNTY_TO_FIPS:
            return WI_HINDI_COUNTY_TO_FIPS[prefix]
    return None


def _opt_int(raw: object) -> int | None:
    text = clean_opt_str_scalar(raw)
    if text is None:
        return None
    cleaned = text.replace(",", "").strip()
    if not cleaned:
        return None
    try:
        val = float(cleaned)
    except ValueError:
        return None
    return int(round(val)) if abs(val - round(val)) < 1e-6 else None


def _parse_wi_date(raw: object, default_date: str) -> str:
    text = clean_opt_str_scalar(raw)
    if text is None:
        return default_date
    for fmt in ("%m/%d/%Y", "%Y-%m-%d", "%m-%d-%Y"):
        try:
            return datetime.strptime(text, fmt).strftime("%Y-%m-%d")
        except ValueError:
            continue
    return text


def parse_wi_4yr_list_maint_xlsx(
    xlsx_path: Path,
    *,
    report_year: int = 2023,
) -> pd.DataFrame:
    """Parse ``Muni`` sheet of WI 4-Year Voter List Maintenance Statistics via ``calamine``."""
    path = Path(xlsx_path)
    sheets = list_excel_sheets_calamine(path)
    sheet_name = next((s for s in sheets if s.strip().lower() == "muni"), sheets[-1])
    raw = read_excel_calamine(path, sheet_name=sheet_name, header=0)
    raw.columns = [str(c).strip() for c in raw.columns]
    cols_low = {c.lower(): c for c in raw.columns}

    muni_col = cols_low.get("municipality name") or raw.columns[0]
    hindi_col = cols_low.get("hindi")
    if hindi_col is None:
        raise ValueError(f"WI 4-Year Maintenance sheet {sheet_name!r} missing HINDI column.")

    rows: list[dict[str, Any]] = []
    for rec in raw.to_dict("records"):
        muni = clean_opt_str_scalar(rec.get(muni_col))
        hindi = normalize_wi_hindi(rec.get(hindi_col), width=5)
        if muni is None or hindi is None:
            continue
        if muni.upper() in {"TOTAL", "STATE", "STATEWIDE"} or hindi == "99999":
            continue
        fips = resolve_wi_county_fips(muni, hindi_code=hindi)
        rows.append(
            {
                "report_year": int(report_year),
                "State_Abbr": STATE_ABBR,
                "state_fips": STATE_FIPS,
                "county_fips_2022": fips,
                "hindi_code": hindi,
                "wi_mcd_key": f"{STATE_FIPS}:{hindi}",
                "municipality_name": muni,
                "notices_mailed": _opt_int(rec.get(cols_low.get("total notices mailed", ""))),
                "requested_continuation": _opt_int(
                    rec.get(cols_low.get("requested continuation", ""))
                ),
                "undeliverable": _opt_int(rec.get(cols_low.get("undeliverable", ""))),
                "requested_deactivation": _opt_int(
                    rec.get(cols_low.get("requested deactivation", ""))
                ),
                "deceased": _opt_int(rec.get(cols_low.get("deceased", ""))),
                "deactivated_other": _opt_int(
                    rec.get(cols_low.get("deactivated for other reason", ""))
                ),
                "duplicates_merged": _opt_int(rec.get(cols_low.get("duplicates merged", ""))),
                "no_response": _opt_int(rec.get(cols_low.get("no response", ""))),
                "total_deactivated": _opt_int(rec.get(cols_low.get("total deactivated", ""))),
            }
        )
    return apply_arrow_schema(pd.DataFrame(rows), WI_LIST_MAINT_MUNI_SCHEMA)


def parse_wi_vr_by_muni_xlsx(xlsx_path: Path) -> pd.DataFrame:
    """Parse ``VoterCountsByMuni_40.xlsx`` fixing float ``HINDI`` drift with ``State='55'``."""
    raw = read_excel_calamine(Path(xlsx_path), sheet_name=0, header=0)
    raw.columns = [str(c).strip() for c in raw.columns]
    cols_low = {c.lower(): c for c in raw.columns}

    c_col = cols_low.get("county") or raw.columns[0]
    h_col = cols_low.get("hindi")
    m_col = cols_low.get("muni") or cols_low.get("municipality")
    v_col = cols_low.get("votercount") or cols_low.get("voter count")
    if h_col is None or m_col is None or v_col is None:
        raise ValueError(
            f"WI VoterCountsByMuni workbook missing expected columns: {list(raw.columns)}"
        )

    rows: list[dict[str, Any]] = []
    for rec in raw.to_dict("records"):
        cname = clean_opt_str_scalar(rec.get(c_col))
        muni = clean_opt_str_scalar(rec.get(m_col))
        hindi = normalize_wi_hindi(rec.get(h_col), width=5)
        if hindi is None or muni is None or hindi == "99999":
            continue
        fips = resolve_wi_county_fips(cname, hindi_code=hindi)
        rows.append(
            {
                "State_Abbr": STATE_ABBR,
                "state_fips": STATE_FIPS,
                "county_fips_2022": fips,
                "county_name": cname,
                "hindi_code": hindi,
                "wi_mcd_key": f"{STATE_FIPS}:{hindi}",
                "municipality_name": muni,
                "registered_voters": _opt_int(rec.get(v_col)),
            }
        )
    return apply_arrow_schema(pd.DataFrame(rows), WI_VR_MUNI_SCHEMA)


def parse_wi_absentee_csv(
    csv_path: Path,
    *,
    grain: str,
    default_as_of_date: str = "2026-11-04",
) -> pd.DataFrame:
    """Parse WI WEC zero-WAF 2026G Absentee CSVs (county snapshot, muni snapshot, or cumulative)."""
    if grain not in {"county", "muni"}:
        raise ValueError(f"Unsupported WI absentee grain: {grain!r}")
    path = Path(csv_path)
    enc = detect_text_encoding(path)
    raw = pd.read_csv(path, dtype=str, encoding=enc, low_memory=False)
    raw.columns = [str(c).strip() for c in raw.columns]
    raw = strip_staff_pii_columns(raw)
    cols_low = {c.lower(): c for c in raw.columns}

    el_col = cols_low.get("election")
    h_col = cols_low.get("hindi")
    j_col = cols_low.get("jurisdiction")
    app_col = cols_low.get("absenteeapplications")
    sent_col = cols_low.get("ballotssent")
    ret_col = cols_low.get("ballotsreturned")
    ip_col = cols_low.get("inpersonabsentee")
    dt_col = cols_low.get("date")

    if h_col is None or j_col is None:
        raise ValueError(f"WI Absentee CSV {path} missing HINDI or Jurisdiction column.")

    rows: list[dict[str, Any]] = []
    width = 2 if grain == "county" else 5
    for rec in raw.to_dict("records"):
        jname = clean_opt_str_scalar(rec.get(j_col))
        hindi = normalize_wi_hindi(rec.get(h_col), width=width)
        if jname is None or hindi is None:
            continue
        is_tot = hindi == "99999" or jname.upper() in {"TOTAL", "STATEWIDE", "STATE TOTAL"}
        fips = None if is_tot else resolve_wi_county_fips(jname, hindi_code=hindi)
        as_of = _parse_wi_date(rec.get(dt_col) if dt_col else None, default_as_of_date)

        base: dict[str, Any] = {
            "election_label": clean_opt_str_scalar(rec.get(el_col)) if el_col else None,
            "as_of_date": as_of,
            "State_Abbr": STATE_ABBR,
            "state_fips": STATE_FIPS,
            "county_fips_2022": fips,
            "jurisdiction_name": jname,
            "absentee_applications": _opt_int(rec.get(app_col)) if app_col else None,
            "ballots_sent": _opt_int(rec.get(sent_col)) if sent_col else None,
            "ballots_returned": _opt_int(rec.get(ret_col)) if ret_col else None,
            "in_person_absentee": _opt_int(rec.get(ip_col)) if ip_col else None,
            "is_statewide_total": is_tot,
        }
        if grain == "county":
            base["county_hindi_code"] = hindi
        else:
            base["hindi_code"] = hindi
            base["wi_mcd_key"] = None if is_tot else f"{STATE_FIPS}:{hindi}"
        rows.append(base)

    schema = WI_ABSENTEE_COUNTY_SCHEMA if grain == "county" else WI_ABSENTEE_MUNI_SCHEMA
    return apply_arrow_schema(pd.DataFrame(rows), schema)


def parse_wi_ward_report_xlsx(
    xlsx_path: Path,
    *,
    election_year: int = 2026,
    sheet_names: Sequence[str] | None = None,
) -> pd.DataFrame:
    """Parse WI WEC Ward-by-Ward canvass workbook via ``python-calamine``."""
    path = Path(xlsx_path)
    all_sheets = list_excel_sheets_calamine(path)
    target_sheets = (
        list(sheet_names)
        if sheet_names is not None
        else [s for s in all_sheets if s.strip().lower() != "document map"]
    )
    rows: list[dict[str, Any]] = []

    for sh in target_sheets:
        raw = read_excel_calamine(path, sheet_name=sh, header=None)
        if len(raw) < 12 or raw.shape[1] < 4:
            continue

        # Locate party/total header row ('Total Votes Cast' in col 2, typically r9)
        party_idx: int | None = None
        for idx in range(min(len(raw), 15)):
            c2 = (clean_opt_str_scalar(raw.iloc[idx, 2]) or "").lower()
            if "total votes cast" in c2:
                party_idx = idx
                break
        if party_idx is None or party_idx + 2 >= len(raw):
            continue

        # Extract contest title from banner rows above party_idx (typically r7)
        contest = sh
        for idx in range(party_idx - 1, -1, -1):
            val = clean_opt_str_scalar(raw.iloc[idx, 0])
            if val and "ward by ward" not in val.lower() and "canvass" not in val.lower():
                contest = " ".join(val.split())
                break

        party_row = raw.iloc[party_idx].tolist()
        cand_row = raw.iloc[party_idx + 1].tolist()
        cand_cols: list[tuple[int, str | None, str]] = []
        for c_idx in range(3, len(cand_row)):
            cand_raw = clean_opt_str_scalar(cand_row[c_idx])
            party_raw = clean_opt_str_scalar(party_row[c_idx]) if c_idx < len(party_row) else None
            if cand_raw is None:
                continue  # skips empty spacer column (e.g. col 7)
            cand_clean = " ".join(cand_raw.replace("\r", " ").replace("\n", " ").split())
            cand_cols.append((c_idx, party_raw, cand_clean))

        data = raw.iloc[party_idx + 2 :].copy().reset_index(drop=True)
        data = forward_fill_ssrs_headers(data, [0])

        for r_idx in range(len(data)):
            row = data.iloc[r_idx].tolist()
            county_raw = clean_opt_str_scalar(row[0])
            ward_raw = clean_opt_str_scalar(row[1])
            if county_raw is None or ward_raw is None:
                continue
            w_low = ward_raw.lower()
            if "totals:" in w_low or w_low.startswith("office totals") or "county totals" in w_low:
                continue
            cname = " ".join(county_raw.strip().split())
            fips = resolve_wi_county_fips(cname)
            tot_cast = _opt_int(row[2])
            for c_idx, party, cand in cand_cols:
                votes = _opt_int(row[c_idx])
                if votes is None:
                    continue
                rows.append(
                    {
                        "election_year": int(election_year),
                        "State_Abbr": STATE_ABBR,
                        "state_fips": STATE_FIPS,
                        "county_fips_2022": fips,
                        "county_name": cname,
                        "ward_label": ward_raw,
                        "contest_name": contest,
                        "party": party,
                        "candidate_name": cand,
                        "votes": votes,
                        "total_votes_cast": tot_cast,
                    }
                )

    return apply_arrow_schema(pd.DataFrame(rows), WI_WARD_RESULTS_SCHEMA)


def parse_wi_ltsb_gis_features(features: Sequence[Mapping[str, Any]]) -> pd.DataFrame:
    """Normalize WI LTSB Wards ArcGIS features while strictly excluding ``CONTACT`` staff PII."""
    attrs = [dict(f.get("attributes") or {}) for f in features if isinstance(f, Mapping)]
    if not attrs:
        return apply_arrow_schema(pd.DataFrame(), WI_LTSB_WARDS_GIS_SCHEMA)

    raw = strip_staff_pii_columns(pd.DataFrame(attrs))
    if any(str(c).strip().lower() == "contact" for c in raw.columns):
        raise ValueError("P0 PII violation: LTSB GIS `CONTACT` column was not stripped.")

    rows: list[dict[str, Any]] = []
    for rec in raw.to_dict("records"):
        cname = clean_opt_str_scalar(rec.get("CNTY_NAME"))
        fips = resolve_wi_county_fips(cname, raw_fips=rec.get("CNTY_FIPS"))
        rows.append(
            {
                "State_Abbr": STATE_ABBR,
                "state_fips": STATE_FIPS,
                "county_fips_2022": fips,
                "county_name": cname,
                "geoid": clean_opt_str_scalar(rec.get("GEOID")),
                "ward_fips": clean_opt_str_scalar(rec.get("WARD_FIPS")),
                "ward_id": clean_opt_str_scalar(rec.get("WARDID")),
                "mcd_fips": clean_opt_str_scalar(rec.get("MCD_FIPS")),
                "cousub_fp": clean_opt_str_scalar(rec.get("COUSUBFP")),
                "mcd_name": clean_opt_str_scalar(rec.get("MCD_NAME")),
                "ctv": clean_opt_str_scalar(rec.get("CTV")),
                "label": clean_opt_str_scalar(rec.get("LABEL")),
                "shape_area": rec.get("Shape__Area"),
                "shape_length": rec.get("Shape__Length"),
            }
        )
    return apply_arrow_schema(pd.DataFrame(rows), WI_LTSB_WARDS_GIS_SCHEMA)


def run_admin_wi(
    *,
    data_dir: Path | None = None,
    maint_url: str = WI_4YR_MAINT_2023_URL,
    vr_muni_url: str = WI_VR_MUNI_URL,
    absentee_county_url: str = WI_ABSENTEE_2026G_COUNTY_URL,
    absentee_muni_url: str = WI_ABSENTEE_2026G_MUNI_URL,
    absentee_muni_cum_url: str = WI_ABSENTEE_2026G_MUNI_CUMULATIVE_URL,
    ward_report_url: str = WI_WARD_2026G_URL,
    ward_sheet_names: Sequence[str] | None = None,
    ltsb_gis_url: str = WI_LTSB_WARDS_GIS_URL,
    datasets: Sequence[str] | None = None,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
    timeout: float = 90.0,
) -> WiAdminBuildResult:
    """Fetch (or read cached) WI WEC NVRA/VR/3 Absentee CSVs/Ward XLSX and LTSB GIS."""
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    selected = set(
        datasets
        if datasets is not None
        else (
            "list_maint",
            "vr_muni",
            "absentee_county",
            "absentee_muni",
            "absentee_muni_cumulative",
            "ward_results",
            "ltsb_gis",
        )
    )

    parquets: dict[str, Path] = {}
    receipts: dict[str, Path] = {}
    row_counts: dict[str, int] = {}

    if "list_maint" in selected:
        raw_p, raw_sha = fetch_with_content_guard(
            maint_url,
            paths.raw_dir / "wi_2023_4yr_list_maintenance.xlsx",
            tier=CONNECTOR_TIER,
            expected_kind="xlsx",
            transport=transport,
            timeout=timeout,
            offline=offline,
            label="WI 2023 4-Year List Maintenance",
        )
        df = parse_wi_4yr_list_maint_xlsx(raw_p, report_year=2023)
        pq_p, rec_p = write_parquet_with_receipt(
            df,
            paths.external_dir / "wi_list_maintenance_muni.parquet",
            source_urls=[maint_url],
            entity_grain=ENTITY_GRAIN,
            tier=CONNECTOR_TIER,
            raw_sha256={raw_p.name: raw_sha},
            extra_meta={"connector": CONNECTOR_NAME, "table": "wi_list_maintenance_muni"},
        )
        verify_parquet_receipt(pq_p)
        key = "wi_list_maintenance_muni"
        parquets[key], receipts[key], row_counts[key] = pq_p, rec_p, len(df)

    if "vr_muni" in selected:
        raw_p, raw_sha = fetch_with_content_guard(
            vr_muni_url,
            paths.raw_dir / "VoterCountsByMuni_40.xlsx",
            tier=CONNECTOR_TIER,
            expected_kind="xlsx",
            transport=transport,
            timeout=timeout,
            offline=offline,
            label="WI VoterCountsByMuni",
        )
        df = parse_wi_vr_by_muni_xlsx(raw_p)
        pq_p, rec_p = write_parquet_with_receipt(
            df,
            paths.external_dir / "wi_vr_by_muni.parquet",
            source_urls=[vr_muni_url],
            entity_grain=ENTITY_GRAIN,
            tier=CONNECTOR_TIER,
            raw_sha256={raw_p.name: raw_sha},
            extra_meta={"connector": CONNECTOR_NAME, "table": "wi_vr_by_muni"},
        )
        verify_parquet_receipt(pq_p)
        key = "wi_vr_by_muni"
        parquets[key], receipts[key], row_counts[key] = pq_p, rec_p, len(df)

    absentee_specs = (
        (
            "absentee_county",
            "wi_absentee_2026g_county",
            absentee_county_url,
            "AbsenteeCounts_County_2026G.csv",
            "county",
        ),
        (
            "absentee_muni",
            "wi_absentee_2026g_muni",
            absentee_muni_url,
            "AbsenteeCounts_Muni_2026G.csv",
            "muni",
        ),
        (
            "absentee_muni_cumulative",
            "wi_absentee_2026g_muni_cumulative",
            absentee_muni_cum_url,
            "AbsenteeCounts_Muni_2026G_cumulative_long.csv",
            "muni",
        ),
    )
    for ds_flag, table_key, url, fname, grain in absentee_specs:
        if ds_flag not in selected:
            continue
        raw_p, raw_sha = fetch_with_content_guard(
            url,
            paths.raw_dir / fname,
            tier=CONNECTOR_TIER,
            expected_kind="csv",
            transport=transport,
            timeout=timeout,
            offline=offline,
            label=f"WI 2026G {table_key}",
        )
        df = parse_wi_absentee_csv(raw_p, grain=grain)
        pq_p, rec_p = write_parquet_with_receipt(
            df,
            paths.external_dir / f"{table_key}.parquet",
            source_urls=[url],
            entity_grain=ENTITY_GRAIN,
            tier=CONNECTOR_TIER,
            raw_sha256={raw_p.name: raw_sha},
            extra_meta={"connector": CONNECTOR_NAME, "table": table_key},
        )
        verify_parquet_receipt(pq_p)
        parquets[table_key], receipts[table_key], row_counts[table_key] = pq_p, rec_p, len(df)

    if "ward_results" in selected:
        raw_p, raw_sha = fetch_with_content_guard(
            ward_report_url,
            paths.raw_dir / "wi_2026g_ward_by_ward.xlsx",
            tier=CONNECTOR_TIER,
            expected_kind="xlsx",
            transport=transport,
            timeout=timeout,
            offline=offline,
            label="WI 2026G Ward by Ward Report",
        )
        df = parse_wi_ward_report_xlsx(raw_p, election_year=2026, sheet_names=ward_sheet_names)
        pq_p, rec_p = write_parquet_with_receipt(
            df,
            paths.external_dir / "wi_ward_results_2026g.parquet",
            source_urls=[ward_report_url],
            entity_grain=ENTITY_GRAIN,
            tier=CONNECTOR_TIER,
            raw_sha256={raw_p.name: raw_sha},
            extra_meta={"connector": CONNECTOR_NAME, "table": "wi_ward_results_2026g"},
        )
        verify_parquet_receipt(pq_p)
        key = "wi_ward_results_2026g"
        parquets[key], receipts[key], row_counts[key] = pq_p, rec_p, len(df)

    if "ltsb_gis" in selected:
        assert_tier_a_url_safe(ltsb_gis_url)
        raw_json = paths.raw_dir / "wi_ltsb_wards_gis.json"
        out_pq = paths.external_dir / "wi_ltsb_wards_gis.parquet"
        features: Any = None
        if offline:
            if raw_json.is_file():
                features = json.loads(raw_json.read_text(encoding="utf-8"))
            elif out_pq.is_file() and receipt_path_for(out_pq).is_file():
                rec = verify_parquet_receipt(out_pq)
                parquets["wi_ltsb_wards_gis"] = out_pq
                receipts["wi_ltsb_wards_gis"] = receipt_path_for(out_pq)
                row_counts["wi_ltsb_wards_gis"] = int(rec["row_count"])
            else:
                raise FileNotFoundError(
                    f"Offline mode (--skip-downloads): missing cached WI LTSB GIS {raw_json}."
                )
        else:
            eff_transport = blocked_network_transport() if offline else transport
            features = fetch_arcgis_paginated(
                ltsb_gis_url,
                transport=eff_transport,
                out_fields=WI_LTSB_GIS_SAFE_OUT_FIELDS,
                page_size=2_000,
                timeout=timeout,
            )
            # Strip CONTACT defensively even before caching raw JSON
            sanitized = [
                {
                    **f,
                    "attributes": {
                        k: v
                        for k, v in (f.get("attributes") or {}).items()
                        if str(k).strip().lower() != "contact"
                    },
                }
                for f in features
                if isinstance(f, Mapping)
            ]
            features = sanitized
            write_text_atomic(json.dumps(sanitized), raw_json)

        if features is not None:
            gis_df = parse_wi_ltsb_gis_features(features)
            pq_p, rec_p = write_parquet_with_receipt(
                gis_df,
                out_pq,
                source_urls=[ltsb_gis_url],
                entity_grain=ENTITY_GRAIN,
                tier=CONNECTOR_TIER,
                raw_sha256={raw_json.name: file_sha256(raw_json)} if raw_json.is_file() else None,
                extra_meta={"connector": CONNECTOR_NAME, "table": "wi_ltsb_wards_gis"},
            )
            verify_parquet_receipt(pq_p)
            key = "wi_ltsb_wards_gis"
            parquets[key], receipts[key], row_counts[key] = pq_p, rec_p, len(gis_df)

    logger.success(f"Wisconsin admin build complete: {row_counts}")
    return WiAdminBuildResult(
        paths=paths,
        parquets=parquets,
        receipts=receipts,
        row_counts=row_counts,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Build Wisconsin WEC & LTSB Parquet tables.")
    parser.add_argument("--data-dir", type=Path, default=None, help="Root data directory.")
    parser.add_argument(
        "--datasets",
        nargs="+",
        default=None,
        choices=(
            "list_maint",
            "vr_muni",
            "absentee_county",
            "absentee_muni",
            "absentee_muni_cumulative",
            "ward_results",
            "ltsb_gis",
        ),
        help="Subset of WI datasets to build.",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Offline mode: fail closed unless cached raw or receipt-backed Parquet exists.",
    )
    args = parser.parse_args(argv)
    run_admin_wi(data_dir=args.data_dir, datasets=args.datasets, offline=args.skip_downloads)


__all__ = [
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "STATE_ABBR",
    "STATE_FIPS",
    "WI_4YR_MAINT_2023_URL",
    "WI_ABSENTEE_2026G_COUNTY_URL",
    "WI_ABSENTEE_2026G_MUNI_CUMULATIVE_URL",
    "WI_ABSENTEE_2026G_MUNI_URL",
    "WI_ABSENTEE_COUNTY_SCHEMA",
    "WI_ABSENTEE_MUNI_SCHEMA",
    "WI_COUNTIES_HINDI_ORDERED",
    "WI_HINDI_COUNTY_TO_FIPS",
    "WI_LIST_MAINT_MUNI_SCHEMA",
    "WI_LTSB_GIS_SAFE_OUT_FIELDS",
    "WI_LTSB_WARDS_GIS_SCHEMA",
    "WI_LTSB_WARDS_GIS_URL",
    "WI_VR_MUNI_SCHEMA",
    "WI_VR_MUNI_URL",
    "WI_WARD_2026G_URL",
    "WI_WARD_RESULTS_SCHEMA",
    "WiAdminBuildResult",
    "normalize_wi_hindi",
    "parse_wi_4yr_list_maint_xlsx",
    "parse_wi_absentee_csv",
    "parse_wi_ltsb_gis_features",
    "parse_wi_vr_by_muni_xlsx",
    "parse_wi_ward_report_xlsx",
    "resolve_wi_county_fips",
    "run_admin_wi",
]

if __name__ == "__main__":
    main()
