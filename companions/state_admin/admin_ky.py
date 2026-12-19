"""Tier A zero-key connector for Kentucky SBE removals, monthly ``.xls`` voter stats, and GIS.

Covers all 120 Kentucky counties (``21001``-``21239``, exact odd Census FIPS):
1. ``Removals_Public.xlsx``: Statewide monthly voter list removals across 9 statutory reasons
   (including ``Inactive Purge`` tagged with ``nvra-removal-nonvoting-a12e``).
2. Monthly ``voterstats-*.xls`` legacy OLE2 workbooks (92+ files through Nov 2026) parsed natively
   via ``python-calamine`` (zero ``xlrd`` dependency), normalizing ``By County`` party/gender
   counts and ``Statewide totals``.
3. KY SBE Precincts GIS (``Ky_SBE_VTD_Boundaries_WM/FeatureServer/0``): Explicitly excludes
   ArcGIS staff editor tracking fields (``created_user``, ``last_edited_user``, ``Creator``,
   ``Editor``) via ``outFields`` and runs :func:`strip_staff_pii_columns`.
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
from urllib import parse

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
    normalize_county_name,
    read_excel_calamine,
    strip_staff_pii_columns,
)
from eavs.download import blocked_network_transport, build_http_client
from eavs.io import apply_arrow_schema, clean_opt_str_scalar, write_text_atomic

CONNECTOR_NAME: str = "state_admin_ky"
CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "state_admin/admin_ky"

STATE_ABBR: str = "KY"
STATE_FIPS: str = "21"

KY_REMOVALS_PUBLIC_URL: str = "https://elect.ky.gov/Resources/Documents/Removals_Public.xlsx"
KY_VOTERSTATS_INDEX_URL: str = "https://elect.ky.gov/Resources/Pages/Registration-Statistics.aspx"
KY_VOTERSTATS_SAMPLE_2026_URL: str = (
    "https://elect.ky.gov/Resources/Documents/voterstats-November%202026.xls"
)
KY_SBE_PRECINCTS_GIS_URL: str = (
    "https://services3.arcgis.com/ghsX9CKghMvyYjBU/arcgis/rest/services/"
    "Ky_SBE_VTD_Boundaries_WM/FeatureServer/0"
)

# Explicit safe outFields: excludes created_user, last_edited_user, Creator, Editor, dates.
KY_GIS_SAFE_OUT_FIELDS: str = (
    "OBJECTID,StateFIPS_str,CoFIPS_str,StCoFIPS_str,CountyName,"
    "PrecinctCode,PrecinctName,PrecinctID,GlobalID,Shape__Area,Shape__Length"
)

# Official 120 Kentucky counties in exact Census alphabetical order (21001, 21003, ..., 21239).
KY_COUNTIES_ORDERED: tuple[str, ...] = (
    "ADAIR",
    "ALLEN",
    "ANDERSON",
    "BALLARD",
    "BARREN",
    "BATH",
    "BELL",
    "BOONE",
    "BOURBON",
    "BOYD",
    "BOYLE",
    "BRACKEN",
    "BREATHITT",
    "BRECKINRIDGE",
    "BULLITT",
    "BUTLER",
    "CALDWELL",
    "CALLOWAY",
    "CAMPBELL",
    "CARLISLE",
    "CARROLL",
    "CARTER",
    "CASEY",
    "CHRISTIAN",
    "CLARK",
    "CLAY",
    "CLINTON",
    "CRITTENDEN",
    "CUMBERLAND",
    "DAVIESS",
    "EDMONSON",
    "ELLIOTT",
    "ESTILL",
    "FAYETTE",
    "FLEMING",
    "FLOYD",
    "FRANKLIN",
    "FULTON",
    "GALLATIN",
    "GARRARD",
    "GRANT",
    "GRAVES",
    "GRAYSON",
    "GREEN",
    "GREENUP",
    "HANCOCK",
    "HARDIN",
    "HARLAN",
    "HARRISON",
    "HART",
    "HENDERSON",
    "HENRY",
    "HICKMAN",
    "HOPKINS",
    "JACKSON",
    "JEFFERSON",
    "JESSAMINE",
    "JOHNSON",
    "KENTON",
    "KNOTT",
    "KNOX",
    "LARUE",
    "LAUREL",
    "LAWRENCE",
    "LEE",
    "LESLIE",
    "LETCHER",
    "LEWIS",
    "LINCOLN",
    "LIVINGSTON",
    "LOGAN",
    "LYON",
    "MCCRACKEN",
    "MCCREARY",
    "MCLEAN",
    "MADISON",
    "MAGOFFIN",
    "MARION",
    "MARSHALL",
    "MARTIN",
    "MASON",
    "MEADE",
    "MENIFEE",
    "MERCER",
    "METCALFE",
    "MONROE",
    "MONTGOMERY",
    "MORGAN",
    "MUHLENBERG",
    "NELSON",
    "NICHOLAS",
    "OHIO",
    "OLDHAM",
    "OWEN",
    "OWSLEY",
    "PENDLETON",
    "PERRY",
    "PIKE",
    "POWELL",
    "PULASKI",
    "ROBERTSON",
    "ROCKCASTLE",
    "ROWAN",
    "RUSSELL",
    "SCOTT",
    "SHELBY",
    "SIMPSON",
    "SPENCER",
    "TAYLOR",
    "TODD",
    "TRIGG",
    "TRIMBLE",
    "UNION",
    "WARREN",
    "WASHINGTON",
    "WAYNE",
    "WEBSTER",
    "WHITLEY",
    "WOLFE",
    "WOODFORD",
)
KY_COUNTY_NAME_TO_FIPS: dict[str, str] = {
    name: f"21{2 * idx + 1:03d}" for idx, name in enumerate(KY_COUNTIES_ORDERED)
}
KY_COUNTY_CODE_TO_FIPS: dict[int, str] = {
    idx + 1: f"21{2 * idx + 1:03d}" for idx in range(len(KY_COUNTIES_ORDERED))
}

_VOTERSTATS_HREF_RE = re.compile(r'href=["\']([^"\']+?voterstats[^"\']*\.xls[x]?)["\']', re.I)
_KY_COUNTY_LINE_RE = re.compile(r"^(\d{1,3})\s+(.+?)$")
_MONTH_MAP: dict[str, int] = {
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

KY_REMOVALS_SCHEMA: pa.Schema = pa.schema(
    [
        ("report_date", pa.string()),
        ("report_year", pa.int64()),
        ("report_month", pa.int64()),
        ("State_Abbr", pa.string()),
        ("deceased", pa.int64()),
        ("felon", pa.int64()),
        ("incompetent", pa.int64()),
        ("moved_out_of_state", pa.int64()),
        ("at_voter_request", pa.int64()),
        ("duplicates", pa.int64()),
        ("non_citizen", pa.int64()),
        ("other", pa.int64()),
        ("inactive_purge", pa.int64()),
        ("total_removals", pa.int64()),
    ]
)

KY_VOTERSTATS_COUNTY_SCHEMA: pa.Schema = pa.schema(
    [
        ("report_label", pa.string()),
        ("report_year", pa.int64()),
        ("report_month", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("ky_county_code", pa.int64()),
        ("county_name", pa.string()),
        ("precinct_count", pa.int64()),
        ("dem", pa.int64()),
        ("rep", pa.int64()),
        ("other", pa.int64()),
        ("ind", pa.int64()),
        ("libert", pa.int64()),
        ("green", pa.int64()),
        ("const", pa.int64()),
        ("reform", pa.int64()),
        ("soc_wk", pa.int64()),
        ("ky_prty", pa.int64()),
        ("male", pa.int64()),
        ("female", pa.int64()),
        ("registered", pa.int64()),
        ("is_statewide_total", pa.bool_()),
    ]
)

KY_PRECINCTS_GIS_SCHEMA: pa.Schema = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("precinct_id", pa.string()),
        ("precinct_code", pa.string()),
        ("precinct_name", pa.string()),
        ("global_id", pa.string()),
        ("shape_area", pa.float64()),
        ("shape_length", pa.float64()),
    ]
)

_KY_BRIDGE_REL = (
    RelationshipSpec(
        from_columns=("county_fips_2022",),
        to_dataset="dim_county_2022",
        to_columns=("county_fips_2022",),
        relationship_type="foreignKey",
        cardinality="many_to_one",
        description="Kentucky 120-county FIPS join (21001-21239; null for statewide totals).",
    ),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "ky_removals_monthly": build_state_admin_spec(
        dataset_id="state_admin_ky_removals_monthly",
        table_name="ky_removals_monthly",
        tier=CONNECTOR_TIER,
        primary_key=("report_date",),
        concept_tags={"inactive_purge": "nvra-removal-nonvoting-a12e"},
        caveats=("KY SBE Removals_Public.xlsx is published at statewide monthly grain only.",),
        description=(
            "Kentucky SBE statewide monthly voter list removals across 9 statutory reasons."
        ),
    ),
    "ky_voterstats_county": build_state_admin_spec(
        dataset_id="state_admin_ky_voterstats_county",
        table_name="ky_voterstats_county",
        tier=CONNECTOR_TIER,
        primary_key=("report_label", "county_name"),
        relationships=_KY_BRIDGE_REL,
        caveats=(
            "Parsed natively from legacy OLE2 .xls workbooks via python-calamine (zero xlrd).",
        ),
        description="Kentucky SBE monthly voter registration counts by county, party, and gender.",
    ),
    "ky_sbe_precincts_gis": build_state_admin_spec(
        dataset_id="state_admin_ky_sbe_precincts_gis",
        table_name="ky_sbe_precincts_gis",
        tier=CONNECTOR_TIER,
        primary_key=("county_fips_2022", "precinct_id"),
        relationships=_KY_BRIDGE_REL,
        caveats=(
            "ArcGIS staff editor tracking columns (created_user, last_edited_user, Creator, "
            "Editor) are excluded via outFields and stripped defensively on ingest.",
        ),
        description="Kentucky SBE VTD/precinct GIS attribute crosswalk for 120 counties.",
    ),
}


@dataclass(frozen=True)
class KyAdminBuildResult:
    """Outputs and diagnostics from :func:`run_admin_ky`."""

    paths: CompanionPaths
    parquets: dict[str, Path]
    receipts: dict[str, Path]
    row_counts: dict[str, int]


def resolve_ky_county_fips(
    county_name: str | None = None,
    *,
    ky_county_code: int | None = None,
) -> str | None:
    """Resolve a KY county name or 1..120 sequential county code to 5-digit ``21xxx`` FIPS."""
    if county_name:
        norm = normalize_county_name(county_name, state_abbr=STATE_ABBR)
        if norm in KY_COUNTY_NAME_TO_FIPS:
            return KY_COUNTY_NAME_TO_FIPS[norm]
        compact = norm.replace(" ", "")
        if compact in KY_COUNTY_NAME_TO_FIPS:
            return KY_COUNTY_NAME_TO_FIPS[compact]
    if ky_county_code is not None and ky_county_code in KY_COUNTY_CODE_TO_FIPS:
        return KY_COUNTY_CODE_TO_FIPS[ky_county_code]
    return None


def _parse_int_opt(raw: object) -> int | None:
    text = clean_opt_str_scalar(raw)
    if text is None:
        return None
    cleaned = text.replace(",", "").strip()
    if not cleaned:
        return None
    val = float(cleaned)
    return int(round(val)) if abs(val - round(val)) < 1e-6 else None


def _parse_iso_date(raw: object) -> tuple[str, int, int] | None:
    if isinstance(raw, (datetime, pd.Timestamp)):
        return raw.strftime("%Y-%m-%d"), int(raw.year), int(raw.month)
    text = clean_opt_str_scalar(raw)
    if text is None:
        return None
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d", "%m/%d/%Y", "%m-%d-%Y"):
        try:
            dt = datetime.strptime(text, fmt)
            return dt.strftime("%Y-%m-%d"), dt.year, dt.month
        except ValueError:
            continue
    return None


def parse_ky_removals_xlsx(xlsx_path: Path) -> pd.DataFrame:
    """Parse ``Removals_Public.xlsx`` via ``python-calamine`` into monthly removal counts."""
    raw = read_excel_calamine(Path(xlsx_path), sheet_name=0, header=None)
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), KY_REMOVALS_SCHEMA)

    hdr_idx: int | None = None
    for idx in range(min(len(raw), 15)):
        first = (clean_opt_str_scalar(raw.iloc[idx, 0]) or "").lower()
        if first == "date":
            hdr_idx = idx
            break
    if hdr_idx is None:
        raise ValueError(f"KY Removals workbook {xlsx_path} missing 'Date' header row.")

    headers = [str(v or "").strip().lower() for v in raw.iloc[hdr_idx].tolist()]
    col_map = {h: i for i, h in enumerate(headers) if h}

    reason_map: tuple[tuple[str, str], ...] = (
        ("deceased", "deceased"),
        ("felon", "felon"),
        ("incompetent", "incompetent"),
        ("moved out of state", "moved_out_of_state"),
        ("at voter request", "at_voter_request"),
        ("duplicates", "duplicates"),
        ("non citizen", "non_citizen"),
        ("other", "other"),
        ("inactive purge", "inactive_purge"),
    )

    rows: list[dict[str, Any]] = []
    for r_idx in range(hdr_idx + 1, len(raw)):
        row = raw.iloc[r_idx].tolist()
        parsed_dt = _parse_iso_date(row[col_map["date"]])
        if parsed_dt is None:
            continue
        iso_dt, yr, mo = parsed_dt
        rec: dict[str, Any] = {
            "report_date": iso_dt,
            "report_year": yr,
            "report_month": mo,
            "State_Abbr": STATE_ABBR,
        }
        total = 0
        for src_hdr, dst_col in reason_map:
            val = _parse_int_opt(row[col_map[src_hdr]]) if src_hdr in col_map else 0
            rec[dst_col] = val if val is not None else 0
            total += rec[dst_col]
        rec["total_removals"] = total
        rows.append(rec)

    df = pd.DataFrame(rows)
    if not df.empty:
        df = df.sort_values("report_date", kind="mergesort").reset_index(drop=True)
    return apply_arrow_schema(df, KY_REMOVALS_SCHEMA)


def infer_ky_voterstats_period(filename_or_label: str) -> tuple[str, int | None, int | None]:
    """Extract canonical ``(report_label, year, month)`` from a KY ``voterstats-*.xls`` name."""
    stem = parse.unquote(Path(filename_or_label).stem).strip()
    low = stem.lower()
    m_yr = re.search(r"(20\d{2}|19\d{2})", low)
    yr = int(m_yr.group(1)) if m_yr else None
    mo: int | None = None
    for tok, m_num in _MONTH_MAP.items():
        if re.search(rf"(?:^|[^a-z]){tok}(?:[^a-z]|$)", low):
            mo = m_num
            break
    if mo is None:
        m_num_mo = re.search(r"[-_](\d{1,2})[-_](?:20\d{2})", low)
        if m_num_mo:
            cand = int(m_num_mo.group(1))
            if 1 <= cand <= 12:
                mo = cand
    return stem, yr, mo


def parse_ky_voterstats_xls(
    xls_path: Path,
    *,
    report_label: str | None = None,
) -> pd.DataFrame:
    """Parse ``By County`` sheet of a legacy OLE2 ``voterstats-*.xls`` via ``python-calamine``."""
    path = Path(xls_path)
    label, yr, mo = infer_ky_voterstats_period(report_label or path.name)
    raw = read_excel_calamine(path, sheet_name="By County", header=None)
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), KY_VOTERSTATS_COUNTY_SCHEMA)

    hdr_idx: int | None = None
    for idx in range(min(len(raw), 10)):
        first = (clean_opt_str_scalar(raw.iloc[idx, 0]) or "").lower()
        if first == "county":
            hdr_idx = idx
            break
    if hdr_idx is None:
        raise ValueError(f"KY voterstats workbook {path} missing 'County' header on 'By County'.")

    headers = [str(v or "").strip().lower() for v in raw.iloc[hdr_idx].tolist()]
    col_map = {h: i for i, h in enumerate(headers) if h}

    def _col_int(row: list[Any], *aliases: str) -> int | None:
        for al in aliases:
            if al in col_map and col_map[al] < len(row):
                return _parse_int_opt(row[col_map[al]])
        return None

    rows: list[dict[str, Any]] = []
    for r_idx in range(hdr_idx + 1, len(raw)):
        row = raw.iloc[r_idx].tolist()
        raw_cty = clean_opt_str_scalar(row[col_map["county"]])
        if raw_cty is None:
            continue
        low_cty = raw_cty.lower()
        is_tot = "statewide" in low_cty or low_cty in {"total", "totals"}
        ky_code: int | None = None
        if is_tot:
            cname = "STATEWIDE_TOTAL"
            fips = None
        else:
            m_line = _KY_COUNTY_LINE_RE.match(raw_cty)
            if m_line:
                ky_code = int(m_line.group(1))
                cname = m_line.group(2).strip()
            else:
                cname = raw_cty
            fips = resolve_ky_county_fips(cname, ky_county_code=ky_code)
            if fips is None:
                continue

        rows.append(
            {
                "report_label": label,
                "report_year": yr,
                "report_month": mo,
                "State_Abbr": STATE_ABBR,
                "county_fips_2022": fips,
                "ky_county_code": ky_code,
                "county_name": cname,
                "precinct_count": _col_int(row, "precinct count", "precincts"),
                "dem": _col_int(row, "dem", "democrat"),
                "rep": _col_int(row, "rep", "republican"),
                "other": _col_int(row, "other"),
                "ind": _col_int(row, "ind", "independent"),
                "libert": _col_int(row, "libert", "libertarian"),
                "green": _col_int(row, "green"),
                "const": _col_int(row, "const", "constitution"),
                "reform": _col_int(row, "reform"),
                "soc_wk": _col_int(row, "soc wk", "socialist workers"),
                "ky_prty": _col_int(row, "ky prty", "kentucky party"),
                "male": _col_int(row, "male"),
                "female": _col_int(row, "female"),
                "registered": _col_int(row, "registered", "total"),
                "is_statewide_total": is_tot,
            }
        )

    return apply_arrow_schema(pd.DataFrame(rows), KY_VOTERSTATS_COUNTY_SCHEMA)


def discover_ky_voterstats_urls(
    index_html: str,
    *,
    base_url: str = KY_VOTERSTATS_INDEX_URL,
) -> list[str]:
    """Extract deduplicated absolute ``voterstats-*.xls`` URLs from the KY SBE index HTML."""
    found: list[str] = []
    seen: set[str] = set()
    for match in _VOTERSTATS_HREF_RE.finditer(index_html):
        href = match.group(1).strip()
        abs_url = parse.urljoin(base_url, href)
        if abs_url not in seen:
            seen.add(abs_url)
            found.append(abs_url)
    return found


def parse_ky_gis_features(features: Sequence[Mapping[str, Any]]) -> pd.DataFrame:
    """Normalize KY SBE VTD ArcGIS features while stripping all staff editor tracking fields."""
    attrs = [dict(f.get("attributes") or {}) for f in features if isinstance(f, Mapping)]
    if not attrs:
        return apply_arrow_schema(pd.DataFrame(), KY_PRECINCTS_GIS_SCHEMA)

    raw = strip_staff_pii_columns(pd.DataFrame(attrs))
    rows: list[dict[str, Any]] = []
    for rec in raw.to_dict("records"):
        fips_raw = clean_opt_str_scalar(rec.get("StCoFIPS_str"))
        cname = clean_opt_str_scalar(rec.get("CountyName"))
        fips = (
            fips_raw.zfill(5)
            if fips_raw and fips_raw.isdigit() and len(fips_raw) <= 5
            else resolve_ky_county_fips(cname)
        )
        rows.append(
            {
                "State_Abbr": STATE_ABBR,
                "county_fips_2022": fips,
                "county_name": cname,
                "precinct_id": clean_opt_str_scalar(rec.get("PrecinctID")),
                "precinct_code": clean_opt_str_scalar(rec.get("PrecinctCode")),
                "precinct_name": clean_opt_str_scalar(rec.get("PrecinctName")),
                "global_id": clean_opt_str_scalar(rec.get("GlobalID")),
                "shape_area": rec.get("Shape__Area"),
                "shape_length": rec.get("Shape__Length"),
            }
        )

    return apply_arrow_schema(pd.DataFrame(rows), KY_PRECINCTS_GIS_SCHEMA)


def run_admin_ky(
    *,
    data_dir: Path | None = None,
    removals_url: str = KY_REMOVALS_PUBLIC_URL,
    voterstats_urls: Sequence[str] | None = None,
    discover_voterstats: bool = False,
    voterstats_index_url: str = KY_VOTERSTATS_INDEX_URL,
    max_voterstats_files: int | None = None,
    gis_url: str = KY_SBE_PRECINCTS_GIS_URL,
    datasets: Sequence[str] | None = None,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
    timeout: float = 60.0,
) -> KyAdminBuildResult:
    """Fetch (or read cached) KY SBE removals, monthly ``.xls`` voterstats, and VTD GIS."""
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    selected = set(
        datasets if datasets is not None else ("removals", "voterstats", "precincts_gis")
    )

    parquets: dict[str, Path] = {}
    receipts: dict[str, Path] = {}
    row_counts: dict[str, int] = {}

    if "removals" in selected:
        raw_dest = paths.raw_dir / "Removals_Public.xlsx"
        rem_path, rem_sha = fetch_with_content_guard(
            removals_url,
            raw_dest,
            tier=CONNECTOR_TIER,
            expected_kind="xlsx",
            transport=transport,
            timeout=timeout,
            offline=offline,
            label="KY Removals_Public.xlsx",
        )
        rem_df = parse_ky_removals_xlsx(rem_path)
        pq_p, rec_p = write_parquet_with_receipt(
            rem_df,
            paths.external_dir / "ky_removals_monthly.parquet",
            source_urls=[removals_url],
            entity_grain=ENTITY_GRAIN,
            tier=CONNECTOR_TIER,
            raw_sha256={rem_path.name: rem_sha},
            extra_meta={"connector": CONNECTOR_NAME, "table": "ky_removals_monthly"},
        )
        verify_parquet_receipt(pq_p)
        parquets["ky_removals_monthly"] = pq_p
        receipts["ky_removals_monthly"] = rec_p
        row_counts["ky_removals_monthly"] = len(rem_df)

    if "voterstats" in selected:
        urls_to_fetch: list[str]
        if voterstats_urls is not None:
            urls_to_fetch = list(voterstats_urls)
        elif discover_voterstats:
            if offline:
                cached = sorted(paths.raw_dir.glob("voterstats*.xls*"))
                if not cached:
                    raise FileNotFoundError(
                        "Offline mode (--skip-downloads): no cached KY voterstats .xls files."
                    )
                urls_to_fetch = [
                    f"https://elect.ky.gov/Resources/Documents/{p.name}" for p in cached
                ]
            else:
                assert_tier_a_url_safe(voterstats_index_url)
                with build_http_client(transport=transport) as client:
                    resp = client.get(voterstats_index_url, timeout=timeout)
                    resp.raise_for_status()
                urls_to_fetch = discover_ky_voterstats_urls(
                    resp.text, base_url=voterstats_index_url
                )
        else:
            urls_to_fetch = [KY_VOTERSTATS_SAMPLE_2026_URL]

        if max_voterstats_files is not None:
            urls_to_fetch = urls_to_fetch[: max(0, int(max_voterstats_files))]

        vs_parts: list[pd.DataFrame] = []
        vs_shas: dict[str, str] = {}
        for u in urls_to_fetch:
            fname = parse.unquote(Path(parse.urlparse(u).path).name)
            safe_fname = re.sub(r"[^A-Za-z0-9._-]+", "_", fname)
            dest = paths.raw_dir / safe_fname
            expected = "xlsx" if safe_fname.lower().endswith(".xlsx") else "xls"
            raw_p, raw_sha = fetch_with_content_guard(
                u,
                dest,
                tier=CONNECTOR_TIER,
                expected_kind=expected,
                transport=transport,
                timeout=timeout,
                offline=offline,
                label=f"KY voterstats {fname}",
            )
            vs_parts.append(parse_ky_voterstats_xls(raw_p, report_label=fname))
            vs_shas[raw_p.name] = raw_sha

        vs_all = (
            apply_arrow_schema(pd.concat(vs_parts, ignore_index=True), KY_VOTERSTATS_COUNTY_SCHEMA)
            if vs_parts
            else apply_arrow_schema(pd.DataFrame(), KY_VOTERSTATS_COUNTY_SCHEMA)
        )
        pq_p, rec_p = write_parquet_with_receipt(
            vs_all,
            paths.external_dir / "ky_voterstats_county.parquet",
            source_urls=urls_to_fetch,
            entity_grain=ENTITY_GRAIN,
            tier=CONNECTOR_TIER,
            raw_sha256=vs_shas,
            extra_meta={
                "connector": CONNECTOR_NAME,
                "table": "ky_voterstats_county",
                "workbook_count": len(vs_parts),
            },
        )
        verify_parquet_receipt(pq_p)
        parquets["ky_voterstats_county"] = pq_p
        receipts["ky_voterstats_county"] = rec_p
        row_counts["ky_voterstats_county"] = len(vs_all)

    if "precincts_gis" in selected:
        assert_tier_a_url_safe(gis_url)
        out_pq = paths.external_dir / "ky_sbe_precincts_gis.parquet"
        raw_json = paths.raw_dir / "ky_sbe_precincts_gis.json"
        if offline:
            if raw_json.is_file():
                features = json.loads(raw_json.read_text(encoding="utf-8"))
            elif out_pq.is_file() and receipt_path_for(out_pq).is_file():
                rec = verify_parquet_receipt(out_pq)
                parquets["ky_sbe_precincts_gis"] = out_pq
                receipts["ky_sbe_precincts_gis"] = receipt_path_for(out_pq)
                row_counts["ky_sbe_precincts_gis"] = int(rec["row_count"])
                features = None
            else:
                raise FileNotFoundError(
                    "Offline mode (--skip-downloads): missing cached KY SBE GIS payload "
                    f"{raw_json} or receipt-backed Parquet {out_pq}."
                )
        else:
            eff_transport = blocked_network_transport() if offline else transport
            features = fetch_arcgis_paginated(
                gis_url,
                transport=eff_transport,
                out_fields=KY_GIS_SAFE_OUT_FIELDS,
                page_size=2_000,
                timeout=timeout,
            )
            write_text_atomic(json.dumps(features), raw_json)

        if features is not None:
            gis_df = parse_ky_gis_features(features)
            pq_p, rec_p = write_parquet_with_receipt(
                gis_df,
                out_pq,
                source_urls=[gis_url],
                entity_grain=ENTITY_GRAIN,
                tier=CONNECTOR_TIER,
                extra_meta={"connector": CONNECTOR_NAME, "table": "ky_sbe_precincts_gis"},
            )
            verify_parquet_receipt(pq_p)
            parquets["ky_sbe_precincts_gis"] = pq_p
            receipts["ky_sbe_precincts_gis"] = rec_p
            row_counts["ky_sbe_precincts_gis"] = len(gis_df)

    logger.success(f"Kentucky admin build complete: {row_counts}")
    return KyAdminBuildResult(
        paths=paths,
        parquets=parquets,
        receipts=receipts,
        row_counts=row_counts,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Build Kentucky SBE NVRA/voterstats/GIS tables.")
    parser.add_argument("--data-dir", type=Path, default=None, help="Root data directory.")
    parser.add_argument(
        "--datasets",
        nargs="+",
        default=None,
        choices=("removals", "voterstats", "precincts_gis"),
        help="Subset of KY datasets to build.",
    )
    parser.add_argument(
        "--discover-voterstats",
        action="store_true",
        help="Discover all monthly voterstats-*.xls links from KY SBE index page.",
    )
    parser.add_argument("--max-voterstats", type=int, default=None, help="Cap voterstats files.")
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Offline mode: fail closed unless cached raw or receipt-backed Parquet exists.",
    )
    args = parser.parse_args(argv)
    run_admin_ky(
        data_dir=args.data_dir,
        datasets=args.datasets,
        discover_voterstats=args.discover_voterstats,
        max_voterstats_files=args.max_voterstats,
        offline=args.skip_downloads,
    )


__all__ = [
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "KY_COUNTIES_ORDERED",
    "KY_COUNTY_CODE_TO_FIPS",
    "KY_COUNTY_NAME_TO_FIPS",
    "KY_GIS_SAFE_OUT_FIELDS",
    "KY_PRECINCTS_GIS_SCHEMA",
    "KY_REMOVALS_PUBLIC_URL",
    "KY_REMOVALS_SCHEMA",
    "KY_SBE_PRECINCTS_GIS_URL",
    "KY_VOTERSTATS_COUNTY_SCHEMA",
    "KY_VOTERSTATS_INDEX_URL",
    "KY_VOTERSTATS_SAMPLE_2026_URL",
    "KyAdminBuildResult",
    "STATE_ABBR",
    "discover_ky_voterstats_urls",
    "infer_ky_voterstats_period",
    "parse_ky_gis_features",
    "parse_ky_removals_xlsx",
    "parse_ky_voterstats_xls",
    "resolve_ky_county_fips",
    "run_admin_ky",
]

if __name__ == "__main__":
    main()
