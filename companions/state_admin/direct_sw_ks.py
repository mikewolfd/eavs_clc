"""Tier A connector for Kansas precinct results (98 XLSXs), inactive % (16 XLSXs), & DASC GIS.

Sources:
- SOS Election Results archive (98 XLSXs, 2016-2026):
  ``https://sos.ks.gov/elections/election-results.html``
- SOS Election Statistics archive (16 Inactive % XLSXs, 2021-2024):
  ``https://sos.ks.gov/elections/election-statistics.html``
- DASC Voting Districts FeatureServer/0 (4,749 districts):
  ``https://services1.arcgis.com/q2CglofYX6ACNEeu/arcgis/rest/services/Voting_Districts/FeatureServer/0``

Critical traps handled cleanly:
1. **Split-tab trap**: In KS precinct workbooks, Sheet 0 (``OfficialPrecinctLevelResults``)
   contains ONLY 101/105 counties and OMITS the 4 largest counties (``JOHNSON``, ``SEDGWICK``,
   ``SHAWNEE``, ``WYANDOTTE``, >50% of KS ballots!), which sit on separate wide-format tabs with
   2-row headers (row 0 contest, row 1 candidate) and ``COUNTY TOTALS`` / ``ZZZ`` footer rows!
   This connector parses BOTH Sheet 0 AND all 4 wide county tabs via ``python-calamine`` into one
   unified 105-county (``20001..20209``) long table.
2. **REDACTED cells**: ``JOHNSON`` (and potentially other tabs) contain ``"REDACTED"`` string
   cells -> parsed strictly with ``parse_int_or_redacted`` into ``votes: int64`` (nullable) +
   ``votes_redacted: bool``.
3. **Inactive % XLSX quirks**: Blank col-0 header, blank row 1, and blank-col-0 statewide total
   row at bottom -> stripped cleanly.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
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
    fetch_arcgis_paginated,
    fetch_with_content_guard,
    paths_for,
    write_parquet_with_receipt,
)
from companions.odcs import (
    DatasetSpec,
    RelationshipSpec,
    build_odcs_contract_from_parquet,
    write_odcs_contract,
)
from companions.state_admin._helpers import (
    build_state_admin_spec,
    list_excel_sheets_calamine,
    load_eavs_county_lookup,
    normalize_county_name,
    parse_int_or_redacted,
    read_excel_calamine,
)
from eavs.download import blocked_network_transport
from eavs.io import apply_arrow_schema, clean_opt_str, file_sha256, write_text_atomic

TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
SUBDIR: str = "state_admin/ks"

KS_RESULTS_INDEX_URL: str = "https://sos.ks.gov/elections/election-results.html"
KS_STATS_INDEX_URL: str = "https://sos.ks.gov/elections/election-statistics.html"
KS_DEFAULT_2026G_USSEN_URL: str = (
    "https://sos.ks.gov/elections/26elec/"
    "2026-General-Election-United-States-Senate-Precinct-Level-Results.xlsx"
)
KS_DEFAULT_INACTIVE_URL: str = (
    "https://sos.ks.gov/elections/24elec/2024-06-01-Percentage-of-Inactive-Voters-by-County.xlsx"
)
KS_DASC_GIS_URL: str = (
    "https://services1.arcgis.com/q2CglofYX6ACNEeu/arcgis/rest/services/"
    "Voting_Districts/FeatureServer/0"
)

KS_WIDE_COUNTY_TABS: frozenset[str] = frozenset({"JOHNSON", "SEDGWICK", "SHAWNEE", "WYANDOTTE"})

KS_COUNTY_TO_FIPS: dict[str, str] = {
    "ALLEN": "20001",
    "ANDERSON": "20003",
    "ATCHISON": "20005",
    "BARBER": "20007",
    "BARTON": "20009",
    "BOURBON": "20011",
    "BROWN": "20013",
    "BUTLER": "20015",
    "CHASE": "20017",
    "CHAUTAUQUA": "20019",
    "CHEROKEE": "20021",
    "CHEYENNE": "20023",
    "CLARK": "20025",
    "CLAY": "20027",
    "CLOUD": "20029",
    "COFFEY": "20031",
    "COMANCHE": "20033",
    "COWLEY": "20035",
    "CRAWFORD": "20037",
    "DECATUR": "20039",
    "DICKINSON": "20041",
    "DONIPHAN": "20043",
    "DOUGLAS": "20045",
    "EDWARDS": "20047",
    "ELK": "20049",
    "ELLIS": "20051",
    "ELLSWORTH": "20053",
    "FINNEY": "20055",
    "FORD": "20057",
    "FRANKLIN": "20059",
    "GEARY": "20061",
    "GOVE": "20063",
    "GRAHAM": "20065",
    "GRANT": "20067",
    "GRAY": "20069",
    "GREELEY": "20071",
    "GREENWOOD": "20073",
    "HAMILTON": "20075",
    "HARPER": "20077",
    "HARVEY": "20079",
    "HASKELL": "20081",
    "HODGEMAN": "20083",
    "JACKSON": "20085",
    "JEFFERSON": "20087",
    "JEWELL": "20089",
    "JOHNSON": "20091",
    "KEARNY": "20093",
    "KINGMAN": "20095",
    "KIOWA": "20097",
    "LABETTE": "20099",
    "LANE": "20101",
    "LEAVENWORTH": "20103",
    "LINCOLN": "20105",
    "LINN": "20107",
    "LOGAN": "20109",
    "LYON": "20111",
    "MCPHERSON": "20113",
    "MC PHERSON": "20113",
    "MARION": "20115",
    "MARSHALL": "20117",
    "MEADE": "20119",
    "MIAMI": "20121",
    "MITCHELL": "20123",
    "MONTGOMERY": "20125",
    "MORRIS": "20127",
    "MORTON": "20129",
    "NEMAHA": "20131",
    "NEOSHO": "20133",
    "NESS": "20135",
    "NORTON": "20137",
    "OSAGE": "20139",
    "OSBORNE": "20141",
    "OTTAWA": "20143",
    "PAWNEE": "20145",
    "PHILLIPS": "20147",
    "POTTAWATOMIE": "20149",
    "PRATT": "20151",
    "RAWLINS": "20153",
    "RENO": "20155",
    "REPUBLIC": "20157",
    "RICE": "20159",
    "RILEY": "20161",
    "ROOKS": "20163",
    "RUSH": "20165",
    "RUSSELL": "20167",
    "SALINE": "20169",
    "SCOTT": "20171",
    "SEDGWICK": "20173",
    "SEWARD": "20175",
    "SHAWNEE": "20177",
    "SHERIDAN": "20179",
    "SHERMAN": "20181",
    "SMITH": "20183",
    "STAFFORD": "20185",
    "STANTON": "20187",
    "STEVENS": "20189",
    "SUMNER": "20191",
    "THOMAS": "20193",
    "TREGO": "20195",
    "WABAUNSEE": "20197",
    "WALLACE": "20199",
    "WASHINGTON": "20201",
    "WICHITA": "20203",
    "WILSON": "20205",
    "WOODSON": "20207",
    "WYANDOTTE": "20209",
}

_PARTY_PREFIX_RE = re.compile(r"^(DEM|REP|LIB|IND|UNA|GRN|CON)\s+(.+)$")
_PARTY_NAME_MAP: dict[str, str] = {
    "DEM": "Democratic",
    "REP": "Republican",
    "LIB": "Libertarian",
    "IND": "Independent",
    "UNA": "Unaffiliated",
    "GRN": "Green",
    "CON": "Constitution",
}
_XLSX_LINK_RE = re.compile(r'href=["\']([^"\']+\.xlsx?)["\']', re.IGNORECASE)
_DATE_PREFIX_RE = re.compile(r"(20\d{2}-\d{2}-\d{2})")
_YEAR_RE = re.compile(r"(20\d{2})")

KS_PRECINCT_RESULTS_SCHEMA = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("source_tab", pa.string()),
        ("precinct_code", pa.string()),
        ("precinct_name", pa.string()),
        ("vtd", pa.string()),
        ("race", pa.string()),
        ("candidate_name", pa.string()),
        ("party", pa.string()),
        ("votes", pa.int64()),
        ("votes_redacted", pa.bool_()),
        ("source_file", pa.string()),
    ]
)

KS_INACTIVE_PCT_SCHEMA = pa.schema(
    [
        ("Year", pa.int64()),
        ("report_date", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("all_registered_voters", pa.int64()),
        ("inactive_voters", pa.int64()),
        ("inactive_pct", pa.float64()),
        ("source_file", pa.string()),
    ]
)

KS_GIS_DISTRICTS_SCHEMA = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("fid", pa.int64()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("vtd_2022_long", pa.string()),
        ("vtd_2022_short", pa.string()),
        ("vtd_2022_name", pa.string()),
        ("house_district", pa.int64()),
        ("senate_district", pa.int64()),
        ("congress_district", pa.int64()),
        ("population", pa.int64()),
        ("over_18_pop", pa.int64()),
    ]
)

_KS_COUNTY_REL = (
    RelationshipSpec(
        from_columns=("county_fips_2022",),
        to_dataset="dim_county_2022",
        to_columns=("county_fips_2022",),
        relationship_type="foreignKey",
        cardinality="many_to_one",
        description="Kansas 105-county foreign key to dim_county_2022 (20001-20209).",
    ),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "ks_precinct_results": build_state_admin_spec(
        dataset_id="state_admin_ks_precinct_results",
        table_name="ks_precinct_results",
        tier=TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=(
            "Year",
            "county_fips_2022",
            "source_tab",
            "precinct_name",
            "race",
            "candidate_name",
            "source_file",
        ),
        relationships=_KS_COUNTY_REL,
        caveats=(
            "Combines Sheet 0 (101 counties) AND wide tabs JOHNSON/SEDGWICK/SHAWNEE/WYANDOTTE "
            "(all 105 KS counties, 20001-20209).",
            "Suppressed 'REDACTED' cells yield votes=null and votes_redacted=True.",
            "COUNTY TOTALS / ZZZ footer rows on wide county tabs are excluded.",
        ),
        description=(
            "Kansas SOS precinct-level election results uniting Sheet 0 and the 4 wide metro "
            "county tabs across all 105 Kansas counties."
        ),
    ),
    "ks_county_inactive_pct": build_state_admin_spec(
        dataset_id="state_admin_ks_county_inactive_pct",
        table_name="ks_county_inactive_pct",
        tier=TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("report_date", "county_fips_2022", "source_file"),
        relationships=_KS_COUNTY_REL,
        caveats=(
            "Covers 16 frozen KS SOS inactive-voter XLSXs (2021-11 through 2024-06).",
            "Strips blank col-0 header, blank spacer row 1, and bottom statewide total row.",
        ),
        description="Kansas county active/inactive voter registration counts and inactive share.",
    ),
    "ks_gis_voting_districts": build_state_admin_spec(
        dataset_id="state_admin_ks_gis_voting_districts",
        table_name="ks_gis_voting_districts",
        tier=TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("State_Abbr", "fid"),
        relationships=_KS_COUNTY_REL,
        caveats=("Kansas DASC Voting_Districts FeatureServer/0 (4,749 districts).",),
        description="Kansas DASC statewide voting districts crosswalk (105 counties).",
    ),
}


@dataclass(frozen=True)
class KsDirectBuildResult:
    """Outputs and provenance receipts produced by `build_ks_direct`."""

    paths: CompanionPaths
    results_parquet: Path
    results_receipt: Path
    results_odcs: Path
    inactive_parquet: Path | None
    inactive_receipt: Path | None
    inactive_odcs: Path | None
    gis_parquet: Path | None
    gis_receipt: Path | None
    gis_odcs: Path | None
    row_counts: dict[str, int]
    unique_counties: int
    redacted_cell_count: int


def map_ks_county_to_fips(
    name: str | None,
    *,
    eavs_lookup: Mapping[tuple[str, str], str] | None = None,
) -> str | None:
    """Map a Kansas county name to 5-digit FIPS (all 105 counties 20001..20209)."""
    norm = normalize_county_name(name, state_abbr="KS")
    if not norm:
        return None
    if eavs_lookup and ("KS", norm) in eavs_lookup:
        return eavs_lookup[("KS", norm)]
    return KS_COUNTY_TO_FIPS.get(norm)


def discover_ks_xlsx_links(html: str, *, base_url: str) -> list[str]:
    """Discover all `.xlsx`/`.xls` links on a Kansas SOS results or statistics HTML page."""
    seen: set[str] = set()
    urls: list[str] = []
    for href in _XLSX_LINK_RE.findall(html):
        full = parse.urljoin(base_url, href.strip())
        if full not in seen:
            seen.add(full)
            urls.append(full)
    return urls


def _split_wide_candidate_party(label: str) -> tuple[str, str | None]:
    txt = " ".join(label.split())
    m = _PARTY_PREFIX_RE.match(txt)
    if m:
        return m.group(2).strip(), _PARTY_NAME_MAP.get(m.group(1), m.group(1))
    return txt, None


def _normalize_ks_vote_series(series: pd.Series) -> pd.Series:
    """Normalize statutory KS redaction notes (e.g. 'redacted per KSA ...') to 'REDACTED'."""
    out: list[Any] = []
    for raw in series.tolist():
        if raw is None or pd.isna(raw):
            out.append(raw)
            continue
        txt = str(raw).strip()
        if txt.lower().startswith(("redacted", "suppressed", "confidential")):
            out.append("REDACTED")
        else:
            out.append(raw)
    return pd.Series(out, index=series.index)


def _parse_ks_sheet0_long(
    raw: pd.DataFrame,
    *,
    sheet_name: str,
    year: int,
    source_file: str,
    eavs_lookup: Mapping[tuple[str, str], str] | None,
) -> pd.DataFrame:
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), KS_PRECINCT_RESULTS_SCHEMA)
    raw.columns = [str(c).strip() for c in raw.columns]
    lut = {c.lower(): c for c in raw.columns}
    if "county" not in lut or "votes" not in lut:
        return apply_arrow_schema(pd.DataFrame(), KS_PRECINCT_RESULTS_SCHEMA)

    counties = clean_opt_str(raw[lut["county"]])
    keep = counties.notna() & ~counties.str.lower().str.startswith(("total", "county total"))
    work = raw.loc[keep].copy().reset_index(drop=True)
    if work.empty:
        return apply_arrow_schema(pd.DataFrame(), KS_PRECINCT_RESULTS_SCHEMA)

    votes_s, red_s = parse_int_or_redacted(_normalize_ks_vote_series(work[lut["votes"]]))

    def _s(key: str) -> pd.Series:
        col = lut.get(key)
        if col is None:
            return pd.Series(
                [pd.NA] * len(work), index=work.index, dtype=pd.ArrowDtype(pa.string())
            )
        return clean_opt_str(work[col])

    clean_counties = clean_opt_str(work[lut["county"]])
    fips_vals = [
        map_ks_county_to_fips(v if pd.notna(v) else None, eavs_lookup=eavs_lookup)
        for v in clean_counties.tolist()
    ]
    out = pd.DataFrame(
        {
            "Year": [int(year)] * len(work),
            "State_Abbr": ["KS"] * len(work),
            "county_fips_2022": fips_vals,
            "county_name": clean_counties,
            "source_tab": [sheet_name] * len(work),
            "precinct_code": [pd.NA] * len(work),
            "precinct_name": _s("precinct"),
            "vtd": _s("vtd"),
            "race": _s("race"),
            "candidate_name": _s("candidate"),
            "party": _s("party"),
            "votes": votes_s,
            "votes_redacted": red_s,
            "source_file": [source_file] * len(work),
        }
    )
    return apply_arrow_schema(out, KS_PRECINCT_RESULTS_SCHEMA).reset_index(drop=True)


def _parse_ks_wide_county_tab(
    raw: pd.DataFrame,
    *,
    sheet_name: str,
    year: int,
    source_file: str,
    eavs_lookup: Mapping[tuple[str, str], str] | None,
) -> pd.DataFrame:
    """Parse a wide KS county tab (JOHNSON/SEDGWICK/SHAWNEE/WYANDOTTE) with 2-row header."""
    if raw.shape[0] < 3 or raw.shape[1] < 3:
        return apply_arrow_schema(pd.DataFrame(), KS_PRECINCT_RESULTS_SCHEMA)

    county_title = sheet_name.strip().title()
    fips = map_ks_county_to_fips(sheet_name, eavs_lookup=eavs_lookup)

    # Row 0: PRECINCT CODE, PRECINCT NAME, <Race>... ; Row 1: NaN, NaN, <Candidate>...
    row0 = raw.iloc[0].tolist()
    row1 = raw.iloc[1].tolist()

    # Forward-fill contest titles across row 0 in case of merged cells
    races: list[str] = []
    last_race = ""
    for val in row0:
        s = str(val).strip() if pd.notna(val) and str(val).strip() else ""
        if s:
            last_race = s
        races.append(last_race)

    cand_cols: list[tuple[int, str, str, str | None]] = []
    for c_idx in range(2, raw.shape[1]):
        cand_raw = row1[c_idx]
        if pd.isna(cand_raw) or not str(cand_raw).strip():
            continue
        cand_name, party = _split_wide_candidate_party(str(cand_raw))
        race_name = races[c_idx] or ""
        cand_cols.append((c_idx, race_name, cand_name, party))

    if not cand_cols:
        return apply_arrow_schema(pd.DataFrame(), KS_PRECINCT_RESULTS_SCHEMA)

    body = raw.iloc[2:].copy().reset_index(drop=True)
    # Exclude ZZZ / COUNTY TOTALS footer rows and empty rows
    keep_indices: list[int] = []
    p_codes: list[str | None] = []
    p_names: list[str | None] = []
    for idx in range(len(body)):
        c0 = body.iat[idx, 0]
        c1 = body.iat[idx, 1]
        c0_s = str(c0).strip() if pd.notna(c0) and str(c0).strip() else None
        c1_s = str(c1).strip() if pd.notna(c1) and str(c1).strip() else None
        if c0_s is None and c1_s is None:
            continue
        if (c0_s and c0_s.upper() == "ZZZ") or (
            c1_s and c1_s.upper() in {"COUNTY TOTALS", "TOTAL", "TOTALS"}
        ):
            continue
        keep_indices.append(idx)
        p_codes.append(c0_s)
        p_names.append(c1_s)

    if not keep_indices:
        return apply_arrow_schema(pd.DataFrame(), KS_PRECINCT_RESULTS_SCHEMA)

    filtered = body.iloc[keep_indices].reset_index(drop=True)
    long_frames: list[pd.DataFrame] = []
    n_rows = len(filtered)
    for c_idx, race_name, cand_name, party in cand_cols:
        votes_s, red_s = parse_int_or_redacted(_normalize_ks_vote_series(filtered.iloc[:, c_idx]))
        long_frames.append(
            pd.DataFrame(
                {
                    "Year": [int(year)] * n_rows,
                    "State_Abbr": ["KS"] * n_rows,
                    "county_fips_2022": [fips] * n_rows,
                    "county_name": [county_title] * n_rows,
                    "source_tab": [sheet_name.strip()] * n_rows,
                    "precinct_code": p_codes,
                    "precinct_name": p_names,
                    "vtd": [pd.NA] * n_rows,
                    "race": [race_name] * n_rows,
                    "candidate_name": [cand_name] * n_rows,
                    "party": [party] * n_rows,
                    "votes": votes_s,
                    "votes_redacted": red_s,
                    "source_file": [source_file] * n_rows,
                }
            )
        )
    return apply_arrow_schema(
        pd.concat(long_frames, ignore_index=True), KS_PRECINCT_RESULTS_SCHEMA
    ).reset_index(drop=True)


def parse_ks_precinct_xlsx(
    xlsx_path: Path,
    *,
    year: int | None = None,
    eavs_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Parse ALL tabs (Sheet 0 + wide county tabs) of a KS precinct workbook via `calamine`."""
    path = Path(xlsx_path)
    eff_year = year
    if eff_year is None:
        m = _YEAR_RE.search(path.name)
        eff_year = int(m.group(1)) if m else 2026

    sheets = list_excel_sheets_calamine(path)
    frames: list[pd.DataFrame] = []
    for idx, sh in enumerate(sheets):
        sh_up = sh.strip().upper()
        if idx == 0 and sh_up not in KS_WIDE_COUNTY_TABS:
            df0 = read_excel_calamine(path, sheet_name=sh, header=0, dtype=str)
            parsed = _parse_ks_sheet0_long(
                df0,
                sheet_name=sh,
                year=eff_year,
                source_file=path.name,
                eavs_lookup=eavs_lookup,
            )
            if not parsed.empty:
                frames.append(parsed)
        elif sh_up in KS_WIDE_COUNTY_TABS or map_ks_county_to_fips(sh, eavs_lookup=eavs_lookup):
            df_w = read_excel_calamine(path, sheet_name=sh, header=None, dtype=str)
            parsed = _parse_ks_wide_county_tab(
                df_w,
                sheet_name=sh,
                year=eff_year,
                source_file=path.name,
                eavs_lookup=eavs_lookup,
            )
            if not parsed.empty:
                frames.append(parsed)

    if not frames:
        return apply_arrow_schema(pd.DataFrame(), KS_PRECINCT_RESULTS_SCHEMA)
    return apply_arrow_schema(
        pd.concat(frames, ignore_index=True), KS_PRECINCT_RESULTS_SCHEMA
    ).reset_index(drop=True)


def parse_ks_inactive_pct_xlsx(
    xlsx_path: Path,
    *,
    eavs_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Parse a KS SOS `Percentage-of-Inactive-Voters-by-County.xlsx` via `calamine`."""
    path = Path(xlsx_path)
    m_dt = _DATE_PREFIX_RE.search(path.name)
    report_date = m_dt.group(1) if m_dt else None
    m_yr = _YEAR_RE.search(path.name)
    yr = int(m_yr.group(1)) if m_yr else None

    raw = read_excel_calamine(path, sheet_name=0, header=None)
    if raw.empty or raw.shape[1] < 4:
        return apply_arrow_schema(pd.DataFrame(), KS_INACTIVE_PCT_SCHEMA)

    records: list[dict[str, Any]] = []
    for idx in range(1, len(raw)):
        c0 = raw.iat[idx, 0]
        if pd.isna(c0) or not str(c0).strip():
            continue  # skips blank row 1 and blank-col-0 statewide total row at bottom
        cname = str(c0).strip()
        if cname.lower().startswith(("total", "state total", "county")):
            continue
        fips = map_ks_county_to_fips(cname, eavs_lookup=eavs_lookup)
        if fips is None:
            continue
        reg_val = pd.to_numeric(raw.iat[idx, 1], errors="coerce")
        inact_val = pd.to_numeric(raw.iat[idx, 2], errors="coerce")
        pct_val = pd.to_numeric(raw.iat[idx, 3], errors="coerce")
        records.append(
            {
                "Year": yr,
                "report_date": report_date,
                "State_Abbr": "KS",
                "county_fips_2022": fips,
                "county_name": cname,
                "all_registered_voters": int(round(reg_val)) if pd.notna(reg_val) else None,
                "inactive_voters": int(round(inact_val)) if pd.notna(inact_val) else None,
                "inactive_pct": float(pct_val) if pd.notna(pct_val) else None,
                "source_file": path.name,
            }
        )
    return apply_arrow_schema(pd.DataFrame(records), KS_INACTIVE_PCT_SCHEMA).reset_index(drop=True)


def parse_ks_gis_features(features: Sequence[Mapping[str, Any]]) -> pd.DataFrame:
    """Normalize KS DASC Voting_Districts FeatureServer/0 features."""
    rows: list[dict[str, Any]] = []
    for feat in features:
        attrs = feat.get("attributes") if isinstance(feat, Mapping) else None
        if not isinstance(attrs, Mapping):
            continue
        co_code = attrs.get("CO_CODE")
        fips5 = (
            str(co_code).strip().zfill(5) if co_code is not None and str(co_code).strip() else None
        )
        rows.append(
            {
                "State_Abbr": "KS",
                "fid": attrs.get("FID"),
                "county_fips_2022": fips5,
                "county_name": str(attrs["CO_NAME"]).strip() if attrs.get("CO_NAME") else None,
                "vtd_2022_long": (
                    str(attrs["VTD_2022_L"]).strip() if attrs.get("VTD_2022_L") else None
                ),
                "vtd_2022_short": (
                    str(attrs["VTD_2022_S"]).strip() if attrs.get("VTD_2022_S") else None
                ),
                "vtd_2022_name": (
                    str(attrs["VTD_2022_N"]).strip() if attrs.get("VTD_2022_N") else None
                ),
                "house_district": attrs.get("HSE"),
                "senate_district": attrs.get("SEN"),
                "congress_district": attrs.get("CONG"),
                "population": attrs.get("POPULATION"),
                "over_18_pop": attrs.get("OVER_18_PO"),
            }
        )
    return apply_arrow_schema(pd.DataFrame(rows), KS_GIS_DISTRICTS_SCHEMA).reset_index(drop=True)


def build_ks_direct(
    data_dir: Path | None = None,
    *,
    result_urls: Sequence[str] = (KS_DEFAULT_2026G_USSEN_URL,),
    inactive_urls: Sequence[str] = (KS_DEFAULT_INACTIVE_URL,),
    gis_url: str = KS_DASC_GIS_URL,
    include_inactive: bool = True,
    include_gis: bool = False,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> KsDirectBuildResult:
    """Fetch, parse, and write KS 105-county precinct results, inactive %, and optional GIS."""
    paths = paths_for(data_dir, tier=TIER, subdir=SUBDIR)
    eff_transport = blocked_network_transport() if offline else transport
    eavs_lookup = load_eavs_county_lookup(data_dir)

    res_frames: list[pd.DataFrame] = []
    res_shas: dict[str, str] = {}
    for url in result_urls:
        fname = Path(parse.urlparse(url).path).name or "ks_results.xlsx"
        xlsx_path, sha = fetch_with_content_guard(
            url,
            paths.raw_dir / fname,
            tier=TIER,
            expected_kind="xlsx",
            transport=eff_transport,
            offline=offline,
            label=f"KS results XLSX {fname}",
        )
        res_shas[fname] = sha
        res_frames.append(parse_ks_precinct_xlsx(xlsx_path, eavs_lookup=eavs_lookup))

    res_all = (
        apply_arrow_schema(pd.concat(res_frames, ignore_index=True), KS_PRECINCT_RESULTS_SCHEMA)
        if res_frames
        else apply_arrow_schema(pd.DataFrame(), KS_PRECINCT_RESULTS_SCHEMA)
    )
    n_counties = int(res_all["county_fips_2022"].nunique()) if not res_all.empty else 0
    n_redacted = int(res_all["votes_redacted"].fillna(False).sum()) if not res_all.empty else 0

    res_pq, res_rec = write_parquet_with_receipt(
        res_all,
        paths.external_dir / "ks_precinct_results.parquet",
        source_urls=list(result_urls),
        entity_grain=ENTITY_GRAIN,
        tier=TIER,
        raw_sha256=res_shas,
        extra_meta={"unique_counties": n_counties, "redacted_cell_count": n_redacted},
    )
    res_odcs = write_odcs_contract(
        build_odcs_contract_from_parquet(res_pq, DATASET_SPECS["ks_precinct_results"]),
        res_pq.with_suffix(".odcs.json"),
    )
    row_counts: dict[str, int] = {"ks_precinct_results": len(res_all)}

    inact_pq = inact_rec = inact_odcs = None
    if include_inactive and inactive_urls:
        inact_frames: list[pd.DataFrame] = []
        inact_shas: dict[str, str] = {}
        for url in inactive_urls:
            fname = Path(parse.urlparse(url).path).name or "ks_inactive.xlsx"
            xlsx_path, sha = fetch_with_content_guard(
                url,
                paths.raw_dir / fname,
                tier=TIER,
                expected_kind="xlsx",
                transport=eff_transport,
                offline=offline,
                label=f"KS inactive % XLSX {fname}",
            )
            inact_shas[fname] = sha
            inact_frames.append(parse_ks_inactive_pct_xlsx(xlsx_path, eavs_lookup=eavs_lookup))
        inact_all = apply_arrow_schema(
            pd.concat(inact_frames, ignore_index=True), KS_INACTIVE_PCT_SCHEMA
        )
        inact_pq, inact_rec = write_parquet_with_receipt(
            inact_all,
            paths.external_dir / "ks_county_inactive_pct.parquet",
            source_urls=list(inactive_urls),
            entity_grain=ENTITY_GRAIN,
            tier=TIER,
            raw_sha256=inact_shas,
        )
        inact_odcs = write_odcs_contract(
            build_odcs_contract_from_parquet(inact_pq, DATASET_SPECS["ks_county_inactive_pct"]),
            inact_pq.with_suffix(".odcs.json"),
        )
        row_counts["ks_county_inactive_pct"] = len(inact_all)

    gis_pq = gis_rec = gis_odcs = None
    if include_gis:
        gis_cache = paths.raw_dir / "ks_gis_voting_districts.json"
        if gis_cache.is_file() and gis_cache.stat().st_size > 0:
            features = json.loads(gis_cache.read_text(encoding="utf-8"))
        elif offline:
            raise FileNotFoundError(
                f"Offline mode (--skip-downloads): missing cached KS GIS file {gis_cache}."
            )
        else:
            features = fetch_arcgis_paginated(
                gis_url,
                transport=eff_transport,
                out_fields="*",
                page_size=1_000,
            )
            write_text_atomic(json.dumps(features, indent=2) + "\n", gis_cache)
        gis_df = parse_ks_gis_features(features)
        gis_pq, gis_rec = write_parquet_with_receipt(
            gis_df,
            paths.external_dir / "ks_gis_voting_districts.parquet",
            source_urls=[gis_url],
            entity_grain=ENTITY_GRAIN,
            tier=TIER,
            raw_sha256={gis_cache.name: file_sha256(gis_cache)},
        )
        gis_odcs = write_odcs_contract(
            build_odcs_contract_from_parquet(gis_pq, DATASET_SPECS["ks_gis_voting_districts"]),
            gis_pq.with_suffix(".odcs.json"),
        )
        row_counts["ks_gis_voting_districts"] = len(gis_df)

    logger.success(
        f"Built KS direct state_admin artifacts: {row_counts} "
        f"(counties={n_counties}, redacted={n_redacted})"
    )
    return KsDirectBuildResult(
        paths=paths,
        results_parquet=res_pq,
        results_receipt=res_rec,
        results_odcs=res_odcs,
        inactive_parquet=inact_pq,
        inactive_receipt=inact_rec,
        inactive_odcs=inact_odcs,
        gis_parquet=gis_pq,
        gis_receipt=gis_rec,
        gis_odcs=gis_odcs,
        row_counts=row_counts,
        unique_counties=n_counties,
        redacted_cell_count=n_redacted,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Ingest KS split-tab results & inactive % XLSXs.")
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument("--skip-downloads", action="store_true", help="Fail-closed offline mode.")
    parser.add_argument("--include-gis", action="store_true", help="Fetch KS DASC GIS districts.")
    args = parser.parse_args(argv)
    build_ks_direct(args.data_dir, include_gis=args.include_gis, offline=args.skip_downloads)


if __name__ == "__main__":
    main()


__all__ = [
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "KS_COUNTY_TO_FIPS",
    "KS_DASC_GIS_URL",
    "KS_DEFAULT_2026G_USSEN_URL",
    "KS_DEFAULT_INACTIVE_URL",
    "KS_GIS_DISTRICTS_SCHEMA",
    "KS_INACTIVE_PCT_SCHEMA",
    "KS_PRECINCT_RESULTS_SCHEMA",
    "KS_RESULTS_INDEX_URL",
    "KS_STATS_INDEX_URL",
    "KS_WIDE_COUNTY_TABS",
    "SUBDIR",
    "TIER",
    "KsDirectBuildResult",
    "build_ks_direct",
    "discover_ks_xlsx_links",
    "main",
    "map_ks_county_to_fips",
    "parse_ks_gis_features",
    "parse_ks_inactive_pct_xlsx",
    "parse_ks_precinct_xlsx",
]
