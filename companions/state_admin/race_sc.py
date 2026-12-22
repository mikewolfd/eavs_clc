"""Tier A zero-key connector for South Carolina mandatory self-reported race absentee/VR/EV data.

Covers the South Carolina State Election Commission voter-participation hub (33 files, 2006-2026)
across all 46 SC counties (``45001..45091``):
1. Absentee Statistics by Mandatory Self-Reported Race ``.xlsx`` (9 sheets parsed via
   ``python-calamine`` with SSRS merged-cell forward-fill and stripped whitespace headers).
2. Monthly Voter Registration Totals (Race x County x Gender x Age ``.xlsx`` via ``calamine``;
   prefers ``.xlsx`` over legacy SSRS ``.csv`` with ``Textbox*`` columns, while tolerating both).
3. Early Voting totals ``.csv`` (UTF-8 BOM safe, strips whitespace headers and drops trailing empty
   comma columns) plus historical Absentee/EV ZIP archive parsing
   (``2024-Historical-Absentee-EV-Reports-1.zip``).
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from html.parser import HTMLParser
from pathlib import Path
import re
import tempfile
from typing import Any
from urllib import parse
import zipfile

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa

from companions.common import (
    CompanionPaths,
    ConnectorTier,
    EntityGrain,
    fetch_with_content_guard,
    paths_for,
    receipt_path_for,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import (
    DatasetSpec,
    RelationshipSpec,
    assert_odcs_arrow_parity,
    build_odcs_contract_from_parquet,
    write_odcs_contract,
)
from companions.state_admin._helpers import (
    build_state_admin_spec,
    detect_text_encoding,
    forward_fill_ssrs_headers,
    list_excel_sheets_calamine,
    load_eavs_county_lookup,
    normalize_county_name,
    parse_int_or_redacted,
    read_excel_calamine,
)
from eavs.io import apply_arrow_schema, file_sha256

CONNECTOR_NAME: str = "state_admin_race_sc"
CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "state_admin/race_sc"

SC_VOTER_PARTICIPATION_INDEX_URL: str = (
    "https://scvotes.gov/elections-statistics/voter-participation/"
)
SC_2026G_ABSENTEE_RACE_URL: str = (
    "https://scvotes.gov/wp-content/uploads/2026/11/"
    "2026-11-4-Absentee-Statistics-by-Race-for-Election.xlsx"
)
SC_VR_TOTALS_RACE_URL: str = (
    "https://scvotes.gov/wp-content/uploads/2026/12/VR-Totals-Race-County-Gender-Age-2026-12-1.xlsx"
)
SC_EV_TOTALS_2026_URL: str = "https://scvotes.gov/wp-content/uploads/2026/11/EV-Totals-10-31-26.csv"
SC_HISTORICAL_ABSENTEE_EV_2024_ZIP_URL: str = (
    "https://scvotes.gov/wp-content/uploads/2025/06/2024-Historical-Absentee-EV-Reports-1.zip"
)

SC_ABSENTEE_PARQUET: str = "sc_absentee_race.parquet"
SC_VR_PARQUET: str = "sc_vr_race_demographics.parquet"
SC_EV_PARQUET: str = "sc_early_voting_totals.parquet"

# Authoritative Census 2022 5-digit FIPS for all 46 South Carolina counties (45001..45091).
SC_COUNTY_NAME_TO_FIPS: dict[str, str] = {
    "ABBEVILLE": "45001",
    "AIKEN": "45003",
    "ALLENDALE": "45005",
    "ANDERSON": "45007",
    "BAMBERG": "45009",
    "BARNWELL": "45011",
    "BEAUFORT": "45013",
    "BERKELEY": "45015",
    "CALHOUN": "45017",
    "CHARLESTON": "45019",
    "CHEROKEE": "45021",
    "CHESTER": "45023",
    "CHESTERFIELD": "45025",
    "CLARENDON": "45027",
    "COLLETON": "45029",
    "DARLINGTON": "45031",
    "DILLON": "45033",
    "DORCHESTER": "45035",
    "EDGEFIELD": "45037",
    "FAIRFIELD": "45039",
    "FLORENCE": "45041",
    "GEORGETOWN": "45043",
    "GREENVILLE": "45045",
    "GREENWOOD": "45047",
    "HAMPTON": "45049",
    "HORRY": "45051",
    "JASPER": "45053",
    "KERSHAW": "45055",
    "LANCASTER": "45057",
    "LAURENS": "45059",
    "LEE": "45061",
    "LEXINGTON": "45063",
    "MCCORMICK": "45065",
    "MARION": "45067",
    "MARLBORO": "45069",
    "NEWBERRY": "45071",
    "OCONEE": "45073",
    "ORANGEBURG": "45075",
    "PICKENS": "45077",
    "RICHLAND": "45079",
    "SALUDA": "45081",
    "SPARTANBURG": "45083",
    "SUMTER": "45085",
    "UNION": "45087",
    "WILLIAMSBURG": "45089",
    "YORK": "45091",
}

_SC_COUNTY_ALIASES: dict[str, str] = {
    "MC CORMICK": "45065",
}

_SC_SUMMARY_TOKENS: frozenset[str] = frozenset(
    {
        "TOTAL",
        "TOTALS",
        "STATE TOTAL",
        "STATE TOTALS",
        "STATEWIDE",
        "STATEWIDE TOTAL",
        "GRAND TOTAL",
        "SOUTH CAROLINA",
        "COUNTY",
    }
)

_GEO_REL = (
    RelationshipSpec(
        from_columns=("county_fips_2022",),
        to_dataset="dim_county_2022",
        to_columns=("county_fips_2022",),
        relationship_type="foreignKey",
        cardinality="many_to_one",
        description="Bitemporal county bridge to EAVS jurisdictions (46 South Carolina counties).",
    ),
)

SC_ABSENTEE_RACE_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("election_label", pa.string()),
        ("sheet_name", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("race_group", pa.string()),
        ("ballots_issued", pa.int64()),
        ("ballots_returned", pa.int64()),
        ("ballots_counted", pa.int64()),
        ("ballots_rejected", pa.int64()),
        ("source_file", pa.string()),
    ]
)

SC_VR_RACE_DEMOGRAPHICS_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("snapshot_date", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("race_group", pa.string()),
        ("gender", pa.string()),
        ("age_group", pa.string()),
        ("registered_voters", pa.int64()),
        ("source_file", pa.string()),
    ]
)

SC_EARLY_VOTING_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("report_date", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("early_votes_total", pa.int64()),
        ("source_file", pa.string()),
    ]
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "sc_absentee_race": build_state_admin_spec(
        dataset_id="state_admin_sc_absentee_race",
        table_name="sc_absentee_race",
        tier=CONNECTOR_TIER,
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "election_label", "sheet_name", "county_fips_2022", "race_group"),
        relationships=_GEO_REL,
        caveats=(
            "SC SSRS multi-sheet Excel workbooks require merged-cell forward-fill and header "
            "whitespace stripping; statewide Total rows are excluded.",
        ),
        description=(
            "South Carolina SEC absentee ballot statistics by mandatory self-reported race across "
            "46 counties."
        ),
    ),
    "sc_vr_race_demographics": build_state_admin_spec(
        dataset_id="state_admin_sc_vr_race_demographics",
        table_name="sc_vr_race_demographics",
        tier=CONNECTOR_TIER,
        entity_grain=ENTITY_GRAIN,
        primary_key=("snapshot_date", "county_fips_2022", "race_group", "gender", "age_group"),
        relationships=_GEO_REL,
        caveats=(
            "Prefers XLSX over SSRS CSV exports with Textbox* columns; strips whitespace headers "
            "and excludes Total summary rows.",
        ),
        description=(
            "South Carolina SEC monthly registered voter counts by county, mandatory race, "
            "gender, and age group."
        ),
    ),
    "sc_early_voting_totals": build_state_admin_spec(
        dataset_id="state_admin_sc_early_voting_totals",
        table_name="sc_early_voting_totals",
        tier=CONNECTOR_TIER,
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "report_date", "county_fips_2022", "source_file"),
        relationships=_GEO_REL,
        caveats=(
            "EV CSV feeds include trailing empty comma columns and UTF-8 BOMs; trailing empty "
            "columns and statewide totals are dropped.",
        ),
        description=("South Carolina SEC county-level early voting participation totals."),
    ),
}


@dataclass(frozen=True)
class ScRaceBuildResult:
    """Outputs and diagnostics from :func:`run_race_sc`."""

    paths: CompanionPaths
    absentee_parquet: Path | None
    absentee_receipt: Path | None
    vr_parquet: Path | None
    vr_receipt: Path | None
    ev_parquet: Path | None
    ev_receipt: Path | None
    absentee_row_count: int
    vr_row_count: int
    ev_row_count: int


class _HrefCollector(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.hrefs: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag.lower() != "a":
            return
        for k, v in attrs:
            if k.lower() == "href" and v:
                self.hrefs.append(v.strip())


def discover_sc_voter_participation_links(
    html: str,
    *,
    base_url: str = SC_VOTER_PARTICIPATION_INDEX_URL,
) -> list[str]:
    """Extract XLSX, CSV, and ZIP file links from SC SEC voter-participation index HTML."""
    parser = _HrefCollector()
    parser.feed(html)
    out: list[str] = []
    seen: set[str] = set()
    for href in parser.hrefs:
        full = parse.urljoin(base_url, href)
        if full in seen:
            continue
        if full.lower().endswith((".xlsx", ".xls", ".csv", ".zip")):
            out.append(full)
            seen.add(full)
    return sorted(out)


def _cell_text(val: object) -> str:
    if val is None or pd.isna(val):
        return ""
    return re.sub(r"\s+", " ", str(val)).strip()


def resolve_sc_county_fips(
    raw_name: str | None,
    *,
    extra_lookup: Mapping[tuple[str, str], str] | None = None,
) -> tuple[str | None, str]:
    """Resolve an SC county name (including ``'01-ABBEVILLE'``) to FIPS ``45001..45091``."""
    cleaned = _cell_text(raw_name)
    cleaned = re.sub(r"^\d{1,2}\s*[-–]\s*", "", cleaned)
    norm = normalize_county_name(cleaned, state_abbr="SC")
    if not norm or norm in _SC_SUMMARY_TOKENS or norm.startswith("TOTAL"):
        return None, norm
    if norm in SC_COUNTY_NAME_TO_FIPS:
        return SC_COUNTY_NAME_TO_FIPS[norm], norm
    if norm in _SC_COUNTY_ALIASES:
        fips = _SC_COUNTY_ALIASES[norm]
        canon = next(k for k, v in SC_COUNTY_NAME_TO_FIPS.items() if v == fips)
        return fips, canon
    compact = norm.replace(" ", "")
    for key, fips in SC_COUNTY_NAME_TO_FIPS.items():
        if key.replace(" ", "") == compact:
            return fips, key
    if extra_lookup and ("SC", norm) in extra_lookup:
        return extra_lookup[("SC", norm)], norm
    return None, norm


def normalize_sc_race(label: str | None) -> str:
    """Normalize South Carolina mandatory self-reported race categories."""
    text = re.sub(r"[^A-Z0-9]+", " ", _cell_text(label).upper()).strip()
    if not text:
        return "unknown"
    if "NON WHITE" in text or "NONWHITE" in text:
        return "non_white"
    if "WHITE" in text or text == "W":
        return "white"
    if "BLACK" in text or "AFRICAN" in text or text == "B":
        return "black"
    if "HISP" in text or text == "H":
        return "hispanic"
    if "ASIAN" in text or text == "A":
        return "asian"
    if "NATIVE" in text or "INDIAN" in text or "AIAN" in text or text == "N":
        return "aian"
    if "MIXED" in text or "MULTI" in text or text == "M":
        return "multiracial"
    if "OTHER" in text or text == "O":
        return "other"
    if "UNKNOWN" in text or "UNSPEC" in text or text == "U":
        return "unknown"
    if "TOTAL" in text or text == "ALL":
        return "all"
    return text.lower().replace(" ", "_")


def _parse_int_opt(val: object) -> int | None:
    txt = _cell_text(val)
    if not txt:
        return None
    vals, _ = parse_int_or_redacted(pd.Series([txt]))
    return None if pd.isna(vals.iloc[0]) else int(vals.iloc[0])


def _infer_year_and_date(filename: str, default_year: int = 2026) -> tuple[int, str]:
    m_iso = re.search(r"(20\d{2})[-_](\d{1,2})[-_](\d{1,2})", filename)
    if m_iso:
        y, mo, d = int(m_iso.group(1)), int(m_iso.group(2)), int(m_iso.group(3))
        return y, f"{y:04d}-{mo:02d}-{d:02d}"
    m_mdy = re.search(r"(\d{1,2})[-_](\d{1,2})[-_](\d{2})(?:\D|$)", filename)
    if m_mdy:
        mo, d, y2 = int(m_mdy.group(1)), int(m_mdy.group(2)), int(m_mdy.group(3))
        y = 2000 + y2
        return y, f"{y:04d}-{mo:02d}-{d:02d}"
    m_yr = re.search(r"(20\d{2})", filename)
    y = int(m_yr.group(1)) if m_yr else default_year
    return y, f"{y:04d}-01-01"


def parse_sc_absentee_race_xlsx(
    path: Path,
    *,
    year: int | None = None,
    election_label: str = "2026G",
    extra_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Parse SC multi-sheet SSRS absentee-by-race XLSX via calamine with SSRS forward-fill."""
    src = Path(path)
    inferred_yr, _ = _infer_year_and_date(src.name)
    eff_year = year if year is not None else inferred_yr
    records: list[dict[str, Any]] = []

    for sheet in list_excel_sheets_calamine(src):
        grid = read_excel_calamine(src, sheet_name=sheet, header=None, dtype=object)
        if grid.empty:
            continue

        # Detect sheet-level Race banner in SC's 9-sheet SSRS workbooks (e.g. 'Race Black/AA')
        sheet_race: str | None = None
        for r_idx in range(min(len(grid), 12)):
            for val in grid.iloc[r_idx].tolist():
                txt = _cell_text(val)
                m_race = re.match(r"^Race\s*:?\s*(.+)$", txt, flags=re.I)
                if m_race:
                    sheet_race = normalize_sc_race(m_race.group(1))
                    break
            if sheet_race is not None:
                break

        # Find header row containing 'County'
        header_idx: int | None = None
        for r_idx in range(min(len(grid), 20)):
            cells_low = [_cell_text(v).lower() for v in grid.iloc[r_idx].tolist()]
            if any(
                c == "county" or c == "county name" or c.startswith("county") for c in cells_low
            ):
                header_idx = r_idx
                break
        if header_idx is None:
            continue

        headers = [_cell_text(v) for v in grid.iloc[header_idx].tolist()]
        # Detect SC's multi-row SSRS Total/Non-UOCAVA/UOCAVA x Applications/Ballots header
        super_rows = [
            [_cell_text(v) for v in grid.iloc[r].tolist()]
            for r in range(max(0, header_idx - 2), header_idx)
        ]
        if (
            sheet_race is not None
            and len(super_rows) >= 2
            and any("ballots" in " ".join(sr).lower() for sr in super_rows)
        ):
            ff_super: list[list[str]] = []
            for sr in super_rows:
                carried: list[str] = []
                last = ""
                for txt in sr:
                    if txt:
                        last = txt
                    carried.append(last)
                ff_super.append(carried)
            county_idx = next(i for i, h in enumerate(headers) if "county" in h.lower())
            issued_idx = returned_idx = counted_idx = rejected_idx = None
            for c_i, sub_h in enumerate(headers):
                g0 = ff_super[0][c_i].lower() if c_i < len(ff_super[0]) else ""
                g1 = ff_super[1][c_i].lower() if c_i < len(ff_super[1]) else ""
                sub_l = sub_h.lower()
                if g0 == "total" and "ballot" in g1:
                    if "issued" in sub_l and issued_idx is None:
                        issued_idx = c_i
                    elif "before" in sub_l and counted_idx is None:
                        counted_idx = c_i
                    elif "after" in sub_l and rejected_idx is None:
                        rejected_idx = c_i
                    elif "total" in sub_l and "return" in sub_l and returned_idx is None:
                        returned_idx = c_i
            for r_idx in range(header_idx + 1, len(grid)):
                rvals = grid.iloc[r_idx].tolist()
                fips, cname = resolve_sc_county_fips(
                    rvals[county_idx] if county_idx < len(rvals) else None,
                    extra_lookup=extra_lookup,
                )
                if fips is None:
                    continue
                issued = _parse_int_opt(rvals[issued_idx]) if issued_idx is not None else None
                returned = _parse_int_opt(rvals[returned_idx]) if returned_idx is not None else None
                counted = _parse_int_opt(rvals[counted_idx]) if counted_idx is not None else None
                rejected = _parse_int_opt(rvals[rejected_idx]) if rejected_idx is not None else None
                if all(v is None for v in (issued, returned, counted, rejected)):
                    continue
                records.append(
                    {
                        "Year": eff_year,
                        "election_label": election_label,
                        "sheet_name": sheet.strip(),
                        "State_Abbr": "SC",
                        "county_fips_2022": fips,
                        "county_name": cname,
                        "race_group": sheet_race,
                        "ballots_issued": issued,
                        "ballots_returned": returned,
                        "ballots_counted": counted,
                        "ballots_rejected": rejected,
                        "source_file": src.name,
                    }
                )
            continue
        # Deduplicate blank/duplicate header names
        clean_cols: list[str] = []
        seen_c: dict[str, int] = {}
        for i, h in enumerate(headers):
            base = h if h else f"_col_{i}"
            cnt = seen_c.get(base, 0)
            seen_c[base] = cnt + 1
            clean_cols.append(base if cnt == 0 else f"{base}_{cnt}")

        body = grid.iloc[header_idx + 1 :].copy()
        body.columns = clean_cols
        low_map = {c.lower(): c for c in clean_cols}

        county_col = next((c for c in clean_cols if "county" in c.lower()), None)
        if county_col is None:
            continue
        race_col = next((c for c in clean_cols if "race" in c.lower()), None)

        # Forward-fill SSRS merged County (and Race if grouped) cells
        ff_cols = [county_col] + ([race_col] if race_col else [])
        # Mask summary rows before forward-filling so 'Total' never leaks downward
        body[county_col] = body[county_col].map(_cell_text)
        is_total_row = body[county_col].str.upper().isin(_SC_SUMMARY_TOKENS) | body[
            county_col
        ].str.upper().str.startswith("TOTAL")
        body = body.loc[~is_total_row].reset_index(drop=True)
        body = forward_fill_ssrs_headers(body, ff_cols)

        if race_col is not None:
            # Tall SSRS layout: County | Race | Issued | Returned | Counted | Rejected
            dim_cols = {county_col, race_col}
            metric_items = [(k, orig) for k, orig in low_map.items() if orig not in dim_cols]
            issued_c = next(
                (
                    orig
                    for k, orig in metric_items
                    if any(t in k for t in ("issued", "sent", "req"))
                ),
                None,
            )
            returned_c = next(
                (orig for k, orig in metric_items if any(t in k for t in ("return", "receiv"))),
                None,
            )
            counted_c = next(
                (
                    orig
                    for k, orig in metric_items
                    if any(t in k for t in ("counted", "accept", "voted", "cast"))
                ),
                None,
            )
            rejected_c = next(
                (
                    orig
                    for k, orig in metric_items
                    if any(t in k for t in ("reject", "chall", "not count"))
                ),
                None,
            )
            for row in body.to_dict(orient="records"):
                fips, cname = resolve_sc_county_fips(row.get(county_col), extra_lookup=extra_lookup)
                if fips is None:
                    continue
                race_raw = _cell_text(row.get(race_col))
                if not race_raw or race_raw.upper().startswith("TOTAL"):
                    continue
                issued = _parse_int_opt(row.get(issued_c)) if issued_c else None
                returned = _parse_int_opt(row.get(returned_c)) if returned_c else None
                counted = _parse_int_opt(row.get(counted_c)) if counted_c else None
                rejected = _parse_int_opt(row.get(rejected_c)) if rejected_c else None
                if all(v is None for v in (issued, returned, counted, rejected)):
                    continue
                records.append(
                    {
                        "Year": eff_year,
                        "election_label": election_label,
                        "sheet_name": sheet.strip(),
                        "State_Abbr": "SC",
                        "county_fips_2022": fips,
                        "county_name": cname,
                        "race_group": normalize_sc_race(race_raw),
                        "ballots_issued": issued,
                        "ballots_returned": returned,
                        "ballots_counted": counted,
                        "ballots_rejected": rejected,
                        "source_file": src.name,
                    }
                )
        else:
            # Wide layout: County | White | Non-White | Black | Hispanic | ... (ballots)
            race_cols = [
                c
                for c in clean_cols
                if c != county_col
                and not c.startswith("_col_")
                and not c.lower().startswith("total")
                and "%" not in c
                and "pct" not in c.lower()
            ]
            for row in body.to_dict(orient="records"):
                fips, cname = resolve_sc_county_fips(row.get(county_col), extra_lookup=extra_lookup)
                if fips is None:
                    continue
                for rc in race_cols:
                    val = _parse_int_opt(row.get(rc))
                    if val is None:
                        continue
                    records.append(
                        {
                            "Year": eff_year,
                            "election_label": election_label,
                            "sheet_name": sheet.strip(),
                            "State_Abbr": "SC",
                            "county_fips_2022": fips,
                            "county_name": cname,
                            "race_group": normalize_sc_race(rc),
                            "ballots_issued": None,
                            "ballots_returned": val,
                            "ballots_counted": val,
                            "ballots_rejected": None,
                            "source_file": src.name,
                        }
                    )

    if not records:
        return apply_arrow_schema(pd.DataFrame(), SC_ABSENTEE_RACE_SCHEMA)
    df = (
        pd.DataFrame(records)
        .drop_duplicates(
            subset=["Year", "election_label", "sheet_name", "county_fips_2022", "race_group"],
            keep="last",
        )
        .sort_values(["Year", "sheet_name", "county_fips_2022", "race_group"], kind="mergesort")
        .reset_index(drop=True)
    )
    return apply_arrow_schema(df, SC_ABSENTEE_RACE_SCHEMA)


def parse_sc_vr_race_demographics(
    path: Path,
    *,
    extra_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Parse SC VR-Totals Race x County x Gender x Age XLSX (or CSV dropping SSRS Textbox*)."""
    src = Path(path)
    year, snap_date = _infer_year_and_date(src.name)

    records: list[dict[str, Any]] = []
    if src.suffix.lower() == ".csv":
        enc = detect_text_encoding(src)
        raw = pd.read_csv(
            src,
            dtype=str,
            encoding=enc,
            keep_default_na=False,
            skipinitialspace=True,
            index_col=False,
        )
        raw.columns = [_cell_text(c) for c in raw.columns]
        drop_cols = [
            c for c in raw.columns if not c or c.lower().startswith(("textbox", "unnamed"))
        ]
        if drop_cols:
            raw = raw.drop(columns=drop_cols)
        tables = [raw]
    else:
        tables = []
        for sheet in list_excel_sheets_calamine(src):
            grid = read_excel_calamine(src, sheet_name=sheet, header=None, dtype=object)
            if grid.empty:
                continue
            sheet_race: str | None = None
            for r_idx in range(min(len(grid), 12)):
                for val in grid.iloc[r_idx].tolist():
                    m_race = re.match(r"^Race\s*:?\s*(.+)$", _cell_text(val), flags=re.I)
                    if m_race:
                        sheet_race = normalize_sc_race(m_race.group(1))
                        break
                if sheet_race is not None:
                    break

            header_idx = None
            for r_idx in range(min(len(grid), 20)):
                cells_low = [_cell_text(v).lower() for v in grid.iloc[r_idx].tolist()]
                if any(c == "county name" for c in cells_low):
                    header_idx = r_idx
                    break
            if header_idx is None:
                for r_idx in range(min(len(grid), 20)):
                    cells_low = [_cell_text(v).lower() for v in grid.iloc[r_idx].tolist()]
                    if any(c == "county" for c in cells_low):
                        header_idx = r_idx
                        break
            if header_idx is None:
                continue
            hdrs = [_cell_text(v) for v in grid.iloc[header_idx].tolist()]
            prev_row = (
                [_cell_text(v) for v in grid.iloc[header_idx - 1].tolist()]
                if header_idx > 0
                else []
            )
            if sheet_race is not None and any(
                g in {"female", "male"} for g in (p.lower() for p in prev_row)
            ):
                carried_g: list[str] = []
                last_g = ""
                for cell_g in prev_row:
                    if cell_g.lower() in {"female", "male", "unknown"}:
                        last_g = cell_g.upper()
                    carried_g.append(last_g)
                c_name_idx = next(i for i, h in enumerate(hdrs) if "county" in h.lower())
                age_cols: list[tuple[int, str, str]] = []
                for c_i, h in enumerate(hdrs):
                    if c_i <= c_name_idx or not h:
                        continue
                    hl = h.lower()
                    if "total" in hl or "code" in hl:
                        continue
                    g_val = carried_g[c_i] if c_i < len(carried_g) and carried_g[c_i] else "ALL"
                    age_cols.append((c_i, g_val, h))
                for r_idx in range(header_idx + 1, len(grid)):
                    rvals = grid.iloc[r_idx].tolist()
                    fips, cname = resolve_sc_county_fips(
                        rvals[c_name_idx] if c_name_idx < len(rvals) else None,
                        extra_lookup=extra_lookup,
                    )
                    if fips is None:
                        continue
                    for c_i, g_val, age_lbl in age_cols:
                        cnt = _parse_int_opt(rvals[c_i] if c_i < len(rvals) else None)
                        if cnt is None:
                            continue
                        records.append(
                            {
                                "Year": year,
                                "snapshot_date": snap_date,
                                "State_Abbr": "SC",
                                "county_fips_2022": fips,
                                "county_name": cname,
                                "race_group": sheet_race,
                                "gender": g_val,
                                "age_group": age_lbl,
                                "registered_voters": cnt,
                                "source_file": src.name,
                            }
                        )
                continue

            sub = grid.iloc[header_idx + 1 :].copy()
            sub.columns = [h if h else f"_col_{i}" for i, h in enumerate(hdrs)]
            tables.append(sub)

    for tbl in tables:
        if tbl.empty:
            continue
        tbl = tbl.copy()
        tbl.columns = [_cell_text(c) for c in tbl.columns]
        county_col = next((c for c in tbl.columns if "county" in c.lower()), None)
        if county_col is None:
            continue
        race_col = next((c for c in tbl.columns if "race" in c.lower()), None)
        gender_col = next(
            (c for c in tbl.columns if any(k in c.lower() for k in ("gender", "sex"))), None
        )
        age_col = next((c for c in tbl.columns if "age" in c.lower()), None)
        count_col = next(
            (
                c
                for c in tbl.columns
                if any(k in c.lower() for k in ("voter", "count", "total", "reg"))
                and c not in {county_col, race_col, gender_col, age_col}
            ),
            None,
        )

        # Strip summary rows before SSRS forward-fill
        tbl[county_col] = tbl[county_col].map(_cell_text)
        mask_tot = tbl[county_col].str.upper().isin(_SC_SUMMARY_TOKENS) | tbl[
            county_col
        ].str.upper().str.startswith("TOTAL")
        tbl = tbl.loc[~mask_tot].reset_index(drop=True)
        ff_cols = [c for c in (county_col, race_col, gender_col) if c is not None]
        tbl = forward_fill_ssrs_headers(tbl, ff_cols)

        if race_col is not None and count_col is not None:
            for row in tbl.to_dict(orient="records"):
                fips, cname = resolve_sc_county_fips(row.get(county_col), extra_lookup=extra_lookup)
                if fips is None:
                    continue
                cnt = _parse_int_opt(row.get(count_col))
                if cnt is None:
                    continue
                race = normalize_sc_race(row.get(race_col))
                gender = (_cell_text(row.get(gender_col)) if gender_col else "ALL").upper() or "ALL"
                age = (_cell_text(row.get(age_col)) if age_col else "ALL") or "ALL"
                if gender.startswith("TOTAL") or age.upper().startswith("TOTAL"):
                    continue
                records.append(
                    {
                        "Year": year,
                        "snapshot_date": snap_date,
                        "State_Abbr": "SC",
                        "county_fips_2022": fips,
                        "county_name": cname,
                        "race_group": race,
                        "gender": gender,
                        "age_group": age,
                        "registered_voters": cnt,
                        "source_file": src.name,
                    }
                )
        else:
            # Wide race columns by County (and optional Gender/Age)
            dim_cols = {c for c in (county_col, gender_col, age_col) if c is not None}
            val_cols = [
                c
                for c in tbl.columns
                if c not in dim_cols
                and not c.startswith("_col_")
                and not c.lower().startswith("total")
                and "%" not in c
            ]
            for row in tbl.to_dict(orient="records"):
                fips, cname = resolve_sc_county_fips(row.get(county_col), extra_lookup=extra_lookup)
                if fips is None:
                    continue
                gender = (_cell_text(row.get(gender_col)) if gender_col else "ALL").upper() or "ALL"
                age = (_cell_text(row.get(age_col)) if age_col else "ALL") or "ALL"
                for vc in val_cols:
                    cnt = _parse_int_opt(row.get(vc))
                    if cnt is None:
                        continue
                    records.append(
                        {
                            "Year": year,
                            "snapshot_date": snap_date,
                            "State_Abbr": "SC",
                            "county_fips_2022": fips,
                            "county_name": cname,
                            "race_group": normalize_sc_race(vc),
                            "gender": gender,
                            "age_group": age,
                            "registered_voters": cnt,
                            "source_file": src.name,
                        }
                    )

    if not records:
        return apply_arrow_schema(pd.DataFrame(), SC_VR_RACE_DEMOGRAPHICS_SCHEMA)
    df = (
        pd.DataFrame(records)
        .groupby(
            [
                "Year",
                "snapshot_date",
                "State_Abbr",
                "county_fips_2022",
                "county_name",
                "race_group",
                "gender",
                "age_group",
                "source_file",
            ],
            as_index=False,
        )["registered_voters"]
        .sum()
        .sort_values(
            ["snapshot_date", "county_fips_2022", "race_group", "gender", "age_group"],
            kind="mergesort",
        )
        .reset_index(drop=True)
    )
    return apply_arrow_schema(df, SC_VR_RACE_DEMOGRAPHICS_SCHEMA)


def parse_sc_early_voting_csv(
    path: Path,
    *,
    extra_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Parse SC Early Voting CSV handling banner lines, trailing empty commas, and site subrows."""
    src = Path(path)
    year, rep_date = _infer_year_and_date(src.name)
    enc = detect_text_encoding(src)
    lines = src.read_text(encoding=enc, errors="replace").splitlines()
    if not lines:
        return apply_arrow_schema(pd.DataFrame(), SC_EARLY_VOTING_SCHEMA)

    skip_rows = 0
    for idx, line in enumerate(lines[:15]):
        low = line.lower()
        if ("jurisdiction" in low or "county" in low) and "," in low:
            skip_rows = idx
            break

    raw = pd.read_csv(
        src,
        skiprows=skip_rows,
        dtype=str,
        encoding=enc,
        keep_default_na=False,
        skipinitialspace=True,
        index_col=False,
    )
    raw.columns = [_cell_text(c) for c in raw.columns]
    keep_cols = [c for c in raw.columns if c and not c.lower().startswith("unnamed")]
    raw = raw.loc[:, keep_cols]
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), SC_EARLY_VOTING_SCHEMA)

    county_col = next(
        (c for c in raw.columns if any(k in c.lower() for k in ("jurisdiction", "county"))),
        raw.columns[0],
    )
    poll_place_col = next((c for c in raw.columns if "poll" in c.lower()), None)
    total_col = next(
        (
            c
            for c in reversed(raw.columns)
            if c != county_col
            and "election" not in c.lower()
            and any(k in c.lower() for k in ("total", "early", "vote", "count"))
        ),
        raw.columns[-1] if len(raw.columns) > 1 else None,
    )
    if total_col is None:
        return apply_arrow_schema(pd.DataFrame(), SC_EARLY_VOTING_SCHEMA)

    records: list[dict[str, Any]] = []
    for row in raw.to_dict(orient="records"):
        if poll_place_col is not None and _cell_text(row.get(poll_place_col)):
            continue
        fips, cname = resolve_sc_county_fips(row.get(county_col), extra_lookup=extra_lookup)
        if fips is None:
            continue
        cnt = _parse_int_opt(row.get(total_col))
        if cnt is None:
            continue
        records.append(
            {
                "Year": year,
                "report_date": rep_date,
                "State_Abbr": "SC",
                "county_fips_2022": fips,
                "county_name": cname,
                "early_votes_total": cnt,
                "source_file": src.name,
            }
        )
    if not records:
        return apply_arrow_schema(pd.DataFrame(), SC_EARLY_VOTING_SCHEMA)
    df = (
        pd.DataFrame(records)
        .drop_duplicates(
            subset=["Year", "report_date", "county_fips_2022", "source_file"], keep="last"
        )
        .sort_values(["Year", "report_date", "county_fips_2022"], kind="mergesort")
        .reset_index(drop=True)
    )
    return apply_arrow_schema(df, SC_EARLY_VOTING_SCHEMA)


def parse_sc_historical_ev_zip(
    zip_path: Path,
    *,
    extra_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Parse ``2024-Historical-Absentee-EV-Reports-1.zip`` CSV/Excel members via calamine."""
    src = Path(zip_path)
    frames: list[pd.DataFrame] = []
    with zipfile.ZipFile(src) as zf, tempfile.TemporaryDirectory(prefix="sc_ev_") as tmp_dir:
        tmp_root = Path(tmp_dir)
        for member in sorted(zf.namelist()):
            if member.endswith("/") or "__MACOSX" in member or Path(member).name.startswith("."):
                continue
            ext = Path(member).suffix.lower()
            if ext not in {".csv", ".xlsx", ".xls"}:
                continue
            out_m = tmp_root / Path(member).name
            out_m.write_bytes(zf.read(member))
            if ext == ".csv":
                df_m = parse_sc_early_voting_csv(out_m, extra_lookup=extra_lookup)
            else:
                # Try reading sheet 0 as County x Early Votes total
                df_raw = read_excel_calamine(out_m, sheet_name=0, dtype=object)
                tmp_csv = tmp_root / f"{out_m.stem}.csv"
                df_raw.to_csv(tmp_csv, index=False)
                df_m = parse_sc_early_voting_csv(tmp_csv, extra_lookup=extra_lookup)
            if not df_m.empty:
                df_m["source_file"] = f"{src.name}:{Path(member).name}"
                frames.append(df_m)
    if not frames:
        return apply_arrow_schema(pd.DataFrame(), SC_EARLY_VOTING_SCHEMA)
    return apply_arrow_schema(pd.concat(frames, ignore_index=True), SC_EARLY_VOTING_SCHEMA)


def _emit_table_with_odcs(
    df: pd.DataFrame,
    out_pq: Path,
    spec_key: str,
    *,
    source_urls: Sequence[str],
    raw_sha256: Mapping[str, str],
) -> tuple[Path, Path]:
    pq_path, rec_path = write_parquet_with_receipt(
        df,
        out_pq,
        source_urls=source_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_sha256,
        extra_meta={"connector": CONNECTOR_NAME},
    )
    verify_parquet_receipt(pq_path)
    contract = build_odcs_contract_from_parquet(pq_path, DATASET_SPECS[spec_key])
    assert_odcs_arrow_parity(pq_path, contract)
    write_odcs_contract(contract, pq_path.with_suffix(".odcs.json"))
    return pq_path, rec_path


def run_race_sc(
    *,
    data_dir: Path | None = None,
    absentee_url: str | None = SC_2026G_ABSENTEE_RACE_URL,
    raw_absentee_path: Path | None = None,
    vr_url: str | None = SC_VR_TOTALS_RACE_URL,
    raw_vr_path: Path | None = None,
    ev_url: str | None = SC_EV_TOTALS_2026_URL,
    raw_ev_path: Path | None = None,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
    timeout: float = 60.0,
) -> ScRaceBuildResult:
    """Download/parse SC absentee-by-race XLSX, VR race/gender/age XLSX, and EV CSV."""
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    extra_lookup = load_eavs_county_lookup(paths.data_dir)

    # 1. Absentee by race
    abs_out = paths.external_dir / SC_ABSENTEE_PARQUET
    abs_pq: Path | None = None
    abs_rec: Path | None = None
    abs_rows = 0
    if raw_absentee_path is not None:
        p = Path(raw_absentee_path)
        df_abs = parse_sc_absentee_race_xlsx(p, extra_lookup=extra_lookup)
        abs_pq, abs_rec = _emit_table_with_odcs(
            df_abs,
            abs_out,
            "sc_absentee_race",
            source_urls=[absentee_url or str(p)],
            raw_sha256={p.name: file_sha256(p)},
        )
        abs_rows = len(df_abs)
    elif absentee_url:
        fname = Path(parse.urlparse(absentee_url).path).name or "sc_absentee_race.xlsx"
        dest = paths.raw_dir / fname
        if offline and not dest.is_file() and abs_out.is_file():
            rec = verify_parquet_receipt(abs_out)
            abs_pq, abs_rec, abs_rows = abs_out, receipt_path_for(abs_out), int(rec["row_count"])
        else:
            p, sha = fetch_with_content_guard(
                absentee_url,
                dest,
                tier=CONNECTOR_TIER,
                expected_kind="xlsx",
                transport=transport,
                timeout=timeout,
                offline=offline,
                label="SC Absentee by Race",
            )
            df_abs = parse_sc_absentee_race_xlsx(p, extra_lookup=extra_lookup)
            abs_pq, abs_rec = _emit_table_with_odcs(
                df_abs,
                abs_out,
                "sc_absentee_race",
                source_urls=[absentee_url],
                raw_sha256={fname: sha},
            )
            abs_rows = len(df_abs)

    # 2. VR Totals Race x County x Gender x Age
    vr_out = paths.external_dir / SC_VR_PARQUET
    vr_pq: Path | None = None
    vr_rec: Path | None = None
    vr_rows = 0
    if raw_vr_path is not None:
        p = Path(raw_vr_path)
        df_vr = parse_sc_vr_race_demographics(p, extra_lookup=extra_lookup)
        vr_pq, vr_rec = _emit_table_with_odcs(
            df_vr,
            vr_out,
            "sc_vr_race_demographics",
            source_urls=[vr_url or str(p)],
            raw_sha256={p.name: file_sha256(p)},
        )
        vr_rows = len(df_vr)
    elif vr_url:
        fname = Path(parse.urlparse(vr_url).path).name or "sc_vr_race.xlsx"
        dest = paths.raw_dir / fname
        if offline and not dest.is_file() and vr_out.is_file():
            rec = verify_parquet_receipt(vr_out)
            vr_pq, vr_rec, vr_rows = vr_out, receipt_path_for(vr_out), int(rec["row_count"])
        else:
            kind = "csv" if fname.lower().endswith(".csv") else "xlsx"
            p, sha = fetch_with_content_guard(
                vr_url,
                dest,
                tier=CONNECTOR_TIER,
                expected_kind=kind,
                transport=transport,
                timeout=timeout,
                offline=offline,
                label="SC VR Race x Gender x Age",
            )
            df_vr = parse_sc_vr_race_demographics(p, extra_lookup=extra_lookup)
            vr_pq, vr_rec = _emit_table_with_odcs(
                df_vr,
                vr_out,
                "sc_vr_race_demographics",
                source_urls=[vr_url],
                raw_sha256={fname: sha},
            )
            vr_rows = len(df_vr)

    # 3. Early Voting CSV
    ev_out = paths.external_dir / SC_EV_PARQUET
    ev_pq: Path | None = None
    ev_rec: Path | None = None
    ev_rows = 0
    if raw_ev_path is not None:
        p = Path(raw_ev_path)
        df_ev = (
            parse_sc_historical_ev_zip(p, extra_lookup=extra_lookup)
            if p.suffix.lower() == ".zip"
            else parse_sc_early_voting_csv(p, extra_lookup=extra_lookup)
        )
        ev_pq, ev_rec = _emit_table_with_odcs(
            df_ev,
            ev_out,
            "sc_early_voting_totals",
            source_urls=[ev_url or str(p)],
            raw_sha256={p.name: file_sha256(p)},
        )
        ev_rows = len(df_ev)
    elif ev_url:
        fname = Path(parse.urlparse(ev_url).path).name or "sc_ev_totals.csv"
        dest = paths.raw_dir / fname
        if offline and not dest.is_file() and ev_out.is_file():
            rec = verify_parquet_receipt(ev_out)
            ev_pq, ev_rec, ev_rows = ev_out, receipt_path_for(ev_out), int(rec["row_count"])
        else:
            kind = "zip" if fname.lower().endswith(".zip") else "csv"
            p, sha = fetch_with_content_guard(
                ev_url,
                dest,
                tier=CONNECTOR_TIER,
                expected_kind=kind,
                transport=transport,
                timeout=timeout,
                offline=offline,
                label="SC Early Voting Totals",
            )
            df_ev = (
                parse_sc_historical_ev_zip(p, extra_lookup=extra_lookup)
                if kind == "zip"
                else parse_sc_early_voting_csv(p, extra_lookup=extra_lookup)
            )
            ev_pq, ev_rec = _emit_table_with_odcs(
                df_ev,
                ev_out,
                "sc_early_voting_totals",
                source_urls=[ev_url],
                raw_sha256={fname: sha},
            )
            ev_rows = len(df_ev)

    logger.success(f"SC race build complete: absentee={abs_rows}, vr={vr_rows}, ev={ev_rows}")
    return ScRaceBuildResult(
        paths=paths,
        absentee_parquet=abs_pq,
        absentee_receipt=abs_rec,
        vr_parquet=vr_pq,
        vr_receipt=vr_rec,
        ev_parquet=ev_pq,
        ev_receipt=ev_rec,
        absentee_row_count=abs_rows,
        vr_row_count=vr_rows,
        ev_row_count=ev_rows,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Build South Carolina race-stratified absentee, VR, and EV Parquets."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root data directory.")
    parser.add_argument("--skip-downloads", action="store_true", help="Offline mode.")
    args = parser.parse_args(argv)
    run_race_sc(data_dir=args.data_dir, offline=args.skip_downloads)


__all__ = [
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "SC_2026G_ABSENTEE_RACE_URL",
    "SC_ABSENTEE_RACE_SCHEMA",
    "SC_COUNTY_NAME_TO_FIPS",
    "SC_EARLY_VOTING_SCHEMA",
    "SC_EV_TOTALS_2026_URL",
    "SC_HISTORICAL_ABSENTEE_EV_2024_ZIP_URL",
    "SC_VOTER_PARTICIPATION_INDEX_URL",
    "SC_VR_RACE_DEMOGRAPHICS_SCHEMA",
    "SC_VR_TOTALS_RACE_URL",
    "ScRaceBuildResult",
    "discover_sc_voter_participation_links",
    "normalize_sc_race",
    "parse_sc_absentee_race_xlsx",
    "parse_sc_early_voting_csv",
    "parse_sc_historical_ev_zip",
    "parse_sc_vr_race_demographics",
    "resolve_sc_county_fips",
    "run_race_sc",
]

if __name__ == "__main__":
    main()
