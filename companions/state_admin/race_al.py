"""Tier A zero-key connector for Alabama self-reported race VR, 2018 turnout, and precinct ZIPs.

Covers the Alabama Secretary of State Election Data hub (134 files across 2017-2026):
1. Monthly county x self-reported race x registration-status workbooks (``ALVR-2017..2026``
   ``.xlsx``/``.xls``/``.csv`` via ``python-calamine`` only). Handles blank col 0-1 headers and
   multi-row ``TOTAL`` / ``ACTIVE`` / ``INACTIVE`` banners across 11-12 monthly sheets.
2. Frozen 2018 General Election participation-by-race workbook
   (``2018GeneralTotalsByRace.xlsx``; 2020G and 2024G participation-by-race regressed to PDF and
   are handled by the offline PDF extraction lane).
3. Precinct-level election result ZIPs (2024G / 2026G) containing 67 wide-transposed per-county
   ``.xls``/``.xlsx`` files where ``REGISTERED VOTERS - TOTAL`` is populated as ``0.0`` while
   ``BALLOTS CAST - BLANK`` and contest tallies are populated.

All 67 Alabama counties are normalized to canonical 5-digit Census FIPS ``01001..01133``.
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
    list_excel_sheets_calamine,
    load_eavs_county_lookup,
    normalize_county_name,
    parse_int_or_redacted,
    read_excel_calamine,
)
from eavs.io import apply_arrow_schema, file_sha256, safe_rate

CONNECTOR_NAME: str = "state_admin_race_al"
CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "state_admin/race_al"

AL_ELECTION_DATA_INDEX_URL: str = "https://www.sos.alabama.gov/alabama-votes/voter/election-data"
AL_VR_2026_URL: str = (
    "https://www.sos.alabama.gov/sites/default/files/election-data/2026-12/ALVR-2026.xlsx"
)
AL_2018_RACE_TURNOUT_URL: str = (
    "https://www.sos.alabama.gov/sites/default/files/election-data/"
    "2019-01/2018GeneralTotalsByRace.xlsx"
)
AL_PRECINCT_2026G_ZIP_URL: str = (
    "https://www.sos.alabama.gov/sites/default/files/election-data/"
    "2026-11/2026GeneralElectionPrecinctResults.zip"
)
AL_PRECINCT_2024G_ZIP_URL: str = (
    "https://www.sos.alabama.gov/sites/default/files/election-data/"
    "2024-12/2024-General%20Precinct%20Level%20Results.zip"
)

AL_VR_PARQUET_FILENAME: str = "al_vr_race_monthly.parquet"
AL_TURNOUT_2018_PARQUET_FILENAME: str = "al_turnout_race_2018.parquet"
AL_PRECINCT_PARQUET_FILENAME: str = "al_precinct_results.parquet"

# Authoritative Census 2022 5-digit FIPS for all 67 Alabama counties (01001..01133).
AL_COUNTY_NAME_TO_FIPS: dict[str, str] = {
    "AUTAUGA": "01001",
    "BALDWIN": "01003",
    "BARBOUR": "01005",
    "BIBB": "01007",
    "BLOUNT": "01009",
    "BULLOCK": "01011",
    "BUTLER": "01013",
    "CALHOUN": "01015",
    "CHAMBERS": "01017",
    "CHEROKEE": "01019",
    "CHILTON": "01021",
    "CHOCTAW": "01023",
    "CLARKE": "01025",
    "CLAY": "01027",
    "CLEBURNE": "01029",
    "COFFEE": "01031",
    "COLBERT": "01033",
    "CONECUH": "01035",
    "COOSA": "01037",
    "COVINGTON": "01039",
    "CRENSHAW": "01041",
    "CULLMAN": "01043",
    "DALE": "01045",
    "DALLAS": "01047",
    "DEKALB": "01049",
    "ELMORE": "01051",
    "ESCAMBIA": "01053",
    "ETOWAH": "01055",
    "FAYETTE": "01057",
    "FRANKLIN": "01059",
    "GENEVA": "01061",
    "GREENE": "01063",
    "HALE": "01065",
    "HENRY": "01067",
    "HOUSTON": "01069",
    "JACKSON": "01071",
    "JEFFERSON": "01073",
    "LAMAR": "01075",
    "LAUDERDALE": "01077",
    "LAWRENCE": "01079",
    "LEE": "01081",
    "LIMESTONE": "01083",
    "LOWNDES": "01085",
    "MACON": "01087",
    "MADISON": "01089",
    "MARENGO": "01091",
    "MARION": "01093",
    "MARSHALL": "01095",
    "MOBILE": "01097",
    "MONROE": "01099",
    "MONTGOMERY": "01101",
    "MORGAN": "01103",
    "PERRY": "01105",
    "PICKENS": "01107",
    "PIKE": "01109",
    "RANDOLPH": "01111",
    "RUSSELL": "01113",
    "ST CLAIR": "01115",
    "SHELBY": "01117",
    "SUMTER": "01119",
    "TALLADEGA": "01121",
    "TALLAPOOSA": "01123",
    "TUSCALOOSA": "01125",
    "WALKER": "01127",
    "WASHINGTON": "01129",
    "WILCOX": "01131",
    "WINSTON": "01133",
}

_AL_COUNTY_ALIASES: dict[str, str] = {
    "DE KALB": "01049",
    "SAINT CLAIR": "01115",
    "STCLAIR": "01115",
}

_MONTH_MAP: dict[str, int] = {
    "JAN": 1,
    "JANUARY": 1,
    "FEB": 2,
    "FEBRUARY": 2,
    "MAR": 3,
    "MARCH": 3,
    "APR": 4,
    "APRIL": 4,
    "MAY": 5,
    "JUN": 6,
    "JUNE": 6,
    "JUL": 7,
    "JULY": 7,
    "AUG": 8,
    "AUGUST": 8,
    "SEP": 9,
    "SEPT": 9,
    "SEPTEMBER": 9,
    "OCT": 10,
    "OCTOBER": 10,
    "NOV": 11,
    "NOVEMBER": 11,
    "DEC": 12,
    "DECEMBER": 12,
}

_SUMMARY_ROW_TOKENS: frozenset[str] = frozenset(
    {
        "TOTAL",
        "TOTALS",
        "STATE TOTAL",
        "STATE TOTALS",
        "STATEWIDE",
        "STATEWIDE TOTAL",
        "GRAND TOTAL",
        "ALABAMA",
        "ALL COUNTIES",
        "COUNTY",
    }
)

_YEAR_RE = re.compile(r"(20\d{2})")
_GEO_REL = (
    RelationshipSpec(
        from_columns=("county_fips_2022",),
        to_dataset="dim_county_2022",
        to_columns=("county_fips_2022",),
        relationship_type="foreignKey",
        cardinality="many_to_one",
        description="Bitemporal county bridge to EAVS jurisdictions (67 Alabama counties).",
    ),
)

AL_VR_RACE_MONTHLY_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("report_month", pa.int64()),
        ("sheet_name", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("registration_status", pa.string()),
        ("race_group", pa.string()),
        ("party_group", pa.string()),
        ("voter_count", pa.int64()),
        ("source_file", pa.string()),
    ]
)

AL_TURNOUT_RACE_2018_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("election_type", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("race_group", pa.string()),
        ("registered_voters", pa.int64()),
        ("ballots_cast", pa.int64()),
        ("turnout_rate", pa.float64()),
        ("source_file", pa.string()),
    ]
)

AL_PRECINCT_RESULTS_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("election_type", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("precinct_name", pa.string()),
        ("contest_name", pa.string()),
        ("party_group", pa.string()),
        ("choice_label", pa.string()),
        ("votes", pa.int64()),
        ("is_blank_ballots_row", pa.bool_()),
        ("is_zero_reg_sentinel", pa.bool_()),
        ("source_file", pa.string()),
    ]
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "al_vr_race_monthly": build_state_admin_spec(
        dataset_id="state_admin_al_vr_race_monthly",
        table_name="al_vr_race_monthly",
        tier=CONNECTOR_TIER,
        entity_grain=ENTITY_GRAIN,
        primary_key=(
            "Year",
            "sheet_name",
            "county_fips_2022",
            "registration_status",
            "race_group",
            "party_group",
        ),
        relationships=_GEO_REL,
        caveats=(
            "Alabama voter registration does not collect party affiliation; party_group defaults "
            "to 'all' unless explicitly supplied.",
            "ALVR workbooks include blank col 0-1 headers and R2=TOTAL banners; statewide total "
            "rows are excluded to prevent 2x double-counting.",
        ),
        description=(
            "Alabama SOS monthly county x self-reported race x registration-status voter "
            "registration counts (ALVR-2017..2026 across 67 counties)."
        ),
    ),
    "al_turnout_race_2018": build_state_admin_spec(
        dataset_id="state_admin_al_turnout_race_2018",
        table_name="al_turnout_race_2018",
        tier=CONNECTOR_TIER,
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "election_type", "county_fips_2022", "race_group"),
        relationships=_GEO_REL,
        caveats=(
            "Excel turnout-by-race publications froze after 2018GeneralTotalsByRace.xlsx; "
            "2020G and 2024G participation-by-race regressed to PDF.",
        ),
        description=(
            "Alabama SOS 2018 General Election county x self-reported race participation totals."
        ),
    ),
    "al_precinct_results": build_state_admin_spec(
        dataset_id="state_admin_al_precinct_results",
        table_name="al_precinct_results",
        tier=CONNECTOR_TIER,
        entity_grain=ENTITY_GRAIN,
        primary_key=(
            "Year",
            "election_type",
            "county_fips_2022",
            "precinct_name",
            "contest_name",
            "party_group",
            "choice_label",
        ),
        relationships=_GEO_REL,
        caveats=(
            "AL per-county wide-transposed .xls files report REGISTERED VOTERS - TOTAL as 0.0 "
            "sentinel while BALLOTS CAST - BLANK is populated (flagged via is_zero_reg_sentinel "
            "and is_blank_ballots_row).",
        ),
        description=(
            "Alabama SOS precinct-level election results parsed from 67-county ZIP archives."
        ),
    ),
}


@dataclass(frozen=True)
class AlRaceBuildResult:
    """Outputs and diagnostics from :func:`run_race_al`."""

    paths: CompanionPaths
    vr_parquet: Path | None
    vr_receipt: Path | None
    turnout_2018_parquet: Path | None
    turnout_2018_receipt: Path | None
    precinct_parquet: Path | None
    precinct_receipt: Path | None
    vr_row_count: int
    turnout_2018_row_count: int
    precinct_row_count: int


class _HrefCollector(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.hrefs: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag.lower() != "a":
            return
        for key, val in attrs:
            if key.lower() == "href" and val:
                self.hrefs.append(val.strip())


def discover_al_election_data_links(
    html: str,
    *,
    base_url: str = AL_ELECTION_DATA_INDEX_URL,
) -> dict[str, list[str]]:
    """Extract ALVR workbooks, 2018 race turnout XLSX, and precinct ZIP links from index HTML."""
    parser = _HrefCollector()
    parser.feed(html)
    vr_links: list[str] = []
    race_turnout_links: list[str] = []
    precinct_zip_links: list[str] = []
    seen: set[str] = set()
    for href in parser.hrefs:
        full = parse.urljoin(base_url, href)
        if full in seen:
            continue
        low = full.lower()
        if re.search(r"alvr[-_]20\d{2}\.(xlsx|xls|csv)$", low):
            vr_links.append(full)
            seen.add(full)
        elif "totalsbyrace" in low and low.endswith((".xlsx", ".xls", ".csv")):
            race_turnout_links.append(full)
            seen.add(full)
        elif "precinct" in low and low.endswith(".zip"):
            precinct_zip_links.append(full)
            seen.add(full)
    return {
        "vr": sorted(vr_links),
        "race_turnout": sorted(race_turnout_links),
        "precinct_zips": sorted(precinct_zip_links),
    }


def resolve_al_county_fips(
    raw_name: str | None,
    *,
    extra_lookup: Mapping[tuple[str, str], str] | None = None,
) -> tuple[str | None, str]:
    """Resolve an Alabama county name to its 5-digit FIPS ``01001..01133``."""
    cleaned = (
        str(raw_name).replace("_", " ") if raw_name is not None and not pd.isna(raw_name) else ""
    )
    norm = normalize_county_name(cleaned, state_abbr="AL")
    if not norm or norm in _SUMMARY_ROW_TOKENS:
        return None, norm
    if norm in AL_COUNTY_NAME_TO_FIPS:
        return AL_COUNTY_NAME_TO_FIPS[norm], norm
    if norm in _AL_COUNTY_ALIASES:
        return _AL_COUNTY_ALIASES[norm], norm
    compact = norm.replace(" ", "")
    for key, fips in AL_COUNTY_NAME_TO_FIPS.items():
        if key.replace(" ", "") == compact:
            return fips, key
    if extra_lookup and ("AL", norm) in extra_lookup:
        return extra_lookup[("AL", norm)], norm
    return None, norm


def normalize_al_race(label: str | None) -> str:
    """Normalize Alabama self-reported race column/category labels."""
    if label is None or pd.isna(label):
        return "unknown"
    text = re.sub(r"[^A-Z0-9]+", " ", str(label).upper()).strip()
    if not text:
        return "unknown"
    if "FEDERAL" in text or text == "F":
        return "federal_only"
    if "KOREAN" in text or text == "K":
        return "korean"
    if "WHITE" in text or text == "W":
        return "white"
    if "BLACK" in text or "AFRICAN" in text or text == "B":
        return "black"
    if "HISP" in text or "LATIN" in text or text == "H":
        return "hispanic"
    if "ASIAN" in text or "PACIFIC" in text or text in {"A", "API"}:
        return "asian"
    if "INDIAN" in text or "NATIVE" in text or "AIAN" in text or text in {"I", "AI"}:
        return "aian"
    if "OTHER" in text or text == "O":
        return "other"
    if (
        "NOT IDENTIFIED" in text
        or "UNKNOWN" in text
        or "UNDESIG" in text
        or "UNSPEC" in text
        or text == "U"
    ):
        return "unknown"
    if "TOTAL" in text or "ALL" in text:
        return "all"
    return text.lower().replace(" ", "_")


def normalize_al_party(label: str | None) -> str:
    """Normalize party labels (defaulting to ``'all'`` for non-partisan AL voter registration)."""
    if label is None or pd.isna(label):
        return "all"
    text = re.sub(r"[^A-Z0-9]+", " ", str(label).upper()).strip()
    if not text or text in {"ALL", "TOTAL", "NONE", "NONPARTISAN", "NP"}:
        return "all"
    if text in {"D", "DEM", "DEMOCRAT", "DEMOCRATIC"}:
        return "dem"
    if text in {"R", "REP", "REPUBLICAN"}:
        return "rep"
    if text in {"L", "LIB", "LIBERTARIAN"}:
        return "lib"
    if text in {"I", "IND", "INDEPENDENT", "U", "UNA", "UNAFFILIATED", "NPA"}:
        return "unaffiliated"
    return "other"


def normalize_al_status(label: str | None) -> str:
    """Normalize AL registration status tokens (``active``, ``inactive``, ``total``)."""
    if label is None or pd.isna(label):
        return "total"
    text = str(label).upper()
    if "INACTIVE" in text:
        return "inactive"
    if "ACTIVE" in text:
        return "active"
    return "total"


def _parse_month_from_sheet(sheet_name: str) -> int | None:
    tokens = re.findall(r"[A-Za-z]+", str(sheet_name).upper())
    for tok in tokens:
        if tok in _MONTH_MAP:
            return _MONTH_MAP[tok]
    m_num = re.search(r"\b(0?[1-9]|1[0-2])\b", str(sheet_name))
    return int(m_num.group(1)) if m_num else None


def _infer_year_from_name(name: str, fallback: int = 2026) -> int:
    match = _YEAR_RE.search(name)
    return int(match.group(1)) if match else fallback


def _cell_text(val: object) -> str:
    if val is None or pd.isna(val):
        return ""
    return re.sub(r"\s+", " ", str(val)).strip()


def _parse_alvr_grid(
    grid: pd.DataFrame,
    *,
    year: int,
    sheet_name: str,
    source_file: str,
    extra_lookup: Mapping[tuple[str, str], str] | None = None,
) -> list[dict[str, Any]]:
    """Parse one ALVR monthly sheet/CSV grid with blank col 0-1 headers and R2=TOTAL banners."""
    if grid.empty:
        return []

    ncols = grid.shape[1]
    county_col_idx: int | None = None
    data_start_row: int | None = None

    # Locate the first row that resolves to a real AL county name.
    for r_idx in range(min(len(grid), 40)):
        row_vals = grid.iloc[r_idx].tolist()
        for c_idx in range(min(ncols, 4)):
            fips, _ = resolve_al_county_fips(_cell_text(row_vals[c_idx]), extra_lookup=extra_lookup)
            if fips is not None:
                county_col_idx = c_idx
                data_start_row = r_idx
                break
        if data_start_row is not None:
            break

    if county_col_idx is None or data_start_row is None:
        return []

    # Build combined column headers from up to 5 rows above the first county row,
    # skipping numeric summary rows (e.g., R2=TOTAL above Autauga) and forward-filling
    # merged super-headers (e.g. ACTIVE / INACTIVE / TOTAL) across columns.
    header_start = max(0, data_start_row - 5)
    header_rows: list[list[str]] = []
    for r_idx in range(header_start, data_start_row):
        raw_texts = [_cell_text(v) for v in grid.iloc[r_idx].tolist()]
        non_empty = [t for t in raw_texts if t]
        if not non_empty:
            continue
        # Skip pure title banner rows (single long string like "ALABAMA VOTER REGISTRATION...")
        if len(non_empty) == 1 and len(non_empty[0]) > 25 and "COUNTY" not in non_empty[0].upper():
            continue
        # Skip top summary/TOTAL data rows (e.g., R2=TOTAL followed by numeric statewide totals)
        numeric_cells = sum(
            1 for t in non_empty if re.fullmatch(r"[\d,]+(?:\.\d+)?%?", t) is not None
        )
        first_up = raw_texts[county_col_idx].upper() if county_col_idx < len(raw_texts) else ""
        if first_up in (_SUMMARY_ROW_TOKENS - {"COUNTY"}) or (
            numeric_cells >= 2 and numeric_cells >= len(non_empty) / 2
        ):
            continue
        header_rows.append(raw_texts)

    # Forward-fill super-header rows (all rows except the lowest detail header row)
    ffilled_rows: list[list[str]] = []
    for row_pos, rtexts in enumerate(header_rows):
        if row_pos < len(header_rows) - 1:
            carried: list[str] = []
            last = ""
            for c_idx, txt in enumerate(rtexts):
                if c_idx <= county_col_idx:
                    carried.append(txt)
                    continue
                if txt:
                    last = txt
                carried.append(last)
            ffilled_rows.append(carried)
        else:
            ffilled_rows.append(rtexts)

    col_meta: list[tuple[int, str, str, str]] = []
    for c_idx in range(ncols):
        if c_idx == county_col_idx:
            continue
        parts = [row[c_idx] for row in ffilled_rows if c_idx < len(row) and row[c_idx]]
        combined = " ".join(parts).strip()
        if not combined:
            continue
        up = combined.upper()
        # Identify whether this column is a county code/metadata col rather than a count col
        if any(tok in up for tok in ("COUNTY", "FIPS", "CODE", "PCT", "PERCENT", "%", "SHARE")):
            continue
        status = normalize_al_status(combined)
        race = normalize_al_race(combined)
        party = "all"
        if any(tok in up for tok in ("DEM", "REP", "LIB", "UNAFF", "INDEP")):
            party = normalize_al_party(combined)
        col_meta.append((c_idx, status, race, party))

    if not col_meta:
        return []

    report_month = _parse_month_from_sheet(sheet_name)
    records: list[dict[str, Any]] = []
    seen_keys: set[tuple[str, str, str, str]] = set()

    for r_idx in range(data_start_row, len(grid)):
        row_vals = grid.iloc[r_idx].tolist()
        raw_county = _cell_text(row_vals[county_col_idx])
        fips, norm_county = resolve_al_county_fips(raw_county, extra_lookup=extra_lookup)
        if fips is None:
            continue
        for c_idx, status, race, party in col_meta:
            raw_val = row_vals[c_idx]
            txt = _cell_text(raw_val)
            if not txt:
                continue
            vals, _ = parse_int_or_redacted(pd.Series([txt]))
            ival = vals.iloc[0]
            if pd.isna(ival):
                continue
            key = (fips, status, race, party)
            if key in seen_keys:
                continue
            seen_keys.add(key)
            records.append(
                {
                    "Year": int(year),
                    "report_month": report_month,
                    "sheet_name": str(sheet_name).strip(),
                    "State_Abbr": "AL",
                    "county_fips_2022": fips,
                    "county_name": norm_county,
                    "registration_status": status,
                    "race_group": race,
                    "party_group": party,
                    "voter_count": int(ival),
                    "source_file": source_file,
                }
            )
    return records


def parse_al_vr_workbook(
    path: Path,
    *,
    year: int | None = None,
    extra_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Parse an ALVR Excel (``.xlsx``/``.xls`` via calamine) or CSV file to tidy county x race."""
    src = Path(path)
    eff_year = year if year is not None else _infer_year_from_name(src.name)
    all_records: list[dict[str, Any]] = []

    if src.suffix.lower() == ".csv":
        enc = detect_text_encoding(src)
        grid = pd.read_csv(src, header=None, dtype=str, encoding=enc, keep_default_na=False)
        all_records.extend(
            _parse_alvr_grid(
                grid,
                year=eff_year,
                sheet_name=src.stem,
                source_file=src.name,
                extra_lookup=extra_lookup,
            )
        )
    else:
        for sheet in list_excel_sheets_calamine(src):
            grid = read_excel_calamine(src, sheet_name=sheet, header=None, dtype=object)
            all_records.extend(
                _parse_alvr_grid(
                    grid,
                    year=eff_year,
                    sheet_name=sheet,
                    source_file=src.name,
                    extra_lookup=extra_lookup,
                )
            )

    if not all_records:
        return apply_arrow_schema(pd.DataFrame(), AL_VR_RACE_MONTHLY_SCHEMA)
    df = pd.DataFrame(all_records)
    df = df.sort_values(
        ["Year", "sheet_name", "county_fips_2022", "registration_status", "race_group"],
        kind="mergesort",
    ).reset_index(drop=True)
    return apply_arrow_schema(df, AL_VR_RACE_MONTHLY_SCHEMA)


def parse_al_2018_race_turnout(
    path: Path,
    *,
    year: int = 2018,
    election_type: str = "general",
    extra_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Parse ``2018GeneralTotalsByRace.xlsx`` (or CSV) via calamine into county x race turnout."""
    src = Path(path)
    if src.suffix.lower() == ".csv":
        enc = detect_text_encoding(src)
        grid = pd.read_csv(src, header=None, dtype=str, encoding=enc, keep_default_na=False)
    else:
        sheets = list_excel_sheets_calamine(src)
        grid = read_excel_calamine(src, sheet_name=sheets[0], header=None, dtype=object)

    if grid.empty:
        return apply_arrow_schema(pd.DataFrame(), AL_TURNOUT_RACE_2018_SCHEMA)

    # Locate first county row & header rows above it
    county_col_idx: int | None = None
    data_start_row: int | None = None
    for r_idx in range(min(len(grid), 30)):
        row_vals = grid.iloc[r_idx].tolist()
        for c_idx in range(min(grid.shape[1], 3)):
            fips, _ = resolve_al_county_fips(_cell_text(row_vals[c_idx]), extra_lookup=extra_lookup)
            if fips is not None:
                county_col_idx = c_idx
                data_start_row = r_idx
                break
        if data_start_row is not None:
            break

    if county_col_idx is None or data_start_row is None:
        return apply_arrow_schema(pd.DataFrame(), AL_TURNOUT_RACE_2018_SCHEMA)

    header_start = max(0, data_start_row - 3)
    raw_headers = [
        [_cell_text(v) for v in grid.iloc[r].tolist()] for r in range(header_start, data_start_row)
    ]
    col_labels: list[str] = []
    for c_idx in range(grid.shape[1]):
        parts = [row[c_idx] for row in raw_headers if c_idx < len(row) and row[c_idx]]
        col_labels.append(" ".join(parts).strip())

    # Detect tall format (County, Race, Registered, Voted) vs wide format (County, Total White, ...)
    low_headers = [lbl.lower() for lbl in col_labels]
    race_col_idx = next(
        (
            i
            for i, h in enumerate(low_headers)
            if i != county_col_idx
            and h in {"race", "race group", "race_group", "race/ethnicity", "voter race"}
        ),
        None,
    )

    records: list[dict[str, Any]] = []
    if race_col_idx is not None:
        reg_idx = next((i for i, h in enumerate(low_headers) if "reg" in h), None)
        voted_idx = next(
            (
                i
                for i, h in enumerate(low_headers)
                if any(k in h for k in ("vot", "ballot", "cast"))
            ),
            None,
        )
        for r_idx in range(data_start_row, len(grid)):
            row_vals = grid.iloc[r_idx].tolist()
            fips, norm_county = resolve_al_county_fips(
                _cell_text(row_vals[county_col_idx]), extra_lookup=extra_lookup
            )
            if fips is None:
                continue
            race = normalize_al_race(_cell_text(row_vals[race_col_idx]))
            reg_val = None
            if reg_idx is not None and _cell_text(row_vals[reg_idx]):
                rv, _ = parse_int_or_redacted(pd.Series([_cell_text(row_vals[reg_idx])]))
                reg_val = None if pd.isna(rv.iloc[0]) else int(rv.iloc[0])
            ballot_val = None
            if voted_idx is not None and _cell_text(row_vals[voted_idx]):
                bv, _ = parse_int_or_redacted(pd.Series([_cell_text(row_vals[voted_idx])]))
                ballot_val = None if pd.isna(bv.iloc[0]) else int(bv.iloc[0])
            if ballot_val is None and reg_val is None:
                continue
            records.append(
                {
                    "Year": int(year),
                    "election_type": election_type,
                    "State_Abbr": "AL",
                    "county_fips_2022": fips,
                    "county_name": norm_county,
                    "race_group": race,
                    "registered_voters": reg_val,
                    "ballots_cast": ballot_val,
                    "source_file": src.name,
                }
            )
    else:
        # Wide format: columns are race totals (and optional registered/voted suffixes)
        race_cols: dict[str, dict[str, int]] = {}
        for c_idx, lbl in enumerate(col_labels):
            if c_idx == county_col_idx or not lbl:
                continue
            up = lbl.upper()
            if any(tok in up for tok in ("PCT", "PERCENT", "%", "SHARE", "RATE")):
                continue
            race = normalize_al_race(lbl)
            metric = "registered_voters" if "REG" in up and "FEDERAL" not in up else "ballots_cast"
            race_cols.setdefault(race, {})[metric] = c_idx

        for r_idx in range(data_start_row, len(grid)):
            row_vals = grid.iloc[r_idx].tolist()
            fips, norm_county = resolve_al_county_fips(
                _cell_text(row_vals[county_col_idx]), extra_lookup=extra_lookup
            )
            if fips is None:
                continue
            for race, m_map in race_cols.items():
                reg_val = None
                if "registered_voters" in m_map:
                    txt = _cell_text(row_vals[m_map["registered_voters"]])
                    if txt:
                        rv, _ = parse_int_or_redacted(pd.Series([txt]))
                        reg_val = None if pd.isna(rv.iloc[0]) else int(rv.iloc[0])
                ballot_val = None
                if "ballots_cast" in m_map:
                    txt = _cell_text(row_vals[m_map["ballots_cast"]])
                    if txt:
                        bv, _ = parse_int_or_redacted(pd.Series([txt]))
                        ballot_val = None if pd.isna(bv.iloc[0]) else int(bv.iloc[0])
                if ballot_val is None and reg_val is None:
                    continue
                records.append(
                    {
                        "Year": int(year),
                        "election_type": election_type,
                        "State_Abbr": "AL",
                        "county_fips_2022": fips,
                        "county_name": norm_county,
                        "race_group": race,
                        "registered_voters": reg_val,
                        "ballots_cast": ballot_val,
                        "source_file": src.name,
                    }
                )

    if not records:
        return apply_arrow_schema(pd.DataFrame(), AL_TURNOUT_RACE_2018_SCHEMA)
    df = pd.DataFrame(records)
    df["turnout_rate"] = safe_rate(df["ballots_cast"], df["registered_voters"])
    df = (
        df.drop_duplicates(
            subset=["Year", "election_type", "county_fips_2022", "race_group"], keep="first"
        )
        .sort_values(["Year", "county_fips_2022", "race_group"], kind="mergesort")
        .reset_index(drop=True)
    )
    return apply_arrow_schema(df, AL_TURNOUT_RACE_2018_SCHEMA)


def _infer_al_county_from_member(
    member_name: str,
    *,
    extra_lookup: Mapping[tuple[str, str], str] | None = None,
) -> tuple[str | None, str]:
    """Infer AL county FIPS from a per-county precinct file name like ``Autauga.xls``."""
    stem = Path(member_name).stem
    cleaned = re.sub(r"(?i)(20\d{2}|precinct|results|general|primary|election|county)", " ", stem)
    cleaned = re.sub(r"[_\-\d]+", " ", cleaned).strip()
    fips, norm = resolve_al_county_fips(cleaned, extra_lookup=extra_lookup)
    if fips is not None:
        return fips, norm
    # Try longest matching county substring
    up_stem = re.sub(r"[^A-Z]+", " ", stem.upper()).strip()
    for county_key in sorted(AL_COUNTY_NAME_TO_FIPS, key=len, reverse=True):
        if county_key in up_stem:
            return AL_COUNTY_NAME_TO_FIPS[county_key], county_key
    return None, norm


def _parse_single_al_precinct_table(
    raw_df: pd.DataFrame,
    *,
    year: int,
    election_type: str,
    county_fips: str,
    county_name: str,
    source_file: str,
) -> list[dict[str, Any]]:
    """Parse one AL wide-transposed per-county precinct workbook/CSV into long rows."""
    if raw_df.empty:
        return []
    df = raw_df.copy()
    df.columns = [_cell_text(c) for c in df.columns]
    cols = list(df.columns)
    low_cols = [c.lower() for c in cols]

    # Identify metadata columns (Contest Title, Party, Candidate) vs precinct columns
    contest_col = next(
        (c for c, lc in zip(cols, low_cols, strict=True) if "contest" in lc or "office" in lc),
        cols[0],
    )
    party_col = next((c for c, lc in zip(cols, low_cols, strict=True) if "party" in lc), None)
    choice_col = next(
        (
            c
            for c, lc in zip(cols, low_cols, strict=True)
            if any(k in lc for k in ("candidate", "choice", "selection"))
        ),
        None,
    )
    meta_cols = {c for c in (contest_col, party_col, choice_col) if c is not None}
    precinct_cols = [
        c for c in cols if c and c not in meta_cols and not c.lower().startswith("unnamed")
    ]
    if not precinct_cols:
        return []

    records: list[dict[str, Any]] = []
    for row in df.itertuples(index=False):
        row_map = dict(zip(cols, row, strict=True))
        contest = _cell_text(row_map.get(contest_col))
        if not contest:
            continue
        party_raw = _cell_text(row_map.get(party_col)) if party_col else ""
        choice = _cell_text(row_map.get(choice_col)) if choice_col else contest
        if not choice:
            choice = contest
        contest_up = contest.upper()
        choice_up = choice.upper()
        is_blank_row = "BALLOTS CAST" in contest_up and "BLANK" in (contest_up + " " + choice_up)
        is_reg_total_row = "REGISTERED VOTERS" in contest_up and "TOTAL" in (
            contest_up + " " + choice_up
        )

        for pct_col in precinct_cols:
            raw_v = row_map.get(pct_col)
            txt = _cell_text(raw_v)
            if not txt:
                continue
            vals, _ = parse_int_or_redacted(pd.Series([txt]))
            ival = vals.iloc[0]
            if pd.isna(ival):
                continue
            votes = int(ival)
            records.append(
                {
                    "Year": int(year),
                    "election_type": election_type,
                    "State_Abbr": "AL",
                    "county_fips_2022": county_fips,
                    "county_name": county_name,
                    "precinct_name": pct_col.strip(),
                    "contest_name": contest,
                    "party_group": normalize_al_party(party_raw),
                    "choice_label": choice,
                    "votes": votes,
                    "is_blank_ballots_row": bool(is_blank_row),
                    "is_zero_reg_sentinel": bool(is_reg_total_row and votes == 0),
                    "source_file": source_file,
                }
            )
    return records


def parse_al_precinct_zip(
    zip_path: Path,
    *,
    year: int | None = None,
    election_type: str = "general",
    extra_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Parse an AL 67-county precinct results ZIP (wide-transposed ``.xls``/``.xlsx``/``.csv``)."""
    src = Path(zip_path)
    eff_year = year if year is not None else _infer_year_from_name(src.name)
    all_records: list[dict[str, Any]] = []

    with zipfile.ZipFile(src) as zf, tempfile.TemporaryDirectory(prefix="al_pct_") as tmp_dir:
        tmp_root = Path(tmp_dir)
        for member in sorted(zf.namelist()):
            if member.endswith("/") or "__MACOSX" in member or Path(member).name.startswith("."):
                continue
            suffix = Path(member).suffix.lower()
            if suffix not in {".xls", ".xlsx", ".csv"}:
                continue
            county_fips, county_name = _infer_al_county_from_member(
                member, extra_lookup=extra_lookup
            )
            if county_fips is None:
                logger.warning(f"Skipping unrecognized AL precinct ZIP member: {member}")
                continue
            out_member = tmp_root / Path(member).name
            out_member.write_bytes(zf.read(member))
            if suffix == ".csv":
                enc = detect_text_encoding(out_member)
                raw_df = pd.read_csv(out_member, dtype=str, encoding=enc, keep_default_na=False)
            else:
                sheets = list_excel_sheets_calamine(out_member)
                raw_df = read_excel_calamine(out_member, sheet_name=sheets[0], dtype=object)
            all_records.extend(
                _parse_single_al_precinct_table(
                    raw_df,
                    year=eff_year,
                    election_type=election_type,
                    county_fips=county_fips,
                    county_name=county_name,
                    source_file=f"{src.name}:{Path(member).name}",
                )
            )

    if not all_records:
        return apply_arrow_schema(pd.DataFrame(), AL_PRECINCT_RESULTS_SCHEMA)
    df = pd.DataFrame(all_records)
    df = (
        df.drop_duplicates(
            subset=[
                "Year",
                "election_type",
                "county_fips_2022",
                "precinct_name",
                "contest_name",
                "party_group",
                "choice_label",
            ],
            keep="first",
        )
        .sort_values(
            ["Year", "county_fips_2022", "precinct_name", "contest_name", "choice_label"],
            kind="mergesort",
        )
        .reset_index(drop=True)
    )
    return apply_arrow_schema(df, AL_PRECINCT_RESULTS_SCHEMA)


def _emit_table_with_odcs(
    df: pd.DataFrame,
    out_pq: Path,
    spec_key: str,
    *,
    source_urls: Sequence[str],
    raw_sha256: Mapping[str, str],
    extra_meta: Mapping[str, Any] | None = None,
) -> tuple[Path, Path]:
    pq_path, rec_path = write_parquet_with_receipt(
        df,
        out_pq,
        source_urls=source_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_sha256,
        extra_meta={"connector": CONNECTOR_NAME, **dict(extra_meta or {})},
    )
    verify_parquet_receipt(pq_path)
    contract = build_odcs_contract_from_parquet(pq_path, DATASET_SPECS[spec_key])
    assert_odcs_arrow_parity(pq_path, contract)
    write_odcs_contract(contract, pq_path.with_suffix(".odcs.json"))
    return pq_path, rec_path


def run_race_al(
    *,
    data_dir: Path | None = None,
    vr_urls: Sequence[str] | None = None,
    raw_vr_paths: Sequence[Path] | None = None,
    turnout_2018_url: str | None = AL_2018_RACE_TURNOUT_URL,
    raw_turnout_2018_path: Path | None = None,
    precinct_zip_urls: Sequence[str] | None = None,
    raw_precinct_zip_paths: Sequence[Path] | None = None,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
    timeout: float = 60.0,
) -> AlRaceBuildResult:
    """Download/parse AL VR race workbooks, 2018 race turnout, and optional precinct ZIPs."""
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    extra_lookup = load_eavs_county_lookup(paths.data_dir)

    # 1. Monthly VR by race
    vr_out = paths.external_dir / AL_VR_PARQUET_FILENAME
    vr_pq: Path | None = None
    vr_rec: Path | None = None
    vr_rows = 0

    eff_vr_urls = (
        list(vr_urls) if vr_urls is not None else ([AL_VR_2026_URL] if raw_vr_paths is None else [])
    )
    if raw_vr_paths is not None:
        vr_files = [(Path(p), file_sha256(Path(p)), Path(p).name) for p in raw_vr_paths]
        vr_src_urls = [str(p) for p in raw_vr_paths]
    elif (
        offline
        and not any((paths.raw_dir / Path(u).name).is_file() for u in eff_vr_urls)
        and vr_out.is_file()
    ):
        receipt = verify_parquet_receipt(vr_out)
        vr_pq, vr_rec, vr_rows = vr_out, receipt_path_for(vr_out), int(receipt["row_count"])
        vr_files = []
        vr_src_urls = eff_vr_urls
    else:
        vr_files = []
        vr_src_urls = eff_vr_urls
        for u in eff_vr_urls:
            fname = Path(parse.urlparse(u).path).name or "ALVR.xlsx"
            kind = (
                "xls"
                if fname.lower().endswith(".xls")
                else ("csv" if fname.lower().endswith(".csv") else "xlsx")
            )
            p, sha = fetch_with_content_guard(
                u,
                paths.raw_dir / fname,
                tier=CONNECTOR_TIER,
                expected_kind=kind,
                transport=transport,
                timeout=timeout,
                offline=offline,
                label=f"AL VR {fname}",
            )
            vr_files.append((p, sha, fname))

    if vr_files:
        frames = [parse_al_vr_workbook(p, extra_lookup=extra_lookup) for p, _, _ in vr_files]
        vr_df = (
            pd.concat(frames, ignore_index=True)
            if frames
            else apply_arrow_schema(pd.DataFrame(), AL_VR_RACE_MONTHLY_SCHEMA)
        )
        vr_df = apply_arrow_schema(vr_df, AL_VR_RACE_MONTHLY_SCHEMA)
        vr_pq, vr_rec = _emit_table_with_odcs(
            vr_df,
            vr_out,
            "al_vr_race_monthly",
            source_urls=vr_src_urls,
            raw_sha256={fn: sha for _, sha, fn in vr_files},
        )
        vr_rows = len(vr_df)

    # 2. 2018 race turnout XLSX
    t18_out = paths.external_dir / AL_TURNOUT_2018_PARQUET_FILENAME
    t18_pq: Path | None = None
    t18_rec: Path | None = None
    t18_rows = 0
    if raw_turnout_2018_path is not None:
        p18 = Path(raw_turnout_2018_path)
        sha18 = file_sha256(p18)
        t18_df = parse_al_2018_race_turnout(p18, extra_lookup=extra_lookup)
        t18_pq, t18_rec = _emit_table_with_odcs(
            t18_df,
            t18_out,
            "al_turnout_race_2018",
            source_urls=[turnout_2018_url or str(p18)],
            raw_sha256={p18.name: sha18},
        )
        t18_rows = len(t18_df)
    elif turnout_2018_url:
        fname18 = Path(parse.urlparse(turnout_2018_url).path).name or "2018GeneralTotalsByRace.xlsx"
        dest18 = paths.raw_dir / fname18
        if offline and not dest18.is_file() and t18_out.is_file():
            rec18 = verify_parquet_receipt(t18_out)
            t18_pq, t18_rec, t18_rows = t18_out, receipt_path_for(t18_out), int(rec18["row_count"])
        else:
            p18, sha18 = fetch_with_content_guard(
                turnout_2018_url,
                dest18,
                tier=CONNECTOR_TIER,
                expected_kind="xlsx",
                transport=transport,
                timeout=timeout,
                offline=offline,
                label="AL 2018 General Totals By Race",
            )
            t18_df = parse_al_2018_race_turnout(p18, extra_lookup=extra_lookup)
            t18_pq, t18_rec = _emit_table_with_odcs(
                t18_df,
                t18_out,
                "al_turnout_race_2018",
                source_urls=[turnout_2018_url],
                raw_sha256={p18.name: sha18},
            )
            t18_rows = len(t18_df)

    # 3. Precinct ZIPs (optional unless URLs/paths provided)
    pct_out = paths.external_dir / AL_PRECINCT_PARQUET_FILENAME
    pct_pq: Path | None = None
    pct_rec: Path | None = None
    pct_rows = 0
    if raw_precinct_zip_paths is not None or precinct_zip_urls is not None:
        pct_files: list[tuple[Path, str, str]] = []
        pct_src_urls: list[str] = []
        if raw_precinct_zip_paths is not None:
            pct_files = [
                (Path(p), file_sha256(Path(p)), Path(p).name) for p in raw_precinct_zip_paths
            ]
            pct_src_urls = [str(p) for p in raw_precinct_zip_paths]
        else:
            eff_pct_urls = list(precinct_zip_urls or ())
            pct_src_urls = eff_pct_urls
            if (
                offline
                and not any(
                    (paths.raw_dir / parse.unquote(Path(parse.urlparse(u).path).name)).is_file()
                    for u in eff_pct_urls
                )
                and pct_out.is_file()
            ):
                rec_p = verify_parquet_receipt(pct_out)
                pct_pq, pct_rec, pct_rows = (
                    pct_out,
                    receipt_path_for(pct_out),
                    int(rec_p["row_count"]),
                )
            else:
                for u in eff_pct_urls:
                    fname = parse.unquote(Path(parse.urlparse(u).path).name) or "al_precinct.zip"
                    p, sha = fetch_with_content_guard(
                        u,
                        paths.raw_dir / fname,
                        tier=CONNECTOR_TIER,
                        expected_kind="zip",
                        transport=transport,
                        timeout=timeout,
                        offline=offline,
                        label=f"AL Precinct ZIP {fname}",
                    )
                    pct_files.append((p, sha, fname))
        if pct_files:
            pct_frames = [
                parse_al_precinct_zip(p, extra_lookup=extra_lookup) for p, _, _ in pct_files
            ]
            pct_df = (
                pd.concat(pct_frames, ignore_index=True)
                if pct_frames
                else apply_arrow_schema(pd.DataFrame(), AL_PRECINCT_RESULTS_SCHEMA)
            )
            pct_df = apply_arrow_schema(pct_df, AL_PRECINCT_RESULTS_SCHEMA)
            pct_pq, pct_rec = _emit_table_with_odcs(
                pct_df,
                pct_out,
                "al_precinct_results",
                source_urls=pct_src_urls,
                raw_sha256={fn: sha for _, sha, fn in pct_files},
            )
            pct_rows = len(pct_df)

    logger.success(
        f"AL race build complete: vr_rows={vr_rows}, turnout_2018_rows={t18_rows}, "
        f"precinct_rows={pct_rows}"
    )
    return AlRaceBuildResult(
        paths=paths,
        vr_parquet=vr_pq,
        vr_receipt=vr_rec,
        turnout_2018_parquet=t18_pq,
        turnout_2018_receipt=t18_rec,
        precinct_parquet=pct_pq,
        precinct_receipt=pct_rec,
        vr_row_count=vr_rows,
        turnout_2018_row_count=t18_rows,
        precinct_row_count=pct_rows,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Build Alabama self-reported race VR, 2018 turnout, and precinct Parquets."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root data directory.")
    parser.add_argument(
        "--include-precincts", action="store_true", help="Also fetch 2024G/2026G precinct ZIPs."
    )
    parser.add_argument("--skip-downloads", action="store_true", help="Offline mode.")
    args = parser.parse_args(argv)
    run_race_al(
        data_dir=args.data_dir,
        precinct_zip_urls=(
            [AL_PRECINCT_2024G_ZIP_URL, AL_PRECINCT_2026G_ZIP_URL]
            if args.include_precincts
            else None
        ),
        offline=args.skip_downloads,
    )


__all__ = [
    "AL_2018_RACE_TURNOUT_URL",
    "AL_COUNTY_NAME_TO_FIPS",
    "AL_ELECTION_DATA_INDEX_URL",
    "AL_PRECINCT_2024G_ZIP_URL",
    "AL_PRECINCT_2026G_ZIP_URL",
    "AL_PRECINCT_RESULTS_SCHEMA",
    "AL_TURNOUT_RACE_2018_SCHEMA",
    "AL_VR_2026_URL",
    "AL_VR_RACE_MONTHLY_SCHEMA",
    "AlRaceBuildResult",
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "discover_al_election_data_links",
    "normalize_al_party",
    "normalize_al_race",
    "normalize_al_status",
    "parse_al_2018_race_turnout",
    "parse_al_precinct_zip",
    "parse_al_vr_workbook",
    "resolve_al_county_fips",
    "run_race_al",
]

if __name__ == "__main__":
    main()
