"""Tier A zero-key connector for Louisiana parish-level race/party/gender registration Excel files.

Targets the Louisiana Secretary of State ``electionstatistics.sos.la.gov`` statewide monthly
registration workbooks (``statewide/YYYY_MMDD_sta_comb.xlsx`` and legacy ``.xls``, both read via
``python-calamine``):
- Sheet 1: 64-parish self-reported Race x Party registration totals (with clean ``'ACADIA - 01'``
  or ``'ACADIA PAR\xa001'`` parish identifiers normalized to Census FIPS ``22001..22127``).
- Sheet 2: 64-parish Age x Gender registration totals.

Normalizes ``"PARISH"`` / ``"PAR"`` suffixes, non-breaking spaces (``\xa0``), and trailing 2-digit
parish codes, while dropping statewide summary rows to avoid 2x double-counting.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from html.parser import HTMLParser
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
    list_excel_sheets_calamine,
    load_eavs_county_lookup,
    normalize_county_name,
    parse_int_or_redacted,
    read_excel_calamine,
)
from eavs.io import apply_arrow_schema, file_sha256

CONNECTOR_NAME: str = "state_admin_race_la"
CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "state_admin/race_la"

LA_STATEWIDE_INDEX_URL: str = (
    "https://electionstatistics.sos.la.gov/default.aspx?"
    "Stats=Registration_Statistics&Type=Statewide"
)
LA_STATEWIDE_DEFAULT_URL: str = (
    "https://electionstatistics.sos.la.gov/Data/Registration_Statistics/"
    "statewide/2026_1201_sta_comb.xlsx"
)

LA_RACE_PARTY_PARQUET: str = "la_vr_race_party.parquet"
LA_GENDER_AGE_PARQUET: str = "la_vr_gender_age.parquet"

# Authoritative Census 2022 5-digit FIPS for all 64 Louisiana parishes (22001..22127).
LA_PARISH_NAME_TO_FIPS: dict[str, str] = {
    "ACADIA": "22001",
    "ALLEN": "22003",
    "ASCENSION": "22005",
    "ASSUMPTION": "22007",
    "AVOYELLES": "22009",
    "BEAUREGARD": "22011",
    "BIENVILLE": "22013",
    "BOSSIER": "22015",
    "CADDO": "22017",
    "CALCASIEU": "22019",
    "CALDWELL": "22021",
    "CAMERON": "22023",
    "CATAHOULA": "22025",
    "CLAIBORNE": "22027",
    "CONCORDIA": "22029",
    "DE SOTO": "22031",
    "EAST BATON ROUGE": "22033",
    "EAST CARROLL": "22035",
    "EAST FELICIANA": "22037",
    "EVANGELINE": "22039",
    "FRANKLIN": "22041",
    "GRANT": "22043",
    "IBERIA": "22045",
    "IBERVILLE": "22047",
    "JACKSON": "22049",
    "JEFFERSON": "22051",
    "JEFFERSON DAVIS": "22053",
    "LAFAYETTE": "22055",
    "LAFOURCHE": "22057",
    "LASALLE": "22059",
    "LINCOLN": "22061",
    "LIVINGSTON": "22063",
    "MADISON": "22065",
    "MOREHOUSE": "22067",
    "NATCHITOCHES": "22069",
    "ORLEANS": "22071",
    "OUACHITA": "22073",
    "PLAQUEMINES": "22075",
    "POINTE COUPEE": "22077",
    "RAPIDES": "22079",
    "RED RIVER": "22081",
    "RICHLAND": "22083",
    "SABINE": "22085",
    "ST BERNARD": "22087",
    "ST CHARLES": "22089",
    "ST HELENA": "22091",
    "ST JAMES": "22093",
    "ST JOHN THE BAPTIST": "22095",
    "ST LANDRY": "22097",
    "ST MARTIN": "22099",
    "ST MARY": "22101",
    "ST TAMMANY": "22103",
    "TANGIPAHOA": "22105",
    "TENSAS": "22107",
    "TERREBONNE": "22109",
    "UNION": "22111",
    "VERMILION": "22113",
    "VERNON": "22115",
    "WASHINGTON": "22117",
    "WEBSTER": "22119",
    "WEST BATON ROUGE": "22121",
    "WEST CARROLL": "22123",
    "WEST FELICIANA": "22125",
    "WINN": "22127",
}

_LA_PARISH_ALIASES: dict[str, str] = {
    "DESOTO": "22031",
    "LA SALLE": "22059",
    "E BATON ROUGE": "22033",
    "E CARROLL": "22035",
    "E FELICIANA": "22037",
    "W BATON ROUGE": "22121",
    "W CARROLL": "22123",
    "W FELICIANA": "22125",
    "JEFF DAVIS": "22053",
    "ST JOHN": "22095",
    "ST JOHN BAPTIST": "22095",
    "SAINT BERNARD": "22087",
    "SAINT CHARLES": "22089",
    "SAINT HELENA": "22091",
    "SAINT JAMES": "22093",
    "SAINT JOHN THE BAPTIST": "22095",
    "SAINT LANDRY": "22097",
    "SAINT MARTIN": "22099",
    "SAINT MARY": "22101",
    "SAINT TAMMANY": "22103",
}

_LA_SUMMARY_TOKENS: frozenset[str] = frozenset(
    {
        "TOTAL",
        "TOTALS",
        "STATE TOTAL",
        "STATE TOTALS",
        "STATEWIDE",
        "STATEWIDE TOTAL",
        "GRAND TOTAL",
        "LOUISIANA",
        "PARISH",
    }
)

_PARISH_SUFFIX_CODE_RE = re.compile(r"(?:\s*[-–]\s*|\s+PAR(?:ISH)?\s*|\s+)(\d{2})\s*$", re.I)
_SNAPSHOT_DATE_RE = re.compile(r"(20\d{2})[_-](\d{2})(\d{2})")
_GEO_REL = (
    RelationshipSpec(
        from_columns=("county_fips_2022",),
        to_dataset="dim_county_2022",
        to_columns=("county_fips_2022",),
        relationship_type="foreignKey",
        cardinality="many_to_one",
        description="Bitemporal county bridge to EAVS jurisdictions (64 Louisiana parishes).",
    ),
)

LA_VR_RACE_PARTY_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("snapshot_date", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("parish_name", pa.string()),
        ("parish_code", pa.string()),
        ("race_group", pa.string()),
        ("party_group", pa.string()),
        ("voter_count", pa.int64()),
        ("source_file", pa.string()),
    ]
)

LA_VR_GENDER_AGE_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("snapshot_date", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("parish_name", pa.string()),
        ("parish_code", pa.string()),
        ("dimension", pa.string()),
        ("category", pa.string()),
        ("voter_count", pa.int64()),
        ("source_file", pa.string()),
    ]
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "la_vr_race_party": build_state_admin_spec(
        dataset_id="state_admin_la_vr_race_party",
        table_name="la_vr_race_party",
        tier=CONNECTOR_TIER,
        entity_grain=ENTITY_GRAIN,
        primary_key=("snapshot_date", "county_fips_2022", "race_group", "party_group"),
        relationships=_GEO_REL,
        caveats=(
            "Targets electionstatistics.sos.la.gov statewide/YYYY_MMDD_sta_comb.{xlsx,xls} "
            "workbooks (upgraded .xls -> .xlsx Nov 2026); strips 'PARISH', NBSP \\xa0, and "
            "2-digit parish codes.",
        ),
        description=(
            "Louisiana SOS monthly 64-parish voter registration counts by self-reported race "
            "and party affiliation."
        ),
    ),
    "la_vr_gender_age": build_state_admin_spec(
        dataset_id="state_admin_la_vr_gender_age",
        table_name="la_vr_gender_age",
        tier=CONNECTOR_TIER,
        entity_grain=ENTITY_GRAIN,
        primary_key=("snapshot_date", "county_fips_2022", "dimension", "category"),
        relationships=_GEO_REL,
        caveats=(
            "Parsed from Sheet 2 of statewide/YYYY_MMDD_sta_comb.{xlsx,xls}; excludes statewide "
            "total footer rows to prevent 2x double-counting.",
        ),
        description=(
            "Louisiana SOS monthly 64-parish voter registration counts by gender and age bracket."
        ),
    ),
}


@dataclass(frozen=True)
class LaRaceBuildResult:
    """Outputs and diagnostics from :func:`run_race_la`."""

    paths: CompanionPaths
    race_party_parquet: Path | None
    race_party_receipt: Path | None
    gender_age_parquet: Path | None
    gender_age_receipt: Path | None
    race_party_row_count: int
    gender_age_row_count: int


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


def discover_la_statewide_urls(
    html: str,
    *,
    base_url: str = LA_STATEWIDE_INDEX_URL,
) -> list[str]:
    """Extract ``YYYY_MMDD_sta_comb.{xlsx,xls}`` links from LA SOS statewide stats HTML."""
    parser = _HrefCollector()
    parser.feed(html)
    out: list[str] = []
    seen: set[str] = set()
    for href in parser.hrefs:
        full = parse.urljoin(base_url, href)
        if full in seen:
            continue
        if re.search(r"20\d{2}_\d{4}_sta_comb\.(xlsx|xls)$", full.lower()):
            out.append(full)
            seen.add(full)
    return sorted(out)


def _cell_text(val: object) -> str:
    if val is None or pd.isna(val):
        return ""
    return re.sub(r"\s+", " ", str(val).replace("\xa0", " ")).strip()


def resolve_la_parish_fips(
    raw_label: str | None,
    *,
    extra_lookup: Mapping[tuple[str, str], str] | None = None,
) -> tuple[str | None, str, str]:
    """Resolve an LA parish label (``'ACADIA - 01'``, ``'East Baton Rouge Parish'``) to FIPS."""
    cleaned = _cell_text(raw_label)
    if not cleaned:
        return None, "", ""
    code = ""
    m_code = _PARISH_SUFFIX_CODE_RE.search(cleaned)
    if m_code:
        code = m_code.group(1)
        cleaned = cleaned[: m_code.start()].strip()
    cleaned = re.sub(r"\s+PAR$", "", cleaned, flags=re.I).strip()
    norm = normalize_county_name(cleaned, state_abbr="LA")
    if not norm or norm in _LA_SUMMARY_TOKENS or norm.startswith("TOTAL"):
        return None, norm, code
    if norm in LA_PARISH_NAME_TO_FIPS:
        fips = LA_PARISH_NAME_TO_FIPS[norm]
        if not code:
            code = f"{(int(fips[2:]) + 1) // 2:02d}"
        return fips, norm, code
    if norm in _LA_PARISH_ALIASES:
        fips = _LA_PARISH_ALIASES[norm]
        canon = next(k for k, v in LA_PARISH_NAME_TO_FIPS.items() if v == fips)
        if not code:
            code = f"{(int(fips[2:]) + 1) // 2:02d}"
        return fips, canon, code
    compact = norm.replace(" ", "")
    for key, fips in LA_PARISH_NAME_TO_FIPS.items():
        if key.replace(" ", "") == compact:
            if not code:
                code = f"{(int(fips[2:]) + 1) // 2:02d}"
            return fips, key, code
    if extra_lookup and ("LA", norm) in extra_lookup:
        return extra_lookup[("LA", norm)], norm, code
    return None, norm, code


def _infer_snapshot_date(filename: str) -> tuple[int, str]:
    m = _SNAPSHOT_DATE_RE.search(filename)
    if m:
        yr, mo, dy = int(m.group(1)), m.group(2), m.group(3)
        return yr, f"{yr}-{mo}-{dy}"
    m_yr = re.search(r"(20\d{2})", filename)
    yr = int(m_yr.group(1)) if m_yr else 2026
    return yr, f"{yr}-01-01"


def _classify_race_party_header(header: str) -> tuple[str, str] | None:
    """Map combined multi-row Sheet 1 headers to ``(race_group, party_group)``."""
    up = re.sub(r"[^A-Z0-9]+", " ", header.upper()).strip()
    if not up or any(tok in up for tok in ("PARISH", "FIPS", "CODE", "%", "PCT", "PERCENT")):
        return None

    if "WHITE" in up:
        race = "white"
    elif "BLACK" in up or "AFRICAN" in up:
        race = "black"
    elif "HISP" in up:
        race = "hispanic"
    elif "ASIAN" in up:
        race = "asian"
    elif "INDIAN" in up or "NATIVE" in up:
        race = "aian"
    elif "OTHER RACE" in up or re.search(r"\bOTHER\b.*\b(DEM|REP|OTH|TOTAL|REG)\b", up):
        race = "other"
    elif up == "OTHER":
        race = "other"
    else:
        race = "all"

    if "DEM" in up:
        party = "dem"
    elif "REP" in up:
        party = "rep"
    elif "OTHER PARTY" in up or (race != "all" and up.endswith("OTHER")) or "OTH" in up.split():
        party = "other"
    elif "NO PARTY" in up or "NPA" in up or "UNAFF" in up:
        party = "other"
    elif "TOTAL" in up or race != "all":
        party = "all"
    else:
        party = "all"

    # Handle standalone "OTHER" under party group ("TOTAL OTHER") vs race group
    if up in {"TOTAL OTHER", "REG OTHER", "REGISTERED OTHER"}:
        race, party = "all", "other"
    return race, party


def _classify_gender_age_header(header: str) -> tuple[str, str] | None:
    """Map combined Sheet 2 headers to ``(dimension, category)``."""
    up = re.sub(r"[^A-Z0-9+]+", " ", header.upper()).strip()
    if not up or any(tok in up for tok in ("PARISH", "FIPS", "CODE", "%", "PCT", "PERCENT")):
        return None
    if "FEMALE" in up:
        return "gender", "female"
    if "MALE" in up:
        return "gender", "male"
    if "SEX" in up or "GENDER" in up:
        if "UNK" in up or "OTH" in up:
            return "gender", "unknown"
    m_range = re.search(r"(\d{2})\s*(?:TO|-|–|\s)\s*(\d{2})", up)
    if m_range:
        return "age_band", f"{m_range.group(1)}_{m_range.group(2)}"
    m_plus = re.search(r"(\d{2})\s*(?:\+|AND OVER|PLUS|UP)", up)
    if m_plus:
        return "age_band", f"{m_plus.group(1)}_plus"
    if "UNDER" in up or "18" in up:
        return "age_band", "under_20"
    if "UNKNOWN" in up or "OTHER" in up:
        return "gender", "unknown"
    if "TOTAL" in up:
        return "total", "all"
    return None


def _extract_combined_headers(
    grid: pd.DataFrame,
    *,
    county_col_idx: int,
    data_start_row: int,
) -> list[str]:
    header_start = max(0, data_start_row - 5)
    header_rows: list[list[str]] = []
    for r_idx in range(header_start, data_start_row):
        texts = [_cell_text(v) for v in grid.iloc[r_idx].tolist()]
        non_empty = [t for t in texts if t]
        if not non_empty:
            continue
        if len(non_empty) == 1 and len(non_empty[0]) > 25 and "PARISH" not in non_empty[0].upper():
            continue
        numeric_cells = sum(
            1 for t in non_empty if re.fullmatch(r"[\d,]+(?:\.\d+)?%?", t) is not None
        )
        first_up = texts[county_col_idx].upper() if county_col_idx < len(texts) else ""
        if first_up in (_LA_SUMMARY_TOKENS - {"PARISH"}) or (
            numeric_cells >= 2 and numeric_cells >= len(non_empty) / 2
        ):
            continue
        header_rows.append(texts)

    ffilled: list[list[str]] = []
    for pos, rtexts in enumerate(header_rows):
        if pos < len(header_rows) - 1:
            carried: list[str] = []
            last = ""
            for c_idx, txt in enumerate(rtexts):
                if c_idx <= county_col_idx:
                    carried.append(txt)
                    continue
                if txt:
                    last = txt
                carried.append(last)
            ffilled.append(carried)
        else:
            ffilled.append(rtexts)

    combined: list[str] = []
    for c_idx in range(grid.shape[1]):
        parts = [row[c_idx] for row in ffilled if c_idx < len(row) and row[c_idx]]
        # Deduplicate adjacent identical tokens (e.g. "TOTAL TOTAL" -> "TOTAL")
        dedup: list[str] = []
        for p in parts:
            if not dedup or dedup[-1].upper() != p.upper():
                dedup.append(p)
        combined.append(" ".join(dedup).strip())
    return combined


def _find_parish_start(
    grid: pd.DataFrame,
    *,
    extra_lookup: Mapping[tuple[str, str], str] | None = None,
) -> tuple[int | None, int | None]:
    for r_idx in range(min(len(grid), 40)):
        row_vals = grid.iloc[r_idx].tolist()
        for c_idx in range(min(grid.shape[1], 3)):
            fips, _, _ = resolve_la_parish_fips(
                _cell_text(row_vals[c_idx]), extra_lookup=extra_lookup
            )
            if fips is not None:
                return c_idx, r_idx
    return None, None


def parse_la_statewide_workbook(
    path: Path,
    *,
    extra_lookup: Mapping[tuple[str, str], str] | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Parse LA ``YYYY_MMDD_sta_comb.{xlsx,xls}`` via calamine into race/party & gender/age."""
    src = Path(path)
    year, snap_date = _infer_snapshot_date(src.name)
    sheets = list_excel_sheets_calamine(src)

    race_records: list[dict[str, Any]] = []
    ga_records: list[dict[str, Any]] = []

    if sheets:
        # Sheet 1: 64-parish Race x Party
        g1 = read_excel_calamine(src, sheet_name=sheets[0], header=None, dtype=object)
        c_idx, r_start = _find_parish_start(g1, extra_lookup=extra_lookup)
        if c_idx is not None and r_start is not None:
            headers = _extract_combined_headers(g1, county_col_idx=c_idx, data_start_row=r_start)
            col_meta: list[tuple[int, str, str]] = []
            for col_i, h in enumerate(headers):
                if col_i == c_idx:
                    continue
                cls = _classify_race_party_header(h)
                if cls is not None:
                    col_meta.append((col_i, cls[0], cls[1]))
            seen_keys: set[tuple[str, str, str]] = set()
            for r_idx in range(r_start, len(g1)):
                row_vals = g1.iloc[r_idx].tolist()
                fips, pname, pcode = resolve_la_parish_fips(
                    _cell_text(row_vals[c_idx]), extra_lookup=extra_lookup
                )
                if fips is None:
                    continue
                for col_i, race, party in col_meta:
                    txt = _cell_text(row_vals[col_i])
                    if not txt:
                        continue
                    vals, _ = parse_int_or_redacted(pd.Series([txt]))
                    if pd.isna(vals.iloc[0]):
                        continue
                    key = (fips, race, party)
                    if key in seen_keys:
                        continue
                    seen_keys.add(key)
                    race_records.append(
                        {
                            "Year": year,
                            "snapshot_date": snap_date,
                            "State_Abbr": "LA",
                            "county_fips_2022": fips,
                            "parish_name": pname,
                            "parish_code": pcode,
                            "race_group": race,
                            "party_group": party,
                            "voter_count": int(vals.iloc[0]),
                            "source_file": src.name,
                        }
                    )

    if len(sheets) >= 2:
        # Sheet 2: 64-parish Age x Gender
        g2 = read_excel_calamine(src, sheet_name=sheets[1], header=None, dtype=object)
        c_idx, r_start = _find_parish_start(g2, extra_lookup=extra_lookup)
        if c_idx is not None and r_start is not None:
            headers2 = _extract_combined_headers(g2, county_col_idx=c_idx, data_start_row=r_start)
            col_meta2: list[tuple[int, str, str]] = []
            for col_i, h in enumerate(headers2):
                if col_i == c_idx:
                    continue
                cls = _classify_gender_age_header(h)
                if cls is not None:
                    col_meta2.append((col_i, cls[0], cls[1]))
            seen_keys2: set[tuple[str, str, str]] = set()
            for r_idx in range(r_start, len(g2)):
                row_vals = g2.iloc[r_idx].tolist()
                fips, pname, pcode = resolve_la_parish_fips(
                    _cell_text(row_vals[c_idx]), extra_lookup=extra_lookup
                )
                if fips is None:
                    continue
                for col_i, dim, cat in col_meta2:
                    txt = _cell_text(row_vals[col_i])
                    if not txt:
                        continue
                    vals, _ = parse_int_or_redacted(pd.Series([txt]))
                    if pd.isna(vals.iloc[0]):
                        continue
                    key = (fips, dim, cat)
                    if key in seen_keys2:
                        continue
                    seen_keys2.add(key)
                    ga_records.append(
                        {
                            "Year": year,
                            "snapshot_date": snap_date,
                            "State_Abbr": "LA",
                            "county_fips_2022": fips,
                            "parish_name": pname,
                            "parish_code": pcode,
                            "dimension": dim,
                            "category": cat,
                            "voter_count": int(vals.iloc[0]),
                            "source_file": src.name,
                        }
                    )

    race_df = (
        pd.DataFrame(race_records)
        .sort_values(
            ["snapshot_date", "county_fips_2022", "race_group", "party_group"], kind="mergesort"
        )
        .reset_index(drop=True)
        if race_records
        else pd.DataFrame()
    )
    ga_df = (
        pd.DataFrame(ga_records)
        .sort_values(
            ["snapshot_date", "county_fips_2022", "dimension", "category"], kind="mergesort"
        )
        .reset_index(drop=True)
        if ga_records
        else pd.DataFrame()
    )
    return (
        apply_arrow_schema(race_df, LA_VR_RACE_PARTY_SCHEMA),
        apply_arrow_schema(ga_df, LA_VR_GENDER_AGE_SCHEMA),
    )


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


def run_race_la(
    *,
    data_dir: Path | None = None,
    workbook_urls: Sequence[str] | None = None,
    raw_workbook_paths: Sequence[Path] | None = None,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
    timeout: float = 60.0,
) -> LaRaceBuildResult:
    """Download/parse LA statewide monthly race/party/gender workbooks into Tier A Parquets."""
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    extra_lookup = load_eavs_county_lookup(paths.data_dir)
    rp_out = paths.external_dir / LA_RACE_PARTY_PARQUET
    ga_out = paths.external_dir / LA_GENDER_AGE_PARQUET

    eff_urls = (
        list(workbook_urls)
        if workbook_urls is not None
        else ([LA_STATEWIDE_DEFAULT_URL] if raw_workbook_paths is None else [])
    )
    files: list[tuple[Path, str, str]] = []
    src_urls: list[str] = []

    if raw_workbook_paths is not None:
        files = [(Path(p), file_sha256(Path(p)), Path(p).name) for p in raw_workbook_paths]
        src_urls = [str(p) for p in raw_workbook_paths]
    elif (
        offline
        and not any((paths.raw_dir / Path(parse.urlparse(u).path).name).is_file() for u in eff_urls)
        and rp_out.is_file()
        and ga_out.is_file()
    ):
        rec_rp = verify_parquet_receipt(rp_out)
        rec_ga = verify_parquet_receipt(ga_out)
        return LaRaceBuildResult(
            paths=paths,
            race_party_parquet=rp_out,
            race_party_receipt=receipt_path_for(rp_out),
            gender_age_parquet=ga_out,
            gender_age_receipt=receipt_path_for(ga_out),
            race_party_row_count=int(rec_rp["row_count"]),
            gender_age_row_count=int(rec_ga["row_count"]),
        )
    else:
        src_urls = eff_urls
        for u in eff_urls:
            fname = Path(parse.urlparse(u).path).name or "2026_1201_sta_comb.xlsx"
            kind = "xls" if fname.lower().endswith(".xls") else "xlsx"
            p, sha = fetch_with_content_guard(
                u,
                paths.raw_dir / fname,
                tier=CONNECTOR_TIER,
                expected_kind=kind,
                transport=transport,
                timeout=timeout,
                offline=offline,
                label=f"LA Statewide VR {fname}",
            )
            files.append((p, sha, fname))

    rp_frames: list[pd.DataFrame] = []
    ga_frames: list[pd.DataFrame] = []
    for p, _, _ in files:
        df_rp, df_ga = parse_la_statewide_workbook(p, extra_lookup=extra_lookup)
        if not df_rp.empty:
            rp_frames.append(df_rp)
        if not df_ga.empty:
            ga_frames.append(df_ga)

    rp_df = (
        apply_arrow_schema(pd.concat(rp_frames, ignore_index=True), LA_VR_RACE_PARTY_SCHEMA)
        if rp_frames
        else apply_arrow_schema(pd.DataFrame(), LA_VR_RACE_PARTY_SCHEMA)
    )
    ga_df = (
        apply_arrow_schema(pd.concat(ga_frames, ignore_index=True), LA_VR_GENDER_AGE_SCHEMA)
        if ga_frames
        else apply_arrow_schema(pd.DataFrame(), LA_VR_GENDER_AGE_SCHEMA)
    )
    shas = {fn: sha for _, sha, fn in files}
    rp_pq, rp_rec = _emit_table_with_odcs(
        rp_df, rp_out, "la_vr_race_party", source_urls=src_urls, raw_sha256=shas
    )
    ga_pq, ga_rec = _emit_table_with_odcs(
        ga_df, ga_out, "la_vr_gender_age", source_urls=src_urls, raw_sha256=shas
    )
    logger.success(f"LA race build complete: race_party={len(rp_df)}, gender_age={len(ga_df)}")
    return LaRaceBuildResult(
        paths=paths,
        race_party_parquet=rp_pq,
        race_party_receipt=rp_rec,
        gender_age_parquet=ga_pq,
        gender_age_receipt=ga_rec,
        race_party_row_count=len(rp_df),
        gender_age_row_count=len(ga_df),
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Build Louisiana 64-parish race/party and gender/age VR Parquets."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root data directory.")
    parser.add_argument("--skip-downloads", action="store_true", help="Offline mode.")
    args = parser.parse_args(argv)
    run_race_la(data_dir=args.data_dir, offline=args.skip_downloads)


__all__ = [
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "LA_PARISH_NAME_TO_FIPS",
    "LA_STATEWIDE_DEFAULT_URL",
    "LA_STATEWIDE_INDEX_URL",
    "LA_VR_GENDER_AGE_SCHEMA",
    "LA_VR_RACE_PARTY_SCHEMA",
    "LaRaceBuildResult",
    "discover_la_statewide_urls",
    "parse_la_statewide_workbook",
    "resolve_la_parish_fips",
    "run_race_la",
]

if __name__ == "__main__":
    main()
