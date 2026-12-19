"""Tier A connector for Vermont SOS archive XLSXs and Virginia 2026 VR & UOCAVA CSVs.

1. **Vermont (``sos.vermont.gov``):**
   - Statewide annual voter registration XLSX (``1974-2024_voter_registration_totals.xlsx``,
     ``NEW`` sheet — explicitly documented as statewide annual grain ONLY, NOT Town_MCD!).
   - Town-level election results XLSX
     (``2026_general_election_constitutional_amendment_questions_results.xlsx``)
     parsed via ``calamine``, stripping MS Word HTML tags (``<p class="MsoNormal">``) and
     HTML entities from ``OFFICE``, and mapping all 14 VT counties (``50001``-``50027``).
2. **Virginia (``elections.virginia.gov``):**
   - 2026 Registration Statistics precinct-by-locality CSVs under
     ``/resultsreports/registration-statistics/2026-registration-statistics/`` (UTF-8 BOM,
     quoted comma ints, EAVS UOCAVA columns ``MilitaryVoters``/``OverseasVoters``/``TempVoters``),
     mapping all 133 VA localities (95 counties + 38 independent cities, ``51001``-``51840``).
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
import csv
from dataclasses import dataclass
import html as html_lib
from pathlib import Path
import re
from typing import Any
from urllib.parse import urljoin, urlparse

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa

from companions.common import (
    CompanionPaths,
    ConnectorTier,
    assert_disk_headroom,
    assert_tier_a_url_safe,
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
    detect_text_encoding,
    list_excel_sheets_calamine,
    normalize_county_name,
    read_excel_calamine,
)
from eavs.download import blocked_network_transport, build_http_client
from eavs.io import apply_arrow_schema, clean_opt_str_scalar, write_text_atomic

CONNECTOR_NAME: str = "state_admin_vt_va"
CONNECTOR_TIER: ConnectorTier = "A"
SUBDIR: str = "state_admin/vt_va"

VT_VR_TOTALS_URL: str = (
    "https://outside.vermont.gov/dept/sos/Elections_Division/election_info_resources/"
    "elections_results_data/1974-2024_voter_registration_totals.xlsx"
)
VT_2026_TOWN_RESULTS_URL: str = (
    "https://outside.vermont.gov/dept/sos/Elections_Division/election_info_resources/"
    "elections_results_data/"
    "2026_general_election_constitutional_amendment_questions_results.xlsx"
)
VA_2026_VR_INDEX_URL: str = (
    "https://www.elections.virginia.gov/resultsreports/registration-statistics/"
    "2026-registration-statistics/"
)

# Official 14 Vermont counties (50001..50027).
VT_COUNTY_NAME_TO_FIPS: dict[str, str] = {
    "ADDISON": "50001",
    "BENNINGTON": "50003",
    "CALEDONIA": "50005",
    "CHITTENDEN": "50007",
    "ESSEX": "50009",
    "FRANKLIN": "50011",
    "GRAND ISLE": "50013",
    "LAMOILLE": "50015",
    "ORANGE": "50017",
    "ORLEANS": "50019",
    "RUTLAND": "50021",
    "WASHINGTON": "50023",
    "WINDHAM": "50025",
    "WINDSOR": "50027",
}

# Canonical 133 Virginia localities (95 counties + 38 independent cities) valid 5-digit FIPS.
VA_VALID_LOCALITY_FIPS: frozenset[str] = frozenset(
    {
        "51001",
        "51003",
        "51005",
        "51007",
        "51009",
        "51011",
        "51013",
        "51015",
        "51017",
        "51019",
        "51021",
        "51023",
        "51025",
        "51027",
        "51029",
        "51031",
        "51033",
        "51035",
        "51036",
        "51037",
        "51041",
        "51043",
        "51045",
        "51047",
        "51049",
        "51051",
        "51053",
        "51057",
        "51059",
        "51061",
        "51063",
        "51065",
        "51067",
        "51069",
        "51071",
        "51073",
        "51075",
        "51077",
        "51079",
        "51081",
        "51083",
        "51085",
        "51087",
        "51089",
        "51091",
        "51093",
        "51095",
        "51097",
        "51099",
        "51101",
        "51103",
        "51105",
        "51107",
        "51109",
        "51111",
        "51113",
        "51115",
        "51117",
        "51119",
        "51121",
        "51125",
        "51127",
        "51131",
        "51133",
        "51135",
        "51137",
        "51139",
        "51141",
        "51143",
        "51145",
        "51147",
        "51149",
        "51153",
        "51155",
        "51157",
        "51159",
        "51161",
        "51163",
        "51165",
        "51167",
        "51169",
        "51171",
        "51173",
        "51175",
        "51177",
        "51179",
        "51181",
        "51183",
        "51185",
        "51187",
        "51191",
        "51193",
        "51195",
        "51197",
        "51199",
        "51510",
        "51520",
        "51530",
        "51540",
        "51550",
        "51570",
        "51580",
        "51590",
        "51595",
        "51600",
        "51610",
        "51620",
        "51630",
        "51640",
        "51650",
        "51660",
        "51670",
        "51678",
        "51680",
        "51683",
        "51685",
        "51690",
        "51700",
        "51710",
        "51720",
        "51730",
        "51735",
        "51740",
        "51750",
        "51760",
        "51770",
        "51775",
        "51790",
        "51800",
        "51810",
        "51820",
        "51830",
        "51840",
    }
)

_HTML_TAG_RE = re.compile(r"<[^>]+>")
_VA_LOCALITY_CSV_RE = re.compile(
    r"href=['\"]([^'\"]*Daily_Registrant_Count_By_Locality[^'\"]*\.csv(?:\?[^'\"]*)?)['\"]",
    re.IGNORECASE,
)
_VA_LOC_CODE_RE = re.compile(r"Locality:\s*(\d{3})\s+(.+)", re.IGNORECASE)

VT_STATEWIDE_VR_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("registered_voters", pa.int64()),
    ("voter_turnout", pa.int64()),
    ("absentee_early_voters", pa.int64()),
    ("absentee_share", pa.float64()),
    ("voting_age_population", pa.float64()),
    ("turnout_vap_share", pa.float64()),
    ("total_population", pa.float64()),
)

VT_TOWN_RESULTS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_name", pa.string()),
    ("town_name", pa.string()),
    ("election_date", pa.string()),
    ("election_name", pa.string()),
    ("office_type", pa.string()),
    ("office_clean", pa.string()),
    ("name_on_ballot", pa.string()),
    ("party", pa.string()),
    ("votes", pa.int64()),
)

VA_VR_PRECINCTS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("snapshot_date", pa.string()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_fips_2020", pa.string()),
    ("locality_name", pa.string()),
    ("precinct_code", pa.string()),
    ("precinct_name", pa.string()),
    ("active_voters", pa.int64()),
    ("inactive_voters", pa.int64()),
    ("all_voters", pa.int64()),
    ("military_voters", pa.int64()),
    ("overseas_voters", pa.int64()),
    ("temp_voters", pa.int64()),
)

VA_VR_LOCALITIES_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("snapshot_date", pa.string()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_fips_2020", pa.string()),
    ("locality_name", pa.string()),
    ("precinct_count", pa.int64()),
    ("active_voters", pa.int64()),
    ("inactive_voters", pa.int64()),
    ("all_voters", pa.int64()),
    ("military_voters", pa.int64()),
    ("overseas_voters", pa.int64()),
    ("temp_voters", pa.int64()),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "vt_statewide_vr": build_state_admin_spec(
        dataset_id="st_vt_statewide_vr",
        table_name="vt_statewide_vr",
        tier="A",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=("Year", "State_Abbr"),
        caveats=(
            "1974-2024_voter_registration_totals.xlsx is STATEWIDE annual totals ONLY (no towns).",
        ),
        description="Vermont SOS statewide annual voter registration & turnout totals (1974-2024).",
    ),
    "vt_town_results": build_state_admin_spec(
        dataset_id="st_vt_town_results",
        table_name="vt_town_results",
        tier="A",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=("Year", "county_fips_2022", "town_name", "office_clean", "name_on_ballot"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description="Vermont 14 counties (50001-50027); watch VT_S_TOWN_FIPS_SHIFT.",
            ),
        ),
        caveats=("Strips raw MS Word HTML (<p class='MsoNormal'>) embedded in upstream OFFICE.",),
        description="Vermont SOS town-level election results parsed via calamine.",
    ),
    "va_vr_precincts": build_state_admin_spec(
        dataset_id="st_va_vr_precincts",
        table_name="va_vr_precincts",
        tier="A",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=("snapshot_date", "county_fips_2022", "precinct_code"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description="Virginia 133 localities (95 counties + 38 indep. cities).",
            ),
        ),
        description="Virginia ELECT 2026 precinct VR + UOCAVA (Military/Overseas/Temp) CSVs.",
    ),
    "va_vr_localities": build_state_admin_spec(
        dataset_id="st_va_vr_localities",
        table_name="va_vr_localities",
        tier="A",
        origin="rule",
        entity_grain="voter_aggregate",
        primary_key=("snapshot_date", "county_fips_2022"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description="Virginia 133 localities (95 counties + 38 independent cities).",
            ),
        ),
        description="Virginia ELECT 133-locality VR + UOCAVA summary derived from precinct CSVs.",
    ),
}


@dataclass(frozen=True)
class VtVaBuildResult:
    """Artifacts produced by `build_vt_va_admin`."""

    paths: CompanionPaths
    vt_vr_parquet: Path
    vt_town_parquet: Path
    va_precinct_parquet: Path
    va_locality_parquet: Path
    row_counts: dict[str, int]


def strip_word_html(text: object) -> str:
    """Strip MS Word HTML tags (`<p class='MsoNormal'>`) & unescape entities cleanly."""
    raw = clean_opt_str_scalar(text) or ""
    no_tags = _HTML_TAG_RE.sub(" ", raw)
    unescaped = html_lib.unescape(no_tags).replace("\xa0", " ")
    return re.sub(r"\s+", " ", unescaped).strip()


def _parse_int(val: object) -> int | None:
    s = clean_opt_str_scalar(val)
    if s is None or s in {"-", "--", "N/A"}:
        return None
    s = s.replace(",", "").strip()
    return int(float(s)) if s else None


def _parse_float(val: object) -> float | None:
    s = clean_opt_str_scalar(val)
    if s is None or s in {"-", "--", "N/A"}:
        return None
    s = s.replace(",", "").replace("%", "").strip()
    return float(s) if s else None


def parse_vt_statewide_vr_xlsx(xlsx_path: Path) -> pd.DataFrame:
    """Parse VT `1974-2024_voter_registration_totals.xlsx` (`NEW` sheet, statewide annual)."""
    sheets = list_excel_sheets_calamine(xlsx_path)
    target = "NEW" if "NEW" in sheets else sheets[0]
    raw = read_excel_calamine(xlsx_path, sheet_name=target, header=0)
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), VT_STATEWIDE_VR_SCHEMA)

    cols = list(raw.columns)
    records: list[dict[str, Any]] = []
    for row in raw.itertuples(index=False, name=None):
        yr_raw = clean_opt_str_scalar(row[0] if row else None)
        if not yr_raw or not re.fullmatch(r"(19|20)\d{2}(?:\.0)?", yr_raw):
            continue
        yr = int(float(yr_raw))
        records.append(
            {
                "Year": yr,
                "State_Abbr": "VT",
                "registered_voters": _parse_int(row[1] if len(cols) > 1 else None),
                "voter_turnout": _parse_int(row[2] if len(cols) > 2 else None),
                "absentee_early_voters": _parse_int(row[3] if len(cols) > 3 else None),
                "absentee_share": _parse_float(row[4] if len(cols) > 4 else None),
                "voting_age_population": _parse_float(row[5] if len(cols) > 5 else None),
                "turnout_vap_share": _parse_float(row[6] if len(cols) > 6 else None),
                "total_population": _parse_float(row[7] if len(cols) > 7 else None),
            }
        )
    df = pd.DataFrame(records)
    if not df.empty:
        df = df.sort_values("Year", kind="mergesort").reset_index(drop=True)
    return apply_arrow_schema(df, VT_STATEWIDE_VR_SCHEMA)


def parse_vt_town_results_xlsx(xlsx_path: Path, *, default_year: int = 2026) -> pd.DataFrame:
    """Parse VT town-level results XLSX, stripping MS Word HTML in `OFFICE`."""
    sheets = list_excel_sheets_calamine(xlsx_path)
    target = next(
        (s for s in sheets if "unofficial" in s.lower() or "raw" in s.lower()), sheets[-1]
    )
    raw = read_excel_calamine(xlsx_path, sheet_name=target, header=0)
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), VT_TOWN_RESULTS_SCHEMA)

    col_map = {str(c).strip().upper(): c for c in raw.columns}
    records: list[dict[str, Any]] = []
    for row in raw.to_dict("records"):
        town = clean_opt_str_scalar(row.get(col_map.get("TOWN", "")))
        if not town:
            continue
        cname = clean_opt_str_scalar(row.get(col_map.get("COUNTY", ""))) or ""
        cfips = VT_COUNTY_NAME_TO_FIPS.get(normalize_county_name(cname, state_abbr="VT"))
        edate = clean_opt_str_scalar(row.get(col_map.get("ELECTION_DATE", ""))) or ""
        m_yr = re.search(r"(19|20)\d{2}", edate + xlsx_path.name)
        yr = int(m_yr.group(0)) if m_yr else default_year
        records.append(
            {
                "Year": yr,
                "State_Abbr": "VT",
                "county_fips_2022": cfips,
                "county_name": cname,
                "town_name": town,
                "election_date": edate,
                "election_name": clean_opt_str_scalar(row.get(col_map.get("ELECTION_NAME", ""))),
                "office_type": clean_opt_str_scalar(row.get(col_map.get("OFFICE_TYPE", ""))),
                "office_clean": strip_word_html(row.get(col_map.get("OFFICE", ""))),
                "name_on_ballot": clean_opt_str_scalar(row.get(col_map.get("NAME_ON_BALLOT", "")))
                or "",
                "party": clean_opt_str_scalar(row.get(col_map.get("PARTY", ""))),
                "votes": _parse_int(row.get(col_map.get("OFFICIAL_VOTE_CAST", ""))) or 0,
            }
        )
    return apply_arrow_schema(pd.DataFrame(records), VT_TOWN_RESULTS_SCHEMA)


def discover_va_locality_vr_csv_links(
    html: str, *, base_url: str = VA_2026_VR_INDEX_URL
) -> list[str]:
    """Extract sorted `Daily_Registrant_Count_By_Locality_*.csv` URLs from VA 2026 VR page."""
    seen: set[str] = set()
    urls: list[str] = []
    for rel in _VA_LOCALITY_CSV_RE.findall(html):
        full = urljoin(base_url, rel)
        if full not in seen:
            seen.add(full)
            urls.append(full)
    return sorted(urls)


def parse_va_locality_label(raw_label: object) -> tuple[str, str]:
    """Extract 5-digit VA FIPS (`51001`..`51840`) & locality name from `Locality: CCC NAME`."""
    text = clean_opt_str_scalar(raw_label) or ""
    m = _VA_LOC_CODE_RE.match(text)
    if not m:
        raise ValueError(f"Unparseable Virginia locality label: {raw_label!r}")
    fips5 = f"51{m.group(1)}"
    if fips5 not in VA_VALID_LOCALITY_FIPS:
        raise ValueError(f"Invalid Virginia locality FIPS {fips5!r} from {raw_label!r}")
    return fips5, m.group(2).strip()


def parse_va_vr_precinct_csv(csv_path: Path, *, snapshot_date: str | None = None) -> pd.DataFrame:
    """Parse VA `Daily_Registrant_Count_By_Locality_*.csv` (BOM, quoted ints, UOCAVA)."""
    if snapshot_date is None:
        m_dt = re.search(r"(20\d{2})_(\d{2})_(\d{2})", csv_path.name)
        snapshot_date = f"{m_dt.group(1)}-{m_dt.group(2)}-{m_dt.group(3)}" if m_dt else "2026-12-01"
    year = int(snapshot_date[:4])
    enc = detect_text_encoding(csv_path)
    records: list[dict[str, Any]] = []
    with Path(csv_path).open("r", encoding=enc, newline="") as fh:
        for row in csv.DictReader(fh):
            loc_raw = clean_opt_str_scalar(row.get("Locality"))
            if not loc_raw:
                continue
            fips5, loc_name = parse_va_locality_label(loc_raw)
            pcode = clean_opt_str_scalar(row.get("PrecinctCode")) or ""
            records.append(
                {
                    "Year": year,
                    "snapshot_date": snapshot_date,
                    "State_Abbr": "VA",
                    "county_fips_2022": fips5,
                    "county_fips_2020": fips5,
                    "locality_name": loc_name,
                    "precinct_code": pcode,
                    "precinct_name": clean_opt_str_scalar(row.get("PrecinctName")),
                    "active_voters": _parse_int(row.get("ActiveVoters")) or 0,
                    "inactive_voters": _parse_int(row.get("InactiveVoters")) or 0,
                    "all_voters": _parse_int(row.get("AllVoters")) or 0,
                    "military_voters": _parse_int(row.get("MilitaryVoters")) or 0,
                    "overseas_voters": _parse_int(row.get("OverseasVoters")) or 0,
                    "temp_voters": _parse_int(row.get("TempVoters")) or 0,
                }
            )
    df = pd.DataFrame(records)
    if not df.empty:
        df = df.sort_values(["county_fips_2022", "precinct_code"], kind="mergesort").reset_index(
            drop=True
        )
    return apply_arrow_schema(df, VA_VR_PRECINCTS_SCHEMA)


def summarize_va_vr_localities(precinct_df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate VA precinct VR + UOCAVA CSV rows to all 133 counties & independent cities."""
    if precinct_df.empty:
        return apply_arrow_schema(pd.DataFrame(), VA_VR_LOCALITIES_SCHEMA)
    grouped = (
        precinct_df.groupby(
            [
                "Year",
                "snapshot_date",
                "State_Abbr",
                "county_fips_2022",
                "county_fips_2020",
                "locality_name",
            ],
            as_index=False,
            sort=True,
        )
        .agg(
            precinct_count=("precinct_code", "nunique"),
            active_voters=("active_voters", "sum"),
            inactive_voters=("inactive_voters", "sum"),
            all_voters=("all_voters", "sum"),
            military_voters=("military_voters", "sum"),
            overseas_voters=("overseas_voters", "sum"),
            temp_voters=("temp_voters", "sum"),
        )
        .reset_index(drop=True)
    )
    return apply_arrow_schema(grouped, VA_VR_LOCALITIES_SCHEMA)


def build_vt_va_admin(
    data_dir: Path | None = None,
    *,
    vt_vr_url: str = VT_VR_TOTALS_URL,
    vt_town_url: str = VT_2026_TOWN_RESULTS_URL,
    va_index_url: str = VA_2026_VR_INDEX_URL,
    max_va_files: int = 1,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> VtVaBuildResult:
    """Fetch (or read cached) VT VR/town XLSXs and VA 2026 registration/UOCAVA CSVs."""
    for u in (vt_vr_url, vt_town_url, va_index_url):
        assert_tier_a_url_safe(u)
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=SUBDIR)
    assert_disk_headroom(paths.external_dir)

    vt_vr_xlsx = paths.raw_dir / "vt_1974_2024_vr_totals.xlsx"
    vt_town_xlsx = paths.raw_dir / "vt_2026_town_results.xlsx"
    va_idx_html = paths.raw_dir / "va_2026_vr_index.html"
    eff_transport = blocked_network_transport() if offline else transport

    with build_http_client(transport=eff_transport) as client:
        _, vt_vr_sha = fetch_with_content_guard(
            vt_vr_url,
            vt_vr_xlsx,
            tier=CONNECTOR_TIER,
            expected_kind="xlsx",
            client=client,
            offline=offline,
            label="VT Statewide VR Totals XLSX",
        )
        _, vt_town_sha = fetch_with_content_guard(
            vt_town_url,
            vt_town_xlsx,
            tier=CONNECTOR_TIER,
            expected_kind="xlsx",
            client=client,
            offline=offline,
            label="VT 2026 Town Results XLSX",
        )
        if offline:
            if not va_idx_html.is_file():
                raise FileNotFoundError(
                    f"Offline mode (--skip-downloads): missing cached {va_idx_html}."
                )
            html = va_idx_html.read_text(encoding="utf-8")
        else:
            r = client.get(va_index_url)
            r.raise_for_status()
            html = r.text
            write_text_atomic(html, va_idx_html)

        va_links = discover_va_locality_vr_csv_links(html, base_url=va_index_url)
        # Prefer latest snapshot(s) at tail of sorted list
        selected_va = va_links[-max_va_files:] if max_va_files > 0 else va_links
        va_frames: list[pd.DataFrame] = []
        va_shas: dict[str, str] = {}
        va_urls: list[str] = [va_index_url]
        for csv_url in selected_va:
            assert_tier_a_url_safe(csv_url)
            fname = urlparse(csv_url).path.rsplit("/", 1)[-1]
            if not fname or fname in {".", ".."} or "\\" in fname:
                raise ValueError(f"Unable to derive safe CSV filename from {csv_url!r}.")
            dest = paths.raw_dir / "va_vr" / fname
            _, csha = fetch_with_content_guard(
                csv_url,
                dest,
                tier=CONNECTOR_TIER,
                expected_kind="csv",
                client=client,
                offline=offline,
                label=f"VA VR {fname}",
            )
            va_shas[fname] = csha
            va_urls.append(csv_url)
            va_frames.append(parse_va_vr_precinct_csv(dest))

    vt_vr_df = parse_vt_statewide_vr_xlsx(vt_vr_xlsx)
    vt_town_df = parse_vt_town_results_xlsx(vt_town_xlsx)
    va_prec_df = (
        pd.concat(va_frames, ignore_index=True)
        if va_frames
        else apply_arrow_schema(pd.DataFrame(), VA_VR_PRECINCTS_SCHEMA)
    )
    va_prec_df = apply_arrow_schema(va_prec_df, VA_VR_PRECINCTS_SCHEMA)
    va_loc_df = summarize_va_vr_localities(va_prec_df)

    vt_vr_pq, _ = write_parquet_with_receipt(
        vt_vr_df,
        paths.external_dir / "vt_statewide_vr.parquet",
        source_urls=[vt_vr_url],
        entity_grain="voter_aggregate",
        tier=CONNECTOR_TIER,
        raw_sha256={vt_vr_xlsx.name: vt_vr_sha},
        extra_meta={"connector": CONNECTOR_NAME},
    )
    write_odcs_contract(
        build_odcs_contract_from_parquet(vt_vr_pq, DATASET_SPECS["vt_statewide_vr"]),
        vt_vr_pq.with_suffix(".odcs.json"),
    )

    vt_town_pq, _ = write_parquet_with_receipt(
        vt_town_df,
        paths.external_dir / "vt_town_results.parquet",
        source_urls=[vt_town_url],
        entity_grain="voter_aggregate",
        tier=CONNECTOR_TIER,
        raw_sha256={vt_town_xlsx.name: vt_town_sha},
        extra_meta={"connector": CONNECTOR_NAME},
    )
    write_odcs_contract(
        build_odcs_contract_from_parquet(vt_town_pq, DATASET_SPECS["vt_town_results"]),
        vt_town_pq.with_suffix(".odcs.json"),
    )

    va_prec_pq, _ = write_parquet_with_receipt(
        va_prec_df,
        paths.external_dir / "va_vr_precincts.parquet",
        source_urls=va_urls,
        entity_grain="voter_aggregate",
        tier=CONNECTOR_TIER,
        raw_sha256=va_shas,
        extra_meta={
            "connector": CONNECTOR_NAME,
            "locality_count": int(va_loc_df["county_fips_2022"].nunique())
            if not va_loc_df.empty
            else 0,
        },
    )
    write_odcs_contract(
        build_odcs_contract_from_parquet(va_prec_pq, DATASET_SPECS["va_vr_precincts"]),
        va_prec_pq.with_suffix(".odcs.json"),
    )

    va_loc_pq, _ = write_parquet_with_receipt(
        va_loc_df,
        paths.external_dir / "va_vr_localities.parquet",
        source_urls=va_urls,
        entity_grain="voter_aggregate",
        tier=CONNECTOR_TIER,
        raw_sha256=va_shas,
        extra_meta={"connector": CONNECTOR_NAME},
    )
    write_odcs_contract(
        build_odcs_contract_from_parquet(va_loc_pq, DATASET_SPECS["va_vr_localities"]),
        va_loc_pq.with_suffix(".odcs.json"),
    )

    counts = {
        "vt_statewide_vr": len(vt_vr_df),
        "vt_town_results": len(vt_town_df),
        "va_vr_precincts": len(va_prec_df),
        "va_vr_localities": len(va_loc_df),
    }
    logger.success(f"Built VT & VA admin artifacts: {counts}")
    return VtVaBuildResult(
        paths=paths,
        vt_vr_parquet=vt_vr_pq,
        vt_town_parquet=vt_town_pq,
        va_precinct_parquet=va_prec_pq,
        va_locality_parquet=va_loc_pq,
        row_counts=counts,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Build VT VR/town & VA 2026 VR/UOCAVA tables.")
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument("--max-va-files", type=int, default=1)
    parser.add_argument("--skip-downloads", action="store_true")
    args = parser.parse_args(argv)
    build_vt_va_admin(args.data_dir, max_va_files=args.max_va_files, offline=args.skip_downloads)


if __name__ == "__main__":
    main()

__all__ = [
    "CONNECTOR_NAME",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "SUBDIR",
    "VA_2026_VR_INDEX_URL",
    "VA_VALID_LOCALITY_FIPS",
    "VA_VR_LOCALITIES_SCHEMA",
    "VA_VR_PRECINCTS_SCHEMA",
    "VT_2026_TOWN_RESULTS_URL",
    "VT_COUNTY_NAME_TO_FIPS",
    "VT_STATEWIDE_VR_SCHEMA",
    "VT_TOWN_RESULTS_SCHEMA",
    "VT_VR_TOTALS_URL",
    "VtVaBuildResult",
    "build_vt_va_admin",
    "discover_va_locality_vr_csv_links",
    "main",
    "parse_va_locality_label",
    "parse_va_vr_precinct_csv",
    "parse_vt_statewide_vr_xlsx",
    "parse_vt_town_results_xlsx",
    "strip_word_html",
    "summarize_va_vr_localities",
]
