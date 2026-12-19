"""Tier A connector for NE 2026G `Media.csv` + Azure JSON & WY 2024G/2026G ZIPs + candidates.

Sources:
- Nebraska official 2026G ``Media.csv`` (626 rows across all 2026G contests / 93 NE counties):
  ``https://electionresults.nebraska.gov/resultsCSV.aspx?text=All&type=All&map=CTY``
- Nebraska Azure ``GetCandidates`` JSON:
  ``https://neresultswebservice.azurewebsites.us/ResultsAjax.svc/GetCandidates?ElectionType=General&ElectionID=0``
- Wyoming zero-WAF General Results ZIPs (23 WY counties ``56001..56045``):
  - ``https://sos.wyo.gov/Elections/Docs/2026/Results/General/2026_Wyoming_General_Results.zip``
  - ``https://sos.wyo.gov/Elections/Docs/2024/Results/General/2024_Wyoming_General_Results.zip``
- Wyoming Candidate Roster CSV (PII contact columns strictly stripped; ``public_official`` grain):
  ``https://sos.wyo.gov/Elections/Docs/2026/2026_WY_General_Election_Candidates.csv``

Format nuances handled:
- NE ``Media.csv`` ends lines with a trailing comma and wraps ``PrecinctsReporting`` in an Excel
  formula (``="1322/1322"``) -> parsed into ``precincts_reporting`` & ``precincts_total``.
- WY County PbP workbooks contain 23 county sheets with multi-row headers (row 2 contest title,
  row 3 candidate/residual label w/ ``\\r\\n``) and ``"-"`` placeholders in inapplicable rows.
- WY candidate CSV carries mailing address, phone, and email -> stripped cleanly before output.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from hashlib import sha256
import io
import json
from pathlib import Path
import re
from typing import Any
import zipfile

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa

from companions.common import (
    CompanionPaths,
    ConnectorTier,
    EntityGrain,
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
    load_eavs_county_lookup,
    normalize_county_name,
    strip_staff_pii_columns,
)
from eavs.download import blocked_network_transport, build_http_client
from eavs.io import apply_arrow_schema, clean_opt_str, file_sha256, write_text_atomic

TIER: ConnectorTier = "A"
VOTER_AGG_GRAIN: EntityGrain = "voter_aggregate"
OFFICIAL_GRAIN: EntityGrain = "public_official"
SUBDIR: str = "state_admin/ne_wy"

NE_MEDIA_CSV_URL: str = (
    "https://electionresults.nebraska.gov/resultsCSV.aspx?text=All&type=All&map=CTY"
)
NE_GET_CANDIDATES_URL: str = (
    "https://neresultswebservice.azurewebsites.us/ResultsAjax.svc/GetCandidates"
    "?ElectionType=General&ElectionID=0"
)
WY_2026G_ZIP_URL: str = (
    "https://sos.wyo.gov/Elections/Docs/2026/Results/General/2026_Wyoming_General_Results.zip"
)
WY_2024G_ZIP_URL: str = (
    "https://sos.wyo.gov/Elections/Docs/2024/Results/General/2024_Wyoming_General_Results.zip"
)
WY_RESULTS_ZIP_URLS: dict[int, str] = {
    2024: WY_2024G_ZIP_URL,
    2026: WY_2026G_ZIP_URL,
}
WY_2026G_CANDIDATES_CSV_URL: str = (
    "https://sos.wyo.gov/Elections/Docs/2026/2026_WY_General_Election_Candidates.csv"
)

NE_COUNTY_TO_FIPS: dict[str, str] = {
    "ADAMS": "31001",
    "ANTELOPE": "31003",
    "ARTHUR": "31005",
    "BANNER": "31007",
    "BLAINE": "31009",
    "BOONE": "31011",
    "BOX BUTTE": "31013",
    "BOYD": "31015",
    "BROWN": "31017",
    "BUFFALO": "31019",
    "BURT": "31021",
    "BUTLER": "31023",
    "CASS": "31025",
    "CEDAR": "31027",
    "CHASE": "31029",
    "CHERRY": "31031",
    "CHEYENNE": "31033",
    "CLAY": "31035",
    "COLFAX": "31037",
    "CUMING": "31039",
    "CUSTER": "31041",
    "DAKOTA": "31043",
    "DAWES": "31045",
    "DAWSON": "31047",
    "DEUEL": "31049",
    "DIXON": "31051",
    "DODGE": "31053",
    "DOUGLAS": "31055",
    "DUNDY": "31057",
    "FILLMORE": "31059",
    "FRANKLIN": "31061",
    "FRONTIER": "31063",
    "FURNAS": "31065",
    "GAGE": "31067",
    "GARDEN": "31069",
    "GARFIELD": "31071",
    "GOSPER": "31073",
    "GRANT": "31075",
    "GREELEY": "31077",
    "HALL": "31079",
    "HAMILTON": "31081",
    "HARLAN": "31083",
    "HAYES": "31085",
    "HITCHCOCK": "31087",
    "HOLT": "31089",
    "HOOKER": "31091",
    "HOWARD": "31093",
    "JEFFERSON": "31095",
    "JOHNSON": "31097",
    "KEARNEY": "31099",
    "KEITH": "31101",
    "KEYA PAHA": "31103",
    "KIMBALL": "31105",
    "KNOX": "31107",
    "LANCASTER": "31109",
    "LINCOLN": "31111",
    "LOGAN": "31113",
    "LOUP": "31115",
    "MCPHERSON": "31117",
    "MC PHERSON": "31117",
    "MADISON": "31119",
    "MERRICK": "31121",
    "MORRILL": "31123",
    "NANCE": "31125",
    "NEMAHA": "31127",
    "NUCKOLLS": "31129",
    "OTOE": "31131",
    "PAWNEE": "31133",
    "PERKINS": "31135",
    "PHELPS": "31137",
    "PIERCE": "31139",
    "PLATTE": "31141",
    "POLK": "31143",
    "RED WILLOW": "31145",
    "RICHARDSON": "31147",
    "ROCK": "31149",
    "SALINE": "31151",
    "SARPY": "31153",
    "SAUNDERS": "31155",
    "SCOTTS BLUFF": "31157",
    "SEWARD": "31159",
    "SHERIDAN": "31161",
    "SHERMAN": "31163",
    "SIOUX": "31165",
    "STANTON": "31167",
    "THAYER": "31169",
    "THOMAS": "31171",
    "THURSTON": "31173",
    "VALLEY": "31175",
    "WASHINGTON": "31177",
    "WAYNE": "31179",
    "WEBSTER": "31181",
    "WHEELER": "31183",
    "YORK": "31185",
}

WY_COUNTY_TO_FIPS: dict[str, str] = {
    "ALBANY": "56001",
    "BIG HORN": "56003",
    "CAMPBELL": "56005",
    "CARBON": "56007",
    "CONVERSE": "56009",
    "CROOK": "56011",
    "FREMONT": "56013",
    "GOSHEN": "56015",
    "HOT SPRINGS": "56017",
    "JOHNSON": "56019",
    "LARAMIE": "56021",
    "LINCOLN": "56023",
    "NATRONA": "56025",
    "NIOBRARA": "56027",
    "PARK": "56029",
    "PLATTE": "56031",
    "SHERIDAN": "56033",
    "SUBLETTE": "56035",
    "SWEETWATER": "56037",
    "TETON": "56039",
    "UINTA": "56041",
    "WASHAKIE": "56043",
    "WESTON": "56045",
}

_PCT_RPT_RE = re.compile(r"(\d+)\s*/\s*(\d+)")
_YEAR_RE = re.compile(r"\b(20\d{2})\b")

NE_MEDIA_RESULTS_SCHEMA = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("race_id", pa.int64()),
        ("race_name", pa.string()),
        ("party_code", pa.string()),
        ("area_type", pa.string()),
        ("area_num", pa.string()),
        ("office_seq_no", pa.int64()),
        ("ballot_order", pa.int64()),
        ("candidate_id", pa.int64()),
        ("candidate_name", pa.string()),
        ("current_datetime", pa.string()),
        ("vote_for", pa.int64()),
        ("candidate_votes", pa.int64()),
        ("candidate_percentage", pa.float64()),
        ("precincts_reporting", pa.int64()),
        ("precincts_total", pa.int64()),
    ]
)

NE_CANDIDATES_SCHEMA = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("candidate_id", pa.int64()),
        ("candidate_name", pa.string()),
        ("party", pa.string()),
        ("race_description", pa.string()),
        ("search_label", pa.string()),
    ]
)

WY_PRECINCT_RESULTS_SCHEMA = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("precinct", pa.string()),
        ("contest", pa.string()),
        ("choice_label", pa.string()),
        ("votes", pa.int64()),
        ("source_member", pa.string()),
    ]
)

WY_CANDIDATES_SCHEMA = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("election", pa.string()),
        ("office_sought", pa.string()),
        ("party", pa.string()),
        ("candidate_name", pa.string()),
        ("candidate_first_name", pa.string()),
        ("candidate_last_name", pa.string()),
        ("filing_date", pa.string()),
    ]
)

_WY_COUNTY_REL = (
    RelationshipSpec(
        from_columns=("county_fips_2022",),
        to_dataset="dim_county_2022",
        to_columns=("county_fips_2022",),
        relationship_type="foreignKey",
        cardinality="many_to_one",
        description="Wyoming 23-county foreign key to dim_county_2022 (56001-56045).",
    ),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "ne_2026g_media_results": build_state_admin_spec(
        dataset_id="state_admin_ne_2026g_media_results",
        table_name="ne_2026g_media_results",
        tier=TIER,
        origin="publisher",
        entity_grain=VOTER_AGG_GRAIN,
        primary_key=("Year", "State_Abbr", "race_id", "candidate_id"),
        caveats=(
            "Resurrected official NE 2026G Media.csv export (626 rows across all 2026G contests).",
            "Strips trailing comma and parses Excel formula PrecinctsReporting ='1322/1322'.",
        ),
        description="Nebraska Secretary of State 2026 General Election Media.csv official results.",
    ),
    "ne_2026g_candidates": build_state_admin_spec(
        dataset_id="state_admin_ne_2026g_candidates",
        table_name="ne_2026g_candidates",
        tier=TIER,
        origin="publisher",
        entity_grain=OFFICIAL_GRAIN,
        primary_key=("Year", "State_Abbr", "candidate_id"),
        caveats=("Parsed from Azure neresultswebservice.azurewebsites.us GetCandidates JSON.",),
        description="Nebraska 2026 General Election candidate index from Azure JSON service.",
    ),
    "wy_precinct_results": build_state_admin_spec(
        dataset_id="state_admin_wy_precinct_results",
        table_name="wy_precinct_results",
        tier=TIER,
        origin="publisher",
        entity_grain=VOTER_AGG_GRAIN,
        primary_key=("Year", "county_fips_2022", "precinct", "contest", "choice_label"),
        relationships=_WY_COUNTY_REL,
        caveats=(
            "Parsed from 23 county sheets inside WY County General PbP - OFFICIAL.xlsx.",
            "'-' inapplicable placeholders coerced to null; multi-row headers flattened cleanly.",
        ),
        description=(
            "Wyoming Secretary of State 2024G/2026G official precinct-by-precinct results "
            "across all 23 Wyoming counties (56001-56045)."
        ),
    ),
    "wy_candidates": build_state_admin_spec(
        dataset_id="state_admin_wy_candidates",
        table_name="wy_candidates",
        tier=TIER,
        origin="publisher",
        entity_grain=OFFICIAL_GRAIN,
        primary_key=("Year", "State_Abbr", "office_sought", "candidate_name"),
        caveats=(
            "Mailing address, campaign phone, and email columns strictly stripped (PII guard).",
        ),
        description="Wyoming Secretary of State 2026G candidate roster (public_official grain).",
    ),
}


@dataclass(frozen=True)
class NeWyDirectBuildResult:
    """Outputs and provenance receipts produced by `build_ne_wy_direct`."""

    paths: CompanionPaths
    ne_results_parquet: Path | None
    ne_results_receipt: Path | None
    ne_results_odcs: Path | None
    ne_candidates_parquet: Path | None
    ne_candidates_receipt: Path | None
    ne_candidates_odcs: Path | None
    wy_results_parquet: Path | None
    wy_results_receipt: Path | None
    wy_results_odcs: Path | None
    wy_candidates_parquet: Path | None
    wy_candidates_receipt: Path | None
    wy_candidates_odcs: Path | None
    row_counts: dict[str, int]


def map_ne_county_to_fips(
    name: str | None,
    *,
    eavs_lookup: Mapping[tuple[str, str], str] | None = None,
) -> str | None:
    norm = normalize_county_name(name, state_abbr="NE")
    if not norm:
        return None
    if eavs_lookup and ("NE", norm) in eavs_lookup:
        return eavs_lookup[("NE", norm)]
    return NE_COUNTY_TO_FIPS.get(norm)


def map_wy_county_to_fips(
    name: str | None,
    *,
    eavs_lookup: Mapping[tuple[str, str], str] | None = None,
) -> str | None:
    norm = normalize_county_name(name, state_abbr="WY")
    if not norm:
        return None
    if eavs_lookup and ("WY", norm) in eavs_lookup:
        return eavs_lookup[("WY", norm)]
    return WY_COUNTY_TO_FIPS.get(norm)


def _parse_ne_precincts_reporting(val: str | None) -> tuple[int | None, int | None]:
    if val is None or pd.isna(val):
        return None, None
    m = _PCT_RPT_RE.search(str(val))
    if not m:
        return None, None
    return int(m.group(1)), int(m.group(2))


def parse_ne_media_csv(csv_path: Path, *, year: int = 2026) -> pd.DataFrame:
    """Parse NE `resultsCSV.aspx` (`Media.csv`), stripping trailing comma & formula wrappers."""
    path = Path(csv_path)
    enc = detect_text_encoding(path)
    raw = pd.read_csv(path, dtype=str, encoding=enc, index_col=False)
    keep_cols = [
        c for c in raw.columns if str(c).strip() and not str(c).strip().startswith("Unnamed:")
    ]
    raw = raw.loc[:, keep_cols].copy()
    raw.columns = [str(c).strip() for c in raw.columns]
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), NE_MEDIA_RESULTS_SCHEMA)
    lut = {c.lower(): c for c in raw.columns}
    for req in ("raceid", "racename", "candidatevotes"):
        if req not in lut:
            raise ValueError(f"NE Media CSV {path} missing required column {req!r}.")

    def _s(key: str) -> pd.Series:
        col = lut.get(key)
        if col is None:
            return pd.Series([pd.NA] * len(raw), index=raw.index, dtype=pd.ArrowDtype(pa.string()))
        cleaned = [
            " ".join(str(v).split())
            if v is not None and not pd.isna(v) and str(v).strip()
            else None
            for v in raw[col].tolist()
        ]
        return pd.Series(cleaned, index=raw.index, dtype=pd.ArrowDtype(pa.string()))

    rpt_pairs = [
        _parse_ne_precincts_reporting(v)
        for v in (
            raw[lut["precinctsreporting"]].tolist()
            if "precinctsreporting" in lut
            else [None] * len(raw)
        )
    ]

    out = pd.DataFrame(
        {
            "Year": [int(year)] * len(raw),
            "State_Abbr": ["NE"] * len(raw),
            "race_id": _s("raceid"),
            "race_name": _s("racename"),
            "party_code": _s("partycode"),
            "area_type": _s("areatype"),
            "area_num": _s("areanum"),
            "office_seq_no": _s("officeseqno"),
            "ballot_order": _s("ballotorder"),
            "candidate_id": _s("candidateid"),
            "candidate_name": _s("candidatename"),
            "current_datetime": _s("currentdatetime"),
            "vote_for": _s("votefor"),
            "candidate_votes": _s("candidatevotes"),
            "candidate_percentage": _s("candidatepercentage"),
            "precincts_reporting": [p[0] for p in rpt_pairs],
            "precincts_total": [p[1] for p in rpt_pairs],
        }
    )
    return apply_arrow_schema(out, NE_MEDIA_RESULTS_SCHEMA).reset_index(drop=True)


def parse_ne_candidates_json(
    payload: Mapping[str, Any] | Sequence[Any], *, year: int = 2026
) -> pd.DataFrame:
    """Parse NE Azure `ResultsAjax.svc/GetCandidates` JSON (`{"d": [...]}`)."""
    items = payload.get("d", []) if isinstance(payload, Mapping) else payload
    if not isinstance(items, Sequence):
        raise ValueError(f"Unexpected NE GetCandidates JSON payload: {type(items)}")

    rows: list[dict[str, Any]] = []
    for item in items:
        if not isinstance(item, Mapping):
            continue
        rows.append(
            {
                "Year": int(year),
                "State_Abbr": "NE",
                "candidate_id": item.get("ID"),
                "candidate_name": (
                    " ".join(str(item.get("name") or item.get("label") or "").split()) or None
                ),
                "party": str(item.get("Party") or "").strip() or None,
                "race_description": " ".join(str(item.get("desc") or "").split()) or None,
                "search_label": " ".join(str(item.get("label") or "").split()) or None,
            }
        )
    return apply_arrow_schema(pd.DataFrame(rows), NE_CANDIDATES_SCHEMA).reset_index(drop=True)


def _clean_wy_label(val: Any) -> str:
    if val is None or pd.isna(val):
        return ""
    return " ".join(str(val).replace("\r", " ").replace("\n", " ").split())


def _parse_wy_vote_cell(val: Any) -> int | None:
    if val is None or pd.isna(val):
        return None
    if isinstance(val, (int, float)) and not isinstance(val, bool):
        return int(round(val))
    txt = str(val).strip().replace(",", "")
    if not txt or txt in {"-", "--", "N/A", "NA"}:
        return None
    return int(round(float(txt)))


def parse_wy_results_zip(
    zip_path: Path,
    *,
    year: int | None = None,
    eavs_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Parse WY General Results ZIP (`*County General PbP - OFFICIAL.xlsx`, 23 county sheets)."""
    path = Path(zip_path)
    eff_year = year
    if eff_year is None:
        m = _YEAR_RE.search(path.name)
        eff_year = int(m.group(1)) if m else 2026

    records: list[dict[str, Any]] = []
    with zipfile.ZipFile(path, "r") as zf:
        pbp_members = sorted(
            n
            for n in zf.namelist()
            if not n.endswith("/")
            and n.lower().endswith(".xlsx")
            and "pbp" in n.lower()
            and "tbc" not in n.lower()
        )
        if not pbp_members:
            pbp_members = sorted(
                n for n in zf.namelist() if not n.endswith("/") and n.lower().endswith(".xlsx")
            )
        for member in pbp_members:
            with pd.ExcelFile(io.BytesIO(zf.read(member)), engine="calamine") as xl:
                for sh in xl.sheet_names:
                    fips = map_wy_county_to_fips(str(sh), eavs_lookup=eavs_lookup)
                    if fips is None:
                        continue
                    df = pd.read_excel(xl, sheet_name=sh, header=None)
                    if df.shape[0] < 5 or df.shape[1] < 2:
                        continue
                    # Locate header row containing 'Precinct' in col 0 (typically row 3)
                    hdr_row: int | None = None
                    for r_idx in range(min(8, len(df))):
                        c0 = _clean_wy_label(df.iat[r_idx, 0]).lower()
                        if c0 == "precinct":
                            hdr_row = r_idx
                            break
                    if hdr_row is None or hdr_row < 1:
                        continue

                    contest_row = df.iloc[hdr_row - 1].tolist()
                    choice_row = df.iloc[hdr_row].tolist()

                    # Forward-fill merged contest headers across columns
                    contests: list[str] = []
                    cur_contest = ""
                    for raw_c in contest_row:
                        lbl = _clean_wy_label(raw_c)
                        if lbl:
                            cur_contest = lbl
                        contests.append(cur_contest)

                    col_meta: list[tuple[int, str, str]] = []
                    for c_idx in range(1, df.shape[1]):
                        ch_lbl = _clean_wy_label(choice_row[c_idx])
                        if not ch_lbl:
                            continue
                        col_meta.append((c_idx, contests[c_idx] or "General", ch_lbl))

                    for r_idx in range(hdr_row + 1, len(df)):
                        pct = _clean_wy_label(df.iat[r_idx, 0])
                        if not pct or pct.lower().startswith(("total", "county total")):
                            continue
                        for c_idx, contest_lbl, choice_lbl in col_meta:
                            val = _parse_wy_vote_cell(df.iat[r_idx, c_idx])
                            if val is None and _clean_wy_label(df.iat[r_idx, c_idx]) == "":
                                continue
                            records.append(
                                {
                                    "Year": int(eff_year),
                                    "State_Abbr": "WY",
                                    "county_fips_2022": fips,
                                    "county_name": str(sh).strip(),
                                    "precinct": pct,
                                    "contest": contest_lbl,
                                    "choice_label": choice_lbl,
                                    "votes": val,
                                    "source_member": Path(member).name,
                                }
                            )
    return apply_arrow_schema(pd.DataFrame(records), WY_PRECINCT_RESULTS_SCHEMA).reset_index(
        drop=True
    )


_WY_CANDIDATE_CONTACT_COLS: frozenset[str] = frozenset(
    {
        "mailing address",
        "mailing city state & zip",
        "campaign telephone",
        "email address",
        "website",
    }
)


def scrub_wy_candidates_csv_bytes(raw_bytes: bytes) -> str:
    """Strip personal mailing address, phone, email, and website columns before caching to disk."""
    head_low = raw_bytes[:512].lstrip(b"\xef\xbb\xbf").lstrip().lower()
    if any(m in head_low for m in (b"<html", b"<!doctype html", b"cf-mitigated", b"access denied")):
        raise ValueError("Rejected soft-200 HTML/WAF challenge while fetching WY candidates CSV.")
    enc = "utf-16" if raw_bytes.startswith((b"\xff\xfe", b"\xfe\xff")) else "utf-8-sig"
    try:
        text = raw_bytes.decode(enc)
    except UnicodeDecodeError:
        text = raw_bytes.decode("latin-1")
    raw_df = pd.read_csv(io.StringIO(text), dtype=str)
    raw_df.columns = [str(c).strip() for c in raw_df.columns]
    scrubbed = strip_staff_pii_columns(raw_df)
    drop_contact = [c for c in scrubbed.columns if c.lower() in _WY_CANDIDATE_CONTACT_COLS]
    if drop_contact:
        scrubbed = scrubbed.drop(columns=drop_contact)
    return scrubbed.to_csv(index=False)


def _fetch_wy_candidates_scrubbed(
    url: str,
    dest: Path,
    *,
    transport: httpx.BaseTransport | None,
    offline: bool,
) -> tuple[Path, str]:
    """Fetch WY candidates CSV in memory, strip contact PII, and cache only scrubbed bytes."""
    assert_tier_a_url_safe(url)
    target = Path(dest)
    if target.is_file() and target.stat().st_size > 0:
        return target, file_sha256(target)
    if offline:
        raise FileNotFoundError(
            f"Offline mode (--skip-downloads): missing cached scrubbed WY candidates CSV {target}."
        )
    with build_http_client(transport=transport) as client:
        resp = client.get(url, timeout=60.0)
        resp.raise_for_status()
        raw_bytes = resp.content
    if not raw_bytes:
        raise ValueError(f"Downloaded empty 0-byte WY candidates CSV from {url}.")
    upstream_sha = sha256(raw_bytes).hexdigest()
    scrubbed_csv = scrub_wy_candidates_csv_bytes(raw_bytes)
    write_text_atomic(scrubbed_csv, target, encoding="utf-8")
    return target, upstream_sha


def parse_wy_candidates_csv(csv_path: Path, *, year: int = 2026) -> pd.DataFrame:
    """Parse WY General Election Candidates CSV stripping all contact/address/phone/email PII."""
    path = Path(csv_path)
    enc = detect_text_encoding(path)
    raw = pd.read_csv(path, dtype=str, encoding=enc)
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), WY_CANDIDATES_SCHEMA)
    raw.columns = [str(c).strip() for c in raw.columns]
    # Explicitly strip PII columns first as defense in depth
    scrubbed = strip_staff_pii_columns(raw)
    lut = {c.lower(): c for c in scrubbed.columns}

    def _s(key: str) -> pd.Series:
        col = lut.get(key)
        if col is None:
            return pd.Series(
                [pd.NA] * len(scrubbed), index=scrubbed.index, dtype=pd.ArrowDtype(pa.string())
            )
        return clean_opt_str(scrubbed[col])

    first = _s("candidate first name")
    last = _s("candidate last name")
    ballot_name = _s("name as it will appear on ballot")
    if ballot_name.isna().all():
        # Synthesize clean display name from first + last
        combined_names = [
            f"{first_v} {last_v}".strip() if (first_v or last_v) else None
            for first_v, last_v in zip(
                [v if pd.notna(v) else "" for v in first.tolist()],
                [v if pd.notna(v) else "" for v in last.tolist()],
                strict=True,
            )
        ]
        cand_name = pd.Series(
            combined_names, index=scrubbed.index, dtype=pd.ArrowDtype(pa.string())
        )
    else:
        cand_name = ballot_name

    out = pd.DataFrame(
        {
            "Year": [int(year)] * len(scrubbed),
            "State_Abbr": ["WY"] * len(scrubbed),
            "election": _s("election"),
            "office_sought": _s("office sought"),
            "party": _s("party affiliation"),
            "candidate_name": cand_name,
            "candidate_first_name": first,
            "candidate_last_name": last,
            "filing_date": _s("date filed"),
        }
    )
    return apply_arrow_schema(out, WY_CANDIDATES_SCHEMA).reset_index(drop=True)


def build_ne_wy_direct(
    data_dir: Path | None = None,
    *,
    include_ne: bool = True,
    include_wy: bool = True,
    wy_years: Sequence[int] = (2026,),
    ne_media_url: str = NE_MEDIA_CSV_URL,
    ne_candidates_url: str = NE_GET_CANDIDATES_URL,
    wy_zip_urls: Mapping[int, str] | None = None,
    wy_candidates_url: str = WY_2026G_CANDIDATES_CSV_URL,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> NeWyDirectBuildResult:
    """Fetch, parse, and write NE 2026G Media.csv/Azure JSON & WY 2024G/2026G ZIPs/candidates."""
    paths = paths_for(data_dir, tier=TIER, subdir=SUBDIR)
    eff_transport = blocked_network_transport() if offline else transport
    eavs_lookup = load_eavs_county_lookup(data_dir)
    row_counts: dict[str, int] = {}

    ne_res_pq = ne_res_rec = ne_res_odcs = None
    ne_cand_pq = ne_cand_rec = ne_cand_odcs = None
    if include_ne:
        ne_csv, ne_csv_sha = fetch_with_content_guard(
            ne_media_url,
            paths.raw_dir / "ne_2026g_media.csv",
            tier=TIER,
            expected_kind="csv",
            transport=eff_transport,
            offline=offline,
            label="NE 2026G Media.csv",
        )
        ne_res_df = parse_ne_media_csv(ne_csv, year=2026)
        ne_res_pq, ne_res_rec = write_parquet_with_receipt(
            ne_res_df,
            paths.external_dir / "ne_2026g_media_results.parquet",
            source_urls=[ne_media_url],
            entity_grain=VOTER_AGG_GRAIN,
            tier=TIER,
            raw_sha256={ne_csv.name: ne_csv_sha},
        )
        ne_res_odcs = write_odcs_contract(
            build_odcs_contract_from_parquet(ne_res_pq, DATASET_SPECS["ne_2026g_media_results"]),
            ne_res_pq.with_suffix(".odcs.json"),
        )
        row_counts["ne_2026g_media_results"] = len(ne_res_df)

        ne_json, ne_json_sha = fetch_with_content_guard(
            ne_candidates_url,
            paths.raw_dir / "ne_2026g_candidates.json",
            tier=TIER,
            expected_kind="json",
            transport=eff_transport,
            offline=offline,
            label="NE Azure GetCandidates JSON",
        )
        ne_cand_df = parse_ne_candidates_json(
            json.loads(ne_json.read_text(encoding="utf-8")), year=2026
        )
        ne_cand_pq, ne_cand_rec = write_parquet_with_receipt(
            ne_cand_df,
            paths.external_dir / "ne_2026g_candidates.parquet",
            source_urls=[ne_candidates_url],
            entity_grain=OFFICIAL_GRAIN,
            tier=TIER,
            raw_sha256={ne_json.name: ne_json_sha},
        )
        ne_cand_odcs = write_odcs_contract(
            build_odcs_contract_from_parquet(ne_cand_pq, DATASET_SPECS["ne_2026g_candidates"]),
            ne_cand_pq.with_suffix(".odcs.json"),
        )
        row_counts["ne_2026g_candidates"] = len(ne_cand_df)

    wy_res_pq = wy_res_rec = wy_res_odcs = None
    wy_cand_pq = wy_cand_rec = wy_cand_odcs = None
    if include_wy:
        zmap = dict(WY_RESULTS_ZIP_URLS)
        if wy_zip_urls:
            zmap.update(wy_zip_urls)
        wy_frames: list[pd.DataFrame] = []
        wy_shas: dict[str, str] = {}
        wy_used: list[str] = []
        for yr in sorted({int(y) for y in wy_years}):
            if yr not in zmap:
                raise ValueError(f"Unsupported WY year {yr}; available: {sorted(zmap)}.")
            url = zmap[yr]
            dest = paths.raw_dir / f"{yr}_Wyoming_General_Results.zip"
            zpath, sha = fetch_with_content_guard(
                url,
                dest,
                tier=TIER,
                expected_kind="zip",
                transport=eff_transport,
                offline=offline,
                label=f"WY {yr}G Results ZIP",
            )
            wy_shas[dest.name] = sha
            wy_used.append(url)
            wy_frames.append(parse_wy_results_zip(zpath, year=yr, eavs_lookup=eavs_lookup))

        wy_all = (
            apply_arrow_schema(pd.concat(wy_frames, ignore_index=True), WY_PRECINCT_RESULTS_SCHEMA)
            if wy_frames
            else apply_arrow_schema(pd.DataFrame(), WY_PRECINCT_RESULTS_SCHEMA)
        )
        wy_res_pq, wy_res_rec = write_parquet_with_receipt(
            wy_all,
            paths.external_dir / "wy_precinct_results.parquet",
            source_urls=wy_used,
            entity_grain=VOTER_AGG_GRAIN,
            tier=TIER,
            raw_sha256=wy_shas,
            extra_meta={"unique_counties": int(wy_all["county_fips_2022"].nunique())},
        )
        wy_res_odcs = write_odcs_contract(
            build_odcs_contract_from_parquet(wy_res_pq, DATASET_SPECS["wy_precinct_results"]),
            wy_res_pq.with_suffix(".odcs.json"),
        )
        row_counts["wy_precinct_results"] = len(wy_all)

        wy_cpath, wy_csha = _fetch_wy_candidates_scrubbed(
            wy_candidates_url,
            paths.raw_dir / "2026_WY_General_Election_Candidates.scrubbed.csv",
            transport=eff_transport,
            offline=offline,
        )
        wy_cand_df = parse_wy_candidates_csv(wy_cpath, year=2026)
        wy_cand_pq, wy_cand_rec = write_parquet_with_receipt(
            wy_cand_df,
            paths.external_dir / "wy_candidates.parquet",
            source_urls=[wy_candidates_url],
            entity_grain=OFFICIAL_GRAIN,
            tier=TIER,
            raw_sha256={wy_cpath.name: wy_csha},
            extra_meta={"contact_pii_scrubbed_before_cache": True},
        )
        wy_cand_odcs = write_odcs_contract(
            build_odcs_contract_from_parquet(wy_cand_pq, DATASET_SPECS["wy_candidates"]),
            wy_cand_pq.with_suffix(".odcs.json"),
        )
        row_counts["wy_candidates"] = len(wy_cand_df)

    logger.success(f"Built NE/WY direct state_admin artifacts: {row_counts}")
    return NeWyDirectBuildResult(
        paths=paths,
        ne_results_parquet=ne_res_pq,
        ne_results_receipt=ne_res_rec,
        ne_results_odcs=ne_res_odcs,
        ne_candidates_parquet=ne_cand_pq,
        ne_candidates_receipt=ne_cand_rec,
        ne_candidates_odcs=ne_cand_odcs,
        wy_results_parquet=wy_res_pq,
        wy_results_receipt=wy_res_rec,
        wy_results_odcs=wy_res_odcs,
        wy_candidates_parquet=wy_cand_pq,
        wy_candidates_receipt=wy_cand_rec,
        wy_candidates_odcs=wy_cand_odcs,
        row_counts=row_counts,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Ingest NE 2026G Media.csv/JSON & WY ZIPs/CSV.")
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument("--skip-downloads", action="store_true", help="Fail-closed offline mode.")
    args = parser.parse_args(argv)
    build_ne_wy_direct(args.data_dir, offline=args.skip_downloads)


if __name__ == "__main__":
    main()


__all__ = [
    "DATASET_SPECS",
    "NE_CANDIDATES_SCHEMA",
    "NE_COUNTY_TO_FIPS",
    "NE_GET_CANDIDATES_URL",
    "NE_MEDIA_CSV_URL",
    "NE_MEDIA_RESULTS_SCHEMA",
    "OFFICIAL_GRAIN",
    "SUBDIR",
    "TIER",
    "VOTER_AGG_GRAIN",
    "WY_2024G_ZIP_URL",
    "WY_2026G_CANDIDATES_CSV_URL",
    "WY_2026G_ZIP_URL",
    "WY_CANDIDATES_SCHEMA",
    "WY_COUNTY_TO_FIPS",
    "WY_PRECINCT_RESULTS_SCHEMA",
    "WY_RESULTS_ZIP_URLS",
    "NeWyDirectBuildResult",
    "build_ne_wy_direct",
    "main",
    "map_ne_county_to_fips",
    "map_wy_county_to_fips",
    "parse_ne_candidates_json",
    "parse_ne_media_csv",
    "parse_wy_candidates_csv",
    "parse_wy_results_zip",
    "scrub_wy_candidates_csv_bytes",
]
