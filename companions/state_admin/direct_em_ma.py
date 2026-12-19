"""Tier A (PD43+) + Tier C (harvested MA SEC XLSXs) connector for Massachusetts.

1. **Tier A (``companions/``):** MA PD43+ JSON election catalog & 351-town precinct CSVs
   (``electionstats.state.ma.us``). **CRITICAL PII GUARDRAIL:** strips candidate ``address1``,
   ``address2``, and ``date_of_birth`` keys immediately when ingesting PD43+ JSON! Handles the
   precinct CSV's 3-col-shorter row-1 party subheader, ``Ward='-'``, comma-quoted ints, and
   ``TOTALS`` footer row.
2. **Tier C (``companions_local/``):** Local harvested 2020-2026 MA SEC voter registration
   (``*-state-reg.xlsx``) and Early/VBM/Ballot/Turnout statistics XLSXs parsed via ``calamine``.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
import csv
from dataclasses import dataclass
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
    assert_disk_headroom,
    assert_tier_a_url_safe,
    fetch_with_content_guard,
    paths_for,
    verify_parquet_receipt,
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
from eavs.io import apply_arrow_schema, clean_opt_str_scalar, file_sha256, write_text_atomic

CONNECTOR_NAME: str = "state_admin_ma"
SUBDIR_TIER_A: str = "state_admin/ma_pd43"
SUBDIR_TIER_C: str = "state_admin/ma_sec"

MA_PD43_SEARCH_URL: str = (
    "https://electionstats.state.ma.us/elections/search/year_from:2024/year_to:2026.json"
)
MA_PD43_CSV_TEMPLATE: str = (
    "https://electionstats.state.ma.us/elections/download/{election_id}/precinct_include:1/"
)

MA_COUNTY_NAME_TO_FIPS: dict[str, str] = {
    "BARNSTABLE": "25001",
    "BERKSHIRE": "25003",
    "BRISTOL": "25005",
    "DUKES": "25007",
    "ESSEX": "25009",
    "FRANKLIN": "25011",
    "HAMPDEN": "25013",
    "HAMPSHIRE": "25015",
    "MIDDLESEX": "25017",
    "NANTUCKET": "25019",
    "NORFOLK": "25021",
    "PLYMOUTH": "25023",
    "SUFFOLK": "25025",
    "WORCESTER": "25027",
}

_PD43_STRIP_KEYS: frozenset[str] = frozenset(
    {
        "address1",
        "address2",
        "street_address",
        "date_of_birth",
        "dob",
        "email",
        "phone",
        "zip",
        "zipcode",
    }
)
_TOTAL_ROW_RE = re.compile(r"^(?:STATEWIDE\s+|GRAND\s+)?TOTALS?:?$", re.IGNORECASE)

MA_PD43_ELECTIONS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("election_id", pa.string()),
    ("election_date", pa.string()),
    ("office_name", pa.string()),
    ("district_name", pa.string()),
    ("candidate_id", pa.string()),
    ("candidate_name", pa.string()),
    ("party", pa.string()),
    ("candidate_votes", pa.int64()),
    ("total_votes", pa.int64()),
    ("blank_votes", pa.int64()),
)

MA_PD43_PRECINCT_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("election_id", pa.string()),
    ("town_name", pa.string()),
    ("ward", pa.string()),
    ("precinct", pa.string()),
    ("candidate_name", pa.string()),
    ("party", pa.string()),
    ("votes", pa.int64()),
    ("blanks", pa.int64()),
    ("total_votes_cast", pa.int64()),
)

MA_SEC_REG_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("geo_level", pa.string()),
    ("county_fips_2022", pa.string()),
    ("jurisdiction_name", pa.string()),
    ("registered_voters", pa.int64()),
    ("democratic", pa.int64()),
    ("republican", pa.int64()),
    ("unenrolled", pa.int64()),
    ("libertarian", pa.int64()),
    ("green_rainbow", pa.int64()),
    ("other_party", pa.int64()),
)

MA_SEC_TURNOUT_MAIL_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("town_name", pa.string()),
    ("registered_voters", pa.int64()),
    ("ballots_cast", pa.int64()),
    ("mail_ballots_cast", pa.int64()),
    ("early_ballots_cast", pa.int64()),
    ("election_day_ballots_cast", pa.int64()),
    ("mail_ballots_mailed", pa.int64()),
    ("mail_ballots_returned", pa.int64()),
    ("mail_ballots_accepted", pa.int64()),
    ("mail_ballots_rejected", pa.int64()),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "ma_pd43_elections": build_state_admin_spec(
        dataset_id="st_ma_pd43_elections",
        table_name="ma_pd43_elections",
        tier="A",
        origin="publisher",
        entity_grain="public_official",
        primary_key=("election_id", "candidate_id"),
        caveats=(
            "Strictly strips candidate address1, address2, and date_of_birth from PD43+ JSON.",
        ),
        description="Massachusetts PD43+ election-candidate catalog with addresses stripped.",
    ),
    "ma_pd43_precinct_results": build_state_admin_spec(
        dataset_id="st_ma_pd43_precinct_results",
        table_name="ma_pd43_precinct_results",
        tier="A",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=("election_id", "town_name", "ward", "precinct", "candidate_name"),
        caveats=("PD43+ CSVs lack native 10-digit town FIPS; join by normalized MA town_name.",),
        description="Massachusetts PD43+ 351-town precinct election results.",
    ),
    "ma_sec_registration": build_state_admin_spec(
        dataset_id="st_ma_sec_registration",
        table_name="ma_sec_registration",
        tier="C",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=("Year", "geo_level", "jurisdiction_name"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="eavs_geo_bridge",
                to_columns=("county_fips_2022",),
                relationship_type="project_rule",
                description="MA 14-county FIPS (25001-25027) on county-level rows.",
            ),
        ),
        description="Massachusetts SEC 2020-2026 harvested voter registration by county & town.",
    ),
    "ma_sec_turnout_mail": build_state_admin_spec(
        dataset_id="st_ma_sec_turnout_mail",
        table_name="ma_sec_turnout_mail",
        tier="C",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=("Year", "town_name"),
        description="Massachusetts SEC 2020-2026 harvested town turnout, early, & VBM rejections.",
    ),
}


@dataclass(frozen=True)
class MaPd43BuildResult:
    """Tier A artifacts produced by `build_ma_pd43`."""

    paths: CompanionPaths
    elections_parquet: Path
    precincts_parquet: Path
    row_counts: dict[str, int]


@dataclass(frozen=True)
class MaSecLocalBuildResult:
    """Tier C artifacts produced by `build_ma_sec_local`."""

    paths: CompanionPaths
    registration_parquet: Path
    turnout_mail_parquet: Path
    row_counts: dict[str, int]


def _parse_int(val: object) -> int | None:
    s = clean_opt_str_scalar(val)
    if s is None or s in {"-", "--", "N/A"}:
        return None
    cleaned = s.replace(",", "").strip()
    return int(float(cleaned)) if cleaned else None


def _strip_pd43_pii(obj: Mapping[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in obj.items() if str(k).strip().lower() not in _PD43_STRIP_KEYS}


def _scrub_pd43_search_pii(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Strip candidate residential addresses and DOBs in memory before caching raw JSON."""
    cleaned: dict[str, Any] = dict(payload)
    raw_items = payload.get("output")
    if not isinstance(raw_items, Sequence) or isinstance(raw_items, (str, bytes)):
        return cleaned
    safe_items: list[Any] = []
    for item in raw_items:
        if not isinstance(item, Mapping):
            safe_items.append(item)
            continue
        item_copy = dict(item)
        for key in ("CandidateToElection", "Candidates"):
            c_list = item_copy.get(key)
            if isinstance(c_list, Sequence) and not isinstance(c_list, (str, bytes)):
                safe_list: list[Any] = []
                for entry in c_list:
                    if not isinstance(entry, Mapping):
                        safe_list.append(entry)
                        continue
                    safe_entry = _strip_pd43_pii(entry)
                    raw_cand = safe_entry.get("Candidate")
                    if isinstance(raw_cand, Mapping):
                        safe_entry["Candidate"] = _strip_pd43_pii(raw_cand)
                    safe_list.append(safe_entry)
                item_copy[key] = safe_list
        safe_items.append(item_copy)
    cleaned["output"] = safe_items
    return cleaned


def parse_ma_pd43_search_json(payload: Mapping[str, Any]) -> pd.DataFrame:
    """Parse PD43+ search JSON while stripping candidate `address1`/`address2`/`date_of_birth`."""
    items = payload.get("output") if isinstance(payload.get("output"), Sequence) else []
    records: list[dict[str, Any]] = []
    for item in items:
        if not isinstance(item, Mapping):
            continue
        elec = item.get("Election") if isinstance(item.get("Election"), Mapping) else {}
        office = item.get("Office") if isinstance(item.get("Office"), Mapping) else {}
        dist = item.get("District") if isinstance(item.get("District"), Mapping) else {}
        eid = clean_opt_str_scalar(elec.get("id"))
        if not eid:
            continue
        yr = _parse_int(elec.get("year")) or 2026
        edate = clean_opt_str_scalar(elec.get("date"))
        oname = clean_opt_str_scalar(office.get("name") or elec.get("name"))
        dname = clean_opt_str_scalar(dist.get("display_name") or dist.get("name"))
        total_v = _parse_int(elec.get("n_total_votes"))
        blank_v = _parse_int(elec.get("n_blank_votes"))

        c_links = item.get("CandidateToElection") or item.get("Candidates") or []
        if not c_links:
            records.append(
                {
                    "Year": yr,
                    "State_Abbr": "MA",
                    "election_id": eid,
                    "election_date": edate,
                    "office_name": oname,
                    "district_name": dname,
                    "candidate_id": "",
                    "candidate_name": None,
                    "party": None,
                    "candidate_votes": None,
                    "total_votes": total_v,
                    "blank_votes": blank_v,
                }
            )
            continue

        for cl in c_links:
            if not isinstance(cl, Mapping):
                continue
            safe_cl = _strip_pd43_pii(cl)
            raw_cand = safe_cl.get("Candidate")
            safe_cand = _strip_pd43_pii(raw_cand) if isinstance(raw_cand, Mapping) else {}
            cid = clean_opt_str_scalar(
                safe_cand.get("id") or safe_cl.get("candidate_id") or safe_cl.get("id")
            )
            cname = clean_opt_str_scalar(
                safe_cand.get("display_name")
                or safe_cand.get("name")
                or safe_cl.get("display_name")
                or safe_cl.get("name")
            )
            records.append(
                {
                    "Year": yr,
                    "State_Abbr": "MA",
                    "election_id": eid,
                    "election_date": edate,
                    "office_name": oname,
                    "district_name": dname,
                    "candidate_id": cid or "",
                    "candidate_name": cname,
                    "party": clean_opt_str_scalar(safe_cl.get("party") or safe_cand.get("party")),
                    "candidate_votes": _parse_int(safe_cl.get("n_votes")),
                    "total_votes": total_v,
                    "blank_votes": blank_v,
                }
            )
    return apply_arrow_schema(pd.DataFrame(records), MA_PD43_ELECTIONS_SCHEMA)


def parse_ma_pd43_precinct_csv(
    csv_path: Path,
    *,
    election_id: str,
    year: int = 2026,
) -> pd.DataFrame:
    """Parse PD43+ precinct CSV (row-1 party subheader 3 cols shorter, Ward='-', TOTALS footer)."""
    enc = detect_text_encoding(csv_path)
    with Path(csv_path).open("r", encoding=enc, newline="") as fh:
        rows = list(csv.reader(fh))
    if len(rows) < 3:
        return apply_arrow_schema(pd.DataFrame(), MA_PD43_PRECINCT_SCHEMA)

    hdr = [c.strip() for c in rows[0]]
    sub = [c.strip() for c in rows[1]]
    # Pad party subheader (typically 3 cols shorter than row 0: omits All Others/Blanks/Total)
    if len(sub) < len(hdr):
        sub.extend([""] * (len(hdr) - len(sub)))

    # Identify fixed meta/summary columns vs candidate columns (typically cols 3..N-4)
    idx_blanks = next((i for i, h in enumerate(hdr) if h.lower() == "blanks"), None)
    idx_total = next((i for i, h in enumerate(hdr) if "total votes" in h.lower()), None)
    skip_idx = {0, 1, 2}
    if idx_blanks is not None:
        skip_idx.add(idx_blanks)
    if idx_total is not None:
        skip_idx.add(idx_total)

    cand_indices = [
        i for i, h in enumerate(hdr) if i not in skip_idx and h and h.lower() != "all others"
    ]
    records: list[dict[str, Any]] = []
    for row in rows[2:]:
        if not row:
            continue
        town = clean_opt_str_scalar(row[0] if len(row) > 0 else None)
        if not town or _TOTAL_ROW_RE.match(town):
            continue
        ward_raw = clean_opt_str_scalar(row[1] if len(row) > 1 else None)
        ward = "" if (ward_raw is None or ward_raw == "-") else ward_raw
        prec_raw = clean_opt_str_scalar(row[2] if len(row) > 2 else None)
        prec = "" if (prec_raw is None or prec_raw == "-") else prec_raw
        blanks = (
            _parse_int(row[idx_blanks])
            if idx_blanks is not None and idx_blanks < len(row)
            else None
        )
        total_v = (
            _parse_int(row[idx_total]) if idx_total is not None and idx_total < len(row) else None
        )
        for ci in cand_indices:
            if ci >= len(row):
                continue
            records.append(
                {
                    "Year": int(year),
                    "State_Abbr": "MA",
                    "election_id": str(election_id),
                    "town_name": town.upper(),
                    "ward": ward,
                    "precinct": prec,
                    "candidate_name": hdr[ci],
                    "party": sub[ci] or None,
                    "votes": _parse_int(row[ci]) or 0,
                    "blanks": blanks,
                    "total_votes_cast": total_v,
                }
            )
    return apply_arrow_schema(pd.DataFrame(records), MA_PD43_PRECINCT_SCHEMA)


def _year_from_filename(path: Path) -> int:
    m = re.search(r"(20\d{2})", path.name)
    if not m:
        raise ValueError(f"Cannot infer election year from filename {path.name!r}.")
    return int(m.group(1))


def parse_ma_sec_reg_xlsx(xlsx_path: Path, *, year: int | None = None) -> pd.DataFrame:
    """Parse one harvested MA SEC `YYYY-state-reg.xlsx` (`By County` + `By Municipality`)."""
    yr = _year_from_filename(xlsx_path) if year is None else int(year)
    sheets = list_excel_sheets_calamine(xlsx_path)
    records: list[dict[str, Any]] = []
    for sname, geo_level in (("By County", "county"), ("By Municipality", "municipality")):
        if sname not in sheets:
            continue
        df = read_excel_calamine(xlsx_path, sheet_name=sname, header=0)
        cols = {re.sub(r"\s+", " ", str(c).strip()).lower(): c for c in df.columns}
        name_col = cols.get("county") or cols.get("municipality") or cols.get("city/town")
        if name_col is None:
            continue
        for _, row in df.iterrows():
            nm = clean_opt_str_scalar(row.get(name_col))
            if not nm or _TOTAL_ROW_RE.match(nm):
                continue
            norm_nm = nm.upper().strip()
            fips = (
                MA_COUNTY_NAME_TO_FIPS.get(normalize_county_name(norm_nm, state_abbr="MA"))
                if geo_level == "county"
                else None
            )
            records.append(
                {
                    "Year": yr,
                    "State_Abbr": "MA",
                    "geo_level": geo_level,
                    "county_fips_2022": fips,
                    "jurisdiction_name": norm_nm,
                    "registered_voters": _parse_int(row.get(cols.get("registered voters", ""))),
                    "democratic": _parse_int(
                        row.get(cols.get("democratic") or cols.get("democrat") or "")
                    ),
                    "republican": _parse_int(row.get(cols.get("republican", ""))),
                    "unenrolled": _parse_int(row.get(cols.get("unenrolled", ""))),
                    "libertarian": _parse_int(row.get(cols.get("libertarian", ""))),
                    "green_rainbow": _parse_int(row.get(cols.get("green-rainbow", ""))),
                    "other_party": _parse_int(row.get(cols.get("other", ""))),
                }
            )
    return apply_arrow_schema(pd.DataFrame(records), MA_SEC_REG_SCHEMA)


def _find_header_row(raw: pd.DataFrame, required_tokens: Sequence[str]) -> int | None:
    for idx, vals in enumerate(raw.itertuples(index=False, name=None)):
        joined = " | ".join((clean_opt_str_scalar(v) or "").lower() for v in vals)
        if all(tok in joined for tok in required_tokens):
            return idx
    return None


def parse_ma_sec_turnout_xlsx(xlsx_path: Path, *, year: int | None = None) -> pd.DataFrame:
    """Normalize 2020/2022/2024/2026 harvested MA SEC Early/VBM/Turnout XLSXs via `calamine`."""
    yr = _year_from_filename(xlsx_path) if year is None else int(year)
    sheets = list_excel_sheets_calamine(xlsx_path)
    towns: dict[str, dict[str, Any]] = {}

    def _entry(town: str) -> dict[str, Any]:
        key = town.upper().strip()
        if key not in towns:
            towns[key] = {
                "Year": yr,
                "State_Abbr": "MA",
                "town_name": key,
                "registered_voters": None,
                "ballots_cast": None,
                "mail_ballots_cast": None,
                "early_ballots_cast": None,
                "election_day_ballots_cast": None,
                "mail_ballots_mailed": None,
                "mail_ballots_returned": None,
                "mail_ballots_accepted": None,
                "mail_ballots_rejected": None,
            }
        return towns[key]

    # 1. Turnout / Method breakdown
    if "Overall Turnout" in sheets:
        raw = read_excel_calamine(xlsx_path, sheet_name="Overall Turnout", header=None)
        h_idx = _find_header_row(raw, ("voters", "turnout"))
        if h_idx is not None:
            hdrs = [(clean_opt_str_scalar(v) or "").lower() for v in raw.iloc[h_idx].tolist()]
            for vals in raw.iloc[h_idx + 1 :].itertuples(index=False, name=None):
                nm = clean_opt_str_scalar(vals[0] if vals else None)
                if not nm or _TOTAL_ROW_RE.match(nm) or nm.upper() in {"CITY/TOWN", "MUNICIPALITY"}:
                    continue
                rec = _entry(nm)
                for col_i, h in enumerate(hdrs):
                    if col_i == 0 or col_i >= len(vals):
                        continue
                    if h in {"registered voters", "voters"}:
                        rec["registered_voters"] = _parse_int(vals[col_i])
                    elif h in {"total ballots cast", "ballots cast"}:
                        rec["ballots_cast"] = _parse_int(vals[col_i])
                    elif h in {"mail", "mail voter turnout"}:
                        rec["mail_ballots_cast"] = _parse_int(vals[col_i])
                    elif h in {"early", "early voter turnout"}:
                        rec["early_ballots_cast"] = _parse_int(vals[col_i])
                    elif h in {"election day", "election day turnout"}:
                        rec["election_day_ballots_cast"] = _parse_int(vals[col_i])
    elif "Turnout & Overview" in sheets:
        raw = read_excel_calamine(xlsx_path, sheet_name="Turnout & Overview", header=None)
        h_idx = _find_header_row(raw, ("registered voters", "ballots cast"))
        if h_idx is not None:
            hdrs = [(clean_opt_str_scalar(v) or "").lower() for v in raw.iloc[h_idx].tolist()]
            for vals in raw.iloc[h_idx + 1 :].itertuples(index=False, name=None):
                nm = clean_opt_str_scalar(vals[0] if vals else None)
                if not nm or _TOTAL_ROW_RE.match(nm):
                    continue
                rec = _entry(nm)
                for col_i, h in enumerate(hdrs):
                    if col_i == 0 or col_i >= len(vals):
                        continue
                    if h == "registered voters":
                        rec["registered_voters"] = _parse_int(vals[col_i])
                    elif h == "ballots cast":
                        rec["ballots_cast"] = _parse_int(vals[col_i])
                    elif h == "ballots mailed and/or voted":
                        rec["mail_ballots_mailed"] = _parse_int(vals[col_i])
                    elif h == "ballots returned":
                        rec["mail_ballots_returned"] = _parse_int(vals[col_i])
                    elif h == "ballots accepted":
                        rec["mail_ballots_accepted"] = _parse_int(vals[col_i])
        if "Turnout by Method" in sheets:
            raw_m = read_excel_calamine(xlsx_path, sheet_name="Turnout by Method", header=None)
            h_m = _find_header_row(raw_m, ("% by mail", "total ballots cast"))
            if h_m is not None:
                for vals in raw_m.iloc[h_m + 1 :].itertuples(index=False, name=None):
                    nm = clean_opt_str_scalar(vals[0] if vals else None)
                    if not nm or _TOTAL_ROW_RE.match(nm):
                        continue
                    rec = _entry(nm)
                    if len(vals) > 7:
                        rec["mail_ballots_cast"] = _parse_int(vals[1])
                        rec["early_ballots_cast"] = _parse_int(vals[4])
                        rec["election_day_ballots_cast"] = _parse_int(vals[7])

    # 2. Mail returns & rejections
    for msheet in ("Mail-in Ballot Returns", "Rejection Rate", "Rejected Ballots"):
        if msheet not in sheets:
            continue
        raw = read_excel_calamine(xlsx_path, sheet_name=msheet, header=None)
        h_idx = _find_header_row(raw, ("rejected",))
        if h_idx is None:
            continue
        hdrs = [(clean_opt_str_scalar(v) or "").lower() for v in raw.iloc[h_idx].tolist()]
        for vals in raw.iloc[h_idx + 1 :].itertuples(index=False, name=None):
            nm = clean_opt_str_scalar(vals[0] if vals else None)
            if not nm or _TOTAL_ROW_RE.match(nm) or nm.upper() in {"CITY/TOWN", "MUNICIPALITY"}:
                continue
            rec = _entry(nm)
            for col_i, h in enumerate(hdrs):
                if col_i == 0 or col_i >= len(vals):
                    continue
                if h == "ballots mailed":
                    rec["mail_ballots_mailed"] = _parse_int(vals[col_i])
                elif h in {"ballots returned", "total ballots received", "received ballots"}:
                    if rec["mail_ballots_returned"] is None:
                        rec["mail_ballots_returned"] = _parse_int(vals[col_i])
                elif h in {"ballots accepted", "mail ballots accepted", "accepted ballots"}:
                    if rec["mail_ballots_accepted"] is None:
                        rec["mail_ballots_accepted"] = _parse_int(vals[col_i])
                elif h in {"ballots rejected", "ballots received & rejected", "rejected ballots"}:
                    rec["mail_ballots_rejected"] = _parse_int(vals[col_i])

    df = pd.DataFrame(list(towns.values()))
    if not df.empty:
        df = df.sort_values(["Year", "town_name"], kind="mergesort").reset_index(drop=True)
    return apply_arrow_schema(df, MA_SEC_TURNOUT_MAIL_SCHEMA)


def build_ma_pd43(
    data_dir: Path | None = None,
    *,
    search_url: str = MA_PD43_SEARCH_URL,
    election_ids: Sequence[str] | None = None,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> MaPd43BuildResult:
    """Tier A builder for MA PD43+ catalog (addresses stripped) & precinct CSVs."""
    assert_tier_a_url_safe(search_url)
    paths = paths_for(data_dir, tier="A", subdir=SUBDIR_TIER_A)
    assert_disk_headroom(paths.external_dir)

    search_json = paths.raw_dir / "ma_pd43_search.json"
    eff_transport = blocked_network_transport() if offline else transport

    with build_http_client(transport=eff_transport) as client:
        if offline:
            if not search_json.is_file() or search_json.stat().st_size == 0:
                raise FileNotFoundError(
                    f"Offline mode (--skip-downloads): missing cached {search_json}."
                )
            payload = _scrub_pd43_search_pii(json.loads(search_json.read_text(encoding="utf-8")))
            search_sha = file_sha256(search_json)
        else:
            resp = client.get(search_url)
            resp.raise_for_status()
            head_low = resp.content[:512].lstrip().lower()
            if not head_low.startswith((b"{", b"[")):
                raise ValueError(
                    f"Expected JSON payload from MA PD43+ search {search_url}, "
                    f"got {head_low[:32]!r}."
                )
            raw_payload = resp.json()
            if not isinstance(raw_payload, Mapping):
                raise ValueError(f"Expected JSON object from MA PD43+ search {search_url}.")
            payload = _scrub_pd43_search_pii(raw_payload)
            write_text_atomic(json.dumps(payload, indent=2) + "\n", search_json)
            search_sha = file_sha256(search_json)
        elec_df = parse_ma_pd43_search_json(payload)

        if election_ids is None:
            eids = (
                elec_df["election_id"].dropna().unique().tolist()[:3] if not elec_df.empty else []
            )
        else:
            eids = [str(e) for e in election_ids]

        yr_by_eid = (
            dict(zip(elec_df["election_id"].tolist(), elec_df["Year"].tolist(), strict=True))
            if not elec_df.empty
            else {}
        )
        prec_frames: list[pd.DataFrame] = []
        prec_shas: dict[str, str] = {}
        prec_urls: list[str] = []
        for eid in eids:
            csv_url = MA_PD43_CSV_TEMPLATE.format(election_id=eid)
            assert_tier_a_url_safe(csv_url)
            dest = paths.raw_dir / f"ma_pd43_precinct_{eid}.csv"
            _, csha = fetch_with_content_guard(
                csv_url,
                dest,
                tier="A",
                expected_kind="csv",
                client=client,
                offline=offline,
                label=f"MA PD43+ CSV {eid}",
            )
            prec_shas[dest.name] = csha
            prec_urls.append(csv_url)
            prec_frames.append(
                parse_ma_pd43_precinct_csv(
                    dest, election_id=eid, year=int(yr_by_eid.get(eid, 2026))
                )
            )

    prec_df = (
        pd.concat(prec_frames, ignore_index=True)
        if prec_frames
        else apply_arrow_schema(pd.DataFrame(), MA_PD43_PRECINCT_SCHEMA)
    )
    prec_df = apply_arrow_schema(prec_df, MA_PD43_PRECINCT_SCHEMA)

    elec_pq, _ = write_parquet_with_receipt(
        elec_df,
        paths.external_dir / "ma_pd43_elections.parquet",
        source_urls=[search_url],
        entity_grain="public_official",
        tier="A",
        raw_sha256={search_json.name: search_sha},
        extra_meta={"connector": CONNECTOR_NAME, "addresses_stripped": True},
    )
    write_odcs_contract(
        build_odcs_contract_from_parquet(elec_pq, DATASET_SPECS["ma_pd43_elections"]),
        elec_pq.with_suffix(".odcs.json"),
    )

    prec_pq, _ = write_parquet_with_receipt(
        prec_df,
        paths.external_dir / "ma_pd43_precinct_results.parquet",
        source_urls=prec_urls or [search_url],
        entity_grain="voter_aggregate",
        tier="A",
        raw_sha256=prec_shas or {search_json.name: search_sha},
        extra_meta={"connector": CONNECTOR_NAME, "election_count": len(eids)},
    )
    write_odcs_contract(
        build_odcs_contract_from_parquet(prec_pq, DATASET_SPECS["ma_pd43_precinct_results"]),
        prec_pq.with_suffix(".odcs.json"),
    )
    counts = {"ma_pd43_elections": len(elec_df), "ma_pd43_precinct_results": len(prec_df)}
    logger.success(f"Built MA PD43+ Tier A artifacts: {counts}")
    return MaPd43BuildResult(
        paths=paths,
        elections_parquet=elec_pq,
        precincts_parquet=prec_pq,
        row_counts=counts,
    )


def build_ma_sec_local(
    harvest_dir: Path | None = None,
    data_dir: Path | None = None,
    *,
    offline: bool = False,
) -> MaSecLocalBuildResult:
    """Tier C builder for locally harvested 2020-2026 MA SEC VR and Early/VBM XLSXs."""
    paths = paths_for(data_dir, tier="C", subdir=SUBDIR_TIER_C)
    assert_disk_headroom(paths.external_dir)

    reg_target = paths.external_dir / "ma_sec_registration.parquet"
    to_target = paths.external_dir / "ma_sec_turnout_mail.parquet"
    src_dir = Path(harvest_dir) if harvest_dir is not None else None
    has_inputs = src_dir is not None and src_dir.is_dir() and bool(list(src_dir.glob("*.xlsx")))

    if offline and not has_inputs:
        reg_rec = verify_parquet_receipt(reg_target)
        to_rec = verify_parquet_receipt(to_target)
        return MaSecLocalBuildResult(
            paths=paths,
            registration_parquet=reg_target,
            turnout_mail_parquet=to_target,
            row_counts={
                "ma_sec_registration": int(reg_rec["row_count"]),
                "ma_sec_turnout_mail": int(to_rec["row_count"]),
            },
        )
    if src_dir is None or not src_dir.is_dir():
        raise FileNotFoundError(f"Missing MA SEC harvest directory: {src_dir}")

    reg_frames: list[pd.DataFrame] = []
    to_frames: list[pd.DataFrame] = []
    reg_shas: dict[str, str] = {}
    to_shas: dict[str, str] = {}

    for p in sorted(src_dir.glob("*.xlsx")):
        low = p.name.lower()
        if "state-reg" in low:
            reg_frames.append(parse_ma_sec_reg_xlsx(p))
            reg_shas[p.name] = file_sha256(p)
        elif any(tok in low for tok in ("turnout", "ballot-statistics", "early-and-vote-by-mail")):
            to_frames.append(parse_ma_sec_turnout_xlsx(p))
            to_shas[p.name] = file_sha256(p)

    reg_df = (
        pd.concat(reg_frames, ignore_index=True)
        if reg_frames
        else apply_arrow_schema(pd.DataFrame(), MA_SEC_REG_SCHEMA)
    )
    to_df = (
        pd.concat(to_frames, ignore_index=True)
        if to_frames
        else apply_arrow_schema(pd.DataFrame(), MA_SEC_TURNOUT_MAIL_SCHEMA)
    )
    reg_df = apply_arrow_schema(reg_df, MA_SEC_REG_SCHEMA)
    to_df = apply_arrow_schema(to_df, MA_SEC_TURNOUT_MAIL_SCHEMA)

    src_hub = (
        "https://www.sec.state.ma.us/divisions/elections/research-and-statistics/statistics-hub.htm"
    )
    reg_pq, _ = write_parquet_with_receipt(
        reg_df,
        paths.external_dir / "ma_sec_registration.parquet",
        source_urls=[src_hub],
        entity_grain="voter_aggregate",
        tier="C",
        raw_sha256=reg_shas,
        extra_meta={"connector": CONNECTOR_NAME, "source_files": sorted(reg_shas)},
    )
    write_odcs_contract(
        build_odcs_contract_from_parquet(reg_pq, DATASET_SPECS["ma_sec_registration"]),
        reg_pq.with_suffix(".odcs.json"),
    )

    to_pq, _ = write_parquet_with_receipt(
        to_df,
        paths.external_dir / "ma_sec_turnout_mail.parquet",
        source_urls=[src_hub],
        entity_grain="voter_aggregate",
        tier="C",
        raw_sha256=to_shas,
        extra_meta={"connector": CONNECTOR_NAME, "source_files": sorted(to_shas)},
    )
    write_odcs_contract(
        build_odcs_contract_from_parquet(to_pq, DATASET_SPECS["ma_sec_turnout_mail"]),
        to_pq.with_suffix(".odcs.json"),
    )
    counts = {"ma_sec_registration": len(reg_df), "ma_sec_turnout_mail": len(to_df)}
    logger.success(f"Built MA SEC Tier C local artifacts: {counts}")
    return MaSecLocalBuildResult(
        paths=paths,
        registration_parquet=reg_pq,
        turnout_mail_parquet=to_pq,
        row_counts=counts,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Build MA PD43+ (Tier A) & SEC local (Tier C).")
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument("--harvest-dir", type=Path, default=None)
    parser.add_argument("--skip-downloads", action="store_true")
    args = parser.parse_args(argv)
    if args.harvest_dir is not None:
        build_ma_sec_local(args.harvest_dir, args.data_dir, offline=args.skip_downloads)
    else:
        build_ma_pd43(args.data_dir, offline=args.skip_downloads)


if __name__ == "__main__":
    main()

__all__ = [
    "CONNECTOR_NAME",
    "DATASET_SPECS",
    "MA_COUNTY_NAME_TO_FIPS",
    "MA_PD43_CSV_TEMPLATE",
    "MA_PD43_ELECTIONS_SCHEMA",
    "MA_PD43_PRECINCT_SCHEMA",
    "MA_PD43_SEARCH_URL",
    "MA_SEC_REG_SCHEMA",
    "MA_SEC_TURNOUT_MAIL_SCHEMA",
    "SUBDIR_TIER_A",
    "SUBDIR_TIER_C",
    "MaPd43BuildResult",
    "MaSecLocalBuildResult",
    "build_ma_pd43",
    "build_ma_sec_local",
    "main",
    "parse_ma_pd43_precinct_csv",
    "parse_ma_pd43_search_json",
    "parse_ma_sec_reg_xlsx",
    "parse_ma_sec_turnout_xlsx",
]
