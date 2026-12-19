"""Tier A (UNH GRANIT GIS) + Tier C (harvested NH SOS XLSXs) connector for New Hampshire.

1. **Tier A (``companions/``):** UNH GRANIT ``APB_ElectoralDistricts/FeatureServer/5`` (324
   town/ward units). Preserves integer ``cousub`` zero-padded to 5 digits + 10 NH county FIPS
   (``33001``-``33019``) -> canonical 10-digit ``mcd_fips_10`` while flagging GRANIT's unpadded
   internal ``fips`` code trap.
2. **Tier C (``companions_local/``):** Local harvested ``nh_sos`` XLSXs parsed via ``calamine``:
   - Party Registration History (1970-2026 stateful town/ward blocks).
   - 2026G Ballots Cast (Regular / Absentee / Total across multi-county sheets).
   - 2026G Names on Checklist + Same-Day Registration (SDR columns 1-4).
   - 2026G County Contest Summaries (Governor, US Senator, Constitutional Question).
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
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
    fetch_arcgis_paginated,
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
    list_excel_sheets_calamine,
    normalize_county_name,
    read_excel_calamine,
)
from eavs.download import blocked_network_transport, build_http_client
from eavs.io import apply_arrow_schema, clean_opt_str_scalar, file_sha256, write_text_atomic

CONNECTOR_NAME: str = "state_admin_nh"
SUBDIR_TIER_A: str = "state_admin/nh_granit"
SUBDIR_TIER_C: str = "state_admin/nh_sos"

NH_GRANIT_LAYER5_URL: str = (
    "https://nhgeodata.unh.edu/hosting/rest/services/Hosted/APB_ElectoralDistricts/FeatureServer/5"
)

# Official 10 New Hampshire counties (33001..33019).
NH_COUNTY_NAME_TO_FIPS: dict[str, str] = {
    "BELKNAP": "33001",
    "CARROLL": "33003",
    "CHESHIRE": "33005",
    "COOS": "33007",
    "GRAFTON": "33009",
    "HILLSBOROUGH": "33011",
    "MERRIMACK": "33013",
    "ROCKINGHAM": "33015",
    "STRAFFORD": "33017",
    "SULLIVAN": "33019",
}

_NH_COUNTY_HEADER_RE = re.compile(
    r"^(BELKNAP|CARROLL|CHESHIRE|COOS|GRAFTON|HILLSBOROUGH|MERRIMACK|ROCKINGHAM|STRAFFORD|SULLIVAN)\s+COUNTY",
    re.IGNORECASE,
)

NH_GRANIT_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_name", pa.string()),
    ("cousub_5", pa.string()),
    ("mcd_fips_10", pa.string()),
    ("town_name", pa.string()),
    ("ward", pa.string()),
    ("granit_fips_raw", pa.string()),
    ("shape_area", pa.float64()),
)

NH_PARTY_REG_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("snapshot_date", pa.string()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_name", pa.string()),
    ("town_name", pa.string()),
    ("ward_district", pa.string()),
    ("dem", pa.int64()),
    ("rep", pa.int64()),
    ("und", pa.int64()),
    ("total_registered", pa.int64()),
)

NH_BALLOTS_CHECKLIST_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_name", pa.string()),
    ("town_ward", pa.string()),
    ("regular_ballots", pa.int64()),
    ("absentee_ballots", pa.int64()),
    ("total_ballots", pa.int64()),
    ("checklist_dem", pa.int64()),
    ("checklist_rep", pa.int64()),
    ("checklist_und", pa.int64()),
    ("checklist_total", pa.int64()),
    ("sdr_dem", pa.int64()),
    ("sdr_rep", pa.int64()),
    ("sdr_und", pa.int64()),
    ("sdr_total", pa.int64()),
)

NH_CONTEST_SUMMARY_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_name", pa.string()),
    ("contest_name", pa.string()),
    ("candidate_or_choice", pa.string()),
    ("party", pa.string()),
    ("votes", pa.int64()),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "nh_granit_electoral_districts": build_state_admin_spec(
        dataset_id="st_nh_granit_electoral_districts",
        table_name="nh_granit_electoral_districts",
        tier="A",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=("mcd_fips_10", "ward"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description="NH 10 counties (33001-33019); granit_fips_raw is NH-internal only.",
            ),
        ),
        caveats=(
            "Uses GRANIT Layer 5 (preserves integer cousub & ward); GRANIT fips field is NOT a "
            "Census 10-digit FIPSCode.",
        ),
        description="UNH GRANIT New Hampshire town/ward electoral districts (Layer 5).",
    ),
    "nh_sos_party_registration": build_state_admin_spec(
        dataset_id="st_nh_sos_party_registration",
        table_name="nh_sos_party_registration",
        tier="C",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=("snapshot_date", "county_fips_2022", "town_name", "ward_district"),
        description="New Hampshire SOS harvested town/ward party registration counts.",
    ),
    "nh_sos_ballots_and_checklist": build_state_admin_spec(
        dataset_id="st_nh_sos_ballots_and_checklist",
        table_name="nh_sos_ballots_and_checklist",
        tier="C",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=("Year", "county_fips_2022", "town_ward"),
        description="New Hampshire SOS harvested town/ward ballots cast, checklist, & SDR counts.",
    ),
    "nh_sos_contest_summaries": build_state_admin_spec(
        dataset_id="st_nh_sos_contest_summaries",
        table_name="nh_sos_contest_summaries",
        tier="C",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=("Year", "county_fips_2022", "contest_name", "candidate_or_choice"),
        description="New Hampshire SOS harvested county-level contest vote summaries.",
    ),
}


@dataclass(frozen=True)
class NhGranitBuildResult:
    """Tier A artifacts produced by `build_nh_granit`."""

    paths: CompanionPaths
    districts_parquet: Path
    row_counts: dict[str, int]


@dataclass(frozen=True)
class NhSosLocalBuildResult:
    """Tier C artifacts produced by `build_nh_sos_local`."""

    paths: CompanionPaths
    party_reg_parquet: Path
    ballots_checklist_parquet: Path
    contests_parquet: Path
    row_counts: dict[str, int]


def map_nh_county_fips(name: object) -> str | None:
    """Map one of the 10 New Hampshire county names to 5-digit Census FIPS (`33001`..`33019`)."""
    norm = normalize_county_name(str(name or ""), state_abbr="NH")
    return NH_COUNTY_NAME_TO_FIPS.get(norm)


def _parse_int(val: object) -> int | None:
    s = clean_opt_str_scalar(val)
    if s is None or s in {"-", "--", "N/A"}:
        return None
    return int(float(s.replace(",", "")))


def parse_nh_granit_features(features: Sequence[Mapping[str, Any]]) -> pd.DataFrame:
    """Parse UNH GRANIT Layer 5 features, preserving padded `cousub_5` -> `mcd_fips_10`."""
    records: list[dict[str, Any]] = []
    for feat in features:
        attrs = feat.get("attributes") if isinstance(feat.get("attributes"), Mapping) else feat
        if not isinstance(attrs, Mapping):
            continue
        cname = clean_opt_str_scalar(attrs.get("county"))
        cfips = map_nh_county_fips(cname)
        cousub_raw = clean_opt_str_scalar(attrs.get("cousub"))
        cousub_5: str | None = None
        if cousub_raw:
            digits = re.sub(r"\D", "", cousub_raw.split(".", 1)[0])
            cousub_5 = digits.zfill(5) if digits else None
        mcd10 = f"{cfips}{cousub_5}" if cfips and cousub_5 else ""
        area = attrs.get("SHAPE__Area") or attrs.get("Shape__Area")
        records.append(
            {
                "State_Abbr": "NH",
                "county_fips_2022": cfips,
                "county_name": cname,
                "cousub_5": cousub_5,
                "mcd_fips_10": mcd10,
                "town_name": clean_opt_str_scalar(attrs.get("name")),
                "ward": clean_opt_str_scalar(attrs.get("ward")) or "",
                "granit_fips_raw": clean_opt_str_scalar(attrs.get("fips")),
                "shape_area": float(area) if area is not None else None,
            }
        )
    df = pd.DataFrame(records)
    if not df.empty:
        df = df.sort_values(
            ["county_fips_2022", "mcd_fips_10", "ward"], kind="mergesort"
        ).reset_index(drop=True)
    return apply_arrow_schema(df, NH_GRANIT_SCHEMA)


def parse_nh_party_reg_xlsx(xlsx_path: Path, *, default_year: int = 2026) -> pd.DataFrame:
    """Parse NH SOS stateful town/ward party registration history XLSX via `calamine`."""
    raw = read_excel_calamine(xlsx_path, sheet_name=0, header=None)
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), NH_PARTY_REG_SCHEMA)

    snap_raw = clean_opt_str_scalar(raw.iloc[0, 0]) or ""
    snap_date = snap_raw[:10] if re.match(r"^\d{4}-\d{2}-\d{2}", snap_raw) else str(default_year)
    m_yr = re.search(r"(19|20)\d{2}", snap_date + xlsx_path.name)
    yr = int(m_yr.group(0)) if m_yr else default_year

    current_town: str | None = None
    records: list[dict[str, Any]] = []
    for vals in raw.iloc[1:].itertuples(index=False, name=None):
        c0 = clean_opt_str_scalar(vals[0] if len(vals) > 0 else None)
        c1 = clean_opt_str_scalar(vals[1] if len(vals) > 1 else None)
        if not c0:
            continue
        up0 = c0.upper()
        if up0 == "WARD/DISTRICT" or up0.startswith(("TOTAL ", "GRAND ", "STATEWIDE")):
            continue
        # Town header row has col 0 = town name and col 1..5 all blank
        if c1 is None and all(clean_opt_str_scalar(v) is None for v in vals[1:6]):
            current_town = c0.upper()
            continue
        cfips = map_nh_county_fips(c1)
        if cfips is None or current_town is None:
            continue
        records.append(
            {
                "Year": yr,
                "snapshot_date": snap_date,
                "State_Abbr": "NH",
                "county_fips_2022": cfips,
                "county_name": normalize_county_name(c1, state_abbr="NH"),
                "town_name": current_town,
                "ward_district": c0,
                "dem": _parse_int(vals[2] if len(vals) > 2 else None),
                "rep": _parse_int(vals[3] if len(vals) > 3 else None),
                "und": _parse_int(vals[4] if len(vals) > 4 else None),
                "total_registered": _parse_int(vals[5] if len(vals) > 5 else None),
            }
        )
    return apply_arrow_schema(pd.DataFrame(records), NH_PARTY_REG_SCHEMA)


def parse_nh_ballots_and_checklist_xlsx(
    ballots_xlsx: Path | None = None,
    checklist_xlsx: Path | None = None,
    *,
    year: int = 2026,
) -> pd.DataFrame:
    """Parse NH SOS `ge-ballots-cast.xlsx` and `ge-names-on-checklist.xlsx` (incl. SDR 1-4)."""
    merged: dict[tuple[str, str], dict[str, Any]] = {}

    def _row(cfips: str, cname: str, town_ward: str) -> dict[str, Any]:
        key = (cfips, town_ward.upper())
        if key not in merged:
            merged[key] = {
                "Year": int(year),
                "State_Abbr": "NH",
                "county_fips_2022": cfips,
                "county_name": cname,
                "town_ward": town_ward,
                "regular_ballots": None,
                "absentee_ballots": None,
                "total_ballots": None,
                "checklist_dem": None,
                "checklist_rep": None,
                "checklist_und": None,
                "checklist_total": None,
                "sdr_dem": None,
                "sdr_rep": None,
                "sdr_und": None,
                "sdr_total": None,
            }
        return merged[key]

    if ballots_xlsx is not None and Path(ballots_xlsx).is_file():
        for sheet in list_excel_sheets_calamine(ballots_xlsx):
            raw = read_excel_calamine(ballots_xlsx, sheet_name=sheet, header=None)
            active_county: str | None = None
            for vals in raw.itertuples(index=False, name=None):
                c0 = clean_opt_str_scalar(vals[0] if len(vals) > 0 else None)
                if not c0:
                    continue
                m_cnty = _NH_COUNTY_HEADER_RE.match(c0)
                if m_cnty and "/" in c0:
                    active_county = m_cnty.group(1).upper()
                    continue
                up0 = c0.upper()
                if active_county is None:
                    continue
                if up0.startswith(("TOTAL", "NOVEMBER", "GENERAL ELECTION")):
                    if up0.startswith("TOTAL"):
                        active_county = None
                    continue
                c1 = clean_opt_str_scalar(vals[1] if len(vals) > 1 else None)
                if c1 and c1.upper() == "REGULAR":
                    continue
                cfips = NH_COUNTY_NAME_TO_FIPS.get(active_county)
                if not cfips:
                    continue
                rec = _row(cfips, active_county, c0)
                rec["regular_ballots"] = _parse_int(vals[1] if len(vals) > 1 else None)
                rec["absentee_ballots"] = _parse_int(vals[2] if len(vals) > 2 else None)
                rec["total_ballots"] = _parse_int(vals[3] if len(vals) > 3 else None)

    if checklist_xlsx is not None and Path(checklist_xlsx).is_file():
        for sheet in list_excel_sheets_calamine(checklist_xlsx):
            if sheet.strip().lower() == "summary":
                continue
            raw = read_excel_calamine(checklist_xlsx, sheet_name=sheet, header=None)
            active_county = None
            for vals in raw.itertuples(index=False, name=None):
                c0 = clean_opt_str_scalar(vals[0] if len(vals) > 0 else None)
                if not c0:
                    continue
                m_cnty = _NH_COUNTY_HEADER_RE.match(c0)
                if m_cnty and "/" in c0:
                    active_county = m_cnty.group(1).upper()
                    continue
                up0 = c0.upper()
                if active_county is None:
                    continue
                if up0.startswith(("TOTAL", "1.", "2.", "3.", "4.", "COUNTY SUMMARY")):
                    if up0.startswith("TOTAL"):
                        active_county = None
                    continue
                c1 = clean_opt_str_scalar(vals[1] if len(vals) > 1 else None)
                if c1 and c1.upper() == "DEMOCRATIC":
                    continue
                cfips = NH_COUNTY_NAME_TO_FIPS.get(active_county)
                if not cfips:
                    continue
                rec = _row(cfips, active_county, c0)
                rec["checklist_dem"] = _parse_int(vals[1] if len(vals) > 1 else None)
                rec["checklist_rep"] = _parse_int(vals[2] if len(vals) > 2 else None)
                rec["checklist_und"] = _parse_int(vals[3] if len(vals) > 3 else None)
                rec["checklist_total"] = _parse_int(vals[4] if len(vals) > 4 else None)
                rec["sdr_dem"] = _parse_int(vals[6] if len(vals) > 6 else None)
                rec["sdr_rep"] = _parse_int(vals[7] if len(vals) > 7 else None)
                rec["sdr_und"] = _parse_int(vals[8] if len(vals) > 8 else None)
                rec["sdr_total"] = _parse_int(vals[9] if len(vals) > 9 else None)

    df = pd.DataFrame(list(merged.values()))
    if not df.empty:
        df = df.sort_values(["county_fips_2022", "town_ward"], kind="mergesort").reset_index(
            drop=True
        )
    return apply_arrow_schema(df, NH_BALLOTS_CHECKLIST_SCHEMA)


def parse_nh_contest_summary_xlsx(xlsx_path: Path, *, year: int = 2026) -> pd.DataFrame:
    """Parse NH SOS county-level contest summary XLSX (Governor, US Senate, Question)."""
    raw = read_excel_calamine(xlsx_path, sheet_name=0, header=None)
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), NH_CONTEST_SUMMARY_SCHEMA)

    # Locate first data row starting with Belknap (or any valid NH county)
    first_data: int | None = None
    for idx, vals in enumerate(raw.itertuples(index=False, name=None)):
        c0 = clean_opt_str_scalar(vals[0] if vals else None)
        if c0 and map_nh_county_fips(c0) is not None:
            first_data = idx
            break
    if first_data is None or first_data < 1:
        return apply_arrow_schema(pd.DataFrame(), NH_CONTEST_SUMMARY_SCHEMA)

    hdr_vals = [clean_opt_str_scalar(v) for v in raw.iloc[first_data - 1].tolist()]
    contest_parts = [
        clean_opt_str_scalar(v)
        for row_i in range(max(0, first_data - 3), first_data - 1)
        for v in raw.iloc[row_i].tolist()
        if clean_opt_str_scalar(v)
        and "STATE OF NEW HAMPSHIRE" not in str(v).upper()
        and "GENERAL ELECTION" not in str(v).upper()
        and "NOVEMBER" not in str(v).upper()
    ]
    contest_name = " - ".join(contest_parts) if contest_parts else xlsx_path.stem

    records: list[dict[str, Any]] = []
    for vals in raw.iloc[first_data:].itertuples(index=False, name=None):
        c0 = clean_opt_str_scalar(vals[0] if vals else None)
        if not c0 or c0.upper().startswith("TOTAL"):
            continue
        cfips = map_nh_county_fips(c0)
        if cfips is None:
            continue
        cname = normalize_county_name(c0, state_abbr="NH")
        for col_i, h in enumerate(hdr_vals):
            if col_i == 0 or not h or col_i >= len(vals):
                continue
            votes = _parse_int(vals[col_i])
            if votes is None:
                continue
            cand = h
            party: str | None = None
            if "," in h:
                left, right = h.rsplit(",", 1)
                if len(right.strip()) <= 3:
                    cand = left.strip()
                    party = right.strip().upper()
            records.append(
                {
                    "Year": int(year),
                    "State_Abbr": "NH",
                    "county_fips_2022": cfips,
                    "county_name": cname,
                    "contest_name": contest_name,
                    "candidate_or_choice": cand,
                    "party": party,
                    "votes": votes,
                }
            )
    return apply_arrow_schema(pd.DataFrame(records), NH_CONTEST_SUMMARY_SCHEMA)


def build_nh_granit(
    data_dir: Path | None = None,
    *,
    layer_url: str = NH_GRANIT_LAYER5_URL,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> NhGranitBuildResult:
    """Tier A builder for UNH GRANIT Layer 5 NH town/ward electoral districts."""
    assert_tier_a_url_safe(layer_url)
    paths = paths_for(data_dir, tier="A", subdir=SUBDIR_TIER_A)
    assert_disk_headroom(paths.external_dir)

    raw_json = paths.raw_dir / "nh_granit_layer5.json"
    eff_transport = blocked_network_transport() if offline else transport

    with build_http_client(transport=eff_transport) as client:
        if offline:
            if not raw_json.is_file():
                raise FileNotFoundError(
                    f"Offline mode (--skip-downloads): missing cached {raw_json}."
                )
            features = json.loads(raw_json.read_text(encoding="utf-8"))
        else:
            features = fetch_arcgis_paginated(
                layer_url, client=client, page_size=1_000, max_pages=20
            )
            write_text_atomic(json.dumps(features) + "\n", raw_json)

    df = parse_nh_granit_features(features)
    pq_path, _ = write_parquet_with_receipt(
        df,
        paths.external_dir / "nh_granit_electoral_districts.parquet",
        source_urls=[layer_url],
        entity_grain="voter_aggregate",
        tier="A",
        raw_sha256={raw_json.name: file_sha256(raw_json)},
        extra_meta={"connector": CONNECTOR_NAME},
    )
    write_odcs_contract(
        build_odcs_contract_from_parquet(pq_path, DATASET_SPECS["nh_granit_electoral_districts"]),
        pq_path.with_suffix(".odcs.json"),
    )
    counts = {"nh_granit_electoral_districts": len(df)}
    logger.success(f"Built NH GRANIT Tier A artifacts: {counts}")
    return NhGranitBuildResult(paths=paths, districts_parquet=pq_path, row_counts=counts)


def build_nh_sos_local(
    harvest_dir: Path | None = None,
    data_dir: Path | None = None,
    *,
    year: int = 2026,
    offline: bool = False,
) -> NhSosLocalBuildResult:
    """Tier C builder for locally harvested NH SOS party-registration & 2026G results XLSXs."""
    paths = paths_for(data_dir, tier="C", subdir=SUBDIR_TIER_C)
    assert_disk_headroom(paths.external_dir)

    reg_target = paths.external_dir / "nh_sos_party_registration.parquet"
    bc_target = paths.external_dir / "nh_sos_ballots_and_checklist.parquet"
    con_target = paths.external_dir / "nh_sos_contest_summaries.parquet"
    src_dir = Path(harvest_dir) if harvest_dir is not None else None
    has_inputs = src_dir is not None and src_dir.is_dir() and bool(list(src_dir.glob("*.xlsx")))

    if offline and not has_inputs:
        reg_rec = verify_parquet_receipt(reg_target)
        bc_rec = verify_parquet_receipt(bc_target)
        con_rec = verify_parquet_receipt(con_target)
        return NhSosLocalBuildResult(
            paths=paths,
            party_reg_parquet=reg_target,
            ballots_checklist_parquet=bc_target,
            contests_parquet=con_target,
            row_counts={
                "nh_sos_party_registration": int(reg_rec["row_count"]),
                "nh_sos_ballots_and_checklist": int(bc_rec["row_count"]),
                "nh_sos_contest_summaries": int(con_rec["row_count"]),
            },
        )
    if src_dir is None or not src_dir.is_dir():
        raise FileNotFoundError(f"Missing NH SOS harvest directory: {src_dir}")

    reg_frames: list[pd.DataFrame] = []
    contest_frames: list[pd.DataFrame] = []
    ballots_path: Path | None = None
    checklist_path: Path | None = None
    shas: dict[str, str] = {}

    for p in sorted(src_dir.glob("*.xlsx")):
        shas[p.name] = file_sha256(p)
        low = p.name.lower()
        if "party-registration" in low:
            reg_frames.append(parse_nh_party_reg_xlsx(p, default_year=year))
        elif "ballots-cast" in low:
            ballots_path = p
        elif "names-on-checklist" in low:
            checklist_path = p
        elif "summary" in low:
            contest_frames.append(parse_nh_contest_summary_xlsx(p, year=year))

    reg_df = (
        pd.concat(reg_frames, ignore_index=True)
        if reg_frames
        else apply_arrow_schema(pd.DataFrame(), NH_PARTY_REG_SCHEMA)
    )
    bc_df = parse_nh_ballots_and_checklist_xlsx(ballots_path, checklist_path, year=year)
    con_df = (
        pd.concat(contest_frames, ignore_index=True)
        if contest_frames
        else apply_arrow_schema(pd.DataFrame(), NH_CONTEST_SUMMARY_SCHEMA)
    )
    reg_df = apply_arrow_schema(reg_df, NH_PARTY_REG_SCHEMA)
    con_df = apply_arrow_schema(con_df, NH_CONTEST_SUMMARY_SCHEMA)

    src_urls = [
        "https://www.sos.nh.gov/party-registration-history-1970-2026",
        "https://www.sos.nh.gov/2026-general-election-results",
    ]
    reg_pq, _ = write_parquet_with_receipt(
        reg_df,
        paths.external_dir / "nh_sos_party_registration.parquet",
        source_urls=[src_urls[0]],
        entity_grain="voter_aggregate",
        tier="C",
        raw_sha256=shas,
        extra_meta={"connector": CONNECTOR_NAME},
    )
    write_odcs_contract(
        build_odcs_contract_from_parquet(reg_pq, DATASET_SPECS["nh_sos_party_registration"]),
        reg_pq.with_suffix(".odcs.json"),
    )

    bc_pq, _ = write_parquet_with_receipt(
        bc_df,
        paths.external_dir / "nh_sos_ballots_and_checklist.parquet",
        source_urls=[src_urls[1]],
        entity_grain="voter_aggregate",
        tier="C",
        raw_sha256=shas,
        extra_meta={"connector": CONNECTOR_NAME},
    )
    write_odcs_contract(
        build_odcs_contract_from_parquet(bc_pq, DATASET_SPECS["nh_sos_ballots_and_checklist"]),
        bc_pq.with_suffix(".odcs.json"),
    )

    con_pq, _ = write_parquet_with_receipt(
        con_df,
        paths.external_dir / "nh_sos_contest_summaries.parquet",
        source_urls=[src_urls[1]],
        entity_grain="voter_aggregate",
        tier="C",
        raw_sha256=shas,
        extra_meta={"connector": CONNECTOR_NAME},
    )
    write_odcs_contract(
        build_odcs_contract_from_parquet(con_pq, DATASET_SPECS["nh_sos_contest_summaries"]),
        con_pq.with_suffix(".odcs.json"),
    )

    counts = {
        "nh_sos_party_registration": len(reg_df),
        "nh_sos_ballots_and_checklist": len(bc_df),
        "nh_sos_contest_summaries": len(con_df),
    }
    logger.success(f"Built NH SOS Tier C local artifacts: {counts}")
    return NhSosLocalBuildResult(
        paths=paths,
        party_reg_parquet=reg_pq,
        ballots_checklist_parquet=bc_pq,
        contests_parquet=con_pq,
        row_counts=counts,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Build NH GRANIT (Tier A) & SOS local (Tier C).")
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument("--harvest-dir", type=Path, default=None)
    parser.add_argument("--skip-downloads", action="store_true")
    args = parser.parse_args(argv)
    if args.harvest_dir is not None:
        build_nh_sos_local(args.harvest_dir, args.data_dir, offline=args.skip_downloads)
    else:
        build_nh_granit(args.data_dir, offline=args.skip_downloads)


if __name__ == "__main__":
    main()

__all__ = [
    "CONNECTOR_NAME",
    "DATASET_SPECS",
    "NH_BALLOTS_CHECKLIST_SCHEMA",
    "NH_CONTEST_SUMMARY_SCHEMA",
    "NH_COUNTY_NAME_TO_FIPS",
    "NH_GRANIT_LAYER5_URL",
    "NH_GRANIT_SCHEMA",
    "NH_PARTY_REG_SCHEMA",
    "SUBDIR_TIER_A",
    "SUBDIR_TIER_C",
    "NhGranitBuildResult",
    "NhSosLocalBuildResult",
    "build_nh_granit",
    "build_nh_sos_local",
    "main",
    "map_nh_county_fips",
    "parse_nh_ballots_and_checklist_xlsx",
    "parse_nh_contest_summary_xlsx",
    "parse_nh_granit_features",
    "parse_nh_party_reg_xlsx",
]
