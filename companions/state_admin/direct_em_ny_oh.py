"""Tier A (NY Flateau VEDA zero-WAF CSVs) + Tier C (NY NYSBOE & OH Absentee) connector.

1. **Tier A (``companions/``):** Graduated zero-WAF New York Flateau VEDA API
   ``flateau.elections.ny.gov/api/downloads?category={poll-sites,invalid-affidavits,results}&format=csv&locale=en``.
2. **Tier C (``companions_local/``):**
   - Harvested ``ny_nysboe`` Nov 1 county enrollment XLSXs (2022, 2024, 2026) parsed via
     ``calamine`` across all 62 NY counties (``36001``-``36123``).
   - Harvested PII-free ``oh_absentee`` county & county-x-CD summary CSVs (4.52M raw voter
     records already aggregated & shredded), stripping literal nested quotes and mapping all
     88 Ohio counties (``39001``-``39175``).
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
import csv
from dataclasses import dataclass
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
    normalize_county_name,
    read_excel_calamine,
)
from eavs.download import blocked_network_transport, build_http_client
from eavs.io import apply_arrow_schema, clean_opt_str_scalar, file_sha256

CONNECTOR_NAME: str = "state_admin_ny_oh"
SUBDIR_TIER_A: str = "state_admin/ny_flateau"
SUBDIR_TIER_C: str = "state_admin/ny_oh_local"

NY_FLATEAU_BASE_URL: str = "https://flateau.elections.ny.gov/api/downloads"
NY_FLATEAU_CATEGORIES: tuple[str, ...] = ("poll-sites", "invalid-affidavits", "results")

# Complete Census-verified 62 New York counties (36001..36123).
NY_COUNTY_NAME_TO_FIPS: dict[str, str] = {
    "ALBANY": "36001",
    "ALLEGANY": "36003",
    "BRONX": "36005",
    "BROOME": "36007",
    "CATTARAUGUS": "36009",
    "CAYUGA": "36011",
    "CHAUTAUQUA": "36013",
    "CHEMUNG": "36015",
    "CHENANGO": "36017",
    "CLINTON": "36019",
    "COLUMBIA": "36021",
    "CORTLAND": "36023",
    "DELAWARE": "36025",
    "DUTCHESS": "36027",
    "ERIE": "36029",
    "ESSEX": "36031",
    "FRANKLIN": "36033",
    "FULTON": "36035",
    "GENESEE": "36037",
    "GREENE": "36039",
    "HAMILTON": "36041",
    "HERKIMER": "36043",
    "JEFFERSON": "36045",
    "KINGS": "36047",
    "BROOKLYN": "36047",
    "LEWIS": "36049",
    "LIVINGSTON": "36051",
    "MADISON": "36053",
    "MONROE": "36055",
    "MONTGOMERY": "36057",
    "NASSAU": "36059",
    "NEW YORK": "36061",
    "MANHATTAN": "36061",
    "NIAGARA": "36063",
    "ONEIDA": "36065",
    "ONONDAGA": "36067",
    "ONTARIO": "36069",
    "ORANGE": "36071",
    "ORLEANS": "36073",
    "OSWEGO": "36075",
    "OTSEGO": "36077",
    "PUTNAM": "36079",
    "QUEENS": "36081",
    "RENSSELAER": "36083",
    "RICHMOND": "36085",
    "STATEN ISLAND": "36085",
    "ROCKLAND": "36087",
    "ST LAWRENCE": "36089",
    "STLAWRENCE": "36089",
    "SAINT LAWRENCE": "36089",
    "SARATOGA": "36091",
    "SCHENECTADY": "36093",
    "SCHOHARIE": "36095",
    "SCHUYLER": "36097",
    "SENECA": "36099",
    "STEUBEN": "36101",
    "SUFFOLK": "36103",
    "SULLIVAN": "36105",
    "TIOGA": "36107",
    "TOMPKINS": "36109",
    "ULSTER": "36111",
    "WARREN": "36113",
    "WASHINGTON": "36115",
    "WAYNE": "36117",
    "WESTCHESTER": "36119",
    "WYOMING": "36121",
    "YATES": "36123",
}

# Complete Census-verified 88 Ohio counties (39001..39175).
OH_COUNTY_NAME_TO_FIPS: dict[str, str] = {
    "ADAMS": "39001",
    "ALLEN": "39003",
    "ASHLAND": "39005",
    "ASHTABULA": "39007",
    "ATHENS": "39009",
    "AUGLAIZE": "39011",
    "BELMONT": "39013",
    "BROWN": "39015",
    "BUTLER": "39017",
    "CARROLL": "39019",
    "CHAMPAIGN": "39021",
    "CLARK": "39023",
    "CLERMONT": "39025",
    "CLINTON": "39027",
    "COLUMBIANA": "39029",
    "COSHOCTON": "39031",
    "CRAWFORD": "39033",
    "CUYAHOGA": "39035",
    "DARKE": "39037",
    "DEFIANCE": "39039",
    "DELAWARE": "39041",
    "ERIE": "39043",
    "FAIRFIELD": "39045",
    "FAYETTE": "39047",
    "FRANKLIN": "39049",
    "FULTON": "39051",
    "GALLIA": "39053",
    "GEAUGA": "39055",
    "GREENE": "39057",
    "GUERNSEY": "39059",
    "HAMILTON": "39061",
    "HANCOCK": "39063",
    "HARDIN": "39065",
    "HARRISON": "39067",
    "HENRY": "39069",
    "HIGHLAND": "39071",
    "HOCKING": "39073",
    "HOLMES": "39075",
    "HURON": "39077",
    "JACKSON": "39079",
    "JEFFERSON": "39081",
    "KNOX": "39083",
    "LAKE": "39085",
    "LAWRENCE": "39087",
    "LICKING": "39089",
    "LOGAN": "39091",
    "LORAIN": "39093",
    "LUCAS": "39095",
    "MADISON": "39097",
    "MAHONING": "39099",
    "MARION": "39101",
    "MEDINA": "39103",
    "MEIGS": "39105",
    "MERCER": "39107",
    "MIAMI": "39109",
    "MONROE": "39111",
    "MONTGOMERY": "39113",
    "MORGAN": "39115",
    "MORROW": "39117",
    "MUSKINGUM": "39119",
    "NOBLE": "39121",
    "OTTAWA": "39123",
    "PAULDING": "39125",
    "PERRY": "39127",
    "PICKAWAY": "39129",
    "PIKE": "39131",
    "PORTAGE": "39133",
    "PREBLE": "39135",
    "PUTNAM": "39137",
    "RICHLAND": "39139",
    "ROSS": "39141",
    "SANDUSKY": "39143",
    "SCIOTO": "39145",
    "SENECA": "39147",
    "SHELBY": "39149",
    "STARK": "39151",
    "SUMMIT": "39153",
    "TRUMBULL": "39155",
    "TUSCARAWAS": "39157",
    "UNION": "39159",
    "VAN WERT": "39161",
    "VINTON": "39163",
    "WARREN": "39165",
    "WASHINGTON": "39167",
    "WAYNE": "39169",
    "WILLIAMS": "39171",
    "WOOD": "39173",
    "WYANDOT": "39175",
}

NY_FLATEAU_POLL_SITES_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("election_name", pa.string()),
    ("ward", pa.string()),
    ("precinct", pa.string()),
    ("site_name", pa.string()),
    ("site_address", pa.string()),
    ("site_address_2", pa.string()),
    ("city", pa.string()),
    ("zip_code", pa.string()),
    ("designation", pa.string()),
)

NY_FLATEAU_INVALID_AFF_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("election_name", pa.string()),
    ("election_district_combined_into", pa.string()),
    ("not_registered", pa.int64()),
    ("moved_within_state", pa.int64()),
    ("wrong_polling_place", pa.int64()),
    ("signature_issue", pa.int64()),
    ("already_voted", pa.int64()),
    ("previous_absent_early_mail", pa.int64()),
    ("incomplete_affidavit", pa.int64()),
    ("party_enrollment_issue", pa.int64()),
    ("other_invalid", pa.int64()),
    ("total_invalid", pa.int64()),
)

NY_FLATEAU_RESULTS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("election_name", pa.string()),
    ("contest_jurisdiction", pa.string()),
    ("contest_type", pa.string()),
    ("office", pa.string()),
    ("district_type", pa.string()),
    ("district", pa.string()),
    ("candidate", pa.string()),
    ("party", pa.string()),
    ("election_day_votes", pa.int64()),
    ("early_votes", pa.int64()),
    ("votes_by_mail", pa.int64()),
    ("affidavit_votes", pa.int64()),
    ("vote_total", pa.int64()),
)

NY_NYSBOE_ENROLLMENT_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("snapshot_date", pa.string()),
    ("State_Abbr", pa.string()),
    ("region", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_fips_2020", pa.string()),
    ("county_name", pa.string()),
    ("status", pa.string()),
    ("dem", pa.int64()),
    ("rep", pa.int64()),
    ("con", pa.int64()),
    ("wor", pa.int64()),
    ("oth", pa.int64()),
    ("blank", pa.int64()),
    ("total_voters", pa.int64()),
)

OH_ABSENTEE_SUMMARY_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("election_date", pa.string()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_fips_2020", pa.string()),
    ("county_name", pa.string()),
    ("congressional_district", pa.string()),
    ("voter_party", pa.string()),
    ("ballot_party", pa.string()),
    ("ballot_sent", pa.int64()),
    ("ballot_returned", pa.int64()),
    ("record_count", pa.int64()),
    ("source_file", pa.string()),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "ny_flateau_poll_sites": build_state_admin_spec(
        dataset_id="st_ny_flateau_poll_sites",
        table_name="ny_flateau_poll_sites",
        tier="A",
        origin="publisher",
        entity_grain="public_facility",
        primary_key=("election_name", "site_name", "site_address", "designation"),
        description="NY Flateau VEDA zero-WAF public poll sites (NY Voting Rights Act database).",
    ),
    "ny_flateau_invalid_affidavits": build_state_admin_spec(
        dataset_id="st_ny_flateau_invalid_affidavits",
        table_name="ny_flateau_invalid_affidavits",
        tier="A",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=("election_name", "election_district_combined_into"),
        description="NY Flateau VEDA zero-WAF invalid affidavit/provisional rejection counts.",
    ),
    "ny_flateau_results": build_state_admin_spec(
        dataset_id="st_ny_flateau_results",
        table_name="ny_flateau_results",
        tier="A",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=("election_name", "contest_jurisdiction", "office", "district", "candidate"),
        description="NY Flateau VEDA zero-WAF mode-split election results.",
    ),
    "ny_nysboe_enrollment": build_state_admin_spec(
        dataset_id="st_ny_nysboe_enrollment",
        table_name="ny_nysboe_enrollment",
        tier="C",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=("snapshot_date", "county_fips_2022", "status"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description="New York 62 counties (36001-36123).",
            ),
        ),
        description="NYSBOE harvested county voter enrollment by party & status (2022-2026).",
    ),
    "oh_absentee_summary": build_state_admin_spec(
        dataset_id="st_oh_absentee_summary",
        table_name="oh_absentee_summary",
        tier="C",
        origin="publisher",
        entity_grain="voter_aggregate",
        primary_key=(
            "election_date",
            "county_fips_2022",
            "congressional_district",
            "voter_party",
            "ballot_party",
            "ballot_sent",
            "ballot_returned",
        ),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description="Ohio 88 counties (39001-39175).",
            ),
        ),
        caveats=(
            "Pre-aggregated PII-free summaries from 4.52M OH absentee rows (raw PII shredded).",
        ),
        description="Ohio SOS 2024G & 2026G PII-free county/CD absentee request summaries.",
    ),
}


@dataclass(frozen=True)
class NyFlateauBuildResult:
    """Tier A artifacts produced by `build_ny_flateau`."""

    paths: CompanionPaths
    poll_sites_parquet: Path
    invalid_affidavits_parquet: Path
    results_parquet: Path
    row_counts: dict[str, int]


@dataclass(frozen=True)
class NyOhLocalBuildResult:
    """Tier C artifacts produced by `build_ny_oh_local`."""

    paths: CompanionPaths
    ny_enrollment_parquet: Path | None
    oh_absentee_parquet: Path | None
    row_counts: dict[str, int]


def _extract_year(text: str | None, fallback: int = 2026) -> int:
    m = re.search(r"\b(19|20)\d{2}\b", text or "")
    return int(m.group(0)) if m else fallback


def _parse_int(val: object) -> int | None:
    s = clean_opt_str_scalar(val)
    if s is None or s in {"-", "--", "N/A"}:
        return None
    s = s.strip().strip('"').replace(",", "")
    return int(float(s)) if s else None


def _strip_nested_quotes(val: object) -> str | None:
    s = clean_opt_str_scalar(val)
    if s is None:
        return None
    cleaned = s.strip().strip('"').strip("'").strip()
    return cleaned if cleaned else None


def map_ny_county_fips(name: object) -> str:
    """Map one of the 62 New York counties to 5-digit Census FIPS (`36001`..`36123`)."""
    norm = normalize_county_name(str(name or ""), state_abbr="NY")
    if norm not in NY_COUNTY_NAME_TO_FIPS:
        raise ValueError(f"Unmatched New York county: {name!r} (normalized={norm!r}).")
    return NY_COUNTY_NAME_TO_FIPS[norm]


def map_oh_county_fips(name: object) -> str:
    """Map one of the 88 Ohio counties to 5-digit Census FIPS (`39001`..`39175`)."""
    norm = normalize_county_name(str(name or ""), state_abbr="OH")
    if norm not in OH_COUNTY_NAME_TO_FIPS:
        raise ValueError(f"Unmatched Ohio county: {name!r} (normalized={norm!r}).")
    return OH_COUNTY_NAME_TO_FIPS[norm]


def parse_ny_flateau_poll_sites(csv_path: Path) -> pd.DataFrame:
    """Parse NY Flateau VEDA `category=poll-sites` CSV (`public_facility` grain)."""
    enc = detect_text_encoding(csv_path)
    records: list[dict[str, Any]] = []
    with Path(csv_path).open("r", encoding=enc, newline="") as fh:
        for row in csv.DictReader(fh):
            ename = clean_opt_str_scalar(row.get("Election Name")) or ""
            records.append(
                {
                    "Year": _extract_year(ename),
                    "State_Abbr": "NY",
                    "election_name": ename,
                    "ward": clean_opt_str_scalar(row.get("Ward")) or "",
                    "precinct": clean_opt_str_scalar(row.get("Precinct")) or "",
                    "site_name": clean_opt_str_scalar(row.get("Poll Site Name")) or "",
                    "site_address": clean_opt_str_scalar(row.get("Address 1")) or "",
                    "site_address_2": clean_opt_str_scalar(row.get("Address 2")),
                    "city": clean_opt_str_scalar(row.get("City")),
                    "zip_code": clean_opt_str_scalar(row.get("ZIP")),
                    "designation": clean_opt_str_scalar(row.get("Designation")) or "",
                }
            )
    return apply_arrow_schema(pd.DataFrame(records), NY_FLATEAU_POLL_SITES_SCHEMA)


def parse_ny_flateau_invalid_affidavits(csv_path: Path) -> pd.DataFrame:
    """Parse NY Flateau VEDA `category=invalid-affidavits` CSV."""
    enc = detect_text_encoding(csv_path)
    records: list[dict[str, Any]] = []
    with Path(csv_path).open("r", encoding=enc, newline="") as fh:
        for row in csv.DictReader(fh):
            ename = clean_opt_str_scalar(row.get("Election Name")) or ""
            records.append(
                {
                    "Year": _extract_year(ename),
                    "State_Abbr": "NY",
                    "election_name": ename,
                    "election_district_combined_into": clean_opt_str_scalar(
                        row.get("Election District Combined Into")
                    )
                    or "",
                    "not_registered": _parse_int(row.get("Not Registered")) or 0,
                    "moved_within_state": _parse_int(row.get("Moved Within State")) or 0,
                    "wrong_polling_place": _parse_int(row.get("Wrong Polling Place")) or 0,
                    "signature_issue": _parse_int(row.get("Signature Issue")) or 0,
                    "already_voted": _parse_int(row.get("Already Voted")) or 0,
                    "previous_absent_early_mail": _parse_int(
                        row.get("Previous Absent/Early Mail Ballot")
                    )
                    or 0,
                    "incomplete_affidavit": _parse_int(row.get("Incomplete Affidavit")) or 0,
                    "party_enrollment_issue": _parse_int(row.get("Party Enrollment Issue")) or 0,
                    "other_invalid": _parse_int(row.get("Other")) or 0,
                    "total_invalid": _parse_int(row.get("Total Invalid")) or 0,
                }
            )
    return apply_arrow_schema(pd.DataFrame(records), NY_FLATEAU_INVALID_AFF_SCHEMA)


def parse_ny_flateau_results(csv_path: Path) -> pd.DataFrame:
    """Parse NY Flateau VEDA `category=results` mode-split CSV."""
    enc = detect_text_encoding(csv_path)
    records: list[dict[str, Any]] = []
    with Path(csv_path).open("r", encoding=enc, newline="") as fh:
        for row in csv.DictReader(fh):
            ename = clean_opt_str_scalar(row.get("Election Name")) or ""
            records.append(
                {
                    "Year": _extract_year(ename),
                    "State_Abbr": "NY",
                    "election_name": ename,
                    "contest_jurisdiction": clean_opt_str_scalar(row.get("Contest Jurisdiction"))
                    or "",
                    "contest_type": clean_opt_str_scalar(row.get("Contest Type")),
                    "office": clean_opt_str_scalar(row.get("Office")) or "",
                    "district_type": clean_opt_str_scalar(row.get("District Type")),
                    "district": clean_opt_str_scalar(row.get("District")) or "",
                    "candidate": clean_opt_str_scalar(row.get("Candidate")) or "",
                    "party": clean_opt_str_scalar(row.get("Party")),
                    "election_day_votes": _parse_int(row.get("Election Day Votes")) or 0,
                    "early_votes": _parse_int(row.get("Early Votes")) or 0,
                    "votes_by_mail": _parse_int(row.get("Votes by Mail")) or 0,
                    "affidavit_votes": _parse_int(row.get("Affidavit Votes")) or 0,
                    "vote_total": _parse_int(row.get("Vote Total")) or 0,
                }
            )
    return apply_arrow_schema(pd.DataFrame(records), NY_FLATEAU_RESULTS_SCHEMA)


def parse_ny_nysboe_enrollment_xlsx(xlsx_path: Path) -> pd.DataFrame:
    """Parse one NYSBOE county enrollment XLSX (`voters-registered-county-*.xlsx`) via calamine."""
    raw = read_excel_calamine(xlsx_path, sheet_name=0, header=None)
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), NY_NYSBOE_ENROLLMENT_SCHEMA)

    yr = _extract_year(xlsx_path.name)
    snap_date = f"{yr}-11-01"
    hdr_idx: int | None = None
    for idx, vals in enumerate(raw.itertuples(index=False, name=None)):
        texts = [clean_opt_str_scalar(v) for v in vals]
        joined = " ".join(t for t in texts if t)
        if "AS OF" in joined.upper():
            m = re.search(r"(20\d{2})", joined)
            if m:
                yr = int(m.group(1))
                snap_date = f"{yr}-11-01"
        if any((t or "").upper() == "COUNTY" for t in texts) and any(
            (t or "").upper() == "STATUS" for t in texts
        ):
            hdr_idx = idx
            break
    if hdr_idx is None:
        return apply_arrow_schema(pd.DataFrame(), NY_NYSBOE_ENROLLMENT_SCHEMA)

    col_idx = {
        (clean_opt_str_scalar(v) or "").upper(): i
        for i, v in enumerate(raw.iloc[hdr_idx].tolist())
        if clean_opt_str_scalar(v)
    }
    records: list[dict[str, Any]] = []
    for vals in raw.iloc[hdr_idx + 1 :].itertuples(index=False, name=None):
        region = clean_opt_str_scalar(vals[col_idx.get("REGION", 0)])
        county = clean_opt_str_scalar(vals[col_idx.get("COUNTY", 1)])
        status = clean_opt_str_scalar(vals[col_idx.get("STATUS", 2)])
        if not county or not status:
            continue
        if region and "TOTAL" in region.upper():
            continue
        fips = map_ny_county_fips(county)
        st_norm = (
            "Inactive"
            if status.lower() == "inactive"
            else ("Active" if status.lower() == "active" else status.title())
        )

        def _get(k: str) -> int | None:
            ci = col_idx.get(k)
            return _parse_int(vals[ci]) if ci is not None and ci < len(vals) else None

        records.append(
            {
                "Year": yr,
                "snapshot_date": snap_date,
                "State_Abbr": "NY",
                "region": region,
                "county_fips_2022": fips,
                "county_fips_2020": fips,
                "county_name": county.strip(),
                "status": st_norm,
                "dem": _get("DEM"),
                "rep": _get("REP"),
                "con": _get("CON"),
                "wor": _get("WOR"),
                "oth": _get("OTH"),
                "blank": _get("BLANK"),
                "total_voters": _get("TOTAL"),
            }
        )
    df = pd.DataFrame(records)
    if not df.empty:
        df = df.sort_values(["Year", "county_fips_2022", "status"], kind="mergesort").reset_index(
            drop=True
        )
    return apply_arrow_schema(df, NY_NYSBOE_ENROLLMENT_SCHEMA)


def parse_oh_absentee_summary_csv(csv_path: Path) -> pd.DataFrame:
    """Parse pre-aggregated PII-free OH absentee summary CSV, stripping nested double quotes."""
    enc = detect_text_encoding(csv_path)
    records: list[dict[str, Any]] = []
    with Path(csv_path).open("r", encoding=enc, newline="") as fh:
        for raw_row in csv.DictReader(fh):
            row = {str(k or "").strip().upper(): v for k, v in raw_row.items()}
            edate = _strip_nested_quotes(row.get("ELECTION_DATE")) or ""
            cname = _strip_nested_quotes(row.get("COUNTY"))
            if not cname:
                continue
            fips = map_oh_county_fips(cname)
            cd_raw = _strip_nested_quotes(row.get("CONGRESSIONAL_DISTRICT"))
            cd = cd_raw.zfill(2) if cd_raw and cd_raw.isdigit() else (cd_raw or "")
            records.append(
                {
                    "Year": _extract_year(edate or csv_path.name),
                    "election_date": edate,
                    "State_Abbr": "OH",
                    "county_fips_2022": fips,
                    "county_fips_2020": fips,
                    "county_name": cname,
                    "congressional_district": cd,
                    "voter_party": _strip_nested_quotes(row.get("VOTER_PARTY")) or "",
                    "ballot_party": _strip_nested_quotes(row.get("BALLOT_PARTY")) or "",
                    "ballot_sent": _parse_int(row.get("BALLOT_SENT")),
                    "ballot_returned": _parse_int(row.get("BALLOT_RETURNED")),
                    "record_count": _parse_int(row.get("RECORD_COUNT")) or 0,
                    "source_file": csv_path.name,
                }
            )
    df = pd.DataFrame(records)
    if not df.empty:
        df = df.sort_values(
            ["Year", "county_fips_2022", "congressional_district", "voter_party"],
            kind="mergesort",
        ).reset_index(drop=True)
    return apply_arrow_schema(df, OH_ABSENTEE_SUMMARY_SCHEMA)


def build_ny_flateau(
    data_dir: Path | None = None,
    *,
    base_url: str = NY_FLATEAU_BASE_URL,
    local_harvest_dir: Path | None = None,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> NyFlateauBuildResult:
    """Tier A builder for NY Flateau VEDA CSV endpoints (or locally harvested CSV directory)."""
    assert_tier_a_url_safe(base_url)
    paths = paths_for(data_dir, tier="A", subdir=SUBDIR_TIER_A)
    assert_disk_headroom(paths.external_dir)

    local_candidates: dict[str, tuple[str, ...]] = {
        "poll-sites": ("flateau_poll-sites.csv", "poll-site-data-en.csv"),
        "invalid-affidavits": ("flateau_invalid-affidavits.csv",),
        "results": ("flateau_results.csv",),
    }
    fetched: dict[str, tuple[Path, str, str]] = {}
    if local_harvest_dir is not None:
        hdir = Path(local_harvest_dir)
        for cat in NY_FLATEAU_CATEGORIES:
            url = f"{base_url}?category={cat}&format=csv&locale=en"
            found = next(
                (hdir / name for name in local_candidates[cat] if (hdir / name).is_file()), None
            )
            if found is None:
                raise FileNotFoundError(
                    f"Missing NY Flateau CSV for {cat!r} in {hdir} "
                    f"(expected {local_candidates[cat]})."
                )
            fetched[cat] = (found, file_sha256(found), url)
    else:
        eff_transport = blocked_network_transport() if offline else transport
        with build_http_client(transport=eff_transport) as client:
            for cat in NY_FLATEAU_CATEGORIES:
                url = f"{base_url}?category={cat}&format=csv&locale=en"
                assert_tier_a_url_safe(url)
                dest = paths.raw_dir / f"flateau_{cat}.csv"
                _, sha = fetch_with_content_guard(
                    url,
                    dest,
                    tier="A",
                    expected_kind="csv",
                    client=client,
                    offline=offline,
                    label=f"NY Flateau {cat}",
                )
                fetched[cat] = (dest, sha, url)

    ps_df = parse_ny_flateau_poll_sites(fetched["poll-sites"][0])
    ia_df = parse_ny_flateau_invalid_affidavits(fetched["invalid-affidavits"][0])
    rs_df = parse_ny_flateau_results(fetched["results"][0])

    ps_pq, _ = write_parquet_with_receipt(
        ps_df,
        paths.external_dir / "ny_flateau_poll_sites.parquet",
        source_urls=[fetched["poll-sites"][2]],
        entity_grain="public_facility",
        tier="A",
        raw_sha256={fetched["poll-sites"][0].name: fetched["poll-sites"][1]},
        extra_meta={"connector": CONNECTOR_NAME},
    )
    write_odcs_contract(
        build_odcs_contract_from_parquet(ps_pq, DATASET_SPECS["ny_flateau_poll_sites"]),
        ps_pq.with_suffix(".odcs.json"),
    )

    ia_pq, _ = write_parquet_with_receipt(
        ia_df,
        paths.external_dir / "ny_flateau_invalid_affidavits.parquet",
        source_urls=[fetched["invalid-affidavits"][2]],
        entity_grain="voter_aggregate",
        tier="A",
        raw_sha256={fetched["invalid-affidavits"][0].name: fetched["invalid-affidavits"][1]},
        extra_meta={"connector": CONNECTOR_NAME},
    )
    write_odcs_contract(
        build_odcs_contract_from_parquet(ia_pq, DATASET_SPECS["ny_flateau_invalid_affidavits"]),
        ia_pq.with_suffix(".odcs.json"),
    )

    rs_pq, _ = write_parquet_with_receipt(
        rs_df,
        paths.external_dir / "ny_flateau_results.parquet",
        source_urls=[fetched["results"][2]],
        entity_grain="voter_aggregate",
        tier="A",
        raw_sha256={fetched["results"][0].name: fetched["results"][1]},
        extra_meta={"connector": CONNECTOR_NAME},
    )
    write_odcs_contract(
        build_odcs_contract_from_parquet(rs_pq, DATASET_SPECS["ny_flateau_results"]),
        rs_pq.with_suffix(".odcs.json"),
    )

    counts = {
        "ny_flateau_poll_sites": len(ps_df),
        "ny_flateau_invalid_affidavits": len(ia_df),
        "ny_flateau_results": len(rs_df),
    }
    logger.success(f"Built NY Flateau VEDA Tier A artifacts: {counts}")
    return NyFlateauBuildResult(
        paths=paths,
        poll_sites_parquet=ps_pq,
        invalid_affidavits_parquet=ia_pq,
        results_parquet=rs_pq,
        row_counts=counts,
    )


def build_ny_oh_local(
    data_dir: Path | None = None,
    *,
    ny_nysboe_dir: Path | None = None,
    oh_absentee_dir: Path | None = None,
    offline: bool = False,
) -> NyOhLocalBuildResult:
    """Tier C builder for locally harvested `ny_nysboe` XLSXs & `oh_absentee` summaries."""
    paths = paths_for(data_dir, tier="C", subdir=SUBDIR_TIER_C)
    assert_disk_headroom(paths.external_dir)

    ny_target = paths.external_dir / "ny_nysboe_enrollment.parquet"
    oh_target = paths.external_dir / "oh_absentee_summary.parquet"

    if ny_nysboe_dir is None and oh_absentee_dir is None:
        if not offline:
            raise ValueError("Provide at least one of ny_nysboe_dir or oh_absentee_dir.")
        ny_rec = verify_parquet_receipt(ny_target)
        oh_rec = verify_parquet_receipt(oh_target)
        return NyOhLocalBuildResult(
            paths=paths,
            ny_enrollment_parquet=ny_target,
            oh_absentee_parquet=oh_target,
            row_counts={
                "ny_nysboe_enrollment": int(ny_rec["row_count"]),
                "oh_absentee_summary": int(oh_rec["row_count"]),
            },
        )

    ny_pq: Path | None = None
    oh_pq: Path | None = None
    counts: dict[str, int] = {}

    if ny_nysboe_dir is not None:
        src_ny = Path(ny_nysboe_dir)
        has_ny = src_ny.is_dir() and bool(list(src_ny.glob("*.xlsx")))
        if offline and not has_ny:
            ny_rec = verify_parquet_receipt(ny_target)
            ny_pq = ny_target
            counts["ny_nysboe_enrollment"] = int(ny_rec["row_count"])
        else:
            if not src_ny.is_dir():
                raise FileNotFoundError(f"Missing ny_nysboe directory: {src_ny}")
            ny_frames: list[pd.DataFrame] = []
            ny_shas: dict[str, str] = {}
            for p in sorted(src_ny.glob("*.xlsx")):
                ny_frames.append(parse_ny_nysboe_enrollment_xlsx(p))
                ny_shas[p.name] = file_sha256(p)
            ny_df = (
                pd.concat(ny_frames, ignore_index=True)
                if ny_frames
                else apply_arrow_schema(pd.DataFrame(), NY_NYSBOE_ENROLLMENT_SCHEMA)
            )
            ny_df = apply_arrow_schema(ny_df, NY_NYSBOE_ENROLLMENT_SCHEMA)
            ny_pq, _ = write_parquet_with_receipt(
                ny_df,
                ny_target,
                source_urls=["https://elections.ny.gov/enrollment-county"],
                entity_grain="voter_aggregate",
                tier="C",
                raw_sha256=ny_shas,
                extra_meta={"connector": CONNECTOR_NAME},
            )
            write_odcs_contract(
                build_odcs_contract_from_parquet(ny_pq, DATASET_SPECS["ny_nysboe_enrollment"]),
                ny_pq.with_suffix(".odcs.json"),
            )
            counts["ny_nysboe_enrollment"] = len(ny_df)

    if oh_absentee_dir is not None:
        src_oh = Path(oh_absentee_dir)
        has_oh = src_oh.is_dir() and bool(list(src_oh.glob("*.csv")))
        if offline and not has_oh:
            oh_rec = verify_parquet_receipt(oh_target)
            oh_pq = oh_target
            counts["oh_absentee_summary"] = int(oh_rec["row_count"])
        else:
            if not src_oh.is_dir():
                raise FileNotFoundError(f"Missing oh_absentee directory: {src_oh}")
            oh_frames: list[pd.DataFrame] = []
            oh_shas: dict[str, str] = {}
            for p in sorted(src_oh.glob("*.csv")):
                oh_frames.append(parse_oh_absentee_summary_csv(p))
                oh_shas[p.name] = file_sha256(p)
            oh_df = (
                pd.concat(oh_frames, ignore_index=True)
                if oh_frames
                else apply_arrow_schema(pd.DataFrame(), OH_ABSENTEE_SUMMARY_SCHEMA)
            )
            oh_df = apply_arrow_schema(oh_df, OH_ABSENTEE_SUMMARY_SCHEMA)
            oh_pq, _ = write_parquet_with_receipt(
                oh_df,
                oh_target,
                source_urls=["https://www.ohiosos.gov/data"],
                entity_grain="voter_aggregate",
                tier="C",
                raw_sha256=oh_shas,
                extra_meta={"connector": CONNECTOR_NAME, "pii_shredded_upstream": True},
            )
            write_odcs_contract(
                build_odcs_contract_from_parquet(oh_pq, DATASET_SPECS["oh_absentee_summary"]),
                oh_pq.with_suffix(".odcs.json"),
            )
            counts["oh_absentee_summary"] = len(oh_df)

    logger.success(f"Built NY/OH Tier C local artifacts: {counts}")
    return NyOhLocalBuildResult(
        paths=paths,
        ny_enrollment_parquet=ny_pq,
        oh_absentee_parquet=oh_pq,
        row_counts=counts,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Build NY Flateau (Tier A) & NY/OH (Tier C).")
    parser.add_argument("--data-dir", type=Path, default=None)
    parser.add_argument("--ny-nysboe-dir", type=Path, default=None)
    parser.add_argument("--oh-absentee-dir", type=Path, default=None)
    parser.add_argument("--skip-downloads", action="store_true")
    args = parser.parse_args(argv)
    if args.ny_nysboe_dir or args.oh_absentee_dir:
        build_ny_oh_local(
            args.data_dir,
            ny_nysboe_dir=args.ny_nysboe_dir,
            oh_absentee_dir=args.oh_absentee_dir,
            offline=args.skip_downloads,
        )
    else:
        build_ny_flateau(args.data_dir, offline=args.skip_downloads)


if __name__ == "__main__":
    main()

__all__ = [
    "CONNECTOR_NAME",
    "DATASET_SPECS",
    "NY_COUNTY_NAME_TO_FIPS",
    "NY_FLATEAU_BASE_URL",
    "NY_FLATEAU_CATEGORIES",
    "NY_FLATEAU_INVALID_AFF_SCHEMA",
    "NY_FLATEAU_POLL_SITES_SCHEMA",
    "NY_FLATEAU_RESULTS_SCHEMA",
    "NY_NYSBOE_ENROLLMENT_SCHEMA",
    "OH_ABSENTEE_SUMMARY_SCHEMA",
    "OH_COUNTY_NAME_TO_FIPS",
    "SUBDIR_TIER_A",
    "SUBDIR_TIER_C",
    "NyFlateauBuildResult",
    "NyOhLocalBuildResult",
    "build_ny_flateau",
    "build_ny_oh_local",
    "main",
    "map_ny_county_fips",
    "map_oh_county_fips",
    "parse_ny_flateau_invalid_affidavits",
    "parse_ny_flateau_poll_sites",
    "parse_ny_flateau_results",
    "parse_ny_nysboe_enrollment_xlsx",
    "parse_oh_absentee_summary_csv",
]
