"""Tier A zero-key connector for WA UWED SVRA/BISG, SOS Reconciliation, Participation & SODA.

Covers all 39 Washington counties (``53001..53077``) across 4 aggregate-safe sources:
1. **WA UWED ``Voter_Population_by_County_Race_Year``** (SVRA / BISG benchmark): preserves all
   39 counties, flags the ~3% unassigned/blank-county rows (``is_unassigned_county=True``), and
   fails closed if fed the corrupt ``Registrant_Population_by_County`` table (>25% population with
   blank county — live file is 99.65% blank and must remain quarantined).
2. **WA SOS ``Reconciliation All Years.xlsx`` (2005-2026G, ``calamine``-only)**: handles blank
   column-4 spacer headers, trims leading spaces on ``' Received by Email or Fax'`` &
   ``' Received by dropbox'``, and records the caveat that rejection counts are post-cure net
   rejections only.
3. **WA SOS ``VoterParticipation.xlsx`` (2000-2026, ``calamine``-only)**: filters out embedded
   ``'0TOTAL'`` rows in ``Age`` (and ``Statewide``/``Total`` county rows) to prevent 2x
   double-counting, and parses ``'0.0%'`` percentage strings in 2026 rows.
4. **WA SODA Precinct-Jurisdiction Crosswalk (``efcw-k4fa``)**: paginates cleanly past Socrata's
   50,000-row cap via :func:`fetch_socrata_paginated` using the strictly address-free endpoint
   (never touches residential-address endpoint ``37cr-k5cr`` in Tier A).
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
import json
import math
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
    fetch_socrata_paginated,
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
from eavs.download import blocked_network_transport
from eavs.io import apply_arrow_schema, file_sha256, safe_rate, write_text_atomic

CONNECTOR_NAME: str = "state_admin_race_wa"
CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "state_admin/race_wa"

WA_UWED_VOTER_COUNTY_URL: str = (
    "https://waelectiondata.csde.washington.edu/data/"
    "Voter_Population_by_County_Race_Year_2026-09-15.csv"
)
WA_UWED_REG_LD_URL: str = (
    "https://waelectiondata.csde.washington.edu/data/"
    "Registrant_Population_by_LD_Race_Year_2026-08-11.csv"
)
WA_UWED_CVAP_LD_URL: str = (
    "https://waelectiondata.csde.washington.edu/data/CVAP_by_LD_Race_2026-09-15.csv"
)
WA_UWED_LANG_MINORITY_ZIP_URL: str = (
    "https://waelectiondata.csde.washington.edu/data/language_minority_groups.zip"
)
WA_SOS_RECONCILIATION_URL: str = (
    "https://www.sos.wa.gov/sites/default/files/2026-12/Reconciliation%20All%20Years.xlsx"
)
WA_SOS_VOTER_PARTICIPATION_URL: str = (
    "https://www.sos.wa.gov/sites/default/files/2022-05/VoterParticipation.xlsx"
)
WA_SODA_EFCW_URL: str = "https://data.wa.gov/resource/efcw-k4fa.json"

WA_UWED_PARQUET: str = "wa_uwed_voter_county.parquet"
WA_RECON_PARQUET: str = "wa_sos_reconciliation.parquet"
WA_PARTICIPATION_PARQUET: str = "wa_sos_voter_participation.parquet"
WA_SODA_PARQUET: str = "wa_soda_precinct_crosswalk.parquet"

# Maximum allowed population share with blank county before failing closed as corrupt table
# (guards against ingesting WA UWED's 99.65%-blank Registrant_Population_by_County file).
MAX_UNASSIGNED_POP_SHARE: float = 0.25

# Authoritative Census 2022 5-digit FIPS for all 39 Washington counties (53001..53077).
WA_COUNTY_NAME_TO_FIPS: dict[str, str] = {
    "ADAMS": "53001",
    "ASOTIN": "53003",
    "BENTON": "53005",
    "CHELAN": "53007",
    "CLALLAM": "53009",
    "CLARK": "53011",
    "COLUMBIA": "53013",
    "COWLITZ": "53015",
    "DOUGLAS": "53017",
    "FERRY": "53019",
    "FRANKLIN": "53021",
    "GARFIELD": "53023",
    "GRANT": "53025",
    "GRAYS HARBOR": "53027",
    "ISLAND": "53029",
    "JEFFERSON": "53031",
    "KING": "53033",
    "KITSAP": "53035",
    "KITTITAS": "53037",
    "KLICKITAT": "53039",
    "LEWIS": "53041",
    "LINCOLN": "53043",
    "MASON": "53045",
    "OKANOGAN": "53047",
    "PACIFIC": "53049",
    "PEND OREILLE": "53051",
    "PIERCE": "53053",
    "SAN JUAN": "53055",
    "SKAGIT": "53057",
    "SKAMANIA": "53059",
    "SNOHOMISH": "53061",
    "SPOKANE": "53063",
    "STEVENS": "53065",
    "THURSTON": "53067",
    "WAHKIAKUM": "53069",
    "WALLA WALLA": "53071",
    "WHATCOM": "53073",
    "WHITMAN": "53075",
    "YAKIMA": "53077",
}

WA_COUNTY_CODE_TO_FIPS: dict[str, str] = {
    "AD": "53001",
    "AS": "53003",
    "BE": "53005",
    "CH": "53007",
    "CM": "53009",
    "CR": "53011",
    "CU": "53013",
    "CZ": "53015",
    "DG": "53017",
    "FE": "53019",
    "FR": "53021",
    "GA": "53023",
    "GR": "53025",
    "GY": "53027",
    "IS": "53029",
    "JE": "53031",
    "KI": "53033",
    "KP": "53035",
    "KS": "53037",
    "KT": "53039",
    "LE": "53041",
    "LI": "53043",
    "MA": "53045",
    "OK": "53047",
    "PA": "53049",
    "PE": "53051",
    "PI": "53053",
    "SJ": "53055",
    "SK": "53057",
    "SM": "53059",
    "SN": "53061",
    "SP": "53063",
    "ST": "53065",
    "TH": "53067",
    "WK": "53069",
    "WL": "53071",
    "WM": "53073",
    "WT": "53075",
    "YA": "53077",
}

_WA_SUMMARY_TOKENS: frozenset[str] = frozenset(
    {
        "TOTAL",
        "TOTALS",
        "STATE TOTAL",
        "STATE TOTALS",
        "STATEWIDE",
        "STATEWIDE TOTAL",
        "GRAND TOTAL",
        "WASHINGTON",
        "ALL COUNTIES",
        "0TOTAL",
    }
)

_GEO_REL = (
    RelationshipSpec(
        from_columns=("county_fips_2022",),
        to_dataset="dim_county_2022",
        to_columns=("county_fips_2022",),
        relationship_type="foreignKey",
        cardinality="many_to_one",
        description="Bitemporal county bridge to EAVS jurisdictions (39 Washington counties).",
    ),
)

WA_UWED_VOTER_COUNTY_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("county_code", pa.string()),
        ("is_unassigned_county", pa.bool_()),
        ("election_name", pa.string()),
        ("election_date", pa.string()),
        ("total_voters", pa.float64()),
        ("white_voters", pa.float64()),
        ("black_voters", pa.float64()),
        ("hispanic_voters", pa.float64()),
        ("asian_voters", pa.float64()),
        ("other_race_voters", pa.float64()),
        ("source_file", pa.string()),
    ]
)

WA_SOS_RECONCILIATION_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("election_date", pa.string()),
        ("election_type", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("registered_voters", pa.int64()),
        ("ballots_received_total", pa.int64()),
        ("ballots_received_mail", pa.int64()),
        ("ballots_received_dropbox", pa.int64()),
        ("ballots_received_efax", pa.int64()),
        ("ballots_counted_total", pa.int64()),
        ("ballots_rejected_total", pa.int64()),
        ("rejected_late", pa.int64()),
        ("rejected_no_signature", pa.int64()),
        ("rejected_signature_mismatch", pa.int64()),
        ("provisional_received", pa.int64()),
        ("provisional_counted", pa.int64()),
        ("source_file", pa.string()),
    ]
)

WA_SOS_VOTER_PARTICIPATION_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("election_date", pa.string()),
        ("election_type", pa.string()),
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("age_group", pa.string()),
        ("gender", pa.string()),
        ("registered_voters", pa.int64()),
        ("ballots_cast", pa.int64()),
        ("turnout_rate", pa.float64()),
        ("source_file", pa.string()),
    ]
)

WA_SODA_CROSSWALK_SCHEMA: pa.Schema = pa.schema(
    [
        ("State_Abbr", pa.string()),
        ("county_fips_2022", pa.string()),
        ("county_name", pa.string()),
        ("county_code", pa.string()),
        ("precinct_code", pa.string()),
        ("precinct_name", pa.string()),
        ("district_type", pa.string()),
        ("district_code", pa.string()),
        ("district_name", pa.string()),
        ("source_url", pa.string()),
    ]
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "wa_uwed_voter_county": build_state_admin_spec(
        dataset_id="state_admin_wa_uwed_voter_county",
        table_name="wa_uwed_voter_county",
        tier=CONNECTOR_TIER,
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "election_name", "county_code", "is_unassigned_county"),
        relationships=_GEO_REL,
        caveats=(
            "WA UWED estimates race/ethnicity via BISG for Washington Voting Rights Act (SVRA) "
            "analysis; ~3% rows have blank/unassigned county (flagged via is_unassigned_county). "
            "Corrupt Registrant_Population_by_County (99.65% blank) is quarantined and rejected.",
        ),
        description=(
            "University of Washington Election Data (UWED) county x election x race voter "
            "population estimates across 39 Washington counties."
        ),
    ),
    "wa_sos_reconciliation": build_state_admin_spec(
        dataset_id="state_admin_wa_sos_reconciliation",
        table_name="wa_sos_reconciliation",
        tier=CONNECTOR_TIER,
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "election_date", "election_type", "county_fips_2022"),
        relationships=_GEO_REL,
        concept_tags={"ballots_rejected_total": "mail-rejection-count"},
        caveats=(
            "Reconciliation All Years.xlsx reports post-cure NET rejections only (no raw cured "
            "ballot count); blank spacer col 4 is dropped and leading spaces in headers are "
            "trimmed.",
        ),
        description=(
            "Washington SOS ballot reconciliation reports (2005-2026G) across 39 counties."
        ),
    ),
    "wa_sos_voter_participation": build_state_admin_spec(
        dataset_id="state_admin_wa_sos_voter_participation",
        table_name="wa_sos_voter_participation",
        tier=CONNECTOR_TIER,
        entity_grain=ENTITY_GRAIN,
        primary_key=(
            "Year",
            "election_date",
            "election_type",
            "county_fips_2022",
            "age_group",
            "gender",
        ),
        relationships=_GEO_REL,
        caveats=(
            "Embedded '0TOTAL' Age summary rows and 'Statewide' county rows are filtered out to "
            "avoid 2x double-counting; 2026 '0.0%' percentage strings are parsed to float rates.",
        ),
        description=(
            "Washington SOS historical voter participation by county, age group, and gender "
            "(2000-2026)."
        ),
    ),
    "wa_soda_precinct_crosswalk": build_state_admin_spec(
        dataset_id="state_admin_wa_soda_precinct_crosswalk",
        table_name="wa_soda_precinct_crosswalk",
        tier=CONNECTOR_TIER,
        entity_grain=ENTITY_GRAIN,
        primary_key=(
            "county_fips_2022",
            "precinct_code",
            "district_type",
            "district_code",
        ),
        relationships=_GEO_REL,
        caveats=(
            "Derived solely from address-free SODA crosswalk efcw-k4fa (paginated past 50k rows); "
            "never queries residential-address dataset 37cr-k5cr in Tier A.",
        ),
        description=(
            "Washington data.wa.gov precinct-to-jurisdiction crosswalk across 39 counties."
        ),
    ),
}


@dataclass(frozen=True)
class WaRaceBuildResult:
    """Outputs and diagnostics from :func:`run_race_wa`."""

    paths: CompanionPaths
    uwed_parquet: Path | None
    uwed_receipt: Path | None
    reconciliation_parquet: Path | None
    reconciliation_receipt: Path | None
    participation_parquet: Path | None
    participation_receipt: Path | None
    soda_parquet: Path | None
    soda_receipt: Path | None
    row_counts: dict[str, int]


def _cell_text(val: object) -> str:
    if val is None or pd.isna(val):
        return ""
    return re.sub(r"\s+", " ", str(val)).strip()


def resolve_wa_county_fips(
    raw_name_or_code: str | None,
    *,
    extra_lookup: Mapping[tuple[str, str], str] | None = None,
) -> tuple[str | None, str, str]:
    """Resolve a WA county name or 2-letter code to ``(county_fips_2022, county_name, code)``."""
    cleaned = _cell_text(raw_name_or_code)
    if not cleaned:
        return None, "", ""
    up = cleaned.upper()
    if up in WA_COUNTY_CODE_TO_FIPS:
        fips = WA_COUNTY_CODE_TO_FIPS[up]
        canon = next(k for k, v in WA_COUNTY_NAME_TO_FIPS.items() if v == fips)
        return fips, canon, up
    norm = normalize_county_name(cleaned, state_abbr="WA")
    if not norm or norm in _WA_SUMMARY_TOKENS or norm.startswith("TOTAL"):
        return None, norm, ""
    if norm in WA_COUNTY_NAME_TO_FIPS:
        fips = WA_COUNTY_NAME_TO_FIPS[norm]
        code = next(c for c, v in WA_COUNTY_CODE_TO_FIPS.items() if v == fips)
        return fips, norm, code
    compact = norm.replace(" ", "")
    for key, fips in WA_COUNTY_NAME_TO_FIPS.items():
        if key.replace(" ", "") == compact:
            code = next(c for c, v in WA_COUNTY_CODE_TO_FIPS.items() if v == fips)
            return fips, key, code
    if extra_lookup and ("WA", norm) in extra_lookup:
        fips = extra_lookup[("WA", norm)]
        code = next((c for c, v in WA_COUNTY_CODE_TO_FIPS.items() if v == fips), "")
        return fips, norm, code
    return None, norm, ""


_WA_MISSING_INT_TOKENS: frozenset[str] = frozenset(
    {"?", "NA", "N/A", "-", "--", "NONE", "UNKNOWN", "NOT REPORTED", "NR", "NULL"}
)


def _parse_int_opt(val: object) -> int | None:
    txt = _cell_text(val)
    if not txt or txt.upper() in _WA_MISSING_INT_TOKENS:
        return None
    if txt.endswith("%"):
        return None
    vals, _ = parse_int_or_redacted(pd.Series([txt]))
    return None if pd.isna(vals.iloc[0]) else int(vals.iloc[0])


def _parse_float_opt(val: object) -> float | None:
    txt = _cell_text(val).replace(",", "")
    if not txt:
        return None
    if txt.endswith("%"):
        try:
            return float(txt[:-1].strip()) / 100.0
        except ValueError:
            return None
    try:
        return float(txt)
    except ValueError:
        return None


def parse_wa_uwed_voter_county_csv(
    path: Path,
    *,
    max_unassigned_pop_share: float = MAX_UNASSIGNED_POP_SHARE,
    extra_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Parse WA UWED ``Voter_Population_by_County_Race_Year`` CSV with corrupt-file quarantine."""
    src = Path(path)
    enc = detect_text_encoding(src)
    raw = pd.read_csv(src, dtype=str, encoding=enc, keep_default_na=False)
    raw.columns = [str(c).strip() for c in raw.columns]
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), WA_UWED_VOTER_COUNTY_SCHEMA)

    required = {"Year", "CountyName", "Total_Pop"}
    missing = sorted(required - set(raw.columns))
    if missing:
        raise ValueError(f"WA UWED CSV {src} missing required column(s): {missing}.")

    # Quarantine guard: reject corrupt files (all-NaN/non-positive Total_Pop or excess blank county)
    total_pop_raw = pd.to_numeric(raw["Total_Pop"], errors="coerce")
    valid_pop = total_pop_raw.dropna()
    if valid_pop.empty:
        raise ValueError(
            f"Quarantined corrupt WA UWED file {src.name}: "
            "all Total_Pop values are null/non-numeric."
        )
    if not all(math.isfinite(float(v)) for v in valid_pop) or (valid_pop < 0.0).any():
        raise ValueError(
            f"Quarantined corrupt WA UWED file {src.name}: "
            "non-finite or negative Total_Pop detected."
        )
    total_pop_num = total_pop_raw.fillna(0.0)
    blank_county = raw["CountyName"].astype(str).str.strip().isin({"", "NA", "nan", "None"})
    total_sum = float(total_pop_num.sum())
    if total_sum <= 0.0:
        raise ValueError(
            f"Quarantined corrupt WA UWED file {src.name}: "
            f"Total_Pop sums to {total_sum} (expected > 0)."
        )
    blank_share = float(total_pop_num[blank_county].sum()) / total_sum
    if blank_share > max_unassigned_pop_share:
        raise ValueError(
            f"Quarantined corrupt WA UWED file {src.name}: {blank_share:.2%} of Total_Pop "
            f"has blank CountyName (exceeds {max_unassigned_pop_share:.0%} threshold)."
        )

    records: list[dict[str, Any]] = []
    for row in raw.to_dict(orient="records"):
        yr_val = _parse_int_opt(row.get("Year"))
        if yr_val is None:
            continue
        raw_name = _cell_text(row.get("CountyName"))
        raw_code = _cell_text(row.get("CountyCode")).upper()
        if not raw_name and not raw_code:
            fips, cname, ccode, is_unassigned = None, "UNASSIGNED", "UNASSIGNED", True
        else:
            fips, cname, ccode = resolve_wa_county_fips(
                raw_code or raw_name, extra_lookup=extra_lookup
            )
            if fips is None and raw_name:
                fips, cname, ccode = resolve_wa_county_fips(raw_name, extra_lookup=extra_lookup)
            is_unassigned = fips is None
            if is_unassigned:
                cname = raw_name or "UNASSIGNED"
                ccode = raw_code or "UNASSIGNED"
        records.append(
            {
                "Year": yr_val,
                "State_Abbr": "WA",
                "county_fips_2022": fips,
                "county_name": cname,
                "county_code": ccode,
                "is_unassigned_county": is_unassigned,
                "election_name": _cell_text(row.get("Election")) or "ALL",
                "election_date": _cell_text(row.get("Election_date")),
                "total_voters": _parse_float_opt(row.get("Total_Pop")),
                "white_voters": _parse_float_opt(row.get("White_Pop")),
                "black_voters": _parse_float_opt(row.get("Black_Pop")),
                "hispanic_voters": _parse_float_opt(row.get("Hispanic_Pop")),
                "asian_voters": _parse_float_opt(row.get("Asian_Pop")),
                "other_race_voters": _parse_float_opt(row.get("OtherRace_Pop")),
                "source_file": src.name,
            }
        )

    df = (
        pd.DataFrame(records)
        .drop_duplicates(
            subset=["Year", "election_name", "county_code", "is_unassigned_county"], keep="last"
        )
        .sort_values(
            ["Year", "election_name", "is_unassigned_county", "county_code"], kind="mergesort"
        )
        .reset_index(drop=True)
    )
    return apply_arrow_schema(df, WA_UWED_VOTER_COUNTY_SCHEMA)


def parse_wa_sos_reconciliation(
    path: Path,
    *,
    extra_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Parse WA SOS ``Reconciliation All Years.xlsx`` (or CSV) via calamine.

    Drops blank spacer columns (e.g. col 4), trims leading/trailing whitespace on all headers
    (including ``' Received by Email or Fax'`` and ``' Received by dropbox'``), and filters
    out statewide total rows.
    """
    src = Path(path)
    if src.suffix.lower() == ".csv":
        enc = detect_text_encoding(src)
        raw = pd.read_csv(src, dtype=str, encoding=enc, keep_default_na=False)
    else:
        sheets = list_excel_sheets_calamine(src)
        target_sheet = next((s for s in sheets if s.strip().lower() == "data"), sheets[0])
        raw = read_excel_calamine(src, sheet_name=target_sheet, dtype=object)

    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), WA_SOS_RECONCILIATION_SCHEMA)

    # Strip leading/trailing whitespace on every header and drop blank/Unnamed spacer columns
    cleaned_headers: list[tuple[int, str]] = []
    for idx, col in enumerate(raw.columns):
        lbl = _cell_text(col)
        if not lbl or lbl.lower().startswith("unnamed"):
            continue
        cleaned_headers.append((idx, lbl))
    raw = raw.iloc[:, [i for i, _ in cleaned_headers]].copy()
    raw.columns = [lbl for _, lbl in cleaned_headers]

    low_cols = {c.lower(): c for c in raw.columns}

    def _find(*patterns: str, exact_first: bool = False) -> str | None:
        if exact_first:
            for pat in patterns:
                if pat in low_cols:
                    return low_cols[pat]
        for pat in patterns:
            for k, orig in low_cols.items():
                if pat in k:
                    return orig
        return None

    county_col = _find("county", exact_first=True)
    if county_col is None:
        raise ValueError(f"WA Reconciliation file {src} missing county column.")
    year_col = _find("year", exact_first=True)
    elec_date_col = _find("election date", "election_date", "date", exact_first=True)
    elec_type_col = _find("election type", "election_type", "election", exact_first=True)
    reg_col = _find(
        "registered", "active registered", "reg voters", "active voters", exact_first=True
    )
    rec_tot_col = _find(
        "total ballots received",
        "ballots returned",
        "ballots received",
        "received total",
        exact_first=True,
    )
    rec_mail_col = _find(
        "received by mail", "regular mail ballots received", "mail received", exact_first=True
    )
    rec_drop_col = _find(
        "received by dropbox", "received by drop box", "dropbox", "drop box", exact_first=True
    )
    rec_efax_col = _find("received by email or fax", "email or fax", "email/fax", exact_first=True)
    cnt_tot_col = _find(
        "ballots counted", "total ballots counted", "total counted", exact_first=True
    )
    rej_tot_col = _find(
        "ballots rejected", "total ballots rejected", "total rejected", exact_first=True
    )
    rej_late_col = _find(
        "ballots rejected - late postmark", "too late", "postmark", "late", exact_first=True
    )
    rej_nosig_col = _find(
        "ballots rejected - missing signature",
        "no signature",
        "missing signature",
        "unsigned",
        exact_first=True,
    )
    rej_mismatch_col = _find(
        "ballots rejected - mismatched signature",
        "signature mismatch",
        "signature did not match",
        "sig mismatch",
        "not match",
        exact_first=True,
    )
    prov_rec_col = _find("provisional ballots received", "provisional received", exact_first=True)
    prov_cnt_col = _find("provisional ballots counted", "provisional counted", exact_first=True)

    records: list[dict[str, Any]] = []
    for row in raw.to_dict(orient="records"):
        fips, cname, _ = resolve_wa_county_fips(row.get(county_col), extra_lookup=extra_lookup)
        if fips is None:
            continue
        elec_date = _cell_text(row.get(elec_date_col)) if elec_date_col else ""
        elec_type = _cell_text(row.get(elec_type_col)) if elec_type_col else "General"
        yr = _parse_int_opt(row.get(year_col)) if year_col else None
        if yr is None:
            m_yr = re.search(r"(20\d{2})", elec_date) or re.search(r"(20\d{2})", elec_type)
            yr = int(m_yr.group(1)) if m_yr else None
        if yr is None:
            continue
        records.append(
            {
                "Year": yr,
                "election_date": elec_date or f"{yr}-11-01",
                "election_type": elec_type or "General",
                "State_Abbr": "WA",
                "county_fips_2022": fips,
                "county_name": cname,
                "registered_voters": _parse_int_opt(row.get(reg_col)) if reg_col else None,
                "ballots_received_total": _parse_int_opt(row.get(rec_tot_col))
                if rec_tot_col
                else None,
                "ballots_received_mail": _parse_int_opt(row.get(rec_mail_col))
                if rec_mail_col
                else None,
                "ballots_received_dropbox": _parse_int_opt(row.get(rec_drop_col))
                if rec_drop_col
                else None,
                "ballots_received_efax": _parse_int_opt(row.get(rec_efax_col))
                if rec_efax_col
                else None,
                "ballots_counted_total": _parse_int_opt(row.get(cnt_tot_col))
                if cnt_tot_col
                else None,
                "ballots_rejected_total": _parse_int_opt(row.get(rej_tot_col))
                if rej_tot_col
                else None,
                "rejected_late": _parse_int_opt(row.get(rej_late_col)) if rej_late_col else None,
                "rejected_no_signature": _parse_int_opt(row.get(rej_nosig_col))
                if rej_nosig_col
                else None,
                "rejected_signature_mismatch": _parse_int_opt(row.get(rej_mismatch_col))
                if rej_mismatch_col
                else None,
                "provisional_received": _parse_int_opt(row.get(prov_rec_col))
                if prov_rec_col
                else None,
                "provisional_counted": _parse_int_opt(row.get(prov_cnt_col))
                if prov_cnt_col
                else None,
                "source_file": src.name,
            }
        )

    if not records:
        return apply_arrow_schema(pd.DataFrame(), WA_SOS_RECONCILIATION_SCHEMA)
    df = (
        pd.DataFrame(records)
        .drop_duplicates(
            subset=["Year", "election_date", "election_type", "county_fips_2022"], keep="last"
        )
        .sort_values(["Year", "election_date", "county_fips_2022"], kind="mergesort")
        .reset_index(drop=True)
    )
    return apply_arrow_schema(df, WA_SOS_RECONCILIATION_SCHEMA)


def parse_wa_sos_voter_participation(
    path: Path,
    *,
    extra_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Parse WA SOS ``VoterParticipation.xlsx`` filtering ``'0TOTAL'`` & parsing ``'0.0%'``."""
    src = Path(path)
    if src.suffix.lower() == ".csv":
        enc = detect_text_encoding(src)
        raw = pd.read_csv(src, dtype=str, encoding=enc, keep_default_na=False)
    else:
        sheets = list_excel_sheets_calamine(src)
        target_sheet = next((s for s in sheets if s.strip().lower() == "table"), sheets[0])
        raw = read_excel_calamine(src, sheet_name=target_sheet, dtype=object)

    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), WA_SOS_VOTER_PARTICIPATION_SCHEMA)
    raw.columns = [_cell_text(c) for c in raw.columns]
    low = {c.lower(): c for c in raw.columns}

    def _find(*patterns: str) -> str | None:
        for pat in patterns:
            for k, orig in low.items():
                if pat in k:
                    return orig
        return None

    county_col = _find("county")
    if county_col is None:
        raise ValueError(f"WA VoterParticipation file {src} missing county column.")
    year_col = _find("year")
    elec_date_col = _find("election date", "election_date", "date")
    elec_type_col = _find("election type", "election_type", "election")
    age_col = _find("age")
    gender_col = _find("gender", "sex")
    reg_col = _find("registered", "reg")
    ballot_col = _find("ballots", "voted", "cast", "turnout count", "participated")
    rate_col = _find("turnout %", "turnout_pct", "turnout rate", "percent", "%")

    # Detect WA SOS wide gender layout ('Female Voters'/'Female Ballots', 'Male ...', 'Unknown ...')
    is_wide_gender = (
        gender_col is None
        and "female voters" in low
        and "male voters" in low
        and "female ballots" in low
        and "male ballots" in low
    )

    records: list[dict[str, Any]] = []
    for row in raw.to_dict(orient="records"):
        fips, cname, _ = resolve_wa_county_fips(row.get(county_col), extra_lookup=extra_lookup)
        if fips is None:
            continue
        age_raw = _cell_text(row.get(age_col)) if age_col else "ALL"
        # CRITICAL: filter '0TOTAL' / 'TOTAL' embedded in Age to prevent 2x double-counting
        if age_raw.upper() in {"0TOTAL", "TOTAL", "ALL AGES", "GRAND TOTAL"}:
            continue

        elec_date = _cell_text(row.get(elec_date_col)) if elec_date_col else ""
        elec_type = _cell_text(row.get(elec_type_col)) if elec_type_col else "General"
        yr = _parse_int_opt(row.get(year_col)) if year_col else None
        if yr is None:
            m_yr = re.search(r"(20\d{2})", elec_date) or re.search(r"(20\d{2})", elec_type)
            yr = int(m_yr.group(1)) if m_yr else None
        if yr is None:
            continue

        if is_wide_gender:
            gender_triplets = [
                (
                    "F",
                    low.get("female voters"),
                    low.get("female ballots"),
                    low.get("female voter turnout"),
                ),
                (
                    "M",
                    low.get("male voters"),
                    low.get("male ballots"),
                    low.get("male voter turnout"),
                ),
                ("U", low.get("unknown voters"), low.get("unknown ballots"), None),
            ]
            for g_code, v_col, b_col, t_col in gender_triplets:
                reg_v = _parse_int_opt(row.get(v_col)) if v_col else None
                bal_v = _parse_int_opt(row.get(b_col)) if b_col else None
                rt_v = _parse_float_opt(row.get(t_col)) if t_col else None
                if rt_v is not None and rt_v > 1.0 and "%" not in _cell_text(row.get(t_col)):
                    rt_v = rt_v / 100.0
                if reg_v is None and bal_v is None:
                    continue
                records.append(
                    {
                        "Year": yr,
                        "election_date": elec_date or f"{yr}-11-01",
                        "election_type": elec_type or "General",
                        "State_Abbr": "WA",
                        "county_fips_2022": fips,
                        "county_name": cname,
                        "age_group": age_raw or "UNKNOWN",
                        "gender": g_code,
                        "registered_voters": reg_v,
                        "ballots_cast": bal_v,
                        "turnout_rate": rt_v,
                        "source_file": src.name,
                    }
                )
            continue

        gender_raw = (_cell_text(row.get(gender_col)) if gender_col else "ALL").upper() or "ALL"
        if gender_raw in {"0TOTAL", "TOTAL", "GRAND TOTAL"} and gender_col is not None:
            continue

        reg_val = _parse_int_opt(row.get(reg_col)) if reg_col else None
        ballots_val = _parse_int_opt(row.get(ballot_col)) if ballot_col else None
        rate_val = _parse_float_opt(row.get(rate_col)) if rate_col else None
        if rate_val is not None and rate_val > 1.0 and "%" not in _cell_text(row.get(rate_col)):
            rate_val = rate_val / 100.0

        records.append(
            {
                "Year": yr,
                "election_date": elec_date or f"{yr}-11-01",
                "election_type": elec_type or "General",
                "State_Abbr": "WA",
                "county_fips_2022": fips,
                "county_name": cname,
                "age_group": age_raw or "UNKNOWN",
                "gender": gender_raw,
                "registered_voters": reg_val,
                "ballots_cast": ballots_val,
                "turnout_rate": rate_val,
                "source_file": src.name,
            }
        )

    if not records:
        return apply_arrow_schema(pd.DataFrame(), WA_SOS_VOTER_PARTICIPATION_SCHEMA)
    df = pd.DataFrame(records)
    # Fill missing turnout_rate from ballots_cast / registered_voters
    computed = safe_rate(df["ballots_cast"], df["registered_voters"])
    df["turnout_rate"] = df["turnout_rate"].where(df["turnout_rate"].notna(), computed)
    df = (
        df.drop_duplicates(
            subset=[
                "Year",
                "election_date",
                "election_type",
                "county_fips_2022",
                "age_group",
                "gender",
            ],
            keep="last",
        )
        .sort_values(
            ["Year", "election_date", "county_fips_2022", "age_group", "gender"], kind="mergesort"
        )
        .reset_index(drop=True)
    )
    return apply_arrow_schema(df, WA_SOS_VOTER_PARTICIPATION_SCHEMA)


def parse_wa_soda_crosswalk_rows(
    rows: Sequence[Mapping[str, Any]],
    *,
    source_url: str = WA_SODA_EFCW_URL,
    extra_lookup: Mapping[tuple[str, str], str] | None = None,
) -> pd.DataFrame:
    """Normalize WA SODA ``efcw-k4fa`` precinct-to-district crosswalk rows (address-free)."""
    records: list[dict[str, Any]] = []
    for row in rows:
        low = {str(k).strip().lower(): v for k, v in row.items()}
        county_raw = _cell_text(
            low.get("countycode")
            or low.get("county_code")
            or low.get("countyname")
            or low.get("county")
        )
        fips, cname, ccode = resolve_wa_county_fips(county_raw, extra_lookup=extra_lookup)
        if fips is None:
            continue
        pcode = _cell_text(
            low.get("precinctcode") or low.get("precinct_code") or low.get("precinct_id")
        )
        pname = _cell_text(
            low.get("precinctname") or low.get("precinct_name") or low.get("levycode") or pcode
        )
        dtype = (
            _cell_text(
                low.get("districttype")
                or low.get("district_type")
                or low.get("jurisdiction_type")
                or low.get("jurisdiction_county")
            )
            or "UNKNOWN"
        )
        dcode = (
            _cell_text(
                low.get("districtcode")
                or low.get("district_code")
                or low.get("district_id")
                or low.get("jurisdiction_code")
            )
            or "UNKNOWN"
        )
        dname = _cell_text(
            low.get("districtname")
            or low.get("district_name")
            or low.get("jurisdiction_name")
            or low.get("levycode")
        )
        if not pcode:
            continue
        records.append(
            {
                "State_Abbr": "WA",
                "county_fips_2022": fips,
                "county_name": cname,
                "county_code": ccode,
                "precinct_code": pcode,
                "precinct_name": pname,
                "district_type": dtype,
                "district_code": dcode,
                "district_name": dname,
                "source_url": source_url,
            }
        )

    if not records:
        return apply_arrow_schema(pd.DataFrame(), WA_SODA_CROSSWALK_SCHEMA)
    df = (
        pd.DataFrame(records)
        .drop_duplicates(
            subset=["county_fips_2022", "precinct_code", "district_type", "district_code"],
            keep="last",
        )
        .sort_values(
            ["county_fips_2022", "precinct_code", "district_type", "district_code"],
            kind="mergesort",
        )
        .reset_index(drop=True)
    )
    return apply_arrow_schema(df, WA_SODA_CROSSWALK_SCHEMA)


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


def run_race_wa(
    *,
    data_dir: Path | None = None,
    uwed_url: str | None = WA_UWED_VOTER_COUNTY_URL,
    raw_uwed_path: Path | None = None,
    reconciliation_url: str | None = WA_SOS_RECONCILIATION_URL,
    raw_reconciliation_path: Path | None = None,
    participation_url: str | None = WA_SOS_VOTER_PARTICIPATION_URL,
    raw_participation_path: Path | None = None,
    soda_url: str | None = None,
    raw_soda_json_path: Path | None = None,
    soda_page_size: int = 50_000,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
    timeout: float = 60.0,
) -> WaRaceBuildResult:
    """Download/parse WA UWED, SOS Reconciliation, Participation, and SODA crosswalk tables."""
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    extra_lookup = load_eavs_county_lookup(paths.data_dir)
    row_counts: dict[str, int] = {}

    # 1. WA UWED Voter_County
    uwed_out = paths.external_dir / WA_UWED_PARQUET
    uwed_pq: Path | None = None
    uwed_rec: Path | None = None
    if raw_uwed_path is not None:
        p = Path(raw_uwed_path)
        df_u = parse_wa_uwed_voter_county_csv(p, extra_lookup=extra_lookup)
        uwed_pq, uwed_rec = _emit_table_with_odcs(
            df_u,
            uwed_out,
            "wa_uwed_voter_county",
            source_urls=[uwed_url or str(p)],
            raw_sha256={p.name: file_sha256(p)},
        )
        row_counts["wa_uwed_voter_county"] = len(df_u)
    elif uwed_url:
        fname = Path(parse.urlparse(uwed_url).path).name or "wa_uwed_voter_county.csv"
        dest = paths.raw_dir / fname
        if offline and not dest.is_file() and uwed_out.is_file():
            rec = verify_parquet_receipt(uwed_out)
            uwed_pq, uwed_rec = uwed_out, receipt_path_for(uwed_out)
            row_counts["wa_uwed_voter_county"] = int(rec["row_count"])
        else:
            p, sha = fetch_with_content_guard(
                uwed_url,
                dest,
                tier=CONNECTOR_TIER,
                expected_kind="csv",
                transport=transport,
                timeout=timeout,
                offline=offline,
                label="WA UWED Voter County",
            )
            df_u = parse_wa_uwed_voter_county_csv(p, extra_lookup=extra_lookup)
            uwed_pq, uwed_rec = _emit_table_with_odcs(
                df_u,
                uwed_out,
                "wa_uwed_voter_county",
                source_urls=[uwed_url],
                raw_sha256={fname: sha},
            )
            row_counts["wa_uwed_voter_county"] = len(df_u)

    # 2. WA SOS Reconciliation 2005-2026G
    rec_out = paths.external_dir / WA_RECON_PARQUET
    rec_pq: Path | None = None
    rec_rec: Path | None = None
    if raw_reconciliation_path is not None:
        p = Path(raw_reconciliation_path)
        df_r = parse_wa_sos_reconciliation(p, extra_lookup=extra_lookup)
        rec_pq, rec_rec = _emit_table_with_odcs(
            df_r,
            rec_out,
            "wa_sos_reconciliation",
            source_urls=[reconciliation_url or str(p)],
            raw_sha256={p.name: file_sha256(p)},
        )
        row_counts["wa_sos_reconciliation"] = len(df_r)
    elif reconciliation_url:
        fname = (
            parse.unquote(Path(parse.urlparse(reconciliation_url).path).name)
            or "reconciliation.xlsx"
        )
        dest = paths.raw_dir / fname
        if offline and not dest.is_file() and rec_out.is_file():
            rec = verify_parquet_receipt(rec_out)
            rec_pq, rec_rec = rec_out, receipt_path_for(rec_out)
            row_counts["wa_sos_reconciliation"] = int(rec["row_count"])
        else:
            kind = "csv" if fname.lower().endswith(".csv") else "xlsx"
            p, sha = fetch_with_content_guard(
                reconciliation_url,
                dest,
                tier=CONNECTOR_TIER,
                expected_kind=kind,
                transport=transport,
                timeout=timeout,
                offline=offline,
                label="WA SOS Reconciliation All Years",
            )
            df_r = parse_wa_sos_reconciliation(p, extra_lookup=extra_lookup)
            rec_pq, rec_rec = _emit_table_with_odcs(
                df_r,
                rec_out,
                "wa_sos_reconciliation",
                source_urls=[reconciliation_url],
                raw_sha256={fname: sha},
            )
            row_counts["wa_sos_reconciliation"] = len(df_r)

    # 3. WA SOS VoterParticipation
    part_out = paths.external_dir / WA_PARTICIPATION_PARQUET
    part_pq: Path | None = None
    part_rec: Path | None = None
    if raw_participation_path is not None:
        p = Path(raw_participation_path)
        df_p = parse_wa_sos_voter_participation(p, extra_lookup=extra_lookup)
        part_pq, part_rec = _emit_table_with_odcs(
            df_p,
            part_out,
            "wa_sos_voter_participation",
            source_urls=[participation_url or str(p)],
            raw_sha256={p.name: file_sha256(p)},
        )
        row_counts["wa_sos_voter_participation"] = len(df_p)
    elif participation_url:
        fname = (
            parse.unquote(Path(parse.urlparse(participation_url).path).name)
            or "VoterParticipation.xlsx"
        )
        dest = paths.raw_dir / fname
        if offline and not dest.is_file() and part_out.is_file():
            rec = verify_parquet_receipt(part_out)
            part_pq, part_rec = part_out, receipt_path_for(part_out)
            row_counts["wa_sos_voter_participation"] = int(rec["row_count"])
        else:
            kind = "csv" if fname.lower().endswith(".csv") else "xlsx"
            p, sha = fetch_with_content_guard(
                participation_url,
                dest,
                tier=CONNECTOR_TIER,
                expected_kind=kind,
                transport=transport,
                timeout=timeout,
                offline=offline,
                label="WA SOS VoterParticipation",
            )
            df_p = parse_wa_sos_voter_participation(p, extra_lookup=extra_lookup)
            part_pq, part_rec = _emit_table_with_odcs(
                df_p,
                part_out,
                "wa_sos_voter_participation",
                source_urls=[participation_url],
                raw_sha256={fname: sha},
            )
            row_counts["wa_sos_voter_participation"] = len(df_p)

    # 4. WA SODA efcw-k4fa precinct crosswalk (optional unless URL/path supplied)
    soda_out = paths.external_dir / WA_SODA_PARQUET
    soda_pq: Path | None = None
    soda_rec: Path | None = None
    if raw_soda_json_path is not None:
        p = Path(raw_soda_json_path)
        rows_json = json.loads(p.read_text(encoding="utf-8"))
        df_s = parse_wa_soda_crosswalk_rows(
            rows_json, source_url=soda_url or str(p), extra_lookup=extra_lookup
        )
        soda_pq, soda_rec = _emit_table_with_odcs(
            df_s,
            soda_out,
            "wa_soda_precinct_crosswalk",
            source_urls=[soda_url or str(p)],
            raw_sha256={p.name: file_sha256(p)},
        )
        row_counts["wa_soda_precinct_crosswalk"] = len(df_s)
    elif soda_url:
        assert_tier_a_url_safe(soda_url)
        if "37cr-k5cr" in soda_url.lower():
            raise ValueError(
                "Tier A WA crosswalk refuses residential-address SODA dataset 37cr-k5cr; "
                "use address-free efcw-k4fa instead."
            )
        dest_json = paths.raw_dir / "wa_soda_efcw_k4fa.json"
        if offline and not dest_json.is_file() and soda_out.is_file():
            rec = verify_parquet_receipt(soda_out)
            soda_pq, soda_rec = soda_out, receipt_path_for(soda_out)
            row_counts["wa_soda_precinct_crosswalk"] = int(rec["row_count"])
        else:
            if dest_json.is_file():
                rows_json = json.loads(dest_json.read_text(encoding="utf-8"))
                sha = file_sha256(dest_json)
            else:
                if offline:
                    raise FileNotFoundError(
                        f"Offline mode (--skip-downloads): missing cached SODA file {dest_json}."
                    )
                eff_transport = blocked_network_transport() if offline else transport
                rows_json = fetch_socrata_paginated(
                    soda_url,
                    transport=eff_transport,
                    page_size=soda_page_size,
                    timeout=timeout,
                )
                write_text_atomic(json.dumps(rows_json) + "\n", dest_json)
                sha = file_sha256(dest_json)
            df_s = parse_wa_soda_crosswalk_rows(
                rows_json, source_url=soda_url, extra_lookup=extra_lookup
            )
            soda_pq, soda_rec = _emit_table_with_odcs(
                df_s,
                soda_out,
                "wa_soda_precinct_crosswalk",
                source_urls=[soda_url],
                raw_sha256={dest_json.name: sha},
            )
            row_counts["wa_soda_precinct_crosswalk"] = len(df_s)

    logger.success(f"WA race build complete: rows={row_counts}")
    return WaRaceBuildResult(
        paths=paths,
        uwed_parquet=uwed_pq,
        uwed_receipt=uwed_rec,
        reconciliation_parquet=rec_pq,
        reconciliation_receipt=rec_rec,
        participation_parquet=part_pq,
        participation_receipt=part_rec,
        soda_parquet=soda_pq,
        soda_receipt=soda_rec,
        row_counts=row_counts,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Build Washington UWED, SOS Reconciliation, Participation & SODA Parquets."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root data directory.")
    parser.add_argument("--include-soda", action="store_true", help="Also paginate SODA efcw-k4fa.")
    parser.add_argument("--skip-downloads", action="store_true", help="Offline mode.")
    args = parser.parse_args(argv)
    run_race_wa(
        data_dir=args.data_dir,
        soda_url=WA_SODA_EFCW_URL if args.include_soda else None,
        offline=args.skip_downloads,
    )


__all__ = [
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "MAX_UNASSIGNED_POP_SHARE",
    "WA_COUNTY_CODE_TO_FIPS",
    "WA_COUNTY_NAME_TO_FIPS",
    "WA_SODA_CROSSWALK_SCHEMA",
    "WA_SODA_EFCW_URL",
    "WA_SOS_RECONCILIATION_SCHEMA",
    "WA_SOS_RECONCILIATION_URL",
    "WA_SOS_VOTER_PARTICIPATION_SCHEMA",
    "WA_SOS_VOTER_PARTICIPATION_URL",
    "WA_UWED_CVAP_LD_URL",
    "WA_UWED_LANG_MINORITY_ZIP_URL",
    "WA_UWED_REG_LD_URL",
    "WA_UWED_VOTER_COUNTY_SCHEMA",
    "WA_UWED_VOTER_COUNTY_URL",
    "WaRaceBuildResult",
    "parse_wa_soda_crosswalk_rows",
    "parse_wa_sos_reconciliation",
    "parse_wa_sos_voter_participation",
    "parse_wa_uwed_voter_county_csv",
    "resolve_wa_county_fips",
    "run_race_wa",
]

if __name__ == "__main__":
    main()
