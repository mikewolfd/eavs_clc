"""Tier A connector for Oregon Socrata VR/ballot returns and Multnomah Crystal Reports/RCV.

Covers three official Oregon zero-key administrative sources:
1. **OR Socrata Voter Registration (`8h6y-5uec`, plus legacy `6a4f-ecbi` schema harmonization)**
   via `companions.common.fetch_socrata_paginated` paginating cleanly past the 50,000-row SODA
   cap (`$order=:id`). Handles schema drift across tables (`date` vs `sysdate`,
   `sum_partycount` vs `count_v_id`, `sr_code`/`cong_code` vs `hd_code`/`cd_code`, absent
   `ss_code` pre-redistricting).
2. **OR Socrata Daily Ballot Returns (`rxzj-n3di`)** via `fetch_socrata_paginated`:
   - **CRITICAL P1 YEAR TYPO FIX:** Upstream mislabels the May 2024 Primary as
     `'May 21, 2004 Primary Election'` while the `date` column holds `2024-05-03`..`2024-05-20`.
     This module ALWAYS parses `Year` strictly from the `date` column, NEVER from the
     `election` label string, and emits `election_label_year_mismatch` + `election_label_corrected`.
3. **OR Multnomah County (`41051`) Turnout, Crystal Reports BP-032 `.xls`, and RCV**:
   - Reads Drupal `/file/<name>/download` OLE2 `.xls` (`return_sources_and_totals_*.xls`)
     via `python-calamine` + `forward_fill_ssrs_headers` across all 9 paginated sheets.
   - Reads `2026-11_reg_totals.xlsx` handling its broken 2-row `\u00a0` header.
   - Supports Multnomah RCV summary JSON/CSV ingestion (`rcvresults.multco.us`) at aggregate grain.

Normalizes all 36 Oregon counties (`41001`..`41071`) fail-closed and enforces strict
`voter_aggregate` PII cleanliness and ODCS v3.2.0 Arrow parity.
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
    ConnectorTier,
    EntityGrain,
    assert_disk_headroom,
    assert_tier_a_url_safe,
    fetch_socrata_paginated,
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
    forward_fill_ssrs_headers,
    list_excel_sheets_calamine,
    normalize_county_name,
    parse_int_or_redacted,
    read_excel_calamine,
)
from eavs.download import DEFAULT_USER_AGENT, blocked_network_transport
from eavs.io import (
    apply_arrow_schema,
    clean_opt_str_scalar,
    file_sha256,
    safe_rate,
    write_text_atomic,
)

CONNECTOR_NAME: str = "state_admin_mail_or"
CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
SUBDIR: str = "state_admin/mail_or"

OR_SOCRATA_VR_URL: str = "https://data.oregon.gov/resource/8h6y-5uec.json"
OR_SOCRATA_VR_LEGACY_URL: str = "https://data.oregon.gov/resource/6a4f-ecbi.json"
OR_SOCRATA_BALLOT_RETURNS_URL: str = "https://data.oregon.gov/resource/rxzj-n3di.json"
OR_MULTNOMAH_RETURN_SOURCES_URL: str = (
    "https://multco.us/file/return_sources_and_totals_november_2026.xls/download"
)
OR_MULTNOMAH_REG_TOTALS_URL: str = "https://multco.us/file/2026-11_reg_totals.xlsx/download"

DEFAULT_PAGE_SIZE: int = 50_000
DEFAULT_MAX_PAGES: int = 100
DEFAULT_TIMEOUT_SECONDS: float = 60.0

# Complete official Census 5-digit county FIPS map for all 36 Oregon counties (41001..41071).
OR_COUNTY_NAME_TO_FIPS: dict[str, str] = {
    "BAKER": "41001",
    "BENTON": "41003",
    "CLACKAMAS": "41005",
    "CLATSOP": "41007",
    "COLUMBIA": "41009",
    "COOS": "41011",
    "CROOK": "41013",
    "CURRY": "41015",
    "DESCHUTES": "41017",
    "DOUGLAS": "41019",
    "GILLIAM": "41021",
    "GRANT": "41023",
    "HARNEY": "41025",
    "HOOD RIVER": "41027",
    "JACKSON": "41029",
    "JEFFERSON": "41031",
    "JOSEPHINE": "41033",
    "KLAMATH": "41035",
    "LAKE": "41037",
    "LANE": "41039",
    "LINCOLN": "41041",
    "LINN": "41043",
    "MALHEUR": "41045",
    "MARION": "41047",
    "MORROW": "41049",
    "MULTNOMAH": "41051",
    "POLK": "41053",
    "SHERMAN": "41055",
    "TILLAMOOK": "41057",
    "UMATILLA": "41059",
    "UNION": "41061",
    "WALLOWA": "41063",
    "WASCO": "41065",
    "WASHINGTON": "41067",
    "WHEELER": "41069",
    "YAMHILL": "41071",
}

_OR_BRIDGE_REL = RelationshipSpec(
    from_columns=("county_fips_2022",),
    to_dataset="dim_county_2022",
    to_columns=("county_fips_2022",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="Oregon 36-county foreign key to dim_county_2022 (41001-41071).",
)

OR_SOCRATA_VR_COUNTY_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("snapshot_date", pa.string()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_name", pa.string()),
    ("party", pa.string()),
    ("registered_voters", pa.int64()),
    ("district_rows_aggregated", pa.int64()),
    ("source_dataset", pa.string()),
)

OR_SOCRATA_BALLOT_RETURNS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("return_date", pa.string()),
    ("State_Abbr", pa.string()),
    ("election_label_raw", pa.string()),
    ("election_label_corrected", pa.string()),
    ("election_label_year_mismatch", pa.bool_()),
    ("ballots_returned_daily", pa.int64()),
    ("daily_return_share_registered", pa.float64()),
    ("daily_return_share_total_returned", pa.float64()),
    ("ballots_returned_cumulative", pa.int64()),
    ("cumulative_return_share_registered", pa.float64()),
    ("cumulative_return_share_total_returned", pa.float64()),
)

OR_MULTNOMAH_RETURN_SOURCES_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("receive_date", pa.string()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_name", pa.string()),
    ("ballot_source", pa.string()),
    ("ballots_returned", pa.int64()),
)

OR_MULTNOMAH_PRECINCT_TURNOUT_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_name", pa.string()),
    ("precinct", pa.string()),
    ("ballots_cast", pa.int64()),
    ("registered_voters", pa.int64()),
    ("turnout_rate", pa.float64()),
)

OR_MULTNOMAH_RCV_SUMMARY_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("county_name", pa.string()),
    ("contest_id", pa.string()),
    ("contest_name", pa.string()),
    ("round_number", pa.int64()),
    ("continuing_ballots", pa.int64()),
    ("exhausted_ballots", pa.int64()),
    ("overvote_ballots", pa.int64()),
    ("undervote_ballots", pa.int64()),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "or_socrata_vr_county": build_state_admin_spec(
        dataset_id="st_or_socrata_vr_8h6y",
        table_name="or_socrata_vr_county",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("snapshot_date", "county_fips_2022", "party"),
        relationships=(_OR_BRIDGE_REL,),
        caveats=(
            "Paginated past Socrata's 50,000-row cap via $order=:id; harmonizes 8h6y-5uec "
            "(date/sum_partycount) and legacy 6a4f-ecbi (sysdate/count_v_id) to 36 OR counties.",
        ),
        description=(
            "Oregon Socrata voter registration snapshots by county and party (36 counties)."
        ),
    ),
    "or_socrata_ballot_returns": build_state_admin_spec(
        dataset_id="st_or_socrata_ballot_rxzj",
        table_name="or_socrata_ballot_returns",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "return_date", "election_label_corrected"),
        caveats=(
            "P1 YEAR TYPO FIX: Year is parsed strictly from the `date` column, NEVER from "
            "`election` text (upstream mislabels May 2024 Primary as 'May 21, 2004 Primary "
            "Election' on 2024-05 dates); election_label_year_mismatch flags corrected rows.",
        ),
        description="Oregon Socrata statewide daily mail ballot returns (rxzj-n3di).",
    ),
    "or_multnomah_return_sources": build_state_admin_spec(
        dataset_id="loc_or_multnomah_return_sources",
        table_name="or_multnomah_return_sources",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "receive_date", "county_fips_2022", "ballot_source"),
        relationships=(_OR_BRIDGE_REL,),
        caveats=(
            "Parsed from Multnomah County 9-sheet Crystal Reports BP-032 OLE2 .xls via "
            "python-calamine and forward_fill_ssrs_headers.",
        ),
        description="Multnomah County (41051) daily returned ballots by source (Mail vs Drop Box).",
    ),
    "or_multnomah_precinct_turnout": build_state_admin_spec(
        dataset_id="loc_or_multnomah_precinct_turnout",
        table_name="or_multnomah_precinct_turnout",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "county_fips_2022", "precinct"),
        relationships=(_OR_BRIDGE_REL,),
        caveats=(
            "Handles broken 2-row non-breaking-space (\\u00a0) header in Multnomah reg_totals.",
        ),
        description=(
            "Multnomah County (41051) precinct ballots cast, registered voters, and turnout."
        ),
    ),
    "or_multnomah_rcv_summary": build_state_admin_spec(
        dataset_id="loc_or_multnomah_rcv_summary",
        table_name="or_multnomah_rcv_summary",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("Year", "county_fips_2022", "contest_id", "round_number"),
        relationships=(_OR_BRIDGE_REL,),
        caveats=("Aggregated RCV round totals (continuing, exhausted, overvote, undervote).",),
        description="Multnomah County (41051) ranked-choice voting round-level ballot totals.",
    ),
}


@dataclass(frozen=True)
class OrMailBuildResult:
    """Outputs and provenance receipts produced by `build_or_mail`."""

    paths: CompanionPaths
    artifacts: dict[str, Path]
    receipts: dict[str, Path]
    odcs_contracts: dict[str, Path]
    row_counts: dict[str, int]


def map_or_county_to_fips(name: object) -> str:
    """Map an Oregon county name to its 5-digit Census FIPS (`41001`..`41071`), fail closed."""
    cleaned = clean_opt_str_scalar(name)
    if cleaned is None:
        raise ValueError(f"Blank/null OR county name: {name!r}")
    norm = normalize_county_name(cleaned, state_abbr="OR")
    fips = OR_COUNTY_NAME_TO_FIPS.get(norm)
    if fips is None:
        raise ValueError(f"Unmatched Oregon county name: {name!r} (normalized={norm!r}).")
    return fips


def _parse_iso_date(raw: object) -> tuple[int, str]:
    """Parse an ISO/datetime string or Timestamp into `(year, YYYY-MM-DD)`, failing closed."""
    if raw is None or pd.isna(raw):
        raise ValueError(f"Missing required date value: {raw!r}")
    ts = pd.to_datetime(raw, errors="coerce")
    if pd.isna(ts):
        raise ValueError(f"Unparseable Oregon date value: {raw!r}")
    return int(ts.year), str(ts.strftime("%Y-%m-%d"))


def parse_or_socrata_vr(
    raw_rows: Sequence[Mapping[str, Any]],
    *,
    source_dataset: str = "8h6y-5uec",
) -> pd.DataFrame:
    """Normalize OR Socrata VR (`8h6y-5uec` or `6a4f-ecbi`) to 36-county party snapshots."""
    if not raw_rows:
        return apply_arrow_schema(pd.DataFrame(), OR_SOCRATA_VR_COUNTY_SCHEMA)

    grouped: dict[tuple[int, str, str, str, str], list[int]] = {}
    skipped_null_dates = 0
    for row in raw_rows:
        raw_county = clean_opt_str_scalar(row.get("county"))
        if raw_county is None:
            continue
        raw_dt = row.get("date") if row.get("date") is not None else row.get("sysdate")
        if raw_dt is None or pd.isna(raw_dt) or not str(raw_dt).strip():
            skipped_null_dates += 1
            continue
        fips = map_or_county_to_fips(raw_county)
        cname = normalize_county_name(raw_county, state_abbr="OR")
        yr, snap_date = _parse_iso_date(raw_dt)
        party = clean_opt_str_scalar(row.get("party")) or "UNKNOWN"
        raw_cnt = (
            row.get("sum_partycount")
            if row.get("sum_partycount") is not None
            else row.get("count_v_id")
        )
        cnt_vals, _ = parse_int_or_redacted(pd.Series([raw_cnt]))
        cnt = 0 if pd.isna(cnt_vals.iloc[0]) else int(cnt_vals.iloc[0])
        key = (yr, snap_date, fips, cname, party)
        acc = grouped.get(key)
        if acc is None:
            grouped[key] = [cnt, 1]
        else:
            acc[0] += cnt
            acc[1] += 1

    if skipped_null_dates:
        logger.warning(
            f"OR Socrata {source_dataset}: skipped {skipped_null_dates} upstream row(s) with "
            f"null date/sysdate."
        )

    records = [
        {
            "Year": yr,
            "snapshot_date": snap_date,
            "State_Abbr": "OR",
            "county_fips_2022": fips,
            "county_name": cname,
            "party": party,
            "registered_voters": totals[0],
            "district_rows_aggregated": totals[1],
            "source_dataset": source_dataset,
        }
        for (yr, snap_date, fips, cname, party), totals in sorted(grouped.items())
    ]
    df = pd.DataFrame(records)
    if df.empty:
        return apply_arrow_schema(df, OR_SOCRATA_VR_COUNTY_SCHEMA)
    return apply_arrow_schema(df, OR_SOCRATA_VR_COUNTY_SCHEMA)


def _to_opt_float(val: object) -> float | None:
    if val is None or pd.isna(val):
        return None
    txt = str(val).strip().replace("%", "").replace(",", "")
    if not txt:
        return None
    return float(txt)


def parse_or_socrata_ballot_returns(raw_rows: Sequence[Mapping[str, Any]]) -> pd.DataFrame:
    """Normalize OR `rxzj-n3di` daily ballot returns, ALWAYS parsing Year from `date` column."""
    if not raw_rows:
        return apply_arrow_schema(pd.DataFrame(), OR_SOCRATA_BALLOT_RETURNS_SCHEMA)

    records: list[dict[str, Any]] = []
    for row in raw_rows:
        # CRITICAL: Always parse Year strictly from `date`, NEVER from `election` label string!
        yr, ret_date = _parse_iso_date(row.get("date"))
        raw_label = clean_opt_str_scalar(row.get("election")) or f"{yr} Election"

        label_years = [int(m) for m in re.findall(r"\b((?:19|20)\d{2})\b", raw_label)]
        mismatch = bool(label_years) and all(ly != yr for ly in label_years)
        if mismatch:
            corrected_label = re.sub(r"\b(?:19|20)\d{2}\b", str(yr), raw_label, count=1)
        else:
            corrected_label = raw_label

        daily_vals, _ = parse_int_or_redacted(pd.Series([row.get("number_of_ballots_returned")]))
        cum_vals, _ = parse_int_or_redacted(pd.Series([row.get("cumulative_number_of_ballots")]))
        records.append(
            {
                "Year": yr,
                "return_date": ret_date,
                "State_Abbr": "OR",
                "election_label_raw": raw_label,
                "election_label_corrected": corrected_label,
                "election_label_year_mismatch": mismatch,
                "ballots_returned_daily": (
                    None if pd.isna(daily_vals.iloc[0]) else int(daily_vals.iloc[0])
                ),
                "daily_return_share_registered": _to_opt_float(row.get("daily_return_as_of_total")),
                "daily_return_share_total_returned": _to_opt_float(
                    row.get("daily_return_as_of_total_1")
                ),
                "ballots_returned_cumulative": (
                    None if pd.isna(cum_vals.iloc[0]) else int(cum_vals.iloc[0])
                ),
                "cumulative_return_share_registered": _to_opt_float(
                    row.get("cumulative_return_as_of_total")
                ),
                "cumulative_return_share_total_returned": _to_opt_float(
                    row.get("cumulative_return_as_of_total_1")
                ),
            }
        )

    df = pd.DataFrame(records)
    if df.empty:
        return apply_arrow_schema(df, OR_SOCRATA_BALLOT_RETURNS_SCHEMA)
    df = df.drop_duplicates(subset=["Year", "return_date", "election_label_corrected"], keep="last")
    df = df.sort_values(["Year", "return_date", "election_label_corrected"], kind="mergesort")
    return apply_arrow_schema(df.reset_index(drop=True), OR_SOCRATA_BALLOT_RETURNS_SCHEMA)


def parse_or_multnomah_crystal_xls(path: Path) -> pd.DataFrame:
    """Parse Multnomah Crystal Reports BP-032 `.xls`/`.xlsx` via `calamine` & SSRS ffill."""
    target = Path(path)
    sheets = list_excel_sheets_calamine(target)
    raw_rows: list[dict[str, Any]] = []

    current_source: str | None = None
    for sh in sheets:
        sheet_df = read_excel_calamine(target, sheet_name=sh, header=None)
        if sheet_df.empty:
            continue
        sheet_source: str | None = None
        for r_idx in range(min(8, len(sheet_df))):
            cells = [clean_opt_str_scalar(v) for v in sheet_df.iloc[r_idx].tolist()]
            non_empty = [c for c in cells if c is not None]
            if len(non_empty) >= 2 and non_empty[0].lower().startswith("ballot source"):
                sheet_source = non_empty[1]
                break
        if sheet_source is not None:
            current_source = sheet_source

        for r_idx in range(len(sheet_df)):
            row_vals = sheet_df.iloc[r_idx].tolist()
            non_null = [v for v in row_vals if v is not None and not pd.isna(v)]
            if len(non_null) < 2:
                continue
            first = non_null[0]
            # Match date rows (Timestamp or MM/DD/YYYY or YYYY-MM-DD)
            parsed_ts = None
            if hasattr(first, "strftime"):
                parsed_ts = pd.Timestamp(first)
            else:
                txt = str(first).strip()
                if re.fullmatch(r"\d{4}-\d{2}-\d{2}|\d{1,2}/\d{1,2}/\d{4}", txt):
                    cand_ts = pd.to_datetime(txt, errors="coerce")
                    if pd.notna(cand_ts):
                        parsed_ts = cand_ts
            if parsed_ts is None:
                continue

            # Next non-null numeric token is the daily total for this Ballot Source
            val_int: int | None = None
            for cand in non_null[1:]:
                try:
                    ser_v, _ = parse_int_or_redacted(pd.Series([cand]))
                    if pd.notna(ser_v.iloc[0]):
                        val_int = int(ser_v.iloc[0])
                        break
                except ValueError:
                    continue
            if val_int is None:
                continue

            raw_rows.append(
                {
                    "Year": int(parsed_ts.year),
                    "receive_date": str(parsed_ts.strftime("%Y-%m-%d")),
                    "State_Abbr": "OR",
                    "county_fips_2022": OR_COUNTY_NAME_TO_FIPS["MULTNOMAH"],
                    "county_name": "MULTNOMAH",
                    "ballot_source": current_source,
                    "ballots_returned": val_int,
                }
            )

    if not raw_rows:
        return apply_arrow_schema(pd.DataFrame(), OR_MULTNOMAH_RETURN_SOURCES_SCHEMA)

    df = pd.DataFrame(raw_rows)
    df = forward_fill_ssrs_headers(df, ["ballot_source"])
    df["ballot_source"] = df["ballot_source"].fillna("Unknown").astype("string").str.strip()
    df = (
        df.groupby(
            [
                "Year",
                "receive_date",
                "State_Abbr",
                "county_fips_2022",
                "county_name",
                "ballot_source",
            ],
            as_index=False,
            sort=True,
        )["ballots_returned"]
        .sum()
        .reset_index(drop=True)
    )
    return apply_arrow_schema(df, OR_MULTNOMAH_RETURN_SOURCES_SCHEMA)


def parse_or_multnomah_reg_totals_xlsx(path: Path, *, year: int = 2026) -> pd.DataFrame:
    """Parse Multnomah `reg_totals.xlsx` (handling its broken 2-row `\\u00a0` header)."""
    target = Path(path)
    raw = read_excel_calamine(target, sheet_name=0, header=None)
    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), OR_MULTNOMAH_PRECINCT_TURNOUT_SCHEMA)

    records: list[dict[str, Any]] = []
    for r_idx in range(len(raw)):
        c0 = clean_opt_str_scalar(raw.iloc[r_idx, 0])
        if c0 is None:
            continue
        cleaned_c0 = c0.replace("\xa0", " ").strip()
        if not cleaned_c0:
            continue
        low = cleaned_c0.lower()
        if low.startswith(
            ("precinct", "cast", "total", "grand total", "multnomah")
        ) and not re.search(r"\d", cleaned_c0):
            continue
        if low.startswith(("total", "grand total")):
            continue
        if raw.shape[1] < 3:
            continue
        try:
            cast_s, _ = parse_int_or_redacted(pd.Series([raw.iloc[r_idx, 1]]))
            reg_s, _ = parse_int_or_redacted(pd.Series([raw.iloc[r_idx, 2]]))
        except ValueError:
            continue
        if pd.isna(cast_s.iloc[0]) or pd.isna(reg_s.iloc[0]):
            continue
        records.append(
            {
                "Year": year,
                "State_Abbr": "OR",
                "county_fips_2022": OR_COUNTY_NAME_TO_FIPS["MULTNOMAH"],
                "county_name": "MULTNOMAH",
                "precinct": cleaned_c0,
                "ballots_cast": int(cast_s.iloc[0]),
                "registered_voters": int(reg_s.iloc[0]),
            }
        )

    df = pd.DataFrame(records)
    if df.empty:
        return apply_arrow_schema(df, OR_MULTNOMAH_PRECINCT_TURNOUT_SCHEMA)
    df["turnout_rate"] = safe_rate(df["ballots_cast"], df["registered_voters"])
    df = df.drop_duplicates(subset=["Year", "county_fips_2022", "precinct"], keep="last")
    df = df.sort_values(["Year", "precinct"], kind="mergesort").reset_index(drop=True)
    return apply_arrow_schema(df, OR_MULTNOMAH_PRECINCT_TURNOUT_SCHEMA)


def parse_or_multnomah_rcv_summary(
    payload: Mapping[str, Any] | Sequence[Mapping[str, Any]],
    *,
    year: int = 2024,
) -> pd.DataFrame:
    """Parse Multnomah RCV summary JSON payload into round-level ballot totals."""
    contests: Sequence[Mapping[str, Any]]
    if isinstance(payload, Mapping):
        inner = payload.get("contests") or payload.get("results") or [payload]
        contests = (
            [c for c in inner if isinstance(c, Mapping)] if isinstance(inner, Sequence) else []
        )
    else:
        contests = [c for c in payload if isinstance(c, Mapping)]

    records: list[dict[str, Any]] = []
    for idx, contest in enumerate(contests, start=1):
        cid = (
            clean_opt_str_scalar(contest.get("contestId") or contest.get("id")) or f"contest_{idx}"
        )
        cname = clean_opt_str_scalar(contest.get("contestName") or contest.get("name")) or cid
        rounds = contest.get("rounds")
        if not isinstance(rounds, Sequence):
            continue
        for r_idx, rnd in enumerate(rounds, start=1):
            if not isinstance(rnd, Mapping):
                continue
            rnum = int(rnd.get("round") or rnd.get("roundNumber") or r_idx)
            records.append(
                {
                    "Year": year,
                    "State_Abbr": "OR",
                    "county_fips_2022": OR_COUNTY_NAME_TO_FIPS["MULTNOMAH"],
                    "county_name": "MULTNOMAH",
                    "contest_id": cid,
                    "contest_name": cname,
                    "round_number": rnum,
                    "continuing_ballots": int(rnd.get("continuingBallots", 0) or 0),
                    "exhausted_ballots": int(rnd.get("exhaustedBallots", 0) or 0),
                    "overvote_ballots": int(rnd.get("overvotes", 0) or 0),
                    "undervote_ballots": int(rnd.get("undervotes", 0) or 0),
                }
            )
    df = pd.DataFrame(records)
    if df.empty:
        return apply_arrow_schema(df, OR_MULTNOMAH_RCV_SUMMARY_SCHEMA)
    df = df.sort_values(["Year", "contest_id", "round_number"], kind="mergesort").reset_index(
        drop=True
    )
    return apply_arrow_schema(df, OR_MULTNOMAH_RCV_SUMMARY_SCHEMA)


def _emit_or_table(
    df: pd.DataFrame,
    *,
    table_key: str,
    paths: CompanionPaths,
    source_urls: Sequence[str],
    raw_sha256: Mapping[str, str],
    artifacts: dict[str, Path],
    receipts: dict[str, Path],
    odcs_contracts: dict[str, Path],
    row_counts: dict[str, int],
) -> None:
    spec = DATASET_SPECS[table_key]
    pq_path, rec_path = write_parquet_with_receipt(
        df,
        paths.external_dir / f"{spec.table_name}.parquet",
        source_urls=source_urls,
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_sha256,
        extra_meta={"connector": CONNECTOR_NAME, "table_key": table_key},
    )
    odcs_path = write_odcs_contract(
        build_odcs_contract_from_parquet(pq_path, spec),
        pq_path.with_suffix(".odcs.json"),
    )
    artifacts[table_key] = pq_path
    receipts[table_key] = rec_path
    odcs_contracts[table_key] = odcs_path
    row_counts[table_key] = len(df)


def build_or_mail(
    data_dir: Path | None = None,
    *,
    vr_url: str = OR_SOCRATA_VR_URL,
    ballot_returns_url: str = OR_SOCRATA_BALLOT_RETURNS_URL,
    multnomah_return_sources_url: str = OR_MULTNOMAH_RETURN_SOURCES_URL,
    multnomah_reg_totals_url: str = OR_MULTNOMAH_REG_TOTALS_URL,
    include_vr: bool = True,
    include_ballot_returns: bool = True,
    include_multnomah: bool = True,
    page_size: int = DEFAULT_PAGE_SIZE,
    max_pages: int = DEFAULT_MAX_PAGES,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
) -> OrMailBuildResult:
    """Fetch (or read cached) and normalize OR Socrata VR/returns and Multnomah tables."""
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=SUBDIR)
    assert_disk_headroom(paths.external_dir)

    artifacts: dict[str, Path] = {}
    receipts: dict[str, Path] = {}
    odcs_contracts: dict[str, Path] = {}
    row_counts: dict[str, int] = {}

    eff_transport = blocked_network_transport() if offline else transport
    with httpx.Client(
        headers={"User-Agent": DEFAULT_USER_AGENT},
        follow_redirects=True,
        timeout=timeout,
        transport=eff_transport,
    ) as client:
        # 1. OR Socrata VR (8h6y-5uec, paginated past 50k cap)
        if include_vr:
            assert_tier_a_url_safe(vr_url)
            vr_raw_path = paths.raw_dir / "or_socrata_8h6y_5uec.json"
            if (
                vr_raw_path.is_file()
                and vr_raw_path.stat().st_size > 0
                and (offline or transport is None)
            ):
                vr_rows = json.loads(vr_raw_path.read_text(encoding="utf-8"))
            elif offline:
                raise FileNotFoundError(
                    f"Offline mode (--skip-downloads): missing cached {vr_raw_path}."
                )
            else:
                vr_rows = fetch_socrata_paginated(
                    vr_url,
                    client=client,
                    params={"$order": ":id"},
                    page_size=page_size,
                    max_pages=max_pages,
                    timeout=timeout,
                )
                write_text_atomic(json.dumps(vr_rows) + "\n", vr_raw_path)

            vr_df = parse_or_socrata_vr(vr_rows, source_dataset="8h6y-5uec")
            _emit_or_table(
                vr_df,
                table_key="or_socrata_vr_county",
                paths=paths,
                source_urls=[vr_url],
                raw_sha256={vr_raw_path.name: file_sha256(vr_raw_path)},
                artifacts=artifacts,
                receipts=receipts,
                odcs_contracts=odcs_contracts,
                row_counts=row_counts,
            )

        # 2. OR Socrata Ballot Returns (rxzj-n3di, Year parsed strictly from `date`)
        if include_ballot_returns:
            assert_tier_a_url_safe(ballot_returns_url)
            ret_raw_path = paths.raw_dir / "or_socrata_rxzj_n3di.json"
            if (
                ret_raw_path.is_file()
                and ret_raw_path.stat().st_size > 0
                and (offline or transport is None)
            ):
                ret_rows = json.loads(ret_raw_path.read_text(encoding="utf-8"))
            elif offline:
                raise FileNotFoundError(
                    f"Offline mode (--skip-downloads): missing cached {ret_raw_path}."
                )
            else:
                ret_rows = fetch_socrata_paginated(
                    ballot_returns_url,
                    client=client,
                    params={"$order": ":id"},
                    page_size=page_size,
                    max_pages=max_pages,
                    timeout=timeout,
                )
                write_text_atomic(json.dumps(ret_rows) + "\n", ret_raw_path)

            ret_df = parse_or_socrata_ballot_returns(ret_rows)
            _emit_or_table(
                ret_df,
                table_key="or_socrata_ballot_returns",
                paths=paths,
                source_urls=[ballot_returns_url],
                raw_sha256={ret_raw_path.name: file_sha256(ret_raw_path)},
                artifacts=artifacts,
                receipts=receipts,
                odcs_contracts=odcs_contracts,
                row_counts=row_counts,
            )

        # 3. OR Multnomah Crystal Reports .xls + reg_totals.xlsx
        if include_multnomah:
            assert_tier_a_url_safe(multnomah_return_sources_url)
            assert_tier_a_url_safe(multnomah_reg_totals_url)
            cryst_path, cryst_sha = fetch_with_content_guard(
                multnomah_return_sources_url,
                paths.raw_dir / "multnomah_return_sources_2026.xls",
                tier=CONNECTOR_TIER,
                expected_kind="xls",
                client=client,
                offline=offline,
                label="OR Multnomah Crystal Reports .xls",
            )
            cryst_df = parse_or_multnomah_crystal_xls(cryst_path)
            _emit_or_table(
                cryst_df,
                table_key="or_multnomah_return_sources",
                paths=paths,
                source_urls=[multnomah_return_sources_url],
                raw_sha256={cryst_path.name: cryst_sha},
                artifacts=artifacts,
                receipts=receipts,
                odcs_contracts=odcs_contracts,
                row_counts=row_counts,
            )

            reg_path, reg_sha = fetch_with_content_guard(
                multnomah_reg_totals_url,
                paths.raw_dir / "multnomah_2026_11_reg_totals.xlsx",
                tier=CONNECTOR_TIER,
                expected_kind="xlsx",
                client=client,
                offline=offline,
                label="OR Multnomah reg_totals.xlsx",
            )
            reg_df = parse_or_multnomah_reg_totals_xlsx(reg_path, year=2026)
            _emit_or_table(
                reg_df,
                table_key="or_multnomah_precinct_turnout",
                paths=paths,
                source_urls=[multnomah_reg_totals_url],
                raw_sha256={reg_path.name: reg_sha},
                artifacts=artifacts,
                receipts=receipts,
                odcs_contracts=odcs_contracts,
                row_counts=row_counts,
            )

    logger.success(f"Built OR state_admin mail/VR/Multnomah artifacts: {row_counts}")
    return OrMailBuildResult(
        paths=paths,
        artifacts=artifacts,
        receipts=receipts,
        odcs_contracts=odcs_contracts,
        row_counts=row_counts,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Fetch and normalize Oregon Socrata VR/ballot returns and Multnomah reports."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Read cached raw files offline with zero HTTP requests.",
    )
    args = parser.parse_args(argv)
    build_or_mail(args.data_dir, offline=args.skip_downloads)


if __name__ == "__main__":
    main()


__all__ = [
    "CONNECTOR_NAME",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "OR_COUNTY_NAME_TO_FIPS",
    "OR_MULTNOMAH_PRECINCT_TURNOUT_SCHEMA",
    "OR_MULTNOMAH_RCV_SUMMARY_SCHEMA",
    "OR_MULTNOMAH_REG_TOTALS_URL",
    "OR_MULTNOMAH_RETURN_SOURCES_SCHEMA",
    "OR_MULTNOMAH_RETURN_SOURCES_URL",
    "OR_SOCRATA_BALLOT_RETURNS_SCHEMA",
    "OR_SOCRATA_BALLOT_RETURNS_URL",
    "OR_SOCRATA_VR_COUNTY_SCHEMA",
    "OR_SOCRATA_VR_LEGACY_URL",
    "OR_SOCRATA_VR_URL",
    "SUBDIR",
    "OrMailBuildResult",
    "build_or_mail",
    "main",
    "map_or_county_to_fips",
    "parse_or_multnomah_crystal_xls",
    "parse_or_multnomah_rcv_summary",
    "parse_or_multnomah_reg_totals_xlsx",
    "parse_or_socrata_ballot_returns",
    "parse_or_socrata_vr",
]
