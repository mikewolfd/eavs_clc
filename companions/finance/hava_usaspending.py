"""Tier A connector for USAspending HAVA & Election Security / CARES Act federal grants.

Queries ``POST https://api.usaspending.gov/api/v2/search/spending_by_award/`` for federal
grant awards (award type codes ``02``, ``03``, ``04``, ``05``) under Assistance Listings
``90.401`` (HAVA Requirements Payments) and ``90.404`` (HAVA Election Security / CARES Act
grants), paginating ``page`` deterministically until ``page_metadata.hasNext == False``.

Live-probed upstream quirks handled explicitly:
1. **Null ``Recipient State Code`` bug:** ``Recipient State Code`` is 100% NULL across live
   USAspending HAVA awards. ``State_Abbr`` MUST be extracted from
   ``Place of Performance State Code`` first, falling back to ``Recipient State Code`` ONLY
   when ``Place of Performance State Code`` is missing.
2. **``Assistance Listing`` vs. ``CFDA Number``:** The Search API populates ``CFDA Number``
   (``90.401``/``90.404``) while returning ``null`` for ``Assistance Listing`` on HAVA awards;
   we explicitly request both fields and coalesce non-null values into ``assistance_listing``.
3. **Search API floor & null ``Start Date``:** The USAspending Search API hard-floors time
   periods at ``2007-10-01`` (pre-FY2008 HAVA grants require bulk download), and occasional
   live awards (e.g., ``EAC201908MNCOVID``) omit ``Start Date`` upstream. All awards are
   preserved in ``hava_usaspending_awards.parquet``; ``hava_usaspending_state_year.parquet``
   aggregates awards with non-null ``(Year, State_Abbr)`` and logs excluded counts in its
   receipt metadata.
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
    normalize_state_abbr,
    paths_for,
    write_parquet_with_receipt,
)
from companions.odcs import (
    DatasetSpec,
    build_odcs_contract_from_parquet,
    write_odcs_contract,
)
from eavs.download import blocked_network_transport, build_http_client
from eavs.io import (
    apply_arrow_schema,
    clean_opt_str_scalar,
    file_sha256,
    normalize_year_state_keys,
    write_text_atomic,
)

CONNECTOR_NAME: str = "finance_hava_usaspending"
CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
SUBDIR: str = "finance/hava_usaspending"

USASPENDING_SEARCH_URL: str = "https://api.usaspending.gov/api/v2/search/spending_by_award/"
HAVA_ASSISTANCE_LISTINGS: tuple[str, ...] = ("90.401", "90.404")
HAVA_GRANT_AWARD_TYPE_CODES: tuple[str, ...] = ("02", "03", "04", "05")
SEARCH_API_EARLIEST_DATE: str = "2007-10-01"

USASPENDING_REQUEST_FIELDS: tuple[str, ...] = (
    "Award ID",
    "Recipient Name",
    "Award Amount",
    "Start Date",
    "End Date",
    "Awarding Agency",
    "Place of Performance State Code",
    "Place of Performance Country Code",
    "Recipient State Code",
    "Assistance Listing",
    "CFDA Number",
    "Description",
)

DEFAULT_PAGE_SIZE: int = 100
DEFAULT_MAX_PAGES: int = 100
DEFAULT_TIMEOUT_SECONDS: float = 60.0

_HTML_WAF_MARKERS: tuple[bytes, ...] = (
    b"<?xml",
    b"<html",
    b"<!doctype html",
    b"cf-mitigated",
    b"incapsula",
    b"radware captcha",
    b"access denied",
    b"just a moment...",
)
_ISO_DATE_RE = re.compile(r"^(\d{4})-(\d{2})-(\d{2})")
_COVID_CARES_RE = re.compile(r"(COVID|CARES)", re.IGNORECASE)

HAVA_AWARDS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("award_id", pa.string()),
    ("generated_internal_id", pa.string()),
    ("Year", pa.int64()),
    ("federal_fiscal_year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("state_source", pa.string()),
    ("place_of_performance_state_code", pa.string()),
    ("place_of_performance_country_code", pa.string()),
    ("recipient_state_code", pa.string()),
    ("recipient_name", pa.string()),
    ("awarding_agency", pa.string()),
    ("assistance_listing", pa.string()),
    ("award_amount", pa.float64()),
    ("start_date", pa.string()),
    ("end_date", pa.string()),
    ("description", pa.string()),
    ("is_covid_cares_award", pa.bool_()),
)

HAVA_STATE_YEAR_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("award_count", pa.int64()),
    ("total_award_amount", pa.float64()),
    ("hava_90_401_award_count", pa.int64()),
    ("hava_90_401_amount", pa.float64()),
    ("hava_90_404_award_count", pa.int64()),
    ("hava_90_404_amount", pa.float64()),
    ("covid_cares_award_count", pa.int64()),
    ("covid_cares_amount", pa.float64()),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "hava_usaspending_awards": DatasetSpec(
        dataset_id="finance_hava_usaspending_awards",
        table_name="hava_usaspending_awards",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        pii_status="no_pii_aggregate",
        primary_key=("award_id",),
        concept_tags={"Year": "calendar-year"},
        caveats=(
            "USAspending Search API hard-floors time periods at 2007-10-01 (excludes FY2003-FY2007 "
            "initial HAVA disbursements).",
            "Recipient State Code is 100% NULL on live HAVA awards; State_Abbr is resolved from "
            "Place of Performance State Code with Recipient State Code fallback only when needed.",
            "assistance_listing coalesces Assistance Listing and CFDA Number (90.401 / 90.404).",
            "Occasional upstream awards (e.g., EAC201908MNCOVID) omit Start Date (Year is null).",
        ),
        description=(
            "Award-level federal HAVA Requirements Payments (90.401) and Election Security / "
            "CARES Act grants (90.404) from USAspending.gov."
        ),
        physical_name="hava_usaspending_awards.parquet",
        tags=("finance", "hava", "cares", "usaspending", "federal"),
    ),
    "hava_usaspending_state_year": DatasetSpec(
        dataset_id="finance_hava_usaspending_state_year",
        table_name="hava_usaspending_state_year",
        tier=CONNECTOR_TIER,
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        pii_status="no_pii_aggregate",
        primary_key=("Year", "State_Abbr"),
        concept_tags={"Year": "calendar-year"},
        caveats=(
            "Derived aggregation of hava_usaspending_awards over awards with non-null Year "
            "(Start Date year) and State_Abbr.",
            "Awards lacking Start Date upstream are excluded from state-year totals and logged in "
            "the sibling .sha256.json receipt extra_meta.",
        ),
        description=(
            "State-year summary of federal HAVA (90.401) and Election Security / CARES Act "
            "(90.404) grant funding."
        ),
        physical_name="hava_usaspending_state_year.parquet",
        tags=("finance", "hava", "cares", "usaspending", "state_year"),
    ),
}


@dataclass(frozen=True)
class HavaUsaspendingBuildResult:
    """Outputs and provenance receipts produced by `build_hava_usaspending`."""

    paths: CompanionPaths
    awards_parquet: Path
    awards_receipt: Path
    awards_odcs: Path
    state_year_parquet: Path
    state_year_receipt: Path
    state_year_odcs: Path
    raw_json_path: Path
    row_counts: dict[str, int]


def _assert_json_response_clean(resp: httpx.Response, *, context: str) -> Any:
    """Reject HTTP != 200, HTML/WAF responses, and non-JSON payloads."""
    ct = (resp.headers.get("content-type") or "").lower()
    if "html" in ct or "xhtml" in ct:
        raise ValueError(f"Rejected HTML/WAF response ({ct!r}) from {context}.")
    resp.raise_for_status()
    if resp.status_code != 200:
        raise ValueError(f"Expected HTTP 200 from {context}, got HTTP {resp.status_code}.")
    head_low = resp.content[:512].lstrip().lower()
    for marker in _HTML_WAF_MARKERS:
        if marker in head_low:
            raise ValueError(f"Rejected HTML/WAF payload body from {context}.")
    return resp.json()


def build_usaspending_request_body(
    *,
    page: int = 1,
    limit: int = DEFAULT_PAGE_SIZE,
    program_numbers: Sequence[str] = HAVA_ASSISTANCE_LISTINGS,
    award_type_codes: Sequence[str] = HAVA_GRANT_AWARD_TYPE_CODES,
    fields: Sequence[str] = USASPENDING_REQUEST_FIELDS,
    start_date: str | None = None,
    end_date: str | None = None,
) -> dict[str, Any]:
    """Construct one USAspending `spending_by_award` POST payload."""
    filters: dict[str, Any] = {
        "award_type_codes": list(award_type_codes),
        "program_numbers": list(program_numbers),
    }
    if start_date is not None or end_date is not None:
        eff_start = start_date or SEARCH_API_EARLIEST_DATE
        if eff_start < SEARCH_API_EARLIEST_DATE:
            raise ValueError(
                f"USAspending Search API hard-floors start_date at {SEARCH_API_EARLIEST_DATE}, "
                f"got {eff_start!r}."
            )
        period: dict[str, str] = {"start_date": eff_start}
        if end_date is not None:
            period["end_date"] = end_date
        filters["time_period"] = [period]

    return {
        "fields": list(fields),
        "filters": filters,
        "limit": int(limit),
        "page": int(page),
        "sort": "Award ID",
        "order": "asc",
    }


def fetch_hava_awards(
    *,
    api_url: str = USASPENDING_SEARCH_URL,
    program_numbers: Sequence[str] = HAVA_ASSISTANCE_LISTINGS,
    award_type_codes: Sequence[str] = HAVA_GRANT_AWARD_TYPE_CODES,
    page_size: int = DEFAULT_PAGE_SIZE,
    max_pages: int = DEFAULT_MAX_PAGES,
    start_date: str | None = None,
    end_date: str | None = None,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
) -> list[dict[str, Any]]:
    """Paginate USAspending `spending_by_award` until `page_metadata.hasNext == False`."""
    assert_tier_a_url_safe(api_url)
    own_client = client is None
    active_client = build_http_client(transport=transport) if own_client else client
    assert active_client is not None

    awards: list[dict[str, Any]] = []
    try:
        for page in range(1, max_pages + 1):
            body = build_usaspending_request_body(
                page=page,
                limit=page_size,
                program_numbers=program_numbers,
                award_type_codes=award_type_codes,
                start_date=start_date,
                end_date=end_date,
            )
            logger.info(f"Querying USAspending HAVA page {page} (limit={page_size}): {api_url}")
            resp = active_client.post(api_url, json=body, timeout=timeout)
            payload = _assert_json_response_clean(resp, context=f"{api_url} (page {page})")
            if not isinstance(payload, Mapping):
                raise ValueError(f"Expected JSON object from USAspending, got {type(payload)}.")
            results = payload.get("results")
            if not isinstance(results, list):
                raise ValueError("USAspending response missing 'results' list.")
            awards.extend(row for row in results if isinstance(row, dict))

            page_meta = payload.get("page_metadata")
            has_next = (
                bool(page_meta.get("hasNext", False)) if isinstance(page_meta, Mapping) else False
            )
            if not has_next or not results:
                break
        else:
            raise RuntimeError(
                f"USAspending pagination hit max_pages={max_pages} ({len(awards)} awards)."
            )
    finally:
        if own_client:
            active_client.close()
    return awards


def _parse_date_parts(raw: object) -> tuple[str | None, int | None, int | None]:
    """Return `(iso_date, calendar_year, federal_fiscal_year)` from an ISO date string."""
    text = clean_opt_str_scalar(raw)
    if text is None:
        return None, None, None
    match = _ISO_DATE_RE.match(text)
    if match is None:
        return text, None, None
    yr = int(match.group(1))
    mo = int(match.group(2))
    dy = int(match.group(3))
    iso = f"{yr:04d}-{mo:02d}-{dy:02d}"
    ffy = yr + 1 if mo >= 10 else yr
    return iso, yr, ffy


def parse_hava_awards(raw_awards: Sequence[Mapping[str, Any]]) -> pd.DataFrame:
    """Normalize USAspending HAVA awards, resolving State_Abbr via Place of Performance first."""
    if not raw_awards:
        return apply_arrow_schema(pd.DataFrame(), HAVA_AWARDS_SCHEMA)

    records: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    for row in raw_awards:
        award_id = clean_opt_str_scalar(row.get("Award ID"))
        gen_id = clean_opt_str_scalar(row.get("generated_internal_id"))
        dedup_key = award_id or gen_id
        if dedup_key is None:
            raise ValueError(
                f"USAspending HAVA award missing Award ID and generated_internal_id: {row!r}"
            )
        if dedup_key in seen_ids:
            continue
        seen_ids.add(dedup_key)

        pop_state = clean_opt_str_scalar(row.get("Place of Performance State Code"))
        rec_state = clean_opt_str_scalar(row.get("Recipient State Code"))
        if pop_state is not None:
            resolved_state: str | None = pop_state.upper()
            state_source: str | None = "place_of_performance"
        elif rec_state is not None:
            resolved_state = rec_state.upper()
            state_source = "recipient_fallback"
        else:
            resolved_state = None
            state_source = None

        start_iso, cal_year, ffy = _parse_date_parts(row.get("Start Date"))
        end_iso, _, _ = _parse_date_parts(row.get("End Date"))

        # Coalesce Assistance Listing and CFDA Number (live API populates CFDA Number).
        al_val = clean_opt_str_scalar(row.get("Assistance Listing"))
        cfda_val = clean_opt_str_scalar(row.get("CFDA Number"))
        assistance_listing = al_val or cfda_val

        desc = clean_opt_str_scalar(row.get("Description"))
        is_covid = bool(
            (award_id and _COVID_CARES_RE.search(award_id))
            or (desc and _COVID_CARES_RE.search(desc))
        )

        amt_raw = row.get("Award Amount")
        amount: float | None
        if amt_raw is None or (isinstance(amt_raw, str) and not amt_raw.strip()):
            amount = None
        else:
            amount = float(amt_raw)

        records.append(
            {
                "award_id": award_id or gen_id,
                "generated_internal_id": gen_id,
                "Year": cal_year,
                "federal_fiscal_year": ffy,
                "State_Abbr": resolved_state,
                "state_source": state_source,
                "place_of_performance_state_code": pop_state.upper() if pop_state else None,
                "place_of_performance_country_code": (
                    clean_opt_str_scalar(row.get("Place of Performance Country Code"))
                ),
                "recipient_state_code": rec_state.upper() if rec_state else None,
                "recipient_name": clean_opt_str_scalar(row.get("Recipient Name")),
                "awarding_agency": clean_opt_str_scalar(row.get("Awarding Agency")),
                "assistance_listing": assistance_listing,
                "award_amount": amount,
                "start_date": start_iso,
                "end_date": end_iso,
                "description": desc,
                "is_covid_cares_award": is_covid,
            }
        )

    df = pd.DataFrame(records)
    df["State_Abbr"] = normalize_state_abbr(df["State_Abbr"])
    df = df.sort_values(
        by=["Year", "State_Abbr", "award_id"], kind="mergesort", na_position="last"
    ).reset_index(drop=True)
    return apply_arrow_schema(df, HAVA_AWARDS_SCHEMA)


def summarize_hava_state_year(awards_df: pd.DataFrame) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Aggregate award-level HAVA grants to unique `(Year, State_Abbr)` summary rows."""
    if awards_df.empty:
        return apply_arrow_schema(pd.DataFrame(), HAVA_STATE_YEAR_SCHEMA), {
            "excluded_null_year_awards": 0,
            "excluded_null_year_amount": 0.0,
            "excluded_null_state_awards": 0,
        }

    null_year_mask = awards_df["Year"].isna()
    null_state_mask = awards_df["State_Abbr"].isna()
    excl_year_amt = float(
        pd.to_numeric(awards_df.loc[null_year_mask, "award_amount"], errors="coerce")
        .fillna(0.0)
        .sum()
    )
    meta = {
        "excluded_null_year_awards": int(null_year_mask.sum()),
        "excluded_null_year_amount": excl_year_amt,
        "excluded_null_state_awards": int(null_state_mask.sum()),
    }

    valid = awards_df.loc[(~null_year_mask) & (~null_state_mask)].copy()
    if valid.empty:
        return apply_arrow_schema(pd.DataFrame(), HAVA_STATE_YEAR_SCHEMA), meta

    valid["_amt"] = pd.to_numeric(valid["award_amount"], errors="coerce").fillna(0.0)
    valid["_is_401"] = (valid["assistance_listing"] == "90.401").fillna(False)
    valid["_is_404"] = (valid["assistance_listing"] == "90.404").fillna(False)
    valid["_is_covid"] = valid["is_covid_cares_award"].fillna(False).astype(bool)

    valid["_amt_401"] = valid["_amt"].where(valid["_is_401"], 0.0)
    valid["_amt_404"] = valid["_amt"].where(valid["_is_404"], 0.0)
    valid["_amt_covid"] = valid["_amt"].where(valid["_is_covid"], 0.0)

    grouped = (
        valid.groupby(["Year", "State_Abbr"], as_index=False, sort=True)
        .agg(
            award_count=("award_id", "count"),
            total_award_amount=("_amt", "sum"),
            hava_90_401_award_count=("_is_401", "sum"),
            hava_90_401_amount=("_amt_401", "sum"),
            hava_90_404_award_count=("_is_404", "sum"),
            hava_90_404_amount=("_amt_404", "sum"),
            covid_cares_award_count=("_is_covid", "sum"),
            covid_cares_amount=("_amt_covid", "sum"),
        )
        .reset_index(drop=True)
    )
    grouped = normalize_year_state_keys(
        grouped, context="USAspending HAVA state-year summary", require_unique=True
    )
    grouped = grouped.sort_values(["Year", "State_Abbr"], kind="mergesort").reset_index(drop=True)
    return apply_arrow_schema(grouped, HAVA_STATE_YEAR_SCHEMA), meta


def build_hava_usaspending(
    data_dir: Path | None = None,
    *,
    api_url: str = USASPENDING_SEARCH_URL,
    program_numbers: Sequence[str] = HAVA_ASSISTANCE_LISTINGS,
    page_size: int = DEFAULT_PAGE_SIZE,
    max_pages: int = DEFAULT_MAX_PAGES,
    start_date: str | None = None,
    end_date: str | None = None,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> HavaUsaspendingBuildResult:
    """Fetch (or read cached), normalize, and write HAVA award + state-year Parquets."""
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=SUBDIR)
    assert_disk_headroom(paths.external_dir)

    raw_json_path = paths.raw_dir / "usaspending_hava_awards.json"
    if raw_json_path.is_file() and raw_json_path.stat().st_size > 0 and offline:
        raw_awards = json.loads(raw_json_path.read_text(encoding="utf-8"))
        if not isinstance(raw_awards, list):
            raise ValueError(f"Expected JSON list in cached {raw_json_path}.")
    elif offline:
        raise FileNotFoundError(
            f"Offline mode (--skip-downloads): missing cached USAspending file {raw_json_path}."
        )
    elif raw_json_path.is_file() and raw_json_path.stat().st_size > 0 and transport is None:
        raw_awards = json.loads(raw_json_path.read_text(encoding="utf-8"))
        if not isinstance(raw_awards, list):
            raise ValueError(f"Expected JSON list in cached {raw_json_path}.")
    else:
        eff_transport = blocked_network_transport() if offline else transport
        raw_awards = fetch_hava_awards(
            api_url=api_url,
            program_numbers=program_numbers,
            page_size=page_size,
            max_pages=max_pages,
            start_date=start_date,
            end_date=end_date,
            transport=eff_transport,
        )
        write_text_atomic(json.dumps(raw_awards, indent=2, sort_keys=True) + "\n", raw_json_path)

    raw_sha = file_sha256(raw_json_path)
    awards_df = parse_hava_awards(raw_awards)
    state_year_df, summary_meta = summarize_hava_state_year(awards_df)

    pop_count = int((awards_df["state_source"] == "place_of_performance").sum())
    fallback_count = int((awards_df["state_source"] == "recipient_fallback").sum())

    awards_pq, awards_rec = write_parquet_with_receipt(
        awards_df,
        paths.external_dir / "hava_usaspending_awards.parquet",
        source_urls=[api_url],
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256={"usaspending_hava_awards.json": raw_sha},
        extra_meta={
            "connector": CONNECTOR_NAME,
            "program_numbers": list(program_numbers),
            "search_api_earliest_date": SEARCH_API_EARLIEST_DATE,
            "pop_state_resolved_count": pop_count,
            "recipient_state_fallback_count": fallback_count,
        },
    )
    awards_odcs = write_odcs_contract(
        build_odcs_contract_from_parquet(awards_pq, DATASET_SPECS["hava_usaspending_awards"]),
        awards_pq.with_suffix(".odcs.json"),
    )

    sy_pq, sy_rec = write_parquet_with_receipt(
        state_year_df,
        paths.external_dir / "hava_usaspending_state_year.parquet",
        source_urls=[api_url],
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256={"usaspending_hava_awards.json": raw_sha},
        extra_meta={
            "connector": CONNECTOR_NAME,
            "program_numbers": list(program_numbers),
            "pop_state_resolved_count": pop_count,
            "recipient_state_fallback_count": fallback_count,
            **summary_meta,
        },
    )
    sy_odcs = write_odcs_contract(
        build_odcs_contract_from_parquet(sy_pq, DATASET_SPECS["hava_usaspending_state_year"]),
        sy_pq.with_suffix(".odcs.json"),
    )

    row_counts = {
        "hava_usaspending_awards": len(awards_df),
        "hava_usaspending_state_year": len(state_year_df),
    }
    logger.success(
        f"Built USAspending HAVA artifacts: {row_counts} "
        f"(pop_state={pop_count}, recipient_fallback={fallback_count})"
    )
    return HavaUsaspendingBuildResult(
        paths=paths,
        awards_parquet=awards_pq,
        awards_receipt=awards_rec,
        awards_odcs=awards_odcs,
        state_year_parquet=sy_pq,
        state_year_receipt=sy_rec,
        state_year_odcs=sy_odcs,
        raw_json_path=raw_json_path,
        row_counts=row_counts,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Fetch and normalize USAspending HAVA (90.401 / 90.404) grants."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root EAVS data directory.")
    parser.add_argument(
        "--start-date",
        type=str,
        default=None,
        help=f"Optional ISO start date (>= {SEARCH_API_EARLIEST_DATE}).",
    )
    parser.add_argument("--end-date", type=str, default=None, help="Optional ISO end date.")
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Read cached raw JSON offline with zero HTTP requests.",
    )
    args = parser.parse_args(argv)
    build_hava_usaspending(
        args.data_dir,
        start_date=args.start_date,
        end_date=args.end_date,
        offline=args.skip_downloads,
    )


if __name__ == "__main__":
    main()


__all__ = [
    "CONNECTOR_NAME",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "HAVA_ASSISTANCE_LISTINGS",
    "HAVA_AWARDS_SCHEMA",
    "HAVA_GRANT_AWARD_TYPE_CODES",
    "HAVA_STATE_YEAR_SCHEMA",
    "SEARCH_API_EARLIEST_DATE",
    "SUBDIR",
    "USASPENDING_REQUEST_FIELDS",
    "USASPENDING_SEARCH_URL",
    "HavaUsaspendingBuildResult",
    "build_hava_usaspending",
    "build_usaspending_request_body",
    "fetch_hava_awards",
    "main",
    "parse_hava_awards",
    "summarize_hava_state_year",
]
