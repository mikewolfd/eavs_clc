"""Tier B connector for the OpenStates v3 Bills REST API (``https://v3.openstates.org/bills``).

Authenticates via the ``X-API-KEY`` HTTP header loaded from ``OPENSTATES_API_KEY`` using
``companions.common.load_env_key`` (never printed or logged), paginates deterministically via
``pagination.max_page``, normalizes jurisdiction IDs/names to ``State_Abbr``, extracts
``session``, ``identifier``, ``title``, ``classification``, ``subject``, ``latest_action_date``,
and ``latest_action_description``, and prefixes sponsor names cleanly (``sponsor_name``,
``legislator_name``) for the ``public_official`` entity grain.

Also provides ``parse_openstates_bulk_zip`` to normalize OpenStates public-domain (CC0) bulk
session CSV ZIPs into the same Parquet schema.
"""

from __future__ import annotations

import argparse
import ast
from collections.abc import Mapping, Sequence
import io
from pathlib import Path
import re
import time
from typing import Any
import zipfile

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa

from companions.common import (
    ConnectorTier,
    EntityGrain,
    assert_disk_headroom,
    load_env_key,
    normalize_state_abbr,
    paths_for,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from eavs.download import DEFAULT_USER_AGENT
from eavs.io import apply_arrow_schema, clean_opt_str, file_sha256

TIER: ConnectorTier = "B"
ENTITY_GRAIN: EntityGrain = "public_official"
SUBDIR: str = "policy/openstates"

OPENSTATES_BILLS_URL: str = "https://v3.openstates.org/bills"
OPENSTATES_ENV_VAR: str = "OPENSTATES_API_KEY"
OPENSTATES_BILLS_PARQUET: str = "openstates_bills.parquet"
DEFAULT_PER_PAGE: int = 20
DEFAULT_MAX_PAGES: int = 100

_OCD_STATE_RE = re.compile(
    r"ocd-jurisdiction/country:us/(?:state|district|territory):([a-z]{2})(?:/|$)",
    re.IGNORECASE,
)
_YEAR_RE = re.compile(r"\b((?:19|20)\d{2})\b")
_RETRYABLE_STATUS_CODES: frozenset[int] = frozenset({429, 500, 502, 503, 504})

_STATE_NAME_TO_ABBR: dict[str, str] = {
    "ALABAMA": "AL",
    "ALASKA": "AK",
    "ARIZONA": "AZ",
    "ARKANSAS": "AR",
    "CALIFORNIA": "CA",
    "COLORADO": "CO",
    "CONNECTICUT": "CT",
    "DELAWARE": "DE",
    "DISTRICT OF COLUMBIA": "DC",
    "FLORIDA": "FL",
    "GEORGIA": "GA",
    "HAWAII": "HI",
    "IDAHO": "ID",
    "ILLINOIS": "IL",
    "INDIANA": "IN",
    "IOWA": "IA",
    "KANSAS": "KS",
    "KENTUCKY": "KY",
    "LOUISIANA": "LA",
    "MAINE": "ME",
    "MARYLAND": "MD",
    "MASSACHUSETTS": "MA",
    "MICHIGAN": "MI",
    "MINNESOTA": "MN",
    "MISSISSIPPI": "MS",
    "MISSOURI": "MO",
    "MONTANA": "MT",
    "NEBRASKA": "NE",
    "NEVADA": "NV",
    "NEW HAMPSHIRE": "NH",
    "NEW JERSEY": "NJ",
    "NEW MEXICO": "NM",
    "NEW YORK": "NY",
    "NORTH CAROLINA": "NC",
    "NORTH DAKOTA": "ND",
    "OHIO": "OH",
    "OKLAHOMA": "OK",
    "OREGON": "OR",
    "PENNSYLVANIA": "PA",
    "RHODE ISLAND": "RI",
    "SOUTH CAROLINA": "SC",
    "SOUTH DAKOTA": "SD",
    "TENNESSEE": "TN",
    "TEXAS": "TX",
    "UTAH": "UT",
    "VERMONT": "VT",
    "VIRGINIA": "VA",
    "WASHINGTON": "WA",
    "WEST VIRGINIA": "WV",
    "WISCONSIN": "WI",
    "WYOMING": "WY",
    "PUERTO RICO": "PR",
    "AMERICAN SAMOA": "AS",
    "GUAM": "GU",
    "NORTHERN MARIANA ISLANDS": "MP",
    "U.S. VIRGIN ISLANDS": "VI",
    "VIRGIN ISLANDS": "VI",
}

_OPENSTATES_BILLS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("bill_id", pa.string()),
    ("State_Abbr", pa.string()),
    ("Year", pa.int64()),
    ("jurisdiction_id", pa.string()),
    ("jurisdiction_name", pa.string()),
    ("session", pa.string()),
    ("chamber", pa.string()),
    ("identifier", pa.string()),
    ("title", pa.string()),
    ("classification", pa.string()),
    ("subject", pa.string()),
    ("first_action_date", pa.string()),
    ("latest_action_date", pa.string()),
    ("latest_action_description", pa.string()),
    ("latest_passage_date", pa.string()),
    ("created_at", pa.string()),
    ("updated_at", pa.string()),
    ("openstates_url", pa.string()),
    ("sponsor_name", pa.string()),
    ("sponsor_party", pa.string()),
    ("sponsor_entity_type", pa.string()),
    ("sponsor_count", pa.int64()),
    ("legislator_name", pa.string()),
)

_STATE_DIM_REL = RelationshipSpec(
    from_columns=("State_Abbr",),
    to_dataset="dim_state",
    to_columns=("State_Abbr",),
    relationship_type="foreignKey",
    cardinality="many_to_one",
    description="Foreign key to single-PK dim_state (56 EAVS states, DC, and territories).",
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "openstates_bills": DatasetSpec(
        dataset_id="policy_openstates_bills",
        table_name="openstates_bills",
        tier=TIER,
        origin="third_party",
        entity_grain=ENTITY_GRAIN,
        primary_key=("bill_id",),
        relationships=(_STATE_DIM_REL,),
        concept_tags={"Year": "calendar-year"},
        caveats=(
            "Tier B OpenStates v3 API / CC0 bulk session bills table (public_official grain with "
            "sponsor_name and legislator_name; zero voter PII).",
            "Year is inferred from session identifier or bill action/creation calendar dates.",
        ),
        description=(
            "OpenStates v3 state election-related legislative bills with session, action dates, "
            "and primary sponsor metadata."
        ),
        physical_name=OPENSTATES_BILLS_PARQUET,
        tags=("policy", "openstates", "legislation", "bills"),
    ),
}


def resolve_openstates_state_abbr(
    jurisdiction_id: str | None = None,
    jurisdiction_name: str | None = None,
) -> str:
    """Resolve an OpenStates jurisdiction OCD ID or display name to 2-letter ``State_Abbr``."""
    if jurisdiction_id:
        match = _OCD_STATE_RE.search(str(jurisdiction_id).strip())
        if match:
            return match.group(1).upper()
        if (
            str(jurisdiction_id)
            .strip()
            .lower()
            .startswith("ocd-jurisdiction/country:us/government")
        ):
            return "US"
    if jurisdiction_name:
        clean = str(jurisdiction_name).strip().upper()
        if len(clean) == 2 and clean.isalpha():
            return clean
        if clean in _STATE_NAME_TO_ABBR:
            return _STATE_NAME_TO_ABBR[clean]
        if clean in {"UNITED STATES", "US CONGRESS", "U.S. CONGRESS"}:
            return "US"
    raise ValueError(
        f"Unable to resolve State_Abbr from OpenStates jurisdiction "
        f"(id={jurisdiction_id!r}, name={jurisdiction_name!r})."
    )


def _join_str_list(value: object) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        stripped = value.strip()
        if not stripped or stripped == "[]":
            return None
        if stripped.startswith("[") and stripped.endswith("]"):
            try:
                parsed = ast.literal_eval(stripped)
                if isinstance(parsed, (list, tuple)):
                    items = [str(x).strip() for x in parsed if str(x).strip()]
                    return "|".join(items) if items else None
            except (SyntaxError, ValueError):
                pass
        return stripped
    if isinstance(value, Sequence):
        items = [str(x).strip() for x in value if x is not None and str(x).strip()]
        return "|".join(items) if items else None
    return str(value).strip() or None


def _infer_bill_year(*candidates: object) -> int | None:
    for cand in candidates:
        if cand is None or (isinstance(cand, float) and pd.isna(cand)):
            continue
        match = _YEAR_RE.search(str(cand))
        if match:
            return int(match.group(1))
    return None


def _parse_opt_bool(value: object) -> bool:
    """Parse CSV/JSON boolean flags strictly (``NaN``, ``'false'``, ``'0'`` -> ``False``)."""
    if value is None:
        return False
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        if pd.isna(value):
            return False
        return bool(value)
    if pd.isna(value):
        return False
    return str(value).strip().lower() in {"true", "1", "yes", "t", "y"}


def _extract_sponsor_fields(
    sponsorships: Sequence[Mapping[str, Any]] | None,
) -> dict[str, Any]:
    if not sponsorships:
        return {
            "sponsor_name": None,
            "sponsor_party": None,
            "sponsor_entity_type": None,
            "sponsor_count": 0,
            "legislator_name": None,
        }
    ordered = sorted(
        sponsorships,
        key=lambda sp: (
            0 if _parse_opt_bool(sp.get("primary")) else 1,
            str(sp.get("classification") or "").lower() != "primary",
            str(sp.get("name") or ""),
        ),
    )
    primary = ordered[0]
    primary_person = primary.get("person") if isinstance(primary.get("person"), Mapping) else {}
    primary_name = str(primary.get("name") or primary_person.get("name") or "").strip() or None
    primary_party = str(primary_person.get("party") or "").strip() or None
    primary_entity = str(primary.get("entity_type") or "").strip() or None

    person_names: list[str] = []
    seen: set[str] = set()
    for sp in ordered:
        person = sp.get("person") if isinstance(sp.get("person"), Mapping) else {}
        etype = str(sp.get("entity_type") or "").strip().lower()
        name = str(person.get("name") or sp.get("name") or "").strip()
        if name and (etype == "person" or bool(person)) and name not in seen:
            seen.add(name)
            person_names.append(name)

    return {
        "sponsor_name": primary_name,
        "sponsor_party": primary_party,
        "sponsor_entity_type": primary_entity,
        "sponsor_count": len(ordered),
        "legislator_name": "|".join(person_names) if person_names else primary_name,
    }


def normalize_openstates_bills(bills: Sequence[Mapping[str, Any]]) -> pd.DataFrame:
    """Normalize raw OpenStates v3 ``/bills`` JSON items into an Arrow-typed DataFrame."""
    records: list[dict[str, Any]] = []
    for bill in bills:
        jur = bill.get("jurisdiction") if isinstance(bill.get("jurisdiction"), Mapping) else {}
        jur_id = str(jur.get("id") or "").strip() or None
        jur_name = str(jur.get("name") or "").strip() or None
        state_abbr = resolve_openstates_state_abbr(jur_id, jur_name)

        org = (
            bill.get("from_organization")
            if isinstance(bill.get("from_organization"), Mapping)
            else {}
        )
        chamber = str(org.get("classification") or org.get("name") or "").strip() or None

        session = str(bill.get("session") or "").strip() or None
        first_action = str(bill.get("first_action_date") or "").strip() or None
        latest_action = str(bill.get("latest_action_date") or "").strip() or None
        created_at = str(bill.get("created_at") or "").strip() or None

        sponsorships = bill.get("sponsorships")
        sponsor_info = _extract_sponsor_fields(
            sponsorships if isinstance(sponsorships, Sequence) else None
        )

        records.append(
            {
                "bill_id": str(bill.get("id") or "").strip() or None,
                "State_Abbr": state_abbr,
                "Year": _infer_bill_year(session, first_action, latest_action, created_at),
                "jurisdiction_id": jur_id,
                "jurisdiction_name": jur_name,
                "session": session,
                "chamber": chamber,
                "identifier": str(bill.get("identifier") or "").strip() or None,
                "title": str(bill.get("title") or "").strip() or None,
                "classification": _join_str_list(bill.get("classification")),
                "subject": _join_str_list(bill.get("subject")),
                "first_action_date": first_action,
                "latest_action_date": latest_action,
                "latest_action_description": str(
                    bill.get("latest_action_description") or ""
                ).strip()
                or None,
                "latest_passage_date": str(bill.get("latest_passage_date") or "").strip() or None,
                "created_at": created_at,
                "updated_at": str(bill.get("updated_at") or "").strip() or None,
                "openstates_url": str(bill.get("openstates_url") or "").strip() or None,
                **sponsor_info,
            }
        )

    df = apply_arrow_schema(pd.DataFrame(records), _OPENSTATES_BILLS_SCHEMA)
    if not df.empty:
        df["State_Abbr"] = normalize_state_abbr(df["State_Abbr"])
        df = df.drop_duplicates(subset=["bill_id"], keep="first")
        df = df.sort_values(
            ["State_Abbr", "session", "identifier", "bill_id"], kind="mergesort", na_position="last"
        ).reset_index(drop=True)
    return df


def fetch_openstates_bills_paginated(
    *,
    api_key: str,
    jurisdiction: str | None = None,
    session: str | None = None,
    q: str | None = None,
    subject: Sequence[str] | None = None,
    classification: str | None = None,
    updated_since: str | None = None,
    action_since: str | None = None,
    include: Sequence[str] = ("sponsorships",),
    per_page: int = DEFAULT_PER_PAGE,
    max_pages: int = DEFAULT_MAX_PAGES,
    delay_seconds: float = 0.0,
    api_url: str = OPENSTATES_BILLS_URL,
    client: httpx.Client | None = None,
    transport: httpx.BaseTransport | None = None,
    timeout: float = 60.0,
) -> list[dict[str, Any]]:
    """Paginate ``GET /bills`` on OpenStates v3 via ``pagination.max_page`` and ``X-API-KEY``."""
    if per_page < 1 or per_page > 20:
        raise ValueError(f"OpenStates v3 /bills per_page must be between 1 and 20, got {per_page}.")

    own_client = client is None
    active_client = (
        httpx.Client(
            headers={"User-Agent": DEFAULT_USER_AGENT},
            follow_redirects=True,
            timeout=timeout,
            transport=transport,
        )
        if own_client
        else client
    )
    assert active_client is not None

    req_headers = {"X-API-KEY": api_key}
    base_params: list[tuple[str, str]] = [("per_page", str(per_page))]
    if jurisdiction:
        base_params.append(("jurisdiction", str(jurisdiction)))
    if session:
        base_params.append(("session", str(session)))
    if q:
        base_params.append(("q", str(q)))
    if classification:
        base_params.append(("classification", str(classification)))
    if updated_since:
        base_params.append(("updated_since", str(updated_since)))
    if action_since:
        base_params.append(("action_since", str(action_since)))
    if subject:
        for subj in subject:
            base_params.append(("subject", str(subj)))
    for inc in include:
        base_params.append(("include", str(inc)))

    results: list[dict[str, Any]] = []
    page = 1
    try:
        while page <= max_pages:
            if page > 1 and delay_seconds > 0:
                time.sleep(delay_seconds)
            params = [*base_params, ("page", str(page))]
            resp: httpx.Response | None = None
            for attempt in range(4):
                resp = active_client.get(
                    api_url, params=params, headers=req_headers, timeout=timeout
                )
                if resp.status_code in _RETRYABLE_STATUS_CODES and attempt < 3:
                    time.sleep(1.5 * (2**attempt))
                    continue
                resp.raise_for_status()
                break
            assert resp is not None
            payload = resp.json()
            if not isinstance(payload, dict) or "results" not in payload:
                raise ValueError(f"Unexpected OpenStates v3 response on page {page}.")

            batch = payload.get("results") or []
            if not isinstance(batch, list):
                raise ValueError(f"Expected list in OpenStates results on page {page}.")
            results.extend(dict(item) for item in batch)

            pagination = payload.get("pagination") or {}
            reported_max = int(pagination.get("max_page", page) or page)
            if page >= reported_max or not batch:
                break
            page += 1
        else:
            logger.warning(
                f"OpenStates pagination reached max_pages={max_pages} ({len(results)} bills)."
            )
    finally:
        if own_client:
            active_client.close()
    return results


def parse_openstates_bulk_zip(zip_path: Path) -> pd.DataFrame:
    """Parse an OpenStates CC0 bulk session CSV ZIP into the normalized bills schema."""
    with zipfile.ZipFile(Path(zip_path)) as zf:
        names = [n for n in sorted(zf.namelist()) if not n.endswith("/")]
        bills_member = next((n for n in names if n.endswith("_bills.csv")), None)
        if bills_member is None:
            raise ValueError(f"No *_bills.csv member found in OpenStates bulk ZIP: {zip_path}")
        spon_member = next((n for n in names if n.endswith("_bill_sponsorships.csv")), None)
        act_member = next((n for n in names if n.endswith("_bill_actions.csv")), None)

        with zf.open(bills_member) as fh:
            bills_df = pd.read_csv(io.BytesIO(fh.read()), low_memory=False)
        spon_df = pd.DataFrame()
        if spon_member is not None:
            with zf.open(spon_member) as fh:
                spon_df = pd.read_csv(io.BytesIO(fh.read()), low_memory=False)
        act_df = pd.DataFrame()
        if act_member is not None:
            with zf.open(act_member) as fh:
                act_df = pd.read_csv(io.BytesIO(fh.read()), low_memory=False)

    # Pre-group sponsorships and latest actions by bill_id.
    spon_by_bill: dict[str, list[dict[str, Any]]] = {}
    if not spon_df.empty and "bill_id" in spon_df.columns:
        for row in spon_df.to_dict("records"):
            bid = str(row.get("bill_id") or "")
            if bid:
                spon_by_bill.setdefault(bid, []).append(
                    {
                        "name": row.get("name"),
                        "entity_type": row.get("entity_type"),
                        "primary": _parse_opt_bool(row.get("primary")),
                        "classification": row.get("classification"),
                    }
                )

    latest_act_by_bill: dict[str, tuple[str | None, str | None, str | None]] = {}
    if not act_df.empty and "bill_id" in act_df.columns and "date" in act_df.columns:
        act_sorted = act_df.sort_values(["bill_id", "date"], kind="mergesort")
        for bid, grp in act_sorted.groupby("bill_id", sort=False):
            first_date = clean_opt_str(grp["date"]).dropna()
            first_d = str(first_date.iloc[0]) if not first_date.empty else None
            last_row = grp.iloc[-1]
            last_d = None if pd.isna(last_row.get("date")) else str(last_row.get("date")).strip()
            last_desc = (
                None
                if pd.isna(last_row.get("description"))
                else str(last_row.get("description")).strip()
            )
            latest_act_by_bill[str(bid)] = (first_d, last_d, last_desc)

    records: list[dict[str, Any]] = []
    for row in bills_df.to_dict("records"):
        bid = str(row.get("id") or "").strip()
        jur_name = str(row.get("jurisdiction") or "").strip() or None
        state_abbr = resolve_openstates_state_abbr(None, jur_name)
        first_d, last_d, last_desc = latest_act_by_bill.get(bid, (None, None, None))
        session_str = str(row.get("session_identifier") or "").strip() or None
        sponsor_info = _extract_sponsor_fields(spon_by_bill.get(bid))
        records.append(
            {
                "bill_id": bid or None,
                "State_Abbr": state_abbr,
                "Year": _infer_bill_year(session_str, first_d, last_d),
                "jurisdiction_id": None,
                "jurisdiction_name": jur_name,
                "session": session_str,
                "chamber": str(row.get("organization_classification") or "").strip() or None,
                "identifier": str(row.get("identifier") or "").strip() or None,
                "title": str(row.get("title") or "").strip() or None,
                "classification": _join_str_list(row.get("classification")),
                "subject": _join_str_list(row.get("subject")),
                "first_action_date": first_d,
                "latest_action_date": last_d,
                "latest_action_description": last_desc,
                "latest_passage_date": None,
                "created_at": None,
                "updated_at": None,
                "openstates_url": None,
                **sponsor_info,
            }
        )

    df = apply_arrow_schema(pd.DataFrame(records), _OPENSTATES_BILLS_SCHEMA)
    if not df.empty:
        df["State_Abbr"] = normalize_state_abbr(df["State_Abbr"])
        df = df.drop_duplicates(subset=["bill_id"], keep="first")
        df = df.sort_values(
            ["State_Abbr", "session", "identifier", "bill_id"], kind="mergesort", na_position="last"
        ).reset_index(drop=True)
    return df


def run(
    data_dir: Path | None = None,
    *,
    jurisdiction: str | None = None,
    session: str | None = None,
    q: str | None = "election",
    subject: Sequence[str] | None = None,
    classification: str | None = None,
    updated_since: str | None = None,
    action_since: str | None = None,
    per_page: int = DEFAULT_PER_PAGE,
    max_pages: int = DEFAULT_MAX_PAGES,
    delay_seconds: float = 0.0,
    bulk_zip_path: Path | None = None,
    api_url: str = OPENSTATES_BILLS_URL,
    env_file: Path | None = None,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> dict[str, Path]:
    """Fetch OpenStates v3 bills (or ingest bulk ZIP / verify receipts offline)."""
    paths = paths_for(data_dir, tier=TIER, subdir=SUBDIR)
    out_path = paths.external_dir / OPENSTATES_BILLS_PARQUET

    if offline and bulk_zip_path is None:
        verify_parquet_receipt(out_path)
        return {"openstates_bills": out_path}

    assert_disk_headroom(paths.external_dir)

    if bulk_zip_path is not None:
        src_zip = Path(bulk_zip_path)
        df = parse_openstates_bulk_zip(src_zip)
        raw_sha: str | None = file_sha256(src_zip)
        source_urls = [str(src_zip)]
        meta: dict[str, Any] = {"source_mode": "bulk_zip", "row_count": len(df)}
    else:
        api_key = load_env_key(OPENSTATES_ENV_VAR, required=True, env_file=env_file)
        assert api_key is not None
        raw_bills = fetch_openstates_bills_paginated(
            api_key=api_key,
            jurisdiction=jurisdiction,
            session=session,
            q=q,
            subject=subject,
            classification=classification,
            updated_since=updated_since,
            action_since=action_since,
            per_page=per_page,
            max_pages=max_pages,
            delay_seconds=delay_seconds,
            api_url=api_url,
            transport=transport,
        )
        df = normalize_openstates_bills(raw_bills)
        raw_sha = None
        source_urls = [api_url]
        meta = {
            "source_mode": "api_v3",
            "jurisdiction": jurisdiction,
            "session": session,
            "q": q,
            "row_count": len(df),
        }

    pq_path, _ = write_parquet_with_receipt(
        df,
        out_path,
        source_urls=source_urls,
        entity_grain=ENTITY_GRAIN,
        tier=TIER,
        raw_sha256=raw_sha,
        extra_meta=meta,
    )
    logger.success(f"OpenStates bills written: {pq_path} ({len(df)} rows).")
    return {"openstates_bills": pq_path}


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Fetch and normalize OpenStates v3 bills.")
    parser.add_argument("--data-dir", type=Path, default=None, help="Root data directory.")
    parser.add_argument("--jurisdiction", type=str, default=None, help="State name or OCD ID.")
    parser.add_argument("--session", type=str, default=None, help="Legislative session ID.")
    parser.add_argument("--q", type=str, default="election", help="Full-text search query.")
    parser.add_argument("--per-page", type=int, default=DEFAULT_PER_PAGE, help="Items per page.")
    parser.add_argument("--max-pages", type=int, default=DEFAULT_MAX_PAGES, help="Max pages.")
    parser.add_argument("--bulk-zip", type=Path, default=None, help="Local OpenStates CC0 CSV ZIP.")
    parser.add_argument("--env-file", type=Path, default=None, help="Optional .env file path.")
    parser.add_argument(
        "--skip-downloads", action="store_true", help="Offline receipt verification."
    )
    args = parser.parse_args(argv)
    run(
        data_dir=args.data_dir,
        jurisdiction=args.jurisdiction,
        session=args.session,
        q=args.q,
        per_page=args.per_page,
        max_pages=args.max_pages,
        bulk_zip_path=args.bulk_zip,
        env_file=args.env_file,
        offline=args.skip_downloads,
    )


if __name__ == "__main__":
    main()
