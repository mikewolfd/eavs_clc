"""Zero-key OpenFEMA v2 pre-election disaster declarations fetch and bitemporal EAVS join.

Queries FEMA's public OData v2 ``DisasterDeclarationsSummaries`` endpoint without an API key,
paginates deterministically via ``$orderby=id asc``, ``$top``, and ``$skip``, and joins
pre-election disaster declarations onto ``eavs_geo_bridge`` rows.

Critical vintage & grain rules (verified empirically against live 2024 OpenFEMA + EAVS):
1. **Legacy CT county vintage (``county_fips_2020``):**
   OpenFEMA v2 continues to emit Connecticut's 8 legacy county FIPS codes (``09001–09015`` —
   e.g., ``DR-4820-CT`` in August 2024 covers ``09001`` Fairfield, ``09005`` Litchfield, and
   ``09009`` New Haven) rather than 2022 Planning Regions (``09110–09190``).
   ``join_openfema_to_eavs`` therefore joins strictly on ``geo_bridge.county_fips_2020``!
2. **Statewide / tribal non-county rows (``fipsCountyCode == "000"``):**
   Records with ``fipsCountyCode == "000"`` (statewide or tribal reservation designations such as
   ``DR-4847-MT`` Crow Indian Reservation) are tagged ``is_statewide_declaration = True`` with
   ``county_fips_2020 = <NA>`` so they never falsely stamp every county in a state as
   county-designated, while still surfacing via ``has_statewide_declaration``.
3. **Alaska & territory statewide rollups:**
   Alaska borough/census-area declarations (``fips_state_code == "02"``) and territory
   sub-unit declarations (``PR`` municipios ``72*``, ``VI`` islands ``78*``, ``AS/GU/MP``)
   roll up cleanly onto EAVS's statewide AK and ``territory_statewide`` rows with
   ``fema_substate_declared_units_count`` (plus ``fema_ak_declared_boroughs_count`` for AK).
4. **Strict pre-election cutoff:**
   ``join_openfema_to_eavs`` always enforces ``incident_begin_date <= election_day`` (even when
   ``days_before=None``) so post-election declarations are never flagged as ``has_pre_election_dr``.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
import re

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa

from census_context.config import (
    MANIFEST_PATH,
    OPENFEMA_PARQUET_PATH,
    STATE_ABBR_TO_FIPS,
    TERRITORY_STATEWIDE_ABBRS,
    apply_arrow_schema,
    clean_opt_str,
    load_manifest,
    write_parquet_atomic,
)
from eavs.download import build_http_client
from eavs.policy_survey import federal_general_election_day

DEFAULT_OPENFEMA_ENDPOINT: str = "https://www.fema.gov/api/open/v2/DisasterDeclarationsSummaries"
DEFAULT_PAGE_SIZE: int = 1000
DEFAULT_PRE_ELECTION_DAYS: int = 60

_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_ISO_DATETIME_PREFIX_RE = re.compile(r"^\d{4}-\d{2}-\d{2}[T ]")

_OPENFEMA_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("disaster_number", pa.int64()),
    ("fema_declaration_string", pa.string()),
    ("state_abbr", pa.string()),
    ("fips_state_code", pa.string()),
    ("fips_county_code", pa.string()),
    ("county_fips_2020", pa.string()),
    ("is_statewide_declaration", pa.bool_()),
    ("declaration_type", pa.string()),
    ("incident_type", pa.string()),
    ("incident_begin_date", pa.string()),
    ("incident_end_date", pa.string()),
    ("declaration_date", pa.string()),
    ("designated_area", pa.string()),
)


def _coerce_iso_date(val: date | datetime | str, *, field_name: str) -> date:
    """Strictly coerce a `date`, `datetime` (UTC-converted if tz-aware), or ISO string to `date`."""
    if isinstance(val, bool):
        raise ValueError(f"Invalid ISO date {val!r} for {field_name}.")
    if isinstance(val, datetime):
        if val.tzinfo is not None:
            return val.astimezone(timezone.utc).date()
        return val.date()
    if isinstance(val, date):
        return val
    if not isinstance(val, str):
        raise ValueError(f"Invalid ISO date {val!r} for {field_name}.")

    text = val.strip()
    if not text:
        raise ValueError(f"Empty ISO date string for {field_name}.")
    if _ISO_DATE_RE.match(text):
        try:
            return date.fromisoformat(text)
        except ValueError as exc:
            raise ValueError(f"Invalid ISO date {val!r} for {field_name}.") from exc
    if _ISO_DATETIME_PREFIX_RE.match(text):
        iso_dt = f"{text[:-1]}+00:00" if text.endswith(("Z", "z")) else text
        try:
            parsed = datetime.fromisoformat(iso_dt)
        except ValueError as exc:
            raise ValueError(f"Invalid ISO datetime {val!r} for {field_name}.") from exc
        if parsed.tzinfo is not None:
            return parsed.astimezone(timezone.utc).date()
        return parsed.date()
    raise ValueError(f"Invalid ISO date {val!r} for {field_name}.")


def _opt_iso_date_str(val: object) -> str | None:
    if val is None or pd.isna(val):
        return None
    if isinstance(val, str) and not val.strip():
        return None
    try:
        return _coerce_iso_date(val, field_name="date").isoformat()  # type: ignore[arg-type]
    except ValueError:
        return None


def _synthesize_declaration_string(rec: Mapping[str, object]) -> str | None:
    dstr = clean_opt_str(rec.get("fema_declaration_string")) or clean_opt_str(
        rec.get("femaDeclarationString")
    )
    if dstr is not None:
        return dstr
    raw_dnum = rec.get("disaster_number")
    if raw_dnum is None or pd.isna(raw_dnum):
        raw_dnum = rec.get("disasterNumber")
    if raw_dnum is None or pd.isna(raw_dnum):
        return None
    decl_type = clean_opt_str(rec.get("declaration_type")) or clean_opt_str(
        rec.get("declarationType")
    )
    prefix = decl_type.upper() if decl_type else "DR"
    st_abbr = clean_opt_str(rec.get("state_abbr")) or clean_opt_str(rec.get("state"))
    suffix = f"-{st_abbr.upper()}" if st_abbr else ""
    return f"{prefix}-{int(raw_dnum)}{suffix}"


def pre_election_window(
    year: int,
    *,
    days_before: int = DEFAULT_PRE_ELECTION_DAYS,
) -> tuple[date, date]:
    """Return inclusive `[election_day - days_before, election_day]` window for even `year`."""
    if isinstance(year, bool):
        raise ValueError(f"year must be an even integer, got bool {year!r}.")
    if isinstance(days_before, bool) or int(days_before) < 0:
        raise ValueError(f"days_before must be a non-negative integer, got {days_before!r}.")
    election_day = federal_general_election_day(int(year))
    return (election_day - timedelta(days=int(days_before)), election_day)


def _build_odata_filter(
    start_dt: date,
    end_dt: date,
    declaration_types: Sequence[str],
) -> str:
    clean_types = [str(t).strip().upper() for t in declaration_types if str(t).strip()]
    if not clean_types:
        raise ValueError("declaration_types must contain at least one FEMA declaration type.")
    if len(clean_types) == 1:
        type_clause = f"declarationType eq '{clean_types[0]}'"
    else:
        joined = " or ".join(f"declarationType eq '{t}'" for t in clean_types)
        type_clause = f"({joined})"
    next_day = end_dt + timedelta(days=1)
    return (
        f"{type_clause} "
        f"and incidentBeginDate ge '{start_dt.isoformat()}T00:00:00.000Z' "
        f"and incidentBeginDate lt '{next_day.isoformat()}T00:00:00.000Z'"
    )


def _normalize_openfema_records(records: Sequence[dict[str, object]]) -> pd.DataFrame:
    if not records:
        return apply_arrow_schema(pd.DataFrame(), _OPENFEMA_SCHEMA)

    rows: list[dict[str, object]] = []
    seen_ids: set[str] = set()
    for rec in records:
        rec_id = clean_opt_str(rec.get("id"))
        if rec_id is not None:
            if rec_id in seen_ids:
                continue
            seen_ids.add(rec_id)

        raw_dnum = rec.get("disasterNumber")
        if raw_dnum is None or pd.isna(raw_dnum):
            raise ValueError(f"OpenFEMA record missing disasterNumber: {rec!r}")
        disaster_num = int(raw_dnum)

        state_abbr = clean_opt_str(rec.get("state"))
        state_abbr = state_abbr.upper() if state_abbr else None

        raw_st = clean_opt_str(rec.get("fipsStateCode"))
        fips_state = raw_st.zfill(2) if raw_st and raw_st.isdigit() else None
        if fips_state is None and state_abbr:
            fips_state = STATE_ABBR_TO_FIPS.get(state_abbr)

        raw_cnty = clean_opt_str(rec.get("fipsCountyCode"))
        fips_county = raw_cnty.zfill(3) if raw_cnty and raw_cnty.isdigit() else "000"

        is_statewide = fips_county == "000" or fips_state is None
        county_fips_2020 = None if is_statewide else f"{fips_state}{fips_county}"

        decl_type = clean_opt_str(rec.get("declarationType"))
        decl_type = decl_type.upper() if decl_type else None
        decl_str = _synthesize_declaration_string(rec)

        rows.append(
            {
                "disaster_number": disaster_num,
                "fema_declaration_string": decl_str,
                "state_abbr": state_abbr,
                "fips_state_code": fips_state,
                "fips_county_code": fips_county,
                "county_fips_2020": county_fips_2020,
                "is_statewide_declaration": is_statewide,
                "declaration_type": decl_type,
                "incident_type": clean_opt_str(rec.get("incidentType")),
                "incident_begin_date": _opt_iso_date_str(rec.get("incidentBeginDate")),
                "incident_end_date": _opt_iso_date_str(rec.get("incidentEndDate")),
                "declaration_date": _opt_iso_date_str(rec.get("declarationDate")),
                "designated_area": clean_opt_str(rec.get("designatedArea")),
            }
        )

    df = apply_arrow_schema(pd.DataFrame(rows), _OPENFEMA_SCHEMA)
    df = df.sort_values(
        ["incident_begin_date", "disaster_number", "fips_state_code", "fips_county_code"],
        kind="mergesort",
        na_position="last",
    ).reset_index(drop=True)
    return df


def fetch_openfema_disasters(
    *,
    start_date: date | datetime | str,
    end_date: date | datetime | str,
    declaration_types: Sequence[str] = ("DR",),
    endpoint: str | None = None,
    page_size: int = DEFAULT_PAGE_SIZE,
    max_pages: int = 500,
    manifest_path: Path = MANIFEST_PATH,
    transport: httpx.BaseTransport | None = None,
) -> pd.DataFrame:
    """Fetch paginated zero-key OpenFEMA v2 DisasterDeclarationsSummaries rows."""
    start_dt = _coerce_iso_date(start_date, field_name="start_date")
    end_dt = _coerce_iso_date(end_date, field_name="end_date")
    if start_dt > end_dt:
        raise ValueError(f"start_date ({start_dt}) cannot exceed end_date ({end_dt}).")
    if isinstance(page_size, bool) or int(page_size) <= 0:
        raise ValueError(f"page_size must be a positive integer, got {page_size!r}.")
    if isinstance(max_pages, bool) or int(max_pages) <= 0:
        raise ValueError(f"max_pages must be a positive integer, got {max_pages!r}.")
    page_sz = int(page_size)
    max_pg = int(max_pages)

    url = endpoint
    if url is None:
        manifest = load_manifest(manifest_path)
        entry = manifest.get("openfema_v2", {})
        url = str(entry.get("endpoint") or DEFAULT_OPENFEMA_ENDPOINT)

    odata_filter = _build_odata_filter(start_dt, end_dt, declaration_types)
    all_records: list[dict[str, object]] = []
    skip = 0

    with build_http_client(transport=transport) as client:
        for _ in range(max_pg):
            params = {
                "$filter": odata_filter,
                "$orderby": "id asc",
                "$top": str(page_sz),
                "$skip": str(skip),
            }
            resp = client.get(url, params=params)
            resp.raise_for_status()
            payload = resp.json()
            if not isinstance(payload, dict) or "DisasterDeclarationsSummaries" not in payload:
                raise ValueError(
                    f"Unexpected OpenFEMA v2 response structure from {url}: "
                    f"keys={list(payload.keys()) if isinstance(payload, dict) else type(payload)}"
                )
            batch = payload["DisasterDeclarationsSummaries"]
            if not isinstance(batch, list):
                raise ValueError("OpenFEMA DisasterDeclarationsSummaries field is not a list.")
            all_records.extend(batch)
            if len(batch) < page_sz:
                break
            skip += page_sz
        else:
            raise RuntimeError(
                f"OpenFEMA pagination exceeded max_pages={max_pg} (fetched {len(all_records)})."
            )

    logger.info(
        f"Fetched {len(all_records):,} OpenFEMA declaration row(s) "
        f"for {start_dt.isoformat()}..{end_dt.isoformat()}."
    )
    return _normalize_openfema_records(all_records)


def fetch_pre_election_disasters(
    year: int = 2024,
    *,
    days_before: int = DEFAULT_PRE_ELECTION_DAYS,
    declaration_types: Sequence[str] = ("DR",),
    out_path: Path | None = None,
    manifest_path: Path = MANIFEST_PATH,
    transport: httpx.BaseTransport | None = None,
) -> pd.DataFrame:
    """Fetch OpenFEMA v2 declarations in `[election_day - days_before, election_day]`."""
    start_dt, end_dt = pre_election_window(year, days_before=days_before)
    df = fetch_openfema_disasters(
        start_date=start_dt,
        end_date=end_dt,
        declaration_types=declaration_types,
        manifest_path=manifest_path,
        transport=transport,
    )
    if out_path is not None:
        target = write_parquet_atomic(df, Path(out_path))
        logger.success(f"Saved {len(df):,} OpenFEMA rows to {target}.")
    return df


def _summarize_declarations(
    records: Sequence[Mapping[str, object]],
    election_day: date,
) -> tuple[bool, int, str | None, str | None, str | None, str | None, int | None]:
    if not records:
        return (False, 0, None, None, None, None, None)

    dnums: set[int] = set()
    dstrs: set[str] = set()
    itypes: set[str] = set()
    begins: list[date] = []
    ends: list[date] = []

    for rec in records:
        dnum = rec.get("disaster_number")
        if dnum is not None and not pd.isna(dnum):
            dnums.add(int(dnum))
        dstr = _synthesize_declaration_string(rec)
        if dstr:
            dstrs.add(dstr)
        itype = clean_opt_str(rec.get("incident_type"))
        if itype:
            itypes.add(itype)
        b_str = _opt_iso_date_str(rec.get("incident_begin_date"))
        if b_str:
            begins.append(date.fromisoformat(b_str))
        e_str = _opt_iso_date_str(rec.get("incident_end_date"))
        if e_str:
            ends.append(date.fromisoformat(e_str))

    dr_count = len(dnums) if dnums else len(dstrs)
    disaster_numbers = "; ".join(sorted(dstrs)) if dstrs else None
    incident_types = "; ".join(sorted(itypes)) if itypes else None
    earliest_begin = min(begins).isoformat() if begins else None
    latest_end = max(ends).isoformat() if ends else None
    days_min = min((election_day - dt).days for dt in begins) if begins else None
    return (True, dr_count, disaster_numbers, incident_types, earliest_begin, latest_end, days_min)


def join_openfema_to_eavs(
    fema_df: pd.DataFrame,
    geo_bridge_df: pd.DataFrame,
    *,
    year: int = 2024,
    days_before: int | None = None,
    declaration_types: Sequence[str] | None = ("DR",),
) -> pd.DataFrame:
    """Join OpenFEMA v2 pre-election declarations onto `geo_bridge_df` via `county_fips_2020`.

    - Matches CT legacy county declarations (`09001`, `09005`, `09009`) onto CT town rows via
      `geo_bridge.county_fips_2020` (NOT `county_fips_2022`).
    - Rolls up sub-state declarations for statewide EAVS rows (`AK` boroughs and
      `territory_statewide` territories `PR`, `VI`, `AS`, `GU`, `MP`) onto their statewide
      rows, emitting `fema_substate_declared_units_count` and `fema_ak_declared_boroughs_count`.
    - Always enforces `incident_begin_date <= election_day` (and `>= election_day - days_before`
      when `days_before` is provided) so post-election declarations are never flagged as
      pre-election disasters.
    """
    if isinstance(year, bool):
        raise ValueError(f"year must be an even integer, got bool {year!r}.")
    if days_before is not None and (isinstance(days_before, bool) or int(days_before) < 0):
        raise ValueError(f"days_before must be a non-negative integer, got {days_before!r}.")
    if "county_fips_2020" not in geo_bridge_df.columns:
        raise ValueError("geo_bridge_df must include 'county_fips_2020' for OpenFEMA joins.")

    election_day = federal_general_election_day(int(year))
    win_start = election_day - timedelta(days=int(days_before)) if days_before is not None else None

    bridge = geo_bridge_df.copy()
    if "Year" in bridge.columns:
        yr_num = pd.to_numeric(bridge["Year"], errors="coerce")
        bridge = bridge[yr_num == int(year)].copy()

    fema = fema_df.copy()
    if not fema.empty:
        if declaration_types is not None and "declaration_type" in fema.columns:
            allowed = {str(t).strip().upper() for t in declaration_types}
            fema = fema[
                fema["declaration_type"].astype("string").str.strip().str.upper().isin(allowed)
            ].copy()

        if "incident_begin_date" in fema.columns:
            begin_dates = [
                date.fromisoformat(s) if (s := _opt_iso_date_str(v)) else None
                for v in fema["incident_begin_date"].tolist()
            ]
            in_win = [
                dt is not None and dt <= election_day and (win_start is None or dt >= win_start)
                for dt in begin_dates
            ]
            fema = fema.loc[in_win].copy()

    by_county: dict[str, list[dict[str, object]]] = {}
    by_state_substate: dict[str, list[dict[str, object]]] = {}
    substate_fips_by_st: dict[str, set[str]] = {}
    statewide_by_st: dict[str, set[str]] = {}

    for rec in fema.to_dict(orient="records"):
        c2020 = clean_opt_str(rec.get("county_fips_2020"))
        st_fips = clean_opt_str(rec.get("fips_state_code"))
        st_abbr = clean_opt_str(rec.get("state_abbr"))
        if st_abbr:
            st_abbr = st_abbr.upper()
        if st_fips is None and c2020 and len(c2020) >= 2:
            st_fips = c2020[:2]
        elif st_fips is None and st_abbr:
            st_fips = STATE_ABBR_TO_FIPS.get(st_abbr)

        raw_sw = rec.get("is_statewide_declaration")
        is_sw = (raw_sw is not None and not pd.isna(raw_sw) and bool(raw_sw)) or c2020 is None
        if is_sw:
            dstr = _synthesize_declaration_string(rec)
            if st_fips and dstr:
                statewide_by_st.setdefault(st_fips, set()).add(dstr)
            continue

        by_county.setdefault(c2020, []).append(rec)
        if st_fips:
            by_state_substate.setdefault(st_fips, []).append(rec)
            substate_fips_by_st.setdefault(st_fips, set()).add(c2020)

    n_rows = len(bridge)
    out_has_dr: list[bool] = [False] * n_rows
    out_dr_count: list[int] = [0] * n_rows
    out_dnums: list[str | None] = [None] * n_rows
    out_itypes: list[str | None] = [None] * n_rows
    out_earliest: list[str | None] = [None] * n_rows
    out_latest: list[str | None] = [None] * n_rows
    out_days_min: list[int | None] = [None] * n_rows
    out_substate_cnt: list[int] = [0] * n_rows
    out_ak_cnt: list[int] = [0] * n_rows
    out_sw_flag: list[bool] = [False] * n_rows
    out_sw_dnums: list[str | None] = [None] * n_rows

    states_col = (
        bridge["State_Abbr"].astype("string").str.strip().str.upper().tolist()
        if "State_Abbr" in bridge.columns
        else [None] * n_rows
    )
    c2020_col = bridge["county_fips_2020"].tolist()
    geo_res_col = (
        bridge["geo_resolution"].tolist() if "geo_resolution" in bridge.columns else [None] * n_rows
    )

    statewide_summary_cache: dict[
        str, tuple[bool, int, str | None, str | None, str | None, str | None, int | None]
    ] = {}

    for i, (st_abbr, c2020_val, gres_val) in enumerate(
        zip(states_col, c2020_col, geo_res_col, strict=True)
    ):
        st_up = clean_opt_str(st_abbr)
        c2020 = clean_opt_str(c2020_val)
        geo_res = clean_opt_str(gres_val)
        st_fips = STATE_ABBR_TO_FIPS.get(st_up) if st_up else (c2020[:2] if c2020 else None)

        if st_fips and st_fips in statewide_by_st:
            out_sw_flag[i] = True
            out_sw_dnums[i] = "; ".join(sorted(statewide_by_st[st_fips]))

        is_ak = st_up == "AK" or st_fips == "02"
        is_territory_statewide = geo_res == "territory_statewide" or (
            st_up in TERRITORY_STATEWIDE_ABBRS and c2020 is None
        )

        if is_ak or is_territory_statewide:
            if not st_fips:
                continue
            if st_fips not in statewide_summary_cache:
                statewide_summary_cache[st_fips] = _summarize_declarations(
                    by_state_substate.get(st_fips, ()), election_day
                )
            summary = statewide_summary_cache[st_fips]
            sub_cnt = len(substate_fips_by_st.get(st_fips, ()))
            out_substate_cnt[i] = sub_cnt
            if is_ak:
                out_ak_cnt[i] = sub_cnt
        elif c2020 and c2020 in by_county:
            summary = _summarize_declarations(by_county[c2020], election_day)
        else:
            continue

        (
            out_has_dr[i],
            out_dr_count[i],
            out_dnums[i],
            out_itypes[i],
            out_earliest[i],
            out_latest[i],
            out_days_min[i],
        ) = summary

    out = bridge.copy()
    out["has_pre_election_dr"] = pd.Series(
        out_has_dr, index=out.index, dtype=pd.ArrowDtype(pa.bool_())
    )
    out["dr_count"] = pd.Series(out_dr_count, index=out.index, dtype=pd.ArrowDtype(pa.int64()))
    out["disaster_numbers"] = pd.Series(
        out_dnums, index=out.index, dtype=pd.ArrowDtype(pa.string())
    )
    out["incident_types"] = pd.Series(out_itypes, index=out.index, dtype=pd.ArrowDtype(pa.string()))
    out["earliest_incident_begin"] = pd.Series(
        out_earliest, index=out.index, dtype=pd.ArrowDtype(pa.string())
    )
    out["latest_incident_end"] = pd.Series(
        out_latest, index=out.index, dtype=pd.ArrowDtype(pa.string())
    )
    out["days_before_election_min"] = pd.Series(
        out_days_min, index=out.index, dtype=pd.ArrowDtype(pa.int64())
    )
    out["fema_substate_declared_units_count"] = pd.Series(
        out_substate_cnt, index=out.index, dtype=pd.ArrowDtype(pa.int64())
    )
    out["fema_ak_declared_boroughs_count"] = pd.Series(
        out_ak_cnt, index=out.index, dtype=pd.ArrowDtype(pa.int64())
    )
    out["has_statewide_declaration"] = pd.Series(
        out_sw_flag, index=out.index, dtype=pd.ArrowDtype(pa.bool_())
    )
    out["statewide_disaster_numbers"] = pd.Series(
        out_sw_dnums, index=out.index, dtype=pd.ArrowDtype(pa.string())
    )
    return out


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Fetch zero-key OpenFEMA v2 pre-election disaster declarations."
    )
    parser.add_argument(
        "--year",
        type=int,
        default=2024,
        help="Federal general election year (even integer, default: 2024).",
    )
    parser.add_argument(
        "--days-before",
        type=int,
        default=DEFAULT_PRE_ELECTION_DAYS,
        help=f"Pre-election window length in days (default: {DEFAULT_PRE_ELECTION_DAYS}).",
    )
    parser.add_argument(
        "--declaration-types",
        nargs="+",
        default=["DR"],
        help="FEMA declarationType values to fetch (default: DR).",
    )
    parser.add_argument(
        "--out",
        type=Path,
        default=OPENFEMA_PARQUET_PATH,
        help="Output OpenFEMA Parquet path.",
    )
    args = parser.parse_args(argv)
    fetch_pre_election_disasters(
        year=args.year,
        days_before=args.days_before,
        declaration_types=args.declaration_types,
        out_path=args.out,
    )


if __name__ == "__main__":
    main()
