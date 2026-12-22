"""Zero-key OpenFEMA v2 pre-election disaster declarations fetch and bitemporal EAVS join.

Queries FEMA's public OData v2 ``DisasterDeclarationsSummaries`` endpoint without an API key,
paginates deterministically via ``$orderby=id asc``, ``$top``, and ``$skip``, optionally captures
reproducible raw JSON snapshots with query-window and SHA-256 metadata, and joins pre-election
disaster declarations onto ``eavs_geo_bridge`` rows.

Critical vintage & grain rules (verified empirically against live 2024 OpenFEMA + EAVS):
1. **Legacy CT county vintage (``county_fips_2020``):**
   OpenFEMA v2 continues to emit Connecticut's 8 legacy county FIPS codes (``09001–09015`` —
   e.g., ``DR-4820-CT`` in August 2024 covers ``09001`` Fairfield, ``09005`` Litchfield, and
   ``09009`` New Haven) rather than 2022 Planning Regions (``09110–09190``).
   ``join_openfema_to_eavs`` therefore joins strictly on ``geo_bridge.county_fips_2020``!
2. **Genuine `"Statewide"` vs. tribal/non-county ``000`` declarations:**
   OpenFEMA uses ``fipsCountyCode == "000"`` for BOTH genuine statewide declarations
   (``designatedArea == "Statewide"``) AND sovereign tribal / non-county declarations (e.g.,
   ``DR-4847-MT`` ``Crow Indian Reservation``, ``DR-4840-AZ`` ``Havasupai Indian Reservation``,
   ``DR-4827-NC`` ``Eastern Band of Cherokee Indians``, ``DR-4818-NY`` ``St. Regis Mohawk Indian
   Reservation``, ``DR-4829-SC`` ``Catawba Indian Nation``). Both set ``county_fips_2020 = <NA>``
   in the normalized declarations table, while ``join_openfema_to_eavs`` handles them distinctly:
   genuine ``"Statewide"`` declarations (``is_statewide_declaration``) populate BOTH
   ``has_statewide_declaration`` / ``statewide_disaster_numbers`` AND every jurisdiction's
   pre-election summary (``has_pre_election_dr``, ``dr_count``, ``disaster_numbers``,
   ``incident_types``, ``earliest_incident_begin``, ``latest_incident_end``,
   ``days_before_election_min``, deduplicated by ``disaster_number`` alongside county rows),
   whereas tribal/non-county declarations (``is_tribal_noncounty_declaration``) never set
   county-level ``has_pre_election_dr`` and are surfaced explicitly at state scope via
   ``state_has_tribal_noncounty_declaration``, ``state_tribal_noncounty_disaster_numbers``, and
   ``state_tribal_noncounty_areas``.
3. **Alaska & territory statewide rollups:**
   Alaska borough/census-area declarations (``fips_state_code == "02"``) and territory
   sub-unit declarations (``PR`` municipios ``72*``, ``VI`` islands ``78*``, ``AS/GU/MP``)
   roll up cleanly onto EAVS's statewide AK and ``territory_statewide`` rows with
   ``fema_substate_declared_units_count``.
4. **Strict pre-election cutoff:**
   ``join_openfema_to_eavs`` always enforces ``incident_begin_date <= election_day`` (even when
   ``days_before=None``) so post-election declarations are never flagged as ``has_pre_election_dr``.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from datetime import UTC, date, datetime, timedelta
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import tempfile

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from census_context.config import (
    CENSUS_CONTEXT_RAW_DIR,
    MANIFEST_PATH,
    OPENFEMA_PARQUET_PATH,
    load_manifest,
)
from eavs.download import build_http_client
from eavs.fips import STATE_ABBR_TO_FIPS, TERRITORY_ABBRS
from eavs.geo_bridge import align_eavs_geo_bridge
from eavs.io import (
    apply_arrow_schema,
    apply_default_file_mode,
    clean_opt_str_scalar,
    federal_general_election_day,
    file_sha256,
    write_parquet_atomic,
    write_text_atomic,
)

DEFAULT_OPENFEMA_ENDPOINT: str = "https://www.fema.gov/api/open/v2/DisasterDeclarationsSummaries"
DEFAULT_OPENFEMA_BULK_PARQUET_URL: str = (
    "https://www.fema.gov/api/open/v2/DisasterDeclarationsSummaries.parquet"
)
DEFAULT_OPENFEMA_BULK_YEARS: tuple[int, ...] = tuple(range(2004, 2028, 2))
DEFAULT_PAGE_SIZE: int = 1000
DEFAULT_PRE_ELECTION_DAYS: int = 95
_PARQUET_MAGIC: bytes = b"PAR1"

_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_ISO_DATETIME_PREFIX_RE = re.compile(r"^\d{4}-\d{2}-\d{2}[T ]")

_OPENFEMA_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("disaster_number", pa.int64()),
    ("election_year", pa.int64()),
    ("fema_declaration_string", pa.string()),
    ("state_abbr", pa.string()),
    ("fips_state_code", pa.string()),
    ("fips_county_code", pa.string()),
    ("county_fips_2020", pa.string()),
    ("is_statewide_declaration", pa.bool_()),
    ("is_tribal_noncounty_declaration", pa.bool_()),
    ("declaration_type", pa.string()),
    ("incident_type", pa.string()),
    ("incident_begin_date", pa.string()),
    ("incident_end_date", pa.string()),
    ("declaration_date", pa.string()),
    ("designated_area", pa.string()),
)

_OPENFEMA_BULK_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    *_OPENFEMA_SCHEMA,
    ("days_before_election", pa.int64()),
)

_OPENFEMA_BULK_PROJECTED_COLS: tuple[str, ...] = (
    "id",
    "disasterNumber",
    "femaDeclarationString",
    "state",
    "fipsStateCode",
    "fipsCountyCode",
    "declarationType",
    "incidentType",
    "incidentBeginDate",
    "incidentEndDate",
    "declarationDate",
    "designatedArea",
)


def default_openfema_bulk_raw_path(*, raw_dir: Path = CENSUS_CONTEXT_RAW_DIR) -> Path:
    """Return canonical raw bulk Parquet path for OpenFEMA v2 DisasterDeclarationsSummaries."""
    return Path(raw_dir) / "openfema" / "DisasterDeclarationsSummaries.parquet"


def default_openfema_raw_path(
    year: int,
    days_before: int,
    *,
    raw_dir: Path = CENSUS_CONTEXT_RAW_DIR,
) -> Path:
    """Return canonical raw JSON capture path for OpenFEMA pre-election query."""
    return Path(raw_dir) / "openfema" / f"openfema_{int(year)}_d{int(days_before)}.json"


def _coerce_iso_date(val: date | datetime | str, *, field_name: str) -> date:
    """Strictly coerce a `date`, `datetime` (UTC-converted if tz-aware), or ISO string to `date`."""
    if isinstance(val, bool):
        raise ValueError(f"Invalid ISO date {val!r} for {field_name}.")
    if isinstance(val, datetime):
        if val.tzinfo is not None:
            return val.astimezone(UTC).date()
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
            return parsed.astimezone(UTC).date()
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
    dstr = clean_opt_str_scalar(rec.get("fema_declaration_string")) or clean_opt_str_scalar(
        rec.get("femaDeclarationString")
    )
    if dstr is not None:
        return dstr
    raw_dnum = rec.get("disaster_number")
    if raw_dnum is None or pd.isna(raw_dnum):
        raw_dnum = rec.get("disasterNumber")
    if raw_dnum is None or pd.isna(raw_dnum):
        return None
    decl_type = clean_opt_str_scalar(rec.get("declaration_type")) or clean_opt_str_scalar(
        rec.get("declarationType")
    )
    prefix = decl_type.upper() if decl_type else "DR"
    st_abbr = clean_opt_str_scalar(rec.get("state_abbr")) or clean_opt_str_scalar(rec.get("state"))
    suffix = f"-{st_abbr.upper()}" if st_abbr else ""
    return f"{prefix}-{int(raw_dnum)}{suffix}"


def _records_digest(records: Sequence[Mapping[str, object]]) -> str:
    canonical = json.dumps(records, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return sha256(canonical).hexdigest()


def _write_raw_openfema_cache(
    cache_path: Path,
    records: Sequence[dict[str, object]],
    *,
    endpoint: str,
    odata_filter: str,
    start_dt: date,
    end_dt: date,
    declaration_types: Sequence[str],
) -> Path:
    """Persist raw OpenFEMA API payload with query window and SHA-256 metadata atomically."""
    clean_types = sorted({str(t).strip().upper() for t in declaration_types if str(t).strip()})
    doc = {
        "metadata": {
            "source": "openfema_v2",
            "endpoint": endpoint,
            "filter": odata_filter,
            "start_date": start_dt.isoformat(),
            "end_date": end_dt.isoformat(),
            "declaration_types": clean_types,
            "captured_at_utc": datetime.now(UTC).isoformat(),
            "record_count": len(records),
            "records_sha256": _records_digest(records),
        },
        "records": list(records),
    }
    encoded = json.dumps(doc, indent=2, sort_keys=True) + "\n"
    target = write_text_atomic(encoded, Path(cache_path), encoding="utf-8")

    logger.info(
        f"Persisted raw OpenFEMA JSON capture ({len(records):,} records, "
        f"sha256={file_sha256(target)[:12]}...): {target}"
    )
    return target


def _load_raw_openfema_cache(
    cache_path: Path,
    *,
    start_dt: date,
    end_dt: date,
    declaration_types: Sequence[str],
) -> list[dict[str, object]]:
    """Load and validate a cached raw OpenFEMA JSON capture fail-closed."""
    target = Path(cache_path)
    doc = json.loads(target.read_text(encoding="utf-8"))
    if not isinstance(doc, dict) or not isinstance(doc.get("records"), list):
        raise ValueError(f"Malformed OpenFEMA raw JSON cache in {target}: expected records list.")
    meta = doc.get("metadata")
    if not isinstance(meta, dict):
        raise ValueError(f"Malformed OpenFEMA raw JSON cache in {target}: missing metadata object.")

    records: list[dict[str, object]] = doc["records"]
    expected_sha = str(meta.get("records_sha256") or "").strip().lower()
    if not expected_sha:
        raise ValueError(f"OpenFEMA raw JSON cache {target} missing metadata.records_sha256.")
    actual_sha = _records_digest(records)
    if actual_sha != expected_sha:
        raise ValueError(
            f"OpenFEMA raw JSON cache {target} checksum mismatch: "
            f"expected {expected_sha}, got {actual_sha}."
        )

    req_types = sorted({str(t).strip().upper() for t in declaration_types if str(t).strip()})
    cached_types = sorted(
        {str(t).strip().upper() for t in (meta.get("declaration_types") or []) if str(t).strip()}
    )
    if (
        meta.get("start_date") != start_dt.isoformat()
        or meta.get("end_date") != end_dt.isoformat()
        or cached_types != req_types
    ):
        raise ValueError(
            f"OpenFEMA raw JSON cache {target} query window mismatch: "
            f"cached=({meta.get('start_date')}..{meta.get('end_date')}, {cached_types}), "
            f"requested=({start_dt.isoformat()}..{end_dt.isoformat()}, {req_types}); "
            "pass refresh=True to re-fetch."
        )

    logger.info(
        f"Reusing cached OpenFEMA raw JSON ({len(records):,} records, "
        f"sha256={file_sha256(target)[:12]}...): {target}"
    )
    return records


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


def _normalize_openfema_records(
    records: Sequence[dict[str, object]],
    *,
    election_year: int | None = None,
) -> pd.DataFrame:
    if not records:
        return apply_arrow_schema(pd.DataFrame(), _OPENFEMA_SCHEMA)

    rows: list[dict[str, object]] = []
    seen_ids: set[str] = set()
    for rec in records:
        rec_id = clean_opt_str_scalar(rec.get("id"))
        if rec_id is not None:
            if rec_id in seen_ids:
                continue
            seen_ids.add(rec_id)

        raw_dnum = rec.get("disasterNumber")
        if raw_dnum is None or pd.isna(raw_dnum):
            raise ValueError(f"OpenFEMA record missing disasterNumber: {rec!r}")
        disaster_num = int(raw_dnum)

        state_abbr = clean_opt_str_scalar(rec.get("state"))
        state_abbr = state_abbr.upper() if state_abbr else None

        raw_st = clean_opt_str_scalar(rec.get("fipsStateCode"))
        fips_state = raw_st.zfill(2) if raw_st and raw_st.isdigit() else None
        if fips_state is None and state_abbr:
            fips_state = STATE_ABBR_TO_FIPS.get(state_abbr)

        raw_cnty = clean_opt_str_scalar(rec.get("fipsCountyCode"))
        fips_county = raw_cnty.zfill(3) if raw_cnty and raw_cnty.isdigit() else "000"

        designated_area = clean_opt_str_scalar(rec.get("designatedArea"))
        is_zero_county = fips_county == "000"
        is_statewide = is_zero_county and (
            designated_area is not None and designated_area.strip().lower() == "statewide"
        )
        is_tribal_noncounty = is_zero_county and not is_statewide
        county_fips_2020 = (
            None if (is_zero_county or fips_state is None) else f"{fips_state}{fips_county}"
        )

        decl_type = clean_opt_str_scalar(rec.get("declarationType"))
        decl_type = decl_type.upper() if decl_type else None
        decl_str = _synthesize_declaration_string(rec)

        incident_begin = _opt_iso_date_str(rec.get("incidentBeginDate"))
        declaration_dt = _opt_iso_date_str(rec.get("declarationDate"))
        row_election_year: int | None
        if election_year is not None:
            row_election_year = int(election_year)
        elif incident_begin is not None and incident_begin[:4].isdigit():
            row_election_year = int(incident_begin[:4])
        elif declaration_dt is not None and declaration_dt[:4].isdigit():
            row_election_year = int(declaration_dt[:4])
        else:
            row_election_year = None

        rows.append(
            {
                "disaster_number": disaster_num,
                "election_year": row_election_year,
                "fema_declaration_string": decl_str,
                "state_abbr": state_abbr,
                "fips_state_code": fips_state,
                "fips_county_code": fips_county,
                "county_fips_2020": county_fips_2020,
                "is_statewide_declaration": is_statewide,
                "is_tribal_noncounty_declaration": is_tribal_noncounty,
                "declaration_type": decl_type,
                "incident_type": clean_opt_str_scalar(rec.get("incidentType")),
                "incident_begin_date": incident_begin,
                "incident_end_date": _opt_iso_date_str(rec.get("incidentEndDate")),
                "declaration_date": declaration_dt,
                "designated_area": designated_area,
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
    election_year: int | None = None,
    endpoint: str | None = None,
    page_size: int = DEFAULT_PAGE_SIZE,
    max_pages: int = 500,
    manifest_path: Path = MANIFEST_PATH,
    raw_cache_path: Path | None = None,
    refresh: bool = False,
    offline: bool = False,
    transport: httpx.BaseTransport | None = None,
) -> pd.DataFrame:
    """Fetch paginated zero-key OpenFEMA v2 DisasterDeclarationsSummaries rows.

    When ``offline=True`` (``--skip-downloads``), requires an existing valid JSON capture at
    ``raw_cache_path``, validates its stored query window and SHA-256 digest fail-closed, and
    returns normalized records with zero HTTP requests (conflicting ``refresh=True`` raises
    ``ValueError``).

    When ``raw_cache_path`` is provided with ``offline=False``:
    - If ``raw_cache_path`` already exists and ``refresh=False``, validates its stored query
      window and SHA-256 digest and reuses the cached raw API payload with zero HTTP requests.
    - Otherwise fetches from OpenFEMA and persists the raw API payload + query-window/SHA-256
      metadata atomically to ``raw_cache_path``.
    """
    if offline and refresh:
        raise ValueError(
            "Conflicting flags: --skip-downloads (offline=True) cannot be combined with --refresh."
        )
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

    odata_filter = _build_odata_filter(start_dt, end_dt, declaration_types)
    if offline:
        if raw_cache_path is None:
            raise FileNotFoundError(
                "Offline mode (--skip-downloads) requires an existing OpenFEMA raw_cache_path."
            )
        cache_target = Path(raw_cache_path)
        if not cache_target.is_file():
            raise FileNotFoundError(
                f"Offline mode (--skip-downloads): missing cached OpenFEMA raw JSON {cache_target}."
            )
        cached_records = _load_raw_openfema_cache(
            cache_target,
            start_dt=start_dt,
            end_dt=end_dt,
            declaration_types=declaration_types,
        )
        return _normalize_openfema_records(cached_records, election_year=election_year)

    if raw_cache_path is not None and Path(raw_cache_path).exists() and not refresh:
        cached_records = _load_raw_openfema_cache(
            Path(raw_cache_path),
            start_dt=start_dt,
            end_dt=end_dt,
            declaration_types=declaration_types,
        )
        return _normalize_openfema_records(cached_records, election_year=election_year)

    url = endpoint
    if url is None:
        manifest = load_manifest(manifest_path)
        entry = manifest.get("openfema_v2", {})
        url = str(entry.get("endpoint") or DEFAULT_OPENFEMA_ENDPOINT)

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

    if raw_cache_path is not None:
        _write_raw_openfema_cache(
            Path(raw_cache_path),
            all_records,
            endpoint=url,
            odata_filter=odata_filter,
            start_dt=start_dt,
            end_dt=end_dt,
            declaration_types=declaration_types,
        )

    logger.info(
        f"Fetched {len(all_records):,} OpenFEMA declaration row(s) "
        f"for {start_dt.isoformat()}..{end_dt.isoformat()}."
    )
    return _normalize_openfema_records(all_records, election_year=election_year)


def fetch_pre_election_disasters(
    year: int = 2024,
    *,
    days_before: int = DEFAULT_PRE_ELECTION_DAYS,
    declaration_types: Sequence[str] = ("DR",),
    out_path: Path | None = None,
    raw_cache_path: Path | None = None,
    refresh: bool = False,
    offline: bool = False,
    manifest_path: Path = MANIFEST_PATH,
    transport: httpx.BaseTransport | None = None,
) -> pd.DataFrame:
    """Fetch OpenFEMA v2 declarations in `[election_day - days_before, election_day]`."""
    start_dt, end_dt = pre_election_window(year, days_before=days_before)
    df = fetch_openfema_disasters(
        start_date=start_dt,
        end_date=end_dt,
        declaration_types=declaration_types,
        election_year=int(year),
        manifest_path=manifest_path,
        raw_cache_path=raw_cache_path,
        refresh=refresh,
        offline=offline,
        transport=transport,
    )
    if out_path is not None:
        target = write_parquet_atomic(df, Path(out_path))
        logger.success(f"Saved {len(df):,} OpenFEMA rows to {target}.")
    return df


def _validate_parquet_magic(path: Path) -> None:
    """Fail closed if a downloaded or cached bulk Parquet file is empty or non-Parquet."""
    target = Path(path)
    if not target.is_file() or target.stat().st_size < 12:
        raise ValueError(f"OpenFEMA bulk Parquet file is empty or truncated: {target}")
    with target.open("rb") as fh:
        head = fh.read(4)
        fh.seek(-4, os.SEEK_END)
        tail = fh.read(4)
    if head != _PARQUET_MAGIC or tail != _PARQUET_MAGIC:
        raise ValueError(
            f"Expected Parquet PAR1 header/footer magic at {target}, got {head!r}/{tail!r}."
        )


def _download_openfema_bulk_parquet(
    url: str,
    dest: Path,
    *,
    transport: httpx.BaseTransport | None = None,
    timeout: float = 120.0,
) -> Path:
    """Stream-download OpenFEMA v2 bulk Parquet atomically with PAR1 magic verification."""
    target = Path(dest)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Path | None = None
    try:
        with build_http_client(transport=transport) as client:
            with client.stream("GET", url, timeout=timeout) as resp:
                resp.raise_for_status()
                with tempfile.NamedTemporaryFile(
                    dir=target.parent,
                    prefix=f".{target.name}.",
                    suffix=".tmp",
                    delete=False,
                ) as tmp_file:
                    tmp_path = Path(tmp_file.name)
                    for chunk in resp.iter_bytes():
                        tmp_file.write(chunk)
        assert tmp_path is not None
        _validate_parquet_magic(tmp_path)
        apply_default_file_mode(tmp_path)
        os.replace(tmp_path, target)
        tmp_path = None
        logger.info(
            f"Downloaded OpenFEMA v2 bulk Parquet ({target.stat().st_size:,} bytes, "
            f"sha256={file_sha256(target)[:12]}...): {target}"
        )
        return target
    except BaseException:
        if tmp_path is not None:
            tmp_path.unlink(missing_ok=True)
        raise


def _normalize_bulk_record_id(raw_id: object) -> str | None:
    if raw_id is None:
        return None
    if isinstance(raw_id, (bytes, bytearray, memoryview)):
        raw_bytes = bytes(raw_id)
        return raw_bytes.hex() if raw_bytes else None
    return clean_opt_str_scalar(raw_id)


def _normalize_openfema_bulk_parquet_file(
    parquet_path: Path,
    *,
    windows: Mapping[int, tuple[date, date]],
    declaration_types: Sequence[str],
) -> pd.DataFrame:
    """Stream row groups from OpenFEMA v2 bulk Parquet and normalize across election cycles."""
    _validate_parquet_magic(parquet_path)
    allowed_types = {str(t).strip().upper() for t in declaration_types if str(t).strip()}
    if not allowed_types:
        raise ValueError("declaration_types must contain at least one FEMA declaration type.")

    ordered_windows = sorted(windows.items())
    min_start = min(start for _, (start, _) in ordered_windows)
    max_end = max(end for _, (_, end) in ordered_windows)

    pf = pq.ParquetFile(parquet_path)
    avail_cols = set(pf.schema_arrow.names)
    read_cols = [c for c in _OPENFEMA_BULK_PROJECTED_COLS if c in avail_cols]
    if "disasterNumber" not in avail_cols or "incidentBeginDate" not in avail_cols:
        raise ValueError(
            f"OpenFEMA bulk Parquet {parquet_path} missing required columns "
            f"('disasterNumber', 'incidentBeginDate'); found={sorted(avail_cols)!r}."
        )

    rows: list[dict[str, object]] = []
    seen_year_ids: set[tuple[int, str]] = set()

    for rg_idx in range(pf.num_row_groups):
        table = pf.read_row_group(rg_idx, columns=read_cols)
        for rec in table.to_pylist():
            decl_type = clean_opt_str_scalar(rec.get("declarationType"))
            decl_type = decl_type.upper() if decl_type else None
            if decl_type not in allowed_types:
                continue

            begin_iso = _opt_iso_date_str(rec.get("incidentBeginDate"))
            if begin_iso is None:
                continue
            begin_dt = date.fromisoformat(begin_iso)
            if begin_dt < min_start or begin_dt > max_end:
                continue

            matched_cycles = [
                (yr, end_dt)
                for yr, (start_dt, end_dt) in ordered_windows
                if start_dt <= begin_dt <= end_dt
            ]
            if not matched_cycles:
                continue

            raw_dnum = rec.get("disasterNumber")
            if raw_dnum is None or pd.isna(raw_dnum):
                raise ValueError(f"OpenFEMA bulk record missing disasterNumber: {rec!r}")
            disaster_num = int(raw_dnum)

            rec_id = _normalize_bulk_record_id(rec.get("id"))
            state_abbr = clean_opt_str_scalar(rec.get("state"))
            state_abbr = state_abbr.upper() if state_abbr else None

            raw_st = clean_opt_str_scalar(rec.get("fipsStateCode"))
            fips_state = raw_st.zfill(2) if raw_st and raw_st.isdigit() else None
            if fips_state is None and state_abbr:
                fips_state = STATE_ABBR_TO_FIPS.get(state_abbr)

            raw_cnty = clean_opt_str_scalar(rec.get("fipsCountyCode"))
            fips_county = raw_cnty.zfill(3) if raw_cnty and raw_cnty.isdigit() else "000"

            designated_area = clean_opt_str_scalar(rec.get("designatedArea"))
            is_zero_county = fips_county == "000"
            is_statewide = is_zero_county and (
                designated_area is not None and designated_area.strip().lower() == "statewide"
            )
            is_tribal_noncounty = is_zero_county and not is_statewide
            county_fips_2020 = (
                None if (is_zero_county or fips_state is None) else f"{fips_state}{fips_county}"
            )
            decl_str = _synthesize_declaration_string(rec)
            incident_type = clean_opt_str_scalar(rec.get("incidentType"))
            end_iso = _opt_iso_date_str(rec.get("incidentEndDate"))
            decl_iso = _opt_iso_date_str(rec.get("declarationDate"))

            for yr, election_day in matched_cycles:
                if rec_id is not None:
                    dedup_key = (yr, rec_id)
                    if dedup_key in seen_year_ids:
                        continue
                    seen_year_ids.add(dedup_key)
                rows.append(
                    {
                        "Year": yr,
                        "disaster_number": disaster_num,
                        "election_year": yr,
                        "fema_declaration_string": decl_str,
                        "state_abbr": state_abbr,
                        "fips_state_code": fips_state,
                        "fips_county_code": fips_county,
                        "county_fips_2020": county_fips_2020,
                        "is_statewide_declaration": is_statewide,
                        "is_tribal_noncounty_declaration": is_tribal_noncounty,
                        "declaration_type": decl_type,
                        "incident_type": incident_type,
                        "incident_begin_date": begin_iso,
                        "incident_end_date": end_iso,
                        "declaration_date": decl_iso,
                        "designated_area": designated_area,
                        "days_before_election": (election_day - begin_dt).days,
                    }
                )

    df = apply_arrow_schema(pd.DataFrame(rows), _OPENFEMA_BULK_SCHEMA)
    if not df.empty:
        df = df.sort_values(
            [
                "Year",
                "incident_begin_date",
                "disaster_number",
                "fips_state_code",
                "fips_county_code",
            ],
            kind="mergesort",
            na_position="last",
        ).reset_index(drop=True)
    return df


def fetch_openfema_bulk_parquet(
    years: Sequence[int] = DEFAULT_OPENFEMA_BULK_YEARS,
    *,
    days_before: int = DEFAULT_PRE_ELECTION_DAYS,
    declaration_types: Sequence[str] = ("DR",),
    url: str = DEFAULT_OPENFEMA_BULK_PARQUET_URL,
    raw_parquet_path: Path | None = None,
    out_path: Path | None = None,
    refresh: bool = False,
    offline: bool = False,
    timeout: float = 120.0,
    transport: httpx.BaseTransport | None = None,
) -> pd.DataFrame:
    """Stream OpenFEMA v2 bulk Parquet and normalize pre-election disasters across even cycles.

    Opt-in multi-cycle companion to :func:`fetch_pre_election_disasters`: downloads or reads
    FEMA's official zero-key v2 bulk Parquet (``DisasterDeclarationsSummaries.parquet``), filters
    row-group by row-group to each requested even election year's inclusive
    ``[election_day - days_before, election_day]`` window, and applies identical CT legacy
    ``county_fips_2020`` + ``"Statewide"`` vs. tribal ``000`` normalization across ``2004-2026``.
    """
    if offline and refresh:
        raise ValueError(
            "Conflicting flags: --skip-downloads (offline=True) cannot be combined with --refresh."
        )
    if not years:
        raise ValueError("years must contain at least one even election year.")
    clean_types = [str(t).strip().upper() for t in declaration_types if str(t).strip()]
    if not clean_types:
        raise ValueError("declaration_types must contain at least one FEMA declaration type.")

    windows: dict[int, tuple[date, date]] = {}
    for yr in years:
        if isinstance(yr, bool):
            raise ValueError(f"year must be an even integer, got bool {yr!r}.")
        yr_int = int(yr)
        windows[yr_int] = pre_election_window(yr_int, days_before=days_before)

    if raw_parquet_path is not None:
        raw_target = Path(raw_parquet_path)
        if offline:
            if not raw_target.is_file():
                raise FileNotFoundError(
                    f"Offline mode (--skip-downloads): missing cached OpenFEMA bulk Parquet "
                    f"{raw_target}."
                )
        elif refresh or not raw_target.is_file():
            _download_openfema_bulk_parquet(url, raw_target, transport=transport, timeout=timeout)
        df = _normalize_openfema_bulk_parquet_file(
            raw_target,
            windows=windows,
            declaration_types=clean_types,
        )
    else:
        if offline:
            raise FileNotFoundError(
                "Offline mode (--skip-downloads) requires an existing raw_parquet_path."
            )
        with tempfile.TemporaryDirectory(prefix="openfema_bulk_") as tmpdir:
            tmp_pq = Path(tmpdir) / "DisasterDeclarationsSummaries.parquet"
            _download_openfema_bulk_parquet(url, tmp_pq, transport=transport, timeout=timeout)
            df = _normalize_openfema_bulk_parquet_file(
                tmp_pq,
                windows=windows,
                declaration_types=clean_types,
            )

    logger.info(
        f"Normalized {len(df):,} OpenFEMA bulk Parquet rows across {len(windows)} election "
        f"cycle(s) ({min(windows)}-{max(windows)}, days_before={days_before})."
    )
    if out_path is not None:
        target = write_parquet_atomic(df, Path(out_path))
        logger.success(f"Saved {len(df):,} OpenFEMA bulk rows to {target}.")
    return df


def _summarize_declarations(
    records: Sequence[Mapping[str, object]],
    election_day: date,
) -> tuple[bool, int, str | None, str | None, str | None, str | None, int | None]:
    if not records:
        return (False, 0, None, None, None, None, None)

    dnums: set[int] = set()
    dstr_by_dnum: dict[int, str] = {}
    dstrs_without_dnum: set[str] = set()
    itypes: set[str] = set()
    begins: list[date] = []
    ends: list[date] = []

    for rec in records:
        dnum = rec.get("disaster_number")
        dstr = _synthesize_declaration_string(rec)
        if dnum is not None and not pd.isna(dnum):
            dnum_int = int(dnum)
            dnums.add(dnum_int)
            if dstr:
                prev = dstr_by_dnum.get(dnum_int)
                if prev is None or len(dstr) > len(prev):
                    dstr_by_dnum[dnum_int] = dstr
        elif dstr:
            dstrs_without_dnum.add(dstr)
        itype = clean_opt_str_scalar(rec.get("incident_type"))
        if itype:
            itypes.add(itype)
        b_str = _opt_iso_date_str(rec.get("incident_begin_date"))
        if b_str:
            begins.append(date.fromisoformat(b_str))
        e_str = _opt_iso_date_str(rec.get("incident_end_date"))
        if e_str:
            ends.append(date.fromisoformat(e_str))

    dstrs = set(dstr_by_dnum.values()) | dstrs_without_dnum
    unnumbered_extra = dstrs_without_dnum - set(dstr_by_dnum.values())
    dr_count = len(dnums) + len(unnumbered_extra)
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
      `geo_bridge.county_fips_2020` (NOT `county_fips_2022`). Auto-attaches `county_fips_2020`
      and `geo_resolution` via `eavs.geo_bridge.align_eavs_geo_bridge` if passed a raw EAVS
      timeseries frame containing `(Year, State_Abbr, FIPSCode, Jurisdiction_Name)`.
    - Includes genuine `"Statewide"` `000` declarations in every jurisdiction's pre-election
      summary (`has_pre_election_dr`, `dr_count`, `disaster_numbers`, `incident_types`,
      `earliest_incident_begin`, `latest_incident_end`, `days_before_election_min`, deduplicated
      by `disaster_number` if a disaster also has county rows) alongside
      `has_statewide_declaration` / `statewide_disaster_numbers`.
    - Strictly separates tribal/non-county `000` declarations into state-scoped columns
      (`state_has_tribal_noncounty_declaration`, `state_tribal_noncounty_disaster_numbers`,
      `state_tribal_noncounty_areas`) without setting county-level `has_pre_election_dr`.
    - Rolls up sub-state declarations for statewide EAVS rows (`AK` boroughs and
      `territory_statewide` territories `PR`, `VI`, `AS`, `GU`, `MP`) onto their statewide
      rows, emitting `fema_substate_declared_units_count`.
    - Always enforces `incident_begin_date <= election_day` (and `>= election_day - days_before`
      when `days_before` is provided) so post-election declarations are never flagged as
      pre-election disasters.
    """
    if isinstance(year, bool):
        raise ValueError(f"year must be an even integer, got bool {year!r}.")
    if days_before is not None and (isinstance(days_before, bool) or int(days_before) < 0):
        raise ValueError(f"days_before must be a non-negative integer, got {days_before!r}.")

    bridge = geo_bridge_df.copy()
    if "county_fips_2020" not in bridge.columns:
        if {"Year", "State_Abbr", "FIPSCode", "Jurisdiction_Name"}.issubset(bridge.columns):
            bridge = align_eavs_geo_bridge(
                bridge, None, bridge_cols=("county_fips_2020", "geo_resolution")
            )
        else:
            raise ValueError("geo_bridge_df must include 'county_fips_2020' for OpenFEMA joins.")

    election_day = federal_general_election_day(int(year))
    win_start = election_day - timedelta(days=int(days_before)) if days_before is not None else None

    if "Year" in bridge.columns:
        yr_num = pd.to_numeric(bridge["Year"], errors="coerce")
        bridge = bridge[yr_num == int(year)].copy()

    fema = fema_df.copy()
    if not fema.empty:
        if "Year" in fema.columns:
            fema_yr = pd.to_numeric(fema["Year"], errors="coerce")
            fema = fema[fema_yr == int(year)].copy()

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
    statewide_records_by_st: dict[str, list[dict[str, object]]] = {}
    tribal_by_st: dict[str, set[str]] = {}
    tribal_areas_by_st: dict[str, set[str]] = {}

    for rec in fema.to_dict(orient="records"):
        c2020 = clean_opt_str_scalar(rec.get("county_fips_2020"))
        st_fips = clean_opt_str_scalar(rec.get("fips_state_code"))
        st_abbr = clean_opt_str_scalar(rec.get("state_abbr"))
        if st_abbr:
            st_abbr = st_abbr.upper()
        if st_fips is None and c2020 and len(c2020) >= 2:
            st_fips = c2020[:2]
        elif st_fips is None and st_abbr:
            st_fips = STATE_ABBR_TO_FIPS.get(st_abbr)

        area = clean_opt_str_scalar(rec.get("designated_area"))
        raw_sw = rec.get("is_statewide_declaration")
        raw_tribal = rec.get("is_tribal_noncounty_declaration")
        is_sw = raw_sw is not None and not pd.isna(raw_sw) and bool(raw_sw)
        is_tribal = raw_tribal is not None and not pd.isna(raw_tribal) and bool(raw_tribal)

        # Classify unflagged null-county rows (e.g. legacy/synthetic inputs) by designated_area.
        if not is_sw and not is_tribal and c2020 is None:
            if area is not None and area.strip().lower() == "statewide":
                is_sw = True
            else:
                is_tribal = True

        if is_sw:
            dstr = _synthesize_declaration_string(rec)
            if st_fips:
                statewide_records_by_st.setdefault(st_fips, []).append(rec)
                if dstr:
                    statewide_by_st.setdefault(st_fips, set()).add(dstr)
            continue

        if is_tribal:
            dstr = _synthesize_declaration_string(rec)
            if st_fips:
                if dstr:
                    tribal_by_st.setdefault(st_fips, set()).add(dstr)
                if area:
                    tribal_areas_by_st.setdefault(st_fips, set()).add(area)
            continue

        assert c2020 is not None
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
    out_sw_flag: list[bool] = [False] * n_rows
    out_sw_dnums: list[str | None] = [None] * n_rows
    out_tribal_flag: list[bool] = [False] * n_rows
    out_tribal_dnums: list[str | None] = [None] * n_rows
    out_tribal_areas: list[str | None] = [None] * n_rows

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
    pure_statewide_summary_cache: dict[
        str, tuple[bool, int, str | None, str | None, str | None, str | None, int | None]
    ] = {}

    for i, (st_abbr, c2020_val, gres_val) in enumerate(
        zip(states_col, c2020_col, geo_res_col, strict=True)
    ):
        st_up = clean_opt_str_scalar(st_abbr)
        c2020 = clean_opt_str_scalar(c2020_val)
        geo_res = clean_opt_str_scalar(gres_val)
        st_fips = STATE_ABBR_TO_FIPS.get(st_up) if st_up else (c2020[:2] if c2020 else None)

        sw_recs = statewide_records_by_st.get(st_fips, ()) if st_fips else ()
        if sw_recs:
            out_sw_flag[i] = True
            sw_dnums = statewide_by_st.get(st_fips or "", set())
            out_sw_dnums[i] = "; ".join(sorted(sw_dnums)) if sw_dnums else None

        if st_fips and (st_fips in tribal_by_st or st_fips in tribal_areas_by_st):
            out_tribal_flag[i] = True
            t_dnums = tribal_by_st.get(st_fips, set())
            t_areas = tribal_areas_by_st.get(st_fips, set())
            out_tribal_dnums[i] = "; ".join(sorted(t_dnums)) if t_dnums else None
            out_tribal_areas[i] = "; ".join(sorted(t_areas)) if t_areas else None

        is_ak = st_up == "AK" or st_fips == "02"
        is_territory_statewide = geo_res == "territory_statewide" or (
            st_up in TERRITORY_ABBRS and c2020 is None
        )

        if is_ak or is_territory_statewide:
            if not st_fips:
                continue
            if st_fips not in statewide_summary_cache:
                combined_st = [*by_state_substate.get(st_fips, ()), *sw_recs]
                statewide_summary_cache[st_fips] = _summarize_declarations(
                    combined_st, election_day
                )
            summary = statewide_summary_cache[st_fips]
            out_substate_cnt[i] = len(substate_fips_by_st.get(st_fips, ()))
        else:
            county_recs = by_county.get(c2020, ()) if c2020 else ()
            if not county_recs and not sw_recs:
                continue
            if not county_recs:
                assert st_fips is not None
                if st_fips not in pure_statewide_summary_cache:
                    pure_statewide_summary_cache[st_fips] = _summarize_declarations(
                        sw_recs, election_day
                    )
                summary = pure_statewide_summary_cache[st_fips]
            elif not sw_recs:
                summary = _summarize_declarations(county_recs, election_day)
            else:
                summary = _summarize_declarations([*county_recs, *sw_recs], election_day)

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
    out["has_statewide_declaration"] = pd.Series(
        out_sw_flag, index=out.index, dtype=pd.ArrowDtype(pa.bool_())
    )
    out["statewide_disaster_numbers"] = pd.Series(
        out_sw_dnums, index=out.index, dtype=pd.ArrowDtype(pa.string())
    )
    out["state_has_tribal_noncounty_declaration"] = pd.Series(
        out_tribal_flag, index=out.index, dtype=pd.ArrowDtype(pa.bool_())
    )
    out["state_tribal_noncounty_disaster_numbers"] = pd.Series(
        out_tribal_dnums, index=out.index, dtype=pd.ArrowDtype(pa.string())
    )
    out["state_tribal_noncounty_areas"] = pd.Series(
        out_tribal_areas, index=out.index, dtype=pd.ArrowDtype(pa.string())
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
        "--raw-cache-path",
        type=Path,
        default=None,
        help=(
            "Optional raw JSON capture path "
            "(defaults to data/raw/census_context/openfema/openfema_{year}_d{days_before}.json)."
        ),
    )
    parser.add_argument(
        "--refresh",
        action="store_true",
        help="Force live OpenFEMA re-fetch even when raw JSON cache already exists.",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help=(
            "Require and validate existing cached OpenFEMA raw JSON offline with zero HTTP "
            "requests (cannot be combined with --refresh)."
        ),
    )
    parser.add_argument(
        "--out",
        type=Path,
        default=OPENFEMA_PARQUET_PATH,
        help="Output OpenFEMA Parquet path.",
    )
    parser.add_argument(
        "--bulk-parquet",
        action="store_true",
        help=(
            "Opt-in: stream OpenFEMA v2 bulk Parquet across multi-cycle even election years "
            "(2004-2026) instead of single-year OData JSON."
        ),
    )
    parser.add_argument(
        "--bulk-years",
        nargs="+",
        type=int,
        default=list(DEFAULT_OPENFEMA_BULK_YEARS),
        help="Even election years for --bulk-parquet (default: 2004..2026).",
    )
    args = parser.parse_args(argv)
    if args.bulk_parquet:
        raw_pq = args.raw_cache_path or default_openfema_bulk_raw_path()
        fetch_openfema_bulk_parquet(
            years=args.bulk_years,
            days_before=args.days_before,
            declaration_types=args.declaration_types,
            raw_parquet_path=raw_pq,
            out_path=args.out,
            refresh=args.refresh,
            offline=args.skip_downloads,
        )
        return
    raw_cache = args.raw_cache_path or default_openfema_raw_path(args.year, args.days_before)
    fetch_pre_election_disasters(
        year=args.year,
        days_before=args.days_before,
        declaration_types=args.declaration_types,
        out_path=args.out,
        raw_cache_path=raw_cache,
        refresh=args.refresh,
        offline=args.skip_downloads,
    )


if __name__ == "__main__":
    main()
