"""Tier C NOAA Storm Events (2004-2026) stream-and-shred + Tier A NWS ZoneCounty crosswalk.

Combines two official zero-key NOAA/NWS sources into a county x election-year weather-shock panel:
1. **NWS ZoneCounty Crosswalk (`Tier A`, `~350.7 KB`):**
   Pipe-delimited headerless ``bp16ap26.dbx`` (11 columns:
   ``STATE|ZONE|CWA|NAME|STATE_ZONE|COUNTY|FIPS|TIME_ZONE|FE_AREA|LAT|LON``). Resolves the
   ``48.9-59.8%`` of NOAA Storm Events rows coded with ``CZ_TYPE == 'Z'`` (NWS forecast zones)
   onto 5-digit ``county_fips_2020`` codes (preserving legacy Connecticut county FIPS
   ``09001-09015`` for bitemporal joins via ``eavs_geo_bridge.county_fips_2020``).
2. **NOAA NCEI Storm Events Details (`2004-2026`, `Tier C` stream-and-shred):**
   Selects the single latest ``cYYYYMMDD`` ``StormEvents_details-ftp_v1.0_d{YYYY}_c*.csv.gz`` file
   per requested year from NCEI's index, checks ``assert_disk_headroom`` before downloading,
   stream-decompresses with stdlib ``gzip``, filters to the configurable pre-election / Election
   Day window (default ``days_before=35, days_after=10``, covering ``Oct 1 - Nov 15`` in 2024),
   resolves both ``CZ_TYPE == 'C'`` (direct county FIPS) and ``CZ_TYPE == 'Z'`` (NWS forecast
   zones), writes a compact Arrow-typed Parquet + ``.sha256.json`` provenance receipt, and
   immediately shreds transient ``.csv.gz`` blobs. Supports ``offline=True`` receipt-verified reuse.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
import csv
from dataclasses import dataclass, field
from datetime import date, timedelta
import gzip
from hashlib import sha256
import os
from pathlib import Path
import re
import tempfile
import time
from typing import Any
from urllib import parse

import httpx
from loguru import logger
import pandas as pd
import pyarrow as pa

from companions.common import (
    MIN_FREE_DISK_GIB,
    ConnectorTier,
    EntityGrain,
    assert_disk_headroom,
    fetch_with_content_guard,
    normalize_state_abbr,
    paths_for,
    receipt_path_for,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from eavs.cvap import STATE_FIPS_TO_META
from eavs.download import build_http_client
from eavs.fips import STATE_FIPS_TO_ABBR
from eavs.io import apply_arrow_schema, apply_default_file_mode, clean_opt_str_scalar

CONNECTOR_NAME: str = "noaa_storms"
CONNECTOR_TIER: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "shocks_polls/noaa_storms"

NWS_ZONE_COUNTY_URL: str = "https://www.weather.gov/source/gis/Shapefiles/County/bp16ap26.dbx"
NOAA_STORM_INDEX_URL: str = "https://www.ncei.noaa.gov/pub/data/swdi/stormevents/csvfiles/"

NWS_CROSSWALK_FILENAME: str = "bp16ap26.dbx"
NWS_CROSSWALK_PARQUET_NAME: str = "nws_zone_county_crosswalk.parquet"
NOAA_SHOCKS_PARQUET_NAME: str = "noaa_storm_shocks_county.parquet"

DEFAULT_STORM_YEARS: tuple[int, ...] = tuple(range(2004, 2027))
DEFAULT_DAYS_BEFORE: int = 35
DEFAULT_DAYS_AFTER: int = 10

_GZIP_MAGIC: bytes = b"\x1f\x8b"
_STORM_DETAIL_RE = re.compile(
    r"StormEvents_details-ftp_v1\.0_d(\d{4})_c(\d{8})\.csv\.gz",
    re.IGNORECASE,
)
_DAMAGE_NUM_RE = re.compile(r"^\s*([+-]?\d+(?:\.\d+)?)\s*([hHkKmMbB]?)\s*$")
_DAMAGE_MULTIPLIERS: dict[str, float] = {
    "": 1.0,
    "H": 1e2,
    "K": 1e3,
    "M": 1e6,
    "B": 1e9,
}

_SEVERE_EVENT_TYPES: frozenset[str] = frozenset(
    {
        "BLIZZARD",
        "COASTAL FLOOD",
        "FLASH FLOOD",
        "FLOOD",
        "HAIL",
        "HEAVY RAIN",
        "HEAVY SNOW",
        "HIGH WIND",
        "HURRICANE",
        "HURRICANE (TYPHOON)",
        "ICE STORM",
        "STORM SURGE/TIDE",
        "THUNDERSTORM WIND",
        "TORNADO",
        "TROPICAL DEPRESSION",
        "TROPICAL STORM",
        "WILDFIRE",
        "WINTER STORM",
    }
)

_STATE_NAME_TO_ABBR: dict[str, str] = {
    name.upper(): abbr for abbr, name in STATE_FIPS_TO_META.values()
}
_STATE_NAME_TO_ABBR.update(
    {
        "DISTRICT OF COLUMBIA": "DC",
        "PUERTO RICO": "PR",
        "AMERICAN SAMOA": "AS",
        "GUAM": "GU",
        "NORTHERN MARIANA ISLANDS": "MP",
        "U.S. VIRGIN ISLANDS": "VI",
        "VIRGIN ISLANDS": "VI",
    }
)

NWS_DBX_COLUMNS: tuple[str, ...] = (
    "STATE",
    "ZONE",
    "CWA",
    "NAME",
    "STATE_ZONE",
    "COUNTY",
    "FIPS",
    "TIME_ZONE",
    "FE_AREA",
    "LAT",
    "LON",
)

NWS_CROSSWALK_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("State_Abbr", pa.string()),
    ("zone_code", pa.string()),
    ("cwa", pa.string()),
    ("zone_name", pa.string()),
    ("state_zone", pa.string()),
    ("county_name", pa.string()),
    ("county_fips_2020", pa.string()),
    ("time_zone", pa.string()),
    ("fe_area", pa.string()),
    ("lat", pa.float64()),
    ("lon", pa.float64()),
)

NOAA_SHOCKS_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("county_fips_2020", pa.string()),
    ("storm_event_count", pa.int64()),
    ("county_direct_event_count", pa.int64()),
    ("zone_resolved_event_count", pa.int64()),
    ("election_day_event_count", pa.int64()),
    ("severe_storm_event_count", pa.int64()),
    ("injuries_direct", pa.int64()),
    ("injuries_indirect", pa.int64()),
    ("deaths_direct", pa.int64()),
    ("deaths_indirect", pa.int64()),
    ("damage_property_usd", pa.float64()),
    ("damage_crops_usd", pa.float64()),
    ("distinct_event_types", pa.int64()),
    ("event_types", pa.string()),
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "nws_zone_county_crosswalk": DatasetSpec(
        dataset_id="shocks_polls_nws_zone_county_crosswalk",
        table_name="nws_zone_county_crosswalk",
        tier="A",
        origin="publisher",
        entity_grain="voter_aggregate",
        pii_status="no_pii_aggregate",
        primary_key=("state_zone", "county_fips_2020"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2020",),
                to_dataset="dim_county_2020",
                to_columns=("county_fips_2020",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "NWS ZoneCounty crosswalk (bp16ap26.dbx) emits legacy Connecticut county "
                    "FIPS (09001-09015); links to single-PK dim_county_2020."
                ),
            ),
        ),
        caveats=(
            "Single NWS forecast zones (STATE_ZONE) frequently span multiple counties (1:N).",
            "Source bp16ap26.dbx is pipe-delimited with no header row.",
        ),
        description=(
            "NWS ZoneCounty pipe-delimited crosswalk mapping forecast zones (CZ_TYPE='Z') to "
            "5-digit county_fips_2020 codes."
        ),
        physical_name=NWS_CROSSWALK_PARQUET_NAME,
        tags=("shocks", "weather", "crosswalk"),
    ),
    "noaa_storm_shocks_county": DatasetSpec(
        dataset_id="shocks_polls_noaa_storm_shocks_county",
        table_name="noaa_storm_shocks_county",
        tier="C",
        origin="rule",
        entity_grain="voter_aggregate",
        pii_status="no_pii_aggregate",
        primary_key=("Year", "county_fips_2020"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2020",),
                to_dataset="dim_county_2020",
                to_columns=("county_fips_2020",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description=(
                    "NOAA Storm Events county-level shocks resolve both CZ_TYPE='C' and "
                    "CZ_TYPE='Z' onto county_fips_2020; links to single-PK dim_county_2020."
                ),
            ),
        ),
        concept_tags={"Year": "calendar-year"},
        caveats=(
            "When a CZ_TYPE='Z' forecast zone spans K counties, the event increments each covered "
            "county's exposure counts and attributes zone-reported injuries/damages per exposed "
            "county; marine/offshore zones with no land county in bp16ap26.dbx are excluded.",
            "Transient annual .csv.gz files are shredded after streaming aggregation and pinned "
            "by raw_sha256 in the sibling .sha256.json receipt.",
        ),
        description=(
            "County x election-year NOAA NCEI Storm Events pre-election and Election Day shock "
            "aggregates (2004-2026) with NWS forecast-zone resolution."
        ),
        physical_name=NOAA_SHOCKS_PARQUET_NAME,
        tags=("shocks", "weather", "noaa", "stream_and_shred"),
    ),
}


@dataclass
class _CountyYearAcc:
    state_abbr: str
    storm_event_count: int = 0
    county_direct_event_count: int = 0
    zone_resolved_event_count: int = 0
    election_day_event_count: int = 0
    severe_storm_event_count: int = 0
    injuries_direct: int = 0
    injuries_indirect: int = 0
    deaths_direct: int = 0
    deaths_indirect: int = 0
    damage_property_usd: float = 0.0
    damage_crops_usd: float = 0.0
    event_types: set[str] = field(default_factory=set)


def november_election_day(year: int) -> date:
    """Return Tuesday after the first Monday in November for any integer `year`."""
    if isinstance(year, bool) or not isinstance(year, int):
        raise ValueError(f"year must be an integer, got {year!r}.")
    return date(year, 11, 2 + (7 - date(year, 11, 1).weekday()) % 7)


def storm_election_window(
    year: int,
    *,
    days_before: int = DEFAULT_DAYS_BEFORE,
    days_after: int = DEFAULT_DAYS_AFTER,
) -> tuple[date, date, date]:
    """Return `(window_start, window_end, election_day)` for `year`.

    With defaults ``days_before=35`` and ``days_after=10``, 2024 (Election Day ``2024-11-05``)
    spans ``2024-10-01`` through ``2024-11-15`` inclusive.
    """
    if isinstance(days_before, bool) or int(days_before) < 0:
        raise ValueError(f"days_before must be a non-negative integer, got {days_before!r}.")
    if isinstance(days_after, bool) or int(days_after) < 0:
        raise ValueError(f"days_after must be a non-negative integer, got {days_after!r}.")
    eday = november_election_day(int(year))
    return (eday - timedelta(days=int(days_before)), eday + timedelta(days=int(days_after)), eday)


def parse_noaa_damage_usd(raw: object) -> float:
    """Parse NOAA Storm Events damage strings (e.g. '5.00K', '1.2M', '0.5B', '250') to USD."""
    text = clean_opt_str_scalar(raw)
    if text is None:
        return 0.0
    match = _DAMAGE_NUM_RE.match(text)
    if match is None:
        return 0.0
    val = float(match.group(1))
    mult = _DAMAGE_MULTIPLIERS[match.group(2).upper()]
    return max(0.0, val * mult)


def _parse_int_zero(raw: object) -> int:
    text = clean_opt_str_scalar(raw)
    if text is None:
        return 0
    try:
        return max(0, int(float(text)))
    except ValueError:
        return 0


def _parse_opt_float(raw: object) -> float | None:
    text = clean_opt_str_scalar(raw)
    if text is None:
        return None
    try:
        return float(text)
    except ValueError:
        return None


def _parse_noaa_ym_day(ym_raw: object, day_raw: object) -> date | None:
    ym = clean_opt_str_scalar(ym_raw)
    dy = clean_opt_str_scalar(day_raw)
    if not ym or not dy:
        return None
    ym_digits = re.sub(r"\D", "", ym)
    dy_digits = re.sub(r"\D", "", dy)
    if len(ym_digits) != 6 or not dy_digits:
        return None
    try:
        return date(int(ym_digits[:4]), int(ym_digits[4:6]), int(dy_digits))
    except ValueError:
        return None


def parse_nws_zone_county_dbx(dbx_path: Path) -> pd.DataFrame:
    """Parse headerless 11-column pipe-delimited NWS ZoneCounty `.dbx` crosswalk."""
    source = Path(dbx_path)
    records: list[dict[str, Any]] = []
    seen_keys: set[tuple[str, str]] = set()

    with source.open("r", encoding="utf-8", errors="replace") as fh:
        for line_no, raw_line in enumerate(fh, start=1):
            line = raw_line.strip()
            if not line:
                continue
            parts = line.split("|")
            if len(parts) != len(NWS_DBX_COLUMNS):
                raise ValueError(
                    f"Malformed NWS ZoneCounty row at {source}:{line_no}: "
                    f"expected {len(NWS_DBX_COLUMNS)} pipe-delimited fields, got {len(parts)}."
                )
            st_raw, zone_raw, cwa, name, st_zone_raw, county, fips_raw, tz, fe_area, lat, lon = (
                p.strip() for p in parts
            )
            st_abbr = st_raw.upper()
            if len(st_abbr) != 2 or not st_abbr.isalpha():
                continue
            zone_digits = re.sub(r"\D", "", zone_raw)
            if not zone_digits:
                continue
            zone_code = zone_digits.zfill(3)
            state_zone = st_zone_raw.upper() if st_zone_raw else f"{st_abbr}{zone_code}"

            fips_digits = re.sub(r"\D", "", fips_raw)
            if len(fips_digits) != 5:
                continue
            key = (state_zone, fips_digits)
            if key in seen_keys:
                continue
            seen_keys.add(key)

            records.append(
                {
                    "State_Abbr": st_abbr,
                    "zone_code": zone_code,
                    "cwa": clean_opt_str_scalar(cwa),
                    "zone_name": clean_opt_str_scalar(name),
                    "state_zone": state_zone,
                    "county_name": clean_opt_str_scalar(county),
                    "county_fips_2020": fips_digits,
                    "time_zone": clean_opt_str_scalar(tz),
                    "fe_area": clean_opt_str_scalar(fe_area),
                    "lat": _parse_opt_float(lat),
                    "lon": _parse_opt_float(lon),
                }
            )

    df = apply_arrow_schema(pd.DataFrame(records), NWS_CROSSWALK_SCHEMA)
    if not df.empty:
        df["State_Abbr"] = normalize_state_abbr(df["State_Abbr"])
        df = df.sort_values(
            ["state_zone", "county_fips_2020"],
            kind="mergesort",
        ).reset_index(drop=True)
    return df


def build_zone_to_counties_map(crosswalk_df: pd.DataFrame) -> dict[str, tuple[str, ...]]:
    """Build deterministic `STATE_ZONE -> (county_fips_2020, ...)` lookup from parsed crosswalk."""
    mapping: dict[str, set[str]] = {}
    if crosswalk_df.empty:
        return {}
    for st_zone, fips in zip(
        crosswalk_df["state_zone"].tolist(),
        crosswalk_df["county_fips_2020"].tolist(),
        strict=True,
    ):
        sz = clean_opt_str_scalar(st_zone)
        fp = clean_opt_str_scalar(fips)
        if sz and fp and len(fp) == 5 and fp.isdigit():
            mapping.setdefault(sz.upper(), set()).add(fp)
    return {k: tuple(sorted(v)) for k, v in mapping.items()}


def fetch_nws_zone_county_crosswalk(
    *,
    data_dir: Path | None = None,
    url: str = NWS_ZONE_COUNTY_URL,
    offline: bool = False,
    transport: httpx.BaseTransport | None = None,
    timeout: float = 60.0,
) -> tuple[pd.DataFrame, Path, Path]:
    """Fetch (Tier A) and normalize the NWS ZoneCounty `.dbx` crosswalk to Parquet + receipt."""
    paths = paths_for(data_dir, tier="A", subdir=CONNECTOR_SUBDIR)
    out_pq = paths.external_dir / NWS_CROSSWALK_PARQUET_NAME
    raw_dbx = paths.raw_dir / NWS_CROSSWALK_FILENAME

    if offline and out_pq.is_file() and receipt_path_for(out_pq).is_file():
        verify_parquet_receipt(out_pq)
        return pd.read_parquet(out_pq), out_pq, receipt_path_for(out_pq)

    dbx_path, raw_sha = fetch_with_content_guard(
        url,
        raw_dbx,
        tier="A",
        expected_kind="text",
        offline=offline,
        transport=transport,
        timeout=timeout,
        label="NWS ZoneCounty crosswalk",
    )
    df = parse_nws_zone_county_dbx(dbx_path)
    target, rec = write_parquet_with_receipt(
        df,
        out_pq,
        source_urls=[url],
        entity_grain="voter_aggregate",
        tier="A",
        raw_sha256=raw_sha,
        extra_meta={"distinct_zones": int(df["state_zone"].nunique()) if not df.empty else 0},
    )
    return df, target, rec


def select_latest_noaa_storm_files(
    index_html: str,
    years: Sequence[int] = DEFAULT_STORM_YEARS,
) -> dict[int, str]:
    """Select the single latest `cYYYYMMDD` StormEvents details `.csv.gz` per requested year."""
    if not years:
        raise ValueError("years must contain at least one integer year.")
    requested: list[int] = []
    for yr in years:
        if isinstance(yr, bool) or not isinstance(yr, int):
            raise ValueError(f"Storm year must be an integer, got {yr!r}.")
        requested.append(int(yr))

    best_by_year: dict[int, tuple[str, str]] = {}
    for match in _STORM_DETAIL_RE.finditer(index_html):
        fname = match.group(0)
        yr = int(match.group(1))
        created = match.group(2)
        prev = best_by_year.get(yr)
        if prev is None or created > prev[0] or (created == prev[0] and fname > prev[1]):
            best_by_year[yr] = (created, fname)

    selected: dict[int, str] = {}
    missing: list[int] = []
    for yr in sorted(set(requested)):
        hit = best_by_year.get(yr)
        if hit is None:
            missing.append(yr)
        else:
            selected[yr] = hit[1]
    if missing:
        raise ValueError(f"NOAA Storm Events index missing details .csv.gz for year(s): {missing}.")
    return selected


def _resolve_storm_state_abbr(state_fips: str | None, state_name: str | None) -> str | None:
    if state_fips and state_fips in STATE_FIPS_TO_ABBR:
        return STATE_FIPS_TO_ABBR[state_fips]
    if state_name:
        return _STATE_NAME_TO_ABBR.get(state_name.strip().upper())
    return None


def _stream_download_gzip_file(
    url: str,
    dest: Path,
    *,
    client: httpx.Client,
    timeout: float = 120.0,
    max_retries: int = 3,
) -> tuple[Path, str]:
    """Stream-download a NOAA `.csv.gz` file atomically with retry on transient disconnects."""
    target = Path(dest)
    target.parent.mkdir(parents=True, exist_ok=True)
    last_exc: Exception | None = None

    for attempt in range(1, max(1, int(max_retries)) + 1):
        tmp_path: Path | None = None
        hasher = sha256()
        try:
            with client.stream(
                "GET",
                url,
                headers={"Connection": "close"},
                timeout=timeout,
            ) as resp:
                resp.raise_for_status()
                with tempfile.NamedTemporaryFile(
                    dir=target.parent,
                    prefix=f".{target.name}.",
                    suffix=".tmp",
                    delete=False,
                ) as tmp_file:
                    tmp_path = Path(tmp_file.name)
                    first_bytes = b""
                    for chunk in resp.iter_bytes():
                        if len(first_bytes) < 2:
                            first_bytes += chunk[: 2 - len(first_bytes)]
                        tmp_file.write(chunk)
                        hasher.update(chunk)
            assert tmp_path is not None
            if not first_bytes.startswith(_GZIP_MAGIC):
                raise ValueError(
                    f"Expected GZIP magic \\x1f\\x8b from {url}, got {first_bytes!r} "
                    "(possible HTML error/WAF page)."
                )
            apply_default_file_mode(tmp_path)
            os.replace(tmp_path, target)
            tmp_path = None
            return target, hasher.hexdigest()
        except httpx.TransportError as exc:
            if tmp_path is not None:
                tmp_path.unlink(missing_ok=True)
            last_exc = exc
            if attempt < max_retries:
                logger.warning(
                    f"Transient transport error fetching {url} "
                    f"(attempt {attempt}/{max_retries}): {exc}; retrying..."
                )
                time.sleep(0.5 * attempt)
                continue
            raise
        except BaseException:
            if tmp_path is not None:
                tmp_path.unlink(missing_ok=True)
            raise

    assert last_exc is not None
    raise last_exc


def aggregate_noaa_storm_gzip_stream(
    gz_path: Path,
    *,
    year: int,
    zone_to_counties: Mapping[str, Sequence[str]],
    days_before: int = DEFAULT_DAYS_BEFORE,
    days_after: int = DEFAULT_DAYS_AFTER,
    accumulators: dict[tuple[int, str], _CountyYearAcc] | None = None,
) -> tuple[dict[tuple[int, str], _CountyYearAcc], dict[str, int]]:
    """Stream-decompress one annual NOAA `.csv.gz` and accumulate county-level window shocks."""
    acc = {} if accumulators is None else accumulators
    win_start, win_end, election_day = storm_election_window(
        year,
        days_before=days_before,
        days_after=days_after,
    )
    stats: dict[str, int] = {
        "rows_scanned": 0,
        "window_rows_matched": 0,
        "county_direct_rows": 0,
        "zone_resolved_rows": 0,
        "zone_unresolved_rows": 0,
    }

    with gzip.open(Path(gz_path), mode="rt", encoding="utf-8", errors="replace", newline="") as fh:
        reader = csv.DictReader(fh)
        if not reader.fieldnames:
            raise ValueError(f"Empty NOAA Storm Events CSV stream in {gz_path}.")
        required = {"BEGIN_YEARMONTH", "BEGIN_DAY", "STATE_FIPS", "CZ_TYPE", "CZ_FIPS"}
        missing = sorted(required - set(reader.fieldnames))
        if missing:
            raise ValueError(
                f"NOAA Storm Events CSV {gz_path} missing required columns {missing}; "
                f"found={reader.fieldnames[:15]!r}."
            )

        for row in reader:
            stats["rows_scanned"] += 1
            begin_dt = _parse_noaa_ym_day(row.get("BEGIN_YEARMONTH"), row.get("BEGIN_DAY"))
            if begin_dt is None:
                continue
            end_dt = _parse_noaa_ym_day(row.get("END_YEARMONTH"), row.get("END_DAY")) or begin_dt
            if end_dt < begin_dt:
                end_dt = begin_dt
            if begin_dt > win_end or end_dt < win_start:
                continue
            stats["window_rows_matched"] += 1

            cz_type = (clean_opt_str_scalar(row.get("CZ_TYPE")) or "").upper()
            raw_st_fips = clean_opt_str_scalar(row.get("STATE_FIPS"))
            st_fips = (
                re.sub(r"\D", "", raw_st_fips).zfill(2)
                if raw_st_fips and re.sub(r"\D", "", raw_st_fips)
                else None
            )
            raw_cz_fips = clean_opt_str_scalar(row.get("CZ_FIPS"))
            cz_digits = re.sub(r"\D", "", raw_cz_fips) if raw_cz_fips else ""
            if not cz_digits:
                if cz_type == "Z":
                    stats["zone_unresolved_rows"] += 1
                continue
            cz_padded = cz_digits.zfill(3)

            st_abbr = _resolve_storm_state_abbr(st_fips, clean_opt_str_scalar(row.get("STATE")))
            resolved_fips: tuple[str, ...] = ()
            is_zone = False
            if cz_type == "C":
                if st_fips and len(st_fips) == 2 and len(cz_padded) == 3 and cz_padded != "000":
                    resolved_fips = (f"{st_fips}{cz_padded}",)
                    stats["county_direct_rows"] += 1
            elif cz_type == "Z":
                is_zone = True
                if st_abbr and len(cz_padded) == 3:
                    zone_key = f"{st_abbr}{cz_padded}"
                    matched = zone_to_counties.get(zone_key)
                    if matched:
                        resolved_fips = tuple(matched)
                        stats["zone_resolved_rows"] += 1
                    else:
                        stats["zone_unresolved_rows"] += 1
                else:
                    stats["zone_unresolved_rows"] += 1
            else:
                continue

            if not resolved_fips:
                continue

            event_type = clean_opt_str_scalar(row.get("EVENT_TYPE"))
            is_severe = bool(event_type and event_type.upper() in _SEVERE_EVENT_TYPES)
            on_eday = begin_dt <= election_day <= end_dt
            inj_dir = _parse_int_zero(row.get("INJURIES_DIRECT"))
            inj_ind = _parse_int_zero(row.get("INJURIES_INDIRECT"))
            dth_dir = _parse_int_zero(row.get("DEATHS_DIRECT"))
            dth_ind = _parse_int_zero(row.get("DEATHS_INDIRECT"))
            dmg_prop = parse_noaa_damage_usd(row.get("DAMAGE_PROPERTY"))
            dmg_crop = parse_noaa_damage_usd(row.get("DAMAGE_CROPS"))

            for fips5 in resolved_fips:
                row_state = STATE_FIPS_TO_ABBR.get(fips5[:2]) or st_abbr
                if not row_state:
                    continue
                key = (int(year), fips5)
                bucket = acc.get(key)
                if bucket is None:
                    bucket = _CountyYearAcc(state_abbr=row_state)
                    acc[key] = bucket
                bucket.storm_event_count += 1
                if is_zone:
                    bucket.zone_resolved_event_count += 1
                else:
                    bucket.county_direct_event_count += 1
                if on_eday:
                    bucket.election_day_event_count += 1
                if is_severe:
                    bucket.severe_storm_event_count += 1
                bucket.injuries_direct += inj_dir
                bucket.injuries_indirect += inj_ind
                bucket.deaths_direct += dth_dir
                bucket.deaths_indirect += dth_ind
                bucket.damage_property_usd += dmg_prop
                bucket.damage_crops_usd += dmg_crop
                if event_type:
                    bucket.event_types.add(event_type)

    return acc, stats


def _accumulators_to_dataframe(
    accumulators: Mapping[tuple[int, str], _CountyYearAcc],
) -> pd.DataFrame:
    rows: list[dict[str, Any]] = []
    for (year, fips5), bucket in sorted(accumulators.items()):
        sorted_types = sorted(bucket.event_types)
        rows.append(
            {
                "Year": int(year),
                "State_Abbr": bucket.state_abbr,
                "county_fips_2020": fips5,
                "storm_event_count": bucket.storm_event_count,
                "county_direct_event_count": bucket.county_direct_event_count,
                "zone_resolved_event_count": bucket.zone_resolved_event_count,
                "election_day_event_count": bucket.election_day_event_count,
                "severe_storm_event_count": bucket.severe_storm_event_count,
                "injuries_direct": bucket.injuries_direct,
                "injuries_indirect": bucket.injuries_indirect,
                "deaths_direct": bucket.deaths_direct,
                "deaths_indirect": bucket.deaths_indirect,
                "damage_property_usd": round(bucket.damage_property_usd, 2),
                "damage_crops_usd": round(bucket.damage_crops_usd, 2),
                "distinct_event_types": len(sorted_types),
                "event_types": "; ".join(sorted_types) if sorted_types else None,
            }
        )
    df = apply_arrow_schema(pd.DataFrame(rows), NOAA_SHOCKS_SCHEMA)
    if not df.empty:
        df["State_Abbr"] = normalize_state_abbr(df["State_Abbr"])
    return df


def fetch_noaa_storm_shocks(
    years: Sequence[int] = DEFAULT_STORM_YEARS,
    *,
    data_dir: Path | None = None,
    days_before: int = DEFAULT_DAYS_BEFORE,
    days_after: int = DEFAULT_DAYS_AFTER,
    index_url: str = NOAA_STORM_INDEX_URL,
    crosswalk_url: str = NWS_ZONE_COUNTY_URL,
    shred_raw: bool = True,
    offline: bool = False,
    min_free_gib: float = MIN_FREE_DISK_GIB,
    transport: httpx.BaseTransport | None = None,
    timeout: float = 120.0,
) -> tuple[pd.DataFrame, Path, Path]:
    """Stream-and-shred NOAA Storm Events (2004-2026) into county x year shock Parquet.

    In ``offline=True`` mode, verifies and reuses the existing receipt-backed Parquet artifact via
    :func:`companions.common.verify_parquet_receipt` with zero HTTP requests (even after transient
    ``.csv.gz`` blobs have been shredded).
    """
    paths = paths_for(data_dir, tier="C", subdir=CONNECTOR_SUBDIR)
    out_pq = paths.external_dir / NOAA_SHOCKS_PARQUET_NAME
    if offline:
        verify_parquet_receipt(out_pq)
        return pd.read_parquet(out_pq), out_pq, receipt_path_for(out_pq)

    assert_disk_headroom(paths.raw_dir, min_free_gib=min_free_gib)

    crosswalk_df, _, _ = fetch_nws_zone_county_crosswalk(
        data_dir=data_dir,
        url=crosswalk_url,
        offline=False,
        transport=transport,
        timeout=min(timeout, 60.0),
    )
    zone_to_counties = build_zone_to_counties_map(crosswalk_df)

    base_index = index_url if index_url.endswith("/") else f"{index_url}/"
    accumulators: dict[tuple[int, str], _CountyYearAcc] = {}
    raw_sha_map: dict[str, str] = {}
    source_urls: list[str] = [crosswalk_url, base_index]
    totals: dict[str, int] = {
        "rows_scanned": 0,
        "window_rows_matched": 0,
        "county_direct_rows": 0,
        "zone_resolved_rows": 0,
        "zone_unresolved_rows": 0,
    }

    with build_http_client(transport=transport) as client:
        idx_resp = client.get(base_index, timeout=min(timeout, 60.0))
        idx_resp.raise_for_status()
        selected_files = select_latest_noaa_storm_files(idx_resp.text, years)

        for yr, filename in sorted(selected_files.items()):
            file_url = parse.urljoin(base_index, filename)
            source_urls.append(file_url)
            gz_path = paths.raw_dir / filename
            try:
                downloaded, raw_sha = _stream_download_gzip_file(
                    file_url,
                    gz_path,
                    client=client,
                    timeout=timeout,
                )
                raw_sha_map[filename] = raw_sha
                _, yr_stats = aggregate_noaa_storm_gzip_stream(
                    downloaded,
                    year=yr,
                    zone_to_counties=zone_to_counties,
                    days_before=days_before,
                    days_after=days_after,
                    accumulators=accumulators,
                )
                for k, v in yr_stats.items():
                    totals[k] += v
                logger.info(
                    f"NOAA Storm Events {yr} ({filename}): scanned={yr_stats['rows_scanned']:,}, "
                    f"window={yr_stats['window_rows_matched']:,}, "
                    f"direct_C={yr_stats['county_direct_rows']:,}, "
                    f"zone_Z_resolved={yr_stats['zone_resolved_rows']:,}, "
                    f"zone_Z_unresolved={yr_stats['zone_unresolved_rows']:,}"
                )
            finally:
                if shred_raw:
                    gz_path.unlink(missing_ok=True)

    df = _accumulators_to_dataframe(accumulators)
    target, rec = write_parquet_with_receipt(
        df,
        out_pq,
        source_urls=source_urls,
        entity_grain="voter_aggregate",
        tier="C",
        raw_sha256=raw_sha_map,
        extra_meta={
            "days_before": int(days_before),
            "days_after": int(days_after),
            "shred_raw": bool(shred_raw),
            "years_processed": sorted(selected_files),
            **totals,
        },
    )
    verify_parquet_receipt(target)
    logger.success(f"Saved {len(df):,} NOAA county x year shock rows to {target}.")
    return df, target, rec


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Fetch NWS ZoneCounty crosswalk and stream-and-shred NOAA Storm Events."
    )
    parser.add_argument(
        "--years",
        nargs="+",
        type=int,
        default=list(DEFAULT_STORM_YEARS),
        help="Years to stream from NOAA NCEI Storm Events (default: 2004..2026).",
    )
    parser.add_argument(
        "--days-before",
        type=int,
        default=DEFAULT_DAYS_BEFORE,
        help=f"Days before November Election Day (default: {DEFAULT_DAYS_BEFORE}).",
    )
    parser.add_argument(
        "--days-after",
        type=int,
        default=DEFAULT_DAYS_AFTER,
        help=f"Days after November Election Day (default: {DEFAULT_DAYS_AFTER}).",
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=None,
        help="Optional root data directory override.",
    )
    parser.add_argument(
        "--keep-raw",
        action="store_true",
        help="Retain downloaded .csv.gz blobs instead of shredding after streaming.",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Offline mode: verify and reuse receipt-backed Parquet with zero HTTP requests.",
    )
    args = parser.parse_args(argv)
    fetch_noaa_storm_shocks(
        years=args.years,
        data_dir=args.data_dir,
        days_before=args.days_before,
        days_after=args.days_after,
        shred_raw=not args.keep_raw,
        offline=args.skip_downloads,
    )


if __name__ == "__main__":
    main()
