"""Tier C stream-and-shred connector for BLS Local Area Unemployment Statistics (County LAUS).

Streams ``https://download.bls.gov/pub/time.series/la/la.data.64.County`` (~338.55 MB, 1990 M01
through current preliminary month) using an explicit contact-email ``User-Agent`` required by
BLS download servers (default browser/generic UAs return HTTP 403).

Critical parsing details:
1. BLS flat files pad TSV headers and column values with trailing/leading whitespace -> every
   header and field is stripped via ``.strip()``.
2. ``series_id`` format: ``LAUCN{5-digit-FIPS}00000000{03|04|05|06}`` where:
   - ``03`` = ``unemployment_rate`` (percent, 0..100)
   - ``04`` = ``unemployed_count``
   - ``05`` = ``employed_count``
   - ``06`` = ``labor_force_count``
3. Streams line-by-line filtering ``year >= 2004`` and ``period in {"M10", "M11", "M13"}``
   (October pre-election, November election month, and Annual average), pivots cleanly to
   ``(county_fips_2022, Year, period)``, preserves preliminary ``P`` footnote flags, writes a
   compact ZSTD-3 Parquet + ``.sha256.json`` receipt, verifies the receipt, and shreds the
   transient ``338.6 MB`` raw file when ``shred_raw=True``.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from dataclasses import dataclass
import math
import os
from pathlib import Path
import re
from typing import Any

import httpx
from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa

from companions.common import (
    MIN_FREE_DISK_GIB,
    CompanionPaths,
    ConnectorTier,
    EntityGrain,
    assert_disk_headroom,
    fetch_with_content_guard,
    paths_for,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec, RelationshipSpec
from eavs.fips import STATE_FIPS_TO_ABBR
from eavs.io import apply_arrow_schema, file_sha256

CONNECTOR_NAME: str = "equity_public_bls_laus"
CONNECTOR_TIER: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "equity_public/bls_laus"

BLS_LAUS_COUNTY_URL: str = "https://download.bls.gov/pub/time.series/la/la.data.64.County"
BLS_RAW_FILENAME: str = "la.data.64.County"
BLS_PARQUET_FILENAME: str = "bls_laus_county_2004_present.parquet"

# BLS requires an explicit contact-email User-Agent (non-email and Mozilla UAs get HTTP 403).
BLS_CONTACT_USER_AGENT: str = "civictechdc-eavs-clc/1.0 (research@civictechdc.org)"

DEFAULT_MIN_YEAR: int = 2004
DEFAULT_TARGET_PERIODS: tuple[str, ...] = ("M10", "M11", "M13")

PERIOD_LABELS: dict[str, str] = {
    "M01": "january",
    "M02": "february",
    "M03": "march",
    "M04": "april",
    "M05": "may",
    "M06": "june",
    "M07": "july",
    "M08": "august",
    "M09": "september",
    "M10": "october",
    "M11": "november",
    "M12": "december",
    "M13": "annual",
}

MEASURE_CODE_TO_COL: dict[str, str] = {
    "03": "unemployment_rate",
    "04": "unemployed_count",
    "05": "employed_count",
    "06": "labor_force_count",
}

_LAUS_COUNTY_SERIES_RE = re.compile(r"^LAUCN(\d{5})00000000(0[3456])$")

BLS_LAUS_COUNTY_SCHEMA: pa.Schema = pa.schema(
    [
        ("county_fips_2022", pa.string()),
        ("state_fips", pa.string()),
        ("State_Abbr", pa.string()),
        ("Year", pa.int64()),
        ("period", pa.string()),
        ("period_label", pa.string()),
        ("unemployment_rate", pa.float64()),
        ("unemployed_count", pa.int64()),
        ("employed_count", pa.int64()),
        ("labor_force_count", pa.int64()),
        ("is_preliminary", pa.bool_()),
        ("footnote_codes", pa.string()),
    ]
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "bls_laus_county_2004_present": DatasetSpec(
        dataset_id="equity_public_bls_laus_county_2004_present",
        table_name="bls_laus_county_2004_present",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("county_fips_2022", "Year", "period"),
        relationships=(
            RelationshipSpec(
                from_columns=("county_fips_2022",),
                to_dataset="dim_county_2022",
                to_columns=("county_fips_2022",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description="Foreign key to single-PK dim_county_2022.",
            ),
            RelationshipSpec(
                from_columns=("State_Abbr",),
                to_dataset="dim_state",
                to_columns=("State_Abbr",),
                relationship_type="foreignKey",
                cardinality="many_to_one",
                description="Foreign key to single-PK dim_state.",
            ),
        ),
        concept_tags={"Year": "calendar-year", "state_fips": "state-fips"},
        physical_name=BLS_PARQUET_FILENAME,
        description=(
            "BLS Local Area Unemployment Statistics (LAUS) county-level unemployment rate, "
            "unemployed, employed, and labor force counts filtered to Year >= 2004 and "
            "October (M10), November (M11), and Annual (M13) periods."
        ),
        caveats=(
            "Not seasonally adjusted county LAUS series (LAUCN prefix).",
            "Rows with footnote code 'P' are preliminary estimates (is_preliminary=True) "
            "subject to annual BLS benchmarking.",
            "Missing/suppressed BLS '-' values are stored as null.",
        ),
        tags=("equity_public", "bls_laus", "labor_market"),
    ),
}


@dataclass(frozen=True)
class BlsLausBuildResult:
    """Outputs and diagnostics from :func:`run_bls_laus`."""

    paths: CompanionPaths
    parquet_path: Path
    receipt_path: Path
    row_count: int
    raw_lines_scanned: int
    max_year: int | None
    raw_shredded: bool


def parse_laus_series_id(series_id: str) -> tuple[str, str] | None:
    """Decode ``LAUCN{5-digit-FIPS}00000000{03|04|05|06}`` -> ``(county_fips, measure_code)``."""
    match = _LAUS_COUNTY_SERIES_RE.match(series_id.strip())
    if match is None:
        return None
    return match.group(1), match.group(2)


def _parse_bls_value(raw_val: str, *, as_int: bool) -> float | int | None:
    text = raw_val.strip()
    if not text or text == "-":
        return None
    try:
        fval = float(text)
    except ValueError:
        return None
    if not math.isfinite(fval):
        return None
    if as_int:
        rounded = round(fval)
        if abs(fval - rounded) < 1e-6:
            return int(rounded)
        return None
    return fval


def parse_bls_laus_file(
    laus_path: Path,
    *,
    min_year: int = DEFAULT_MIN_YEAR,
    periods: Sequence[str] = DEFAULT_TARGET_PERIODS,
) -> tuple[pd.DataFrame, int]:
    """Stream-parse padded BLS LAUS TSV file, filter year/periods, and pivot to county-period."""
    source_path = Path(laus_path)
    allowed_periods = {p.strip().upper() for p in periods}
    pivoted: dict[tuple[str, int, str], dict[str, Any]] = {}
    lines_scanned = 0

    with source_path.open("r", encoding="utf-8-sig", errors="replace") as fh:
        header_line = fh.readline()
        if not header_line:
            raise ValueError(f"Empty BLS LAUS file: {source_path}")
        header = [col.strip().lower() for col in header_line.rstrip("\r\n").split("\t")]
        idx = {name: i for i, name in enumerate(header)}
        required = {"series_id", "year", "period", "value"}
        missing = sorted(required - set(idx))
        if missing:
            raise ValueError(f"BLS LAUS file {source_path} missing required columns: {missing}.")

        i_series = idx["series_id"]
        i_year = idx["year"]
        i_period = idx["period"]
        i_value = idx["value"]
        i_foot = idx.get("footnote_codes")
        min_cols = max(i_series, i_year, i_period, i_value) + 1

        for raw_line in fh:
            lines_scanned += 1
            if not raw_line.strip():
                continue
            parts = raw_line.rstrip("\r\n").split("\t")
            if len(parts) < min_cols:
                continue

            period = parts[i_period].strip().upper()
            if period not in allowed_periods:
                continue

            year_str = parts[i_year].strip()
            if not year_str.isdigit():
                continue
            year_val = int(year_str)
            if year_val < min_year:
                continue

            decoded = parse_laus_series_id(parts[i_series])
            if decoded is None:
                continue
            county_fips, measure_code = decoded
            col_name = MEASURE_CODE_TO_COL[measure_code]
            is_count = measure_code != "03"
            parsed_val = _parse_bls_value(parts[i_value], as_int=is_count)

            foot_raw = parts[i_foot].strip() if (i_foot is not None and i_foot < len(parts)) else ""
            foot_tokens = [tok.strip().upper() for tok in re.split(r"[\s,]+", foot_raw) if tok]

            key = (county_fips, year_val, period)
            rec = pivoted.get(key)
            if rec is None:
                st_fips = county_fips[:2]
                rec = {
                    "county_fips_2022": county_fips,
                    "state_fips": st_fips,
                    "State_Abbr": STATE_FIPS_TO_ABBR.get(st_fips),
                    "Year": year_val,
                    "period": period,
                    "period_label": PERIOD_LABELS.get(period, period.lower()),
                    "unemployment_rate": np.nan,
                    "unemployed_count": None,
                    "employed_count": None,
                    "labor_force_count": None,
                    "is_preliminary": False,
                    "_footnotes": set(),
                }
                pivoted[key] = rec

            if parsed_val is not None:
                rec[col_name] = parsed_val
            if foot_tokens:
                rec["_footnotes"].update(foot_tokens)
                if "P" in foot_tokens:
                    rec["is_preliminary"] = True

    rows: list[dict[str, Any]] = []
    for key in sorted(pivoted):
        rec = pivoted[key]
        foots = sorted(rec.pop("_footnotes"))
        rec["footnote_codes"] = ",".join(foots) if foots else None
        rows.append(rec)

    df = apply_arrow_schema(pd.DataFrame(rows), BLS_LAUS_COUNTY_SCHEMA)
    return df, lines_scanned


def _resolve_bls_user_agent(user_agent: str | None) -> str:
    if user_agent and user_agent.strip():
        return user_agent.strip()
    env_ua = os.environ.get("BLS_USER_AGENT", "").strip()
    return env_ua or BLS_CONTACT_USER_AGENT


def run_bls_laus(
    *,
    data_dir: Path | None = None,
    raw_laus_path: Path | None = None,
    url: str = BLS_LAUS_COUNTY_URL,
    min_year: int = DEFAULT_MIN_YEAR,
    periods: Sequence[str] = DEFAULT_TARGET_PERIODS,
    user_agent: str | None = None,
    shred_raw: bool = True,
    min_free_gib: float = MIN_FREE_DISK_GIB,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
    timeout: float = 300.0,
) -> BlsLausBuildResult:
    """Stream-download BLS LAUS county file with contact UA, filter/pivot, verify, and shred."""
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    out_pq = paths.external_dir / BLS_PARQUET_FILENAME
    managed_raw = paths.raw_dir / BLS_RAW_FILENAME

    if offline and raw_laus_path is None and not managed_raw.is_file():
        rec = verify_parquet_receipt(out_pq)
        extra = rec.get("extra_meta") or {}
        logger.info(f"Offline mode reused receipt-verified BLS LAUS Parquet: {out_pq}")
        return BlsLausBuildResult(
            paths=paths,
            parquet_path=out_pq,
            receipt_path=out_pq.with_name(f"{out_pq.name}.sha256.json"),
            row_count=int(rec["row_count"]),
            raw_lines_scanned=int(extra.get("raw_lines_scanned", 0)),
            max_year=extra.get("max_year"),
            raw_shredded=False,
        )

    assert_disk_headroom(paths.external_dir, min_free_gib=min_free_gib)

    in_managed_raw = False
    if raw_laus_path is not None:
        raw_path = Path(raw_laus_path)
        raw_sha = file_sha256(raw_path)
        try:
            raw_path.resolve().relative_to(paths.raw_dir.resolve())
            in_managed_raw = True
        except ValueError:
            in_managed_raw = False
    else:
        effective_ua = _resolve_bls_user_agent(user_agent)
        raw_path, raw_sha = fetch_with_content_guard(
            url,
            managed_raw,
            tier=CONNECTOR_TIER,
            expected_kind="text",
            headers={"User-Agent": effective_ua, "Accept": "text/plain,*/*"},
            transport=transport,
            timeout=timeout,
            offline=offline,
            label="BLS LAUS County 64",
        )
        in_managed_raw = True

    raw_size_bytes = int(raw_path.stat().st_size)
    df, lines_scanned = parse_bls_laus_file(raw_path, min_year=min_year, periods=periods)
    max_year = int(df["Year"].max()) if not df.empty else None

    pq_path, rec_path = write_parquet_with_receipt(
        df,
        out_pq,
        source_urls=[url],
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256={raw_path.name: raw_sha},
        extra_meta={
            "connector": CONNECTOR_NAME,
            "min_year": min_year,
            "periods": list(periods),
            "max_year": max_year,
            "raw_lines_scanned": lines_scanned,
            "raw_size_bytes": raw_size_bytes,
        },
    )
    verify_parquet_receipt(pq_path)

    shredded = False
    if shred_raw and in_managed_raw and raw_path.is_file():
        raw_path.unlink()
        shredded = True
        logger.info(
            f"Shredded transient BLS LAUS raw file {raw_path.name} "
            f"({raw_size_bytes / (1024 * 1024):.1f} MiB, sha256={raw_sha[:12]}...) "
            "after Parquet receipt verification."
        )

    logger.success(
        f"BLS LAUS build complete: {len(df)} county-period rows (max_year={max_year}, "
        f"scanned {lines_scanned} lines) -> {pq_path}"
    )
    return BlsLausBuildResult(
        paths=paths,
        parquet_path=pq_path,
        receipt_path=rec_path,
        row_count=len(df),
        raw_lines_scanned=lines_scanned,
        max_year=max_year,
        raw_shredded=shredded,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Stream-filter BLS LAUS county unemployment series into Parquet."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root data directory.")
    parser.add_argument("--raw-laus", type=Path, default=None, help="Optional local LAUS file.")
    parser.add_argument("--min-year", type=int, default=DEFAULT_MIN_YEAR, help="Min year (2004).")
    parser.add_argument(
        "--keep-raw",
        action="store_true",
        help="Retain transient raw BLS LAUS file instead of shredding after verification.",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Offline mode: verify cached raw or receipt-backed Parquet without network.",
    )
    args = parser.parse_args(argv)
    run_bls_laus(
        data_dir=args.data_dir,
        raw_laus_path=args.raw_laus,
        min_year=args.min_year,
        shred_raw=not args.keep_raw,
        offline=args.skip_downloads,
    )


__all__ = [
    "BLS_CONTACT_USER_AGENT",
    "BLS_LAUS_COUNTY_SCHEMA",
    "BLS_LAUS_COUNTY_URL",
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "DEFAULT_MIN_YEAR",
    "DEFAULT_TARGET_PERIODS",
    "ENTITY_GRAIN",
    "MEASURE_CODE_TO_COL",
    "BlsLausBuildResult",
    "parse_bls_laus_file",
    "parse_laus_series_id",
    "run_bls_laus",
]

if __name__ == "__main__":
    main()
