"""Tier C stream-and-shred connector for 5-year ACS Table B18101 (Adult Disability Status).

Streams pipe-delimited U.S. Census Bureau 5-year ACS Summary File Table B18101
(``acsdt5y2024-b18101.dat``, ~86.30 MB) directly from ``www2.census.gov`` without an API key.

Exact B18101 adult (18+) cell definitions (verified against ``ACS20245YR_Table_Shells.txt``):
- Adult 18+ total population cells:
  - Male: ``B18101_E009`` (18-34), ``E012`` (35-64), ``E015`` (65-74), ``E018`` (75+)
  - Female: ``B18101_E028`` (18-34), ``E031`` (35-64), ``E034`` (65-74), ``E037`` (75+)
- Adult 18+ with-a-disability cells:
  - Male: ``B18101_E010`` (18-34), ``E013`` (35-64), ``E016`` (65-74), ``E019`` (75+)
  - Female: ``B18101_E029`` (18-34), ``E032`` (35-64), ``E035`` (65-74), ``E038`` (75+)

Extracts ``GEO_ID`` summary levels ``050`` (county -> 5-digit ``county_fips_2022``), ``250``
(AIANNH tribal areas -> ``aiannh_code``), and optionally ``040`` (state -> ``State_Abbr``),
emits compact ZSTD-3 Parquet files with sibling ``.sha256.json`` receipts, verifies receipts,
and shreds the transient ``> 50 MB`` raw ``.dat`` blob when ``shred_raw=True``.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
import csv
from dataclasses import dataclass
import math
from pathlib import Path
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
from companions.odcs import DatasetSpec
from eavs.fips import STATE_FIPS_TO_ABBR
from eavs.io import apply_arrow_schema, file_sha256

CONNECTOR_NAME: str = "equity_public_acs_b18101"
CONNECTOR_TIER: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "equity_public/acs_b18101"

ACS_END_YEAR: int = 2024
ACS_B18101_2024_URL: str = (
    "https://www2.census.gov/programs-surveys/acs/summary_file/2024/table-based-SF/"
    "data/5YRData/acsdt5y2024-b18101.dat"
)
ACS_B18101_RAW_FILENAME: str = "acsdt5y2024-b18101.dat"
COUNTY_PARQUET_FILENAME: str = "acs_b18101_county_2024.parquet"
AIANNH_PARQUET_FILENAME: str = "acs_b18101_aiannh_2024.parquet"
STATE_PARQUET_FILENAME: str = "acs_b18101_state_2024.parquet"

# Verified 2024 ACS B18101 Table Shell cell numbers (Sex by Age by Disability Status).
ADULT_TOTAL_CELLS: tuple[str, ...] = (
    "009",
    "012",
    "015",
    "018",
    "028",
    "031",
    "034",
    "037",
)
ADULT_DISABILITY_CELLS: tuple[str, ...] = (
    "010",
    "013",
    "016",
    "019",
    "029",
    "032",
    "035",
    "038",
)
ADULT_NO_DISABILITY_CELLS: tuple[str, ...] = (
    "011",
    "014",
    "017",
    "020",
    "030",
    "033",
    "036",
    "039",
)
ADULT_18_64_TOTAL_CELLS: tuple[str, ...] = ("009", "012", "028", "031")
ADULT_18_64_DISABILITY_CELLS: tuple[str, ...] = ("010", "013", "029", "032")
SENIOR_65PLUS_TOTAL_CELLS: tuple[str, ...] = ("015", "018", "034", "037")
SENIOR_65PLUS_DISABILITY_CELLS: tuple[str, ...] = ("016", "019", "035", "038")

_ACS_CONTROLLED_MOE_SENTINEL: int = -555555555

_SHARED_B18101_METRIC_FIELDS: tuple[tuple[str, pa.DataType], ...] = (
    ("acs_end_year", pa.int64()),
    ("total_noninst_pop_est", pa.int64()),
    ("total_noninst_pop_moe", pa.int64()),
    ("adult_pop_est", pa.int64()),
    ("adult_pop_moe", pa.float64()),
    ("adult_disability_est", pa.int64()),
    ("adult_disability_moe", pa.float64()),
    ("adult_no_disability_est", pa.int64()),
    ("adult_disability_rate", pa.float64()),
    ("adult_18_64_pop_est", pa.int64()),
    ("adult_18_64_disability_est", pa.int64()),
    ("adult_18_64_disability_rate", pa.float64()),
    ("senior_65plus_pop_est", pa.int64()),
    ("senior_65plus_disability_est", pa.int64()),
    ("senior_65plus_disability_rate", pa.float64()),
)

ACS_B18101_COUNTY_SCHEMA: pa.Schema = pa.schema(
    [
        ("county_fips_2022", pa.string()),
        ("state_fips", pa.string()),
        ("State_Abbr", pa.string()),
        ("geo_id", pa.string()),
        *_SHARED_B18101_METRIC_FIELDS,
    ]
)

ACS_B18101_AIANNH_SCHEMA: pa.Schema = pa.schema(
    [
        ("aiannh_code", pa.string()),
        ("geo_id", pa.string()),
        *_SHARED_B18101_METRIC_FIELDS,
    ]
)

ACS_B18101_STATE_SCHEMA: pa.Schema = pa.schema(
    [
        ("state_fips", pa.string()),
        ("State_Abbr", pa.string()),
        ("geo_id", pa.string()),
        *_SHARED_B18101_METRIC_FIELDS,
    ]
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "acs_b18101_county_2024": DatasetSpec(
        dataset_id="equity_public_acs_b18101_county_2024",
        table_name="acs_b18101_county_2024",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("county_fips_2022",),
        physical_name=COUNTY_PARQUET_FILENAME,
        description=(
            "5-year ACS 2020-2024 Table B18101 adult (18+) civilian noninstitutionalized "
            "disability counts, quadrature MOEs, and rates by county (SUMLEVEL 050)."
        ),
        caveats=(
            "B18101 universe is the civilian noninstitutionalized population (excludes nursing "
            "homes, correctional institutions, and active-duty military).",
            "Derived adult 18+ MOEs combine component 90% MOEs in quadrature; controlled "
            "estimate sentinel -555555555 contributes zero sampling variance.",
        ),
        tags=("equity_public", "acs_b18101", "disability"),
    ),
    "acs_b18101_aiannh_2024": DatasetSpec(
        dataset_id="equity_public_acs_b18101_aiannh_2024",
        table_name="acs_b18101_aiannh_2024",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("aiannh_code",),
        physical_name=AIANNH_PARQUET_FILENAME,
        description=(
            "5-year ACS 2020-2024 Table B18101 adult (18+) disability counts and rates by "
            "American Indian / Alaska Native / Native Hawaiian Area (SUMLEVEL 250)."
        ),
        caveats=(
            "AIANNH geographies (SUMLEVEL 250) can cross county and state boundaries.",
            "Small AIANNH areas can carry wide ACS 90% MOEs.",
        ),
        tags=("equity_public", "acs_b18101", "tribal", "disability"),
    ),
    "acs_b18101_state_2024": DatasetSpec(
        dataset_id="equity_public_acs_b18101_state_2024",
        table_name="acs_b18101_state_2024",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("state_fips",),
        physical_name=STATE_PARQUET_FILENAME,
        description=(
            "5-year ACS 2020-2024 Table B18101 adult (18+) disability counts and rates by "
            "state/DC/PR (SUMLEVEL 040)."
        ),
        tags=("equity_public", "acs_b18101", "disability"),
    ),
}


@dataclass(frozen=True)
class AcsB18101BuildResult:
    """Outputs and diagnostics from :func:`run_acs_b18101`."""

    paths: CompanionPaths
    county_parquet: Path
    county_receipt: Path
    aiannh_parquet: Path
    aiannh_receipt: Path
    state_parquet: Path | None
    state_receipt: Path | None
    county_rows: int
    aiannh_rows: int
    state_rows: int
    raw_shredded: bool


def _parse_acs_est(raw_val: str) -> int | None:
    text = raw_val.strip()
    if not text or text == ".":
        return None
    try:
        ival = int(text)
    except ValueError:
        try:
            fval = float(text)
        except ValueError:
            return None
        if not math.isfinite(fval) or fval != math.trunc(fval):
            return None
        ival = int(fval)
    return None if ival < 0 else ival


def _parse_acs_moe(raw_val: str) -> int | None:
    text = raw_val.strip()
    if not text or text == ".":
        return None
    try:
        ival = int(text)
    except ValueError:
        try:
            fval = float(text)
        except ValueError:
            return None
        if not math.isfinite(fval) or fval != math.trunc(fval):
            return None
        ival = int(fval)
    if ival == _ACS_CONTROLLED_MOE_SENTINEL:
        return 0
    return None if ival < 0 else ival


def _sum_cells(row: Sequence[str], indices: Sequence[int]) -> int | None:
    total = 0
    for idx in indices:
        val = _parse_acs_est(row[idx])
        if val is None:
            return None
        total += val
    return total


def _quadrature_moe(row: Sequence[str], indices: Sequence[int]) -> float | None:
    sq_sum = 0.0
    for idx in indices:
        val = _parse_acs_moe(row[idx])
        if val is None:
            return None
        sq_sum += float(val) * float(val)
    return math.sqrt(sq_sum)


def _safe_ratio(numer: int | None, denom: int | None) -> float:
    if numer is None or denom is None or denom <= 0:
        return float("nan")
    return float(numer) / float(denom)


def parse_acs_b18101_dat(
    dat_path: Path,
    *,
    acs_end_year: int = ACS_END_YEAR,
    include_state: bool = False,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, dict[str, int]]:
    """Stream-parse pipe-delimited ACS B18101 ``.dat`` into county, AIANNH, and state frames."""
    source_path = Path(dat_path)
    required_est_cols = {
        "B18101_E001",
        *(f"B18101_E{c}" for c in ADULT_TOTAL_CELLS),
        *(f"B18101_E{c}" for c in ADULT_DISABILITY_CELLS),
        *(f"B18101_E{c}" for c in ADULT_NO_DISABILITY_CELLS),
    }
    required_moe_cols = {
        "B18101_M001",
        *(f"B18101_M{c}" for c in ADULT_TOTAL_CELLS),
        *(f"B18101_M{c}" for c in ADULT_DISABILITY_CELLS),
    }

    county_rows: list[dict[str, Any]] = []
    aiannh_rows: list[dict[str, Any]] = []
    state_rows: list[dict[str, Any]] = []
    seen_county: set[str] = set()
    seen_aiannh: set[str] = set()
    seen_state: set[str] = set()
    raw_lines_scanned = 0

    with source_path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.reader(handle, delimiter="|")
        header = next(reader, None)
        if not header:
            raise ValueError(f"Empty ACS B18101 file: {source_path}")
        col_idx = {name.strip(): idx for idx, name in enumerate(header)}
        if "GEO_ID" not in col_idx:
            raise ValueError(f"ACS B18101 file {source_path} missing GEO_ID column.")
        missing = sorted((required_est_cols | required_moe_cols) - set(col_idx))
        if missing:
            raise ValueError(
                f"ACS B18101 file {source_path} missing required columns: {missing[:10]}."
            )

        geo_i = col_idx["GEO_ID"]
        e001_i = col_idx["B18101_E001"]
        m001_i = col_idx["B18101_M001"]
        adult_tot_e_i = [col_idx[f"B18101_E{c}"] for c in ADULT_TOTAL_CELLS]
        adult_tot_m_i = [col_idx[f"B18101_M{c}"] for c in ADULT_TOTAL_CELLS]
        adult_dis_e_i = [col_idx[f"B18101_E{c}"] for c in ADULT_DISABILITY_CELLS]
        adult_dis_m_i = [col_idx[f"B18101_M{c}"] for c in ADULT_DISABILITY_CELLS]
        adult_nodis_e_i = [col_idx[f"B18101_E{c}"] for c in ADULT_NO_DISABILITY_CELLS]
        adult_18_64_tot_i = [col_idx[f"B18101_E{c}"] for c in ADULT_18_64_TOTAL_CELLS]
        adult_18_64_dis_i = [col_idx[f"B18101_E{c}"] for c in ADULT_18_64_DISABILITY_CELLS]
        senior_tot_i = [col_idx[f"B18101_E{c}"] for c in SENIOR_65PLUS_TOTAL_CELLS]
        senior_dis_i = [col_idx[f"B18101_E{c}"] for c in SENIOR_65PLUS_DISABILITY_CELLS]
        max_idx = max(
            geo_i,
            e001_i,
            m001_i,
            *adult_tot_e_i,
            *adult_tot_m_i,
            *adult_dis_e_i,
            *adult_dis_m_i,
            *adult_nodis_e_i,
        )

        for line_no, row in enumerate(reader, start=2):
            raw_lines_scanned += 1
            if not row:
                continue
            geo_id = row[geo_i].strip()
            is_county = geo_id.startswith("0500000US")
            is_aiannh = geo_id.startswith("2500000US")
            is_state = include_state and geo_id.startswith("0400000US")
            if not (is_county or is_aiannh or is_state):
                continue
            if len(row) <= max_idx:
                raise ValueError(
                    f"Truncated ACS B18101 row at line {line_no} ({geo_id}) of {source_path}."
                )

            adult_pop = _sum_cells(row, adult_tot_e_i)
            adult_dis = _sum_cells(row, adult_dis_e_i)
            adult_nodis = _sum_cells(row, adult_nodis_e_i)
            a18_64_pop = _sum_cells(row, adult_18_64_tot_i)
            a18_64_dis = _sum_cells(row, adult_18_64_dis_i)
            sen_pop = _sum_cells(row, senior_tot_i)
            sen_dis = _sum_cells(row, senior_dis_i)

            metrics: dict[str, Any] = {
                "geo_id": geo_id,
                "acs_end_year": int(acs_end_year),
                "total_noninst_pop_est": _parse_acs_est(row[e001_i]),
                "total_noninst_pop_moe": _parse_acs_moe(row[m001_i]),
                "adult_pop_est": adult_pop,
                "adult_pop_moe": _quadrature_moe(row, adult_tot_m_i),
                "adult_disability_est": adult_dis,
                "adult_disability_moe": _quadrature_moe(row, adult_dis_m_i),
                "adult_no_disability_est": adult_nodis,
                "adult_disability_rate": _safe_ratio(adult_dis, adult_pop),
                "adult_18_64_pop_est": a18_64_pop,
                "adult_18_64_disability_est": a18_64_dis,
                "adult_18_64_disability_rate": _safe_ratio(a18_64_dis, a18_64_pop),
                "senior_65plus_pop_est": sen_pop,
                "senior_65plus_disability_est": sen_dis,
                "senior_65plus_disability_rate": _safe_ratio(sen_dis, sen_pop),
            }

            if is_county:
                fips5 = geo_id[len("0500000US") :]
                if len(fips5) != 5 or not fips5.isdigit():
                    raise ValueError(
                        f"Malformed county GEO_ID {geo_id!r} at line {line_no} of {source_path}."
                    )
                if fips5 in seen_county:
                    raise ValueError(f"Duplicate county FIPS {fips5!r} in {source_path}.")
                seen_county.add(fips5)
                st_fips = fips5[:2]
                county_rows.append(
                    {
                        "county_fips_2022": fips5,
                        "state_fips": st_fips,
                        "State_Abbr": STATE_FIPS_TO_ABBR.get(st_fips),
                        **metrics,
                    }
                )
            elif is_aiannh:
                aiannh_code = geo_id[len("2500000US") :].strip()
                if not aiannh_code:
                    raise ValueError(
                        f"Malformed AIANNH GEO_ID {geo_id!r} at line {line_no} of {source_path}."
                    )
                if aiannh_code in seen_aiannh:
                    raise ValueError(f"Duplicate AIANNH code {aiannh_code!r} in {source_path}.")
                seen_aiannh.add(aiannh_code)
                aiannh_rows.append({"aiannh_code": aiannh_code, **metrics})
            elif is_state:
                st_fips = geo_id[len("0400000US") :]
                if len(st_fips) != 2 or not st_fips.isdigit():
                    raise ValueError(
                        f"Malformed state GEO_ID {geo_id!r} at line {line_no} of {source_path}."
                    )
                if st_fips in seen_state:
                    raise ValueError(f"Duplicate state FIPS {st_fips!r} in {source_path}.")
                seen_state.add(st_fips)
                state_rows.append(
                    {
                        "state_fips": st_fips,
                        "State_Abbr": STATE_FIPS_TO_ABBR.get(st_fips),
                        **metrics,
                    }
                )

    county_df = apply_arrow_schema(pd.DataFrame(county_rows), ACS_B18101_COUNTY_SCHEMA)
    if not county_df.empty:
        county_df = county_df.sort_values("county_fips_2022", kind="mergesort").reset_index(
            drop=True
        )
    aiannh_df = apply_arrow_schema(pd.DataFrame(aiannh_rows), ACS_B18101_AIANNH_SCHEMA)
    if not aiannh_df.empty:
        aiannh_df = aiannh_df.sort_values("aiannh_code", kind="mergesort").reset_index(drop=True)
    state_df = apply_arrow_schema(pd.DataFrame(state_rows), ACS_B18101_STATE_SCHEMA)
    if not state_df.empty:
        state_df = state_df.sort_values("state_fips", kind="mergesort").reset_index(drop=True)

    # Replace non-finite float values cleanly
    for df in (county_df, aiannh_df, state_df):
        for col in (
            "adult_disability_rate",
            "adult_18_64_disability_rate",
            "senior_65plus_disability_rate",
        ):
            if col in df.columns and not df.empty:
                arr = df[col].to_numpy(dtype="float64", na_value=np.nan)
                if (~np.isfinite(arr)).any():
                    df[col] = pd.Series(
                        np.where(np.isfinite(arr), arr, np.nan),
                        index=df.index,
                        dtype=pd.ArrowDtype(pa.float64()),
                    )

    diagnostics = {
        "raw_lines_scanned": raw_lines_scanned,
        "county_rows": len(county_df),
        "aiannh_rows": len(aiannh_df),
        "state_rows": len(state_df),
    }
    return county_df, aiannh_df, state_df, diagnostics


def run_acs_b18101(
    *,
    data_dir: Path | None = None,
    raw_dat_path: Path | None = None,
    url: str = ACS_B18101_2024_URL,
    acs_end_year: int = ACS_END_YEAR,
    include_state: bool = False,
    shred_raw: bool = True,
    min_free_gib: float = MIN_FREE_DISK_GIB,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
    timeout: float = 180.0,
) -> AcsB18101BuildResult:
    """Stream-download ACS B18101 ``.dat``, write county & AIANNH Parquets, verify, and shred."""
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    out_county = paths.external_dir / COUNTY_PARQUET_FILENAME
    out_aiannh = paths.external_dir / AIANNH_PARQUET_FILENAME
    out_state = paths.external_dir / STATE_PARQUET_FILENAME
    managed_raw = paths.raw_dir / ACS_B18101_RAW_FILENAME

    if offline and raw_dat_path is None and not managed_raw.is_file():
        county_rec = verify_parquet_receipt(out_county)
        aiannh_rec = verify_parquet_receipt(out_aiannh)
        state_pq_res: Path | None = None
        state_rec_path: Path | None = None
        state_row_cnt = 0
        if include_state:
            st_rec = verify_parquet_receipt(out_state)
            state_pq_res = out_state
            state_rec_path = out_state.with_name(f"{out_state.name}.sha256.json")
            state_row_cnt = int(st_rec["row_count"])
        logger.info(
            f"Offline mode reused receipt-verified ACS B18101 Parquets: {out_county}, {out_aiannh}"
        )
        return AcsB18101BuildResult(
            paths=paths,
            county_parquet=out_county,
            county_receipt=out_county.with_name(f"{out_county.name}.sha256.json"),
            aiannh_parquet=out_aiannh,
            aiannh_receipt=out_aiannh.with_name(f"{out_aiannh.name}.sha256.json"),
            state_parquet=state_pq_res,
            state_receipt=state_rec_path,
            county_rows=int(county_rec["row_count"]),
            aiannh_rows=int(aiannh_rec["row_count"]),
            state_rows=state_row_cnt,
            raw_shredded=False,
        )

    assert_disk_headroom(paths.external_dir, min_free_gib=min_free_gib)

    in_managed_raw = False
    if raw_dat_path is not None:
        raw_path = Path(raw_dat_path)
        raw_sha = file_sha256(raw_path)
        try:
            raw_path.resolve().relative_to(paths.raw_dir.resolve())
            in_managed_raw = True
        except ValueError:
            in_managed_raw = False
    else:
        raw_path, raw_sha = fetch_with_content_guard(
            url,
            managed_raw,
            tier=CONNECTOR_TIER,
            expected_kind="text",
            transport=transport,
            timeout=timeout,
            offline=offline,
            label=f"ACS B18101 {acs_end_year} 5YR",
        )
        in_managed_raw = True

    raw_size_bytes = int(raw_path.stat().st_size)
    county_df, aiannh_df, state_df, diag = parse_acs_b18101_dat(
        raw_path,
        acs_end_year=acs_end_year,
        include_state=include_state,
    )

    extra_meta: dict[str, Any] = {
        "connector": CONNECTOR_NAME,
        "acs_end_year": acs_end_year,
        "raw_lines_scanned": diag["raw_lines_scanned"],
        "raw_size_bytes": raw_size_bytes,
    }
    raw_sha_map = {raw_path.name: raw_sha}

    county_pq, county_rec_p = write_parquet_with_receipt(
        county_df,
        out_county,
        source_urls=[url],
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_sha_map,
        extra_meta={**extra_meta, "sumlevel": "050"},
    )
    aiannh_pq, aiannh_rec_p = write_parquet_with_receipt(
        aiannh_df,
        out_aiannh,
        source_urls=[url],
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256=raw_sha_map,
        extra_meta={**extra_meta, "sumlevel": "250"},
    )
    verify_parquet_receipt(county_pq)
    verify_parquet_receipt(aiannh_pq)

    state_pq_out: Path | None = None
    state_rec_out: Path | None = None
    if include_state:
        state_pq_out, state_rec_out = write_parquet_with_receipt(
            state_df,
            out_state,
            source_urls=[url],
            entity_grain=ENTITY_GRAIN,
            tier=CONNECTOR_TIER,
            raw_sha256=raw_sha_map,
            extra_meta={**extra_meta, "sumlevel": "040"},
        )
        verify_parquet_receipt(state_pq_out)

    shredded = False
    if shred_raw and in_managed_raw and raw_path.is_file():
        raw_path.unlink()
        shredded = True
        logger.info(
            f"Shredded transient ACS B18101 raw blob {raw_path.name} "
            f"({raw_size_bytes / (1024 * 1024):.1f} MiB, sha256={raw_sha[:12]}...) "
            "after Parquet receipt verification."
        )

    logger.success(
        f"ACS B18101 build complete: county={len(county_df)}, aiannh={len(aiannh_df)}, "
        f"state={len(state_df)} (scanned {diag['raw_lines_scanned']} lines)."
    )
    return AcsB18101BuildResult(
        paths=paths,
        county_parquet=county_pq,
        county_receipt=county_rec_p,
        aiannh_parquet=aiannh_pq,
        aiannh_receipt=aiannh_rec_p,
        state_parquet=state_pq_out,
        state_receipt=state_rec_out,
        county_rows=len(county_df),
        aiannh_rows=len(aiannh_df),
        state_rows=len(state_df),
        raw_shredded=shredded,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Stream-parse 5-year ACS B18101 adult disability status into Parquet."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root data directory.")
    parser.add_argument("--raw-dat", type=Path, default=None, help="Optional local .dat path.")
    parser.add_argument(
        "--include-state",
        action="store_true",
        help="Also emit SUMLEVEL 040 state-level B18101 Parquet.",
    )
    parser.add_argument(
        "--keep-raw",
        action="store_true",
        help="Retain transient raw .dat file instead of shredding after verification.",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Offline mode: verify cached raw or receipt-backed Parquet without network.",
    )
    args = parser.parse_args(argv)
    run_acs_b18101(
        data_dir=args.data_dir,
        raw_dat_path=args.raw_dat,
        include_state=args.include_state,
        shred_raw=not args.keep_raw,
        offline=args.skip_downloads,
    )


__all__ = [
    "ACS_B18101_2024_URL",
    "ACS_B18101_AIANNH_SCHEMA",
    "ACS_B18101_COUNTY_SCHEMA",
    "ACS_B18101_STATE_SCHEMA",
    "ADULT_DISABILITY_CELLS",
    "ADULT_TOTAL_CELLS",
    "AcsB18101BuildResult",
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "parse_acs_b18101_dat",
    "run_acs_b18101",
]

if __name__ == "__main__":
    main()
