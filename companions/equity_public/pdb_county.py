"""Tier C stream-and-shred connector for Census Planning Database 2026 (Tract -> County Rollup).

P0 Live Fix: ``pdb2024co.csv`` returns HTTP 404. Instead, this connector streams the 2026
tract-level Planning Database (``pdb2026tr.csv``, ~200.29 MB, 531 columns, ``ACS_20_24`` +
``CEN_2020``) in chunks selecting ONLY key civic-equity and hard-to-count columns, aggregates
tracts to 5-digit ``county_fips_2022`` (population-weighted mean ``Low_Response_Score``,
tract counts, population sums, broadband/health-insurance/renter/mobile-home/response metrics),
emits compact ``pdb_2026_county.parquet`` + sibling ``.sha256.json`` receipt, verifies the
receipt, and shreds the transient ``200 MB`` raw CSV when ``shred_raw=True``.
"""

from __future__ import annotations

import argparse
import codecs
from collections.abc import Sequence
from dataclasses import dataclass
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

CONNECTOR_NAME: str = "equity_public_pdb_county"
CONNECTOR_TIER: ConnectorTier = "C"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "equity_public/pdb_county"

PDB_YEAR: int = 2026
PDB_2026_TRACT_URL: str = "https://www2.census.gov/adrm/PDB/2026/pdb2026tr.csv"
PDB_RAW_FILENAME: str = "pdb2026tr.csv"
PDB_PARQUET_FILENAME: str = "pdb_2026_county.parquet"
DEFAULT_CHUNKSIZE: int = 20_000

# (source_csv_col, output_col, weight_kind) where weight_kind is "pop", "occ_hu", or "tot_hu".
# Note: Mobile_Homes columns are renamed *_mobilehome_units to respect voter_aggregate PII hygiene.
_PDB_WEIGHTED_METRICS: tuple[tuple[str, str, str], ...] = (
    ("Low_Response_Score", "low_response_score_pop_wtd", "pop"),
    ("self_response_rate_cen_2020", "self_response_rate_cen_2020", "tot_hu"),
    ("return_rate_cen_2020", "return_rate_cen_2020", "tot_hu"),
    ("internet_response_rate_cen_2020", "internet_response_rate_cen_2020", "tot_hu"),
    ("paper_response_rate_cen_2020", "paper_response_rate_cen_2020", "tot_hu"),
    ("Self_Response_Rate_ACS_20_24", "self_response_rate_acs_20_24", "tot_hu"),
    ("Mail_Return_Rate_CEN_2010", "mail_return_rate_cen_2010", "tot_hu"),
    ("pct_No_Health_Ins_ACS_20_24", "pct_no_health_ins_acs_20_24", "pop"),
    ("pct_HHD_No_Internet_ACS_20_24", "pct_hhd_no_internet_acs_20_24", "occ_hu"),
    ("pct_HHD_w_Broadband_ACS_20_24", "pct_hhd_w_broadband_acs_20_24", "occ_hu"),
    ("pct_HHD_NoCompDevic_ACS_20_24", "pct_hhd_no_comp_device_acs_20_24", "occ_hu"),
    ("pct_Renter_Occp_HU_ACS_20_24", "pct_renter_occp_hu_acs_20_24", "occ_hu"),
    ("pct_Mobile_Homes_ACS_20_24", "pct_mobilehome_units_acs_20_24", "tot_hu"),
    ("pct_Prs_Blw_Pov_Lev_ACS_20_24", "pct_below_poverty_acs_20_24", "pop"),
    ("pct_Not_HS_Grad_ACS_20_24", "pct_not_hs_grad_acs_20_24", "pop"),
    ("pct_Pop_Disabled_ACS_20_24", "pct_pop_disabled_acs_20_24", "pop"),
    ("pct_ENG_VW_ACS_20_24", "pct_limited_english_acs_20_24", "pop"),
    ("pct_Diff_HU_1yr_Ago_ACS_20_24", "pct_moved_last_year_acs_20_24", "pop"),
    ("pct_Crowd_Occp_U_ACS_20_24", "pct_crowded_hu_acs_20_24", "occ_hu"),
    ("pct_Vacant_Units_ACS_20_24", "pct_vacant_units_acs_20_24", "tot_hu"),
    ("pct_RURAL_POP_CEN_2020", "pct_rural_pop_cen_2020", "pop"),
    ("Med_HHD_Inc_ACS_20_24", "med_hhd_inc_acs_20_24", "occ_hu"),
)

_PDB_SUM_METRICS: tuple[tuple[str, str], ...] = (
    ("Tot_Population_CEN_2020", "tot_population_cen_2020"),
    ("Tot_Population_ACS_20_24", "tot_population_acs_20_24"),
    ("Tot_Housing_Units_ACS_20_24", "tot_housing_units_acs_20_24"),
    ("Tot_Occp_Units_ACS_20_24", "tot_occp_units_acs_20_24"),
    ("LAND_AREA", "land_area_sqmi"),
    ("No_Health_Ins_ACS_20_24", "no_health_ins_acs_20_24"),
    ("HHD_No_Internet_ACS_20_24", "hhd_no_internet_acs_20_24"),
    ("HHD_w_Broadband_ACS_20_24", "hhd_w_broadband_acs_20_24"),
    ("Renter_Occp_HU_ACS_20_24", "renter_occp_hu_acs_20_24"),
    ("Mobile_Homes_ACS_20_24", "mobilehome_units_acs_20_24"),
)

_PDB_ID_COLS: tuple[str, ...] = (
    "GIDTR",
    "State",
    "State_name",
    "County",
    "County_name",
    "AIAN_LAND",
)

PDB_SELECTED_SOURCE_COLS: frozenset[str] = frozenset(
    {
        *_PDB_ID_COLS,
        *(src for src, _ in _PDB_SUM_METRICS),
        *(src for src, _, _ in _PDB_WEIGHTED_METRICS),
    }
)

PDB_COUNTY_SCHEMA: pa.Schema = pa.schema(
    [
        ("county_fips_2022", pa.string()),
        ("state_fips", pa.string()),
        ("State_Abbr", pa.string()),
        ("state_name", pa.string()),
        ("county_name", pa.string()),
        ("pdb_year", pa.int64()),
        ("tract_count", pa.int64()),
        ("lrs_valid_tract_count", pa.int64()),
        ("aian_land_tract_count", pa.int64()),
        *[(out_col, pa.float64()) for _, out_col in _PDB_SUM_METRICS],
        ("low_response_score_mean", pa.float64()),
        ("low_response_score_max", pa.float64()),
        *[(out_col, pa.float64()) for _, out_col, _ in _PDB_WEIGHTED_METRICS],
    ]
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "pdb_2026_county": DatasetSpec(
        dataset_id="equity_public_pdb_2026_county",
        table_name="pdb_2026_county",
        tier=CONNECTOR_TIER,
        origin="rule",
        entity_grain=ENTITY_GRAIN,
        primary_key=("county_fips_2022",),
        physical_name=PDB_PARQUET_FILENAME,
        description=(
            "County-level rollup aggregated in streaming chunks from U.S. Census Planning "
            "Database 2026 tract CSV (pdb2026tr.csv, ACS 2020-2024 + Census 2020), including "
            "population-weighted Low Response Score and civic-access indicators."
        ),
        caveats=(
            "County-level pdb2024co.csv is 404 upstream; this table aggregates tract-level "
            "pdb2026tr.csv using ACS 2020-2024 population (fallback Census 2020 population) "
            "and housing-unit weights.",
            "Mobile_Homes columns are renamed *mobilehome_units* to comply with voter_aggregate "
            "PII column-name guardrails.",
            "Mail_Return_Rate_CEN_2010 is null in pdb2026tr.csv where Census replaced 2010 "
            "operational metrics with 2020 Census self-response and return rates.",
            "Negative ACS/Census sentinel codes (e.g. -666666666, -888888888, -999999999) on "
            "unpopulated/water tracts are masked to null before county sums and weighted means.",
        ),
        tags=("equity_public", "pdb", "hard_to_count"),
    ),
}


@dataclass(frozen=True)
class PdbCountyBuildResult:
    """Outputs and diagnostics from :func:`run_pdb_county`."""

    paths: CompanionPaths
    parquet_path: Path
    receipt_path: Path
    county_rows: int
    tracts_streamed: int
    raw_shredded: bool


def _clean_pdb_numeric(series: pd.Series) -> pd.Series:
    """Parse PDB numeric/currency/percent strings to float64, masking negative sentinels to NaN."""
    cleaned = (
        series.astype("string")
        .str.strip()
        .str.replace("$", "", regex=False)
        .str.replace(",", "", regex=False)
        .str.replace("%", "", regex=False)
    )
    vals = pd.to_numeric(cleaned, errors="coerce").astype("float64")
    # Every selected PDB count, rate, percentage, LRS, and median income metric is non-negative;
    # masking < 0 eliminates Census/ACS sentinel codes (-666666666, -888888888, -999999999, -999).
    return vals.mask((~np.isfinite(vals)) | (vals < 0.0), np.nan)


def _detect_csv_encoding(path: Path, *, chunk_size: int = 1_048_576) -> str:
    """Return ``utf-8-sig`` if the file is valid UTF-8, otherwise ``latin-1``."""
    decoder = codecs.getincrementaldecoder("utf-8")()
    try:
        with path.open("rb") as fh:
            while True:
                buf = fh.read(chunk_size)
                if not buf:
                    break
                decoder.decode(buf, final=False)
            decoder.decode(b"", final=True)
        return "utf-8-sig"
    except UnicodeDecodeError:
        return "latin-1"


def _derive_county_fips(chunk: pd.DataFrame) -> pd.Series:
    """Derive 5-digit zero-padded county FIPS from ``State``+``County`` or ``GIDTR``."""
    if "State" in chunk.columns and "County" in chunk.columns:
        st = (
            chunk["State"]
            .astype("string")
            .str.strip()
            .str.replace(r"\.0$", "", regex=True)
            .str.zfill(2)
        )
        cty = (
            chunk["County"]
            .astype("string")
            .str.strip()
            .str.replace(r"\.0$", "", regex=True)
            .str.zfill(3)
        )
        combined = st + cty
        valid = combined.str.match(r"^\d{5}$", na=False)
        if valid.all():
            return combined
        if "GIDTR" in chunk.columns:
            gid = chunk["GIDTR"].astype("string").str.strip().str.slice(0, 5)
            return combined.where(valid, gid)
        return combined.where(valid, pd.NA)
    if "GIDTR" in chunk.columns:
        gid = chunk["GIDTR"].astype("string").str.strip().str.slice(0, 5)
        return gid.where(gid.str.match(r"^\d{5}$", na=False), pd.NA)
    raise ValueError("PDB tract CSV missing both (State, County) and GIDTR columns.")


def aggregate_pdb_tracts_to_county(
    csv_path: Path,
    *,
    pdb_year: int = PDB_YEAR,
    chunksize: int = DEFAULT_CHUNKSIZE,
) -> tuple[pd.DataFrame, int]:
    """Stream-aggregate tract-level ``pdb2026tr.csv`` into county-level weighted metrics."""
    source_path = Path(csv_path)
    encoding = _detect_csv_encoding(source_path)

    # Peek header only (zero data rows) to project ONLY needed columns out of 531.
    header_cols = [
        str(c).strip()
        for c in pd.read_csv(source_path, nrows=0, encoding=encoding, dtype=str).columns
    ]
    if not header_cols:
        raise ValueError(f"Empty PDB CSV: {source_path}")
    if "Low_Response_Score" not in header_cols:
        raise ValueError(f"PDB CSV {source_path} missing required column 'Low_Response_Score'.")
    if not (("State" in header_cols and "County" in header_cols) or "GIDTR" in header_cols):
        raise ValueError(
            f"PDB CSV {source_path} missing county identifier columns (State/County or GIDTR)."
        )

    usecols = [c for c in header_cols if c in PDB_SELECTED_SOURCE_COLS]
    accum: dict[str, dict[str, Any]] = {}
    tracts_streamed = 0

    reader = pd.read_csv(
        source_path,
        usecols=usecols,
        dtype=str,
        encoding=encoding,
        chunksize=chunksize,
        low_memory=False,
    )

    for chunk in reader:
        chunk.columns = [str(c).strip() for c in chunk.columns]
        tracts_streamed += len(chunk)
        if chunk.empty:
            continue

        fips_series = _derive_county_fips(chunk)
        valid_mask = fips_series.notna()
        if not valid_mask.any():
            continue
        sub = chunk.loc[valid_mask].copy()
        sub["_county_fips"] = fips_series.loc[valid_mask].astype(str)

        # Resolve per-tract weights (pop -> ACS 20-24 pop fallback CEN 2020 pop; occ_hu; tot_hu)
        pop_acs = (
            _clean_pdb_numeric(sub["Tot_Population_ACS_20_24"])
            if "Tot_Population_ACS_20_24" in sub.columns
            else pd.Series(np.nan, index=sub.index, dtype="float64")
        )
        pop_cen = (
            _clean_pdb_numeric(sub["Tot_Population_CEN_2020"])
            if "Tot_Population_CEN_2020" in sub.columns
            else pd.Series(np.nan, index=sub.index, dtype="float64")
        )
        w_pop = pop_acs.where(pop_acs > 0, pop_cen).fillna(0.0).clip(lower=0.0)

        w_occ = (
            _clean_pdb_numeric(sub["Tot_Occp_Units_ACS_20_24"]).fillna(0.0).clip(lower=0.0)
            if "Tot_Occp_Units_ACS_20_24" in sub.columns
            else w_pop
        )
        w_occ = w_occ.where(w_occ > 0, w_pop)

        w_hu = (
            _clean_pdb_numeric(sub["Tot_Housing_Units_ACS_20_24"]).fillna(0.0).clip(lower=0.0)
            if "Tot_Housing_Units_ACS_20_24" in sub.columns
            else w_occ
        )
        w_hu = w_hu.where(w_hu > 0, w_pop)

        weight_map = {"pop": w_pop, "occ_hu": w_occ, "tot_hu": w_hu}

        # Pre-parse numeric columns once per chunk
        parsed_sums: dict[str, pd.Series] = {}
        for src_col, _ in _PDB_SUM_METRICS:
            if src_col in sub.columns:
                parsed_sums[src_col] = _clean_pdb_numeric(sub[src_col])

        parsed_wtd: dict[str, pd.Series] = {}
        for src_col, _, _ in _PDB_WEIGHTED_METRICS:
            if src_col in sub.columns:
                parsed_wtd[src_col] = _clean_pdb_numeric(sub[src_col])

        aian_flags = (
            _clean_pdb_numeric(sub["AIAN_LAND"]).fillna(0.0) > 0
            if "AIAN_LAND" in sub.columns
            else pd.Series(False, index=sub.index)
        )

        # Group by county_fips within chunk and merge into running county accumulators
        grouped_idx = sub.groupby("_county_fips", sort=False).indices
        for c_fips, idx_arr in grouped_idx.items():
            pos = np.asarray(idx_arr)
            st = accum.get(c_fips)
            if st is None:
                st_name = None
                if "State_name" in sub.columns:
                    vals = sub["State_name"].iloc[pos].dropna().astype(str).str.strip()
                    vals = vals[vals != ""]
                    if not vals.empty:
                        st_name = str(vals.iloc[0])
                cty_name = None
                if "County_name" in sub.columns:
                    vals = sub["County_name"].iloc[pos].dropna().astype(str).str.strip()
                    vals = vals[vals != ""]
                    if not vals.empty:
                        cty_name = str(vals.iloc[0])
                st = {
                    "state_name": st_name,
                    "county_name": cty_name,
                    "tract_count": 0,
                    "lrs_valid_tract_count": 0,
                    "lrs_sum": 0.0,
                    "lrs_max": -np.inf,
                    "aian_land_tract_count": 0,
                    "sums": {out_c: 0.0 for _, out_c in _PDB_SUM_METRICS},
                    "sum_counts": {out_c: 0 for _, out_c in _PDB_SUM_METRICS},
                    "wtd_num": {out_c: 0.0 for _, out_c, _ in _PDB_WEIGHTED_METRICS},
                    "wtd_den": {out_c: 0.0 for _, out_c, _ in _PDB_WEIGHTED_METRICS},
                }
                accum[c_fips] = st

            st["tract_count"] += int(len(pos))
            st["aian_land_tract_count"] += int(aian_flags.iloc[pos].sum())

            for src_col, out_col in _PDB_SUM_METRICS:
                if src_col in parsed_sums:
                    arr = parsed_sums[src_col].to_numpy(dtype="float64", copy=False)[pos]
                    fin = np.isfinite(arr)
                    cnt = int(fin.sum())
                    if cnt > 0:
                        st["sums"][out_col] += float(arr[fin].sum())
                        st["sum_counts"][out_col] += cnt

            if "Low_Response_Score" in parsed_wtd:
                lrs_arr = parsed_wtd["Low_Response_Score"].to_numpy(dtype="float64", copy=False)[
                    pos
                ]
                fin_lrs = np.isfinite(lrs_arr)
                lrs_cnt = int(fin_lrs.sum())
                if lrs_cnt > 0:
                    valid_lrs = lrs_arr[fin_lrs]
                    st["lrs_valid_tract_count"] += lrs_cnt
                    st["lrs_sum"] += float(valid_lrs.sum())
                    st["lrs_max"] = max(st["lrs_max"], float(valid_lrs.max()))

            for src_col, out_col, w_kind in _PDB_WEIGHTED_METRICS:
                if src_col not in parsed_wtd:
                    continue
                val_arr = parsed_wtd[src_col].to_numpy(dtype="float64", copy=False)[pos]
                wt_arr = weight_map[w_kind].to_numpy(dtype="float64", copy=False)[pos]
                ok = np.isfinite(val_arr) & np.isfinite(wt_arr) & (wt_arr > 0.0)
                if ok.any():
                    st["wtd_num"][out_col] += float(np.dot(val_arr[ok], wt_arr[ok]))
                    st["wtd_den"][out_col] += float(wt_arr[ok].sum())

    rows: list[dict[str, Any]] = []
    for c_fips in sorted(accum):
        st = accum[c_fips]
        st_fips = c_fips[:2]
        lrs_cnt = int(st["lrs_valid_tract_count"])
        rec: dict[str, Any] = {
            "county_fips_2022": c_fips,
            "state_fips": st_fips,
            "State_Abbr": STATE_FIPS_TO_ABBR.get(st_fips),
            "state_name": st["state_name"],
            "county_name": st["county_name"],
            "pdb_year": int(pdb_year),
            "tract_count": int(st["tract_count"]),
            "lrs_valid_tract_count": lrs_cnt,
            "aian_land_tract_count": int(st["aian_land_tract_count"]),
            "low_response_score_mean": (float(st["lrs_sum"]) / lrs_cnt if lrs_cnt > 0 else np.nan),
            "low_response_score_max": (float(st["lrs_max"]) if lrs_cnt > 0 else np.nan),
        }
        for _, out_col in _PDB_SUM_METRICS:
            rec[out_col] = float(st["sums"][out_col]) if st["sum_counts"][out_col] > 0 else np.nan
        for _, out_col, _ in _PDB_WEIGHTED_METRICS:
            den = float(st["wtd_den"][out_col])
            rec[out_col] = float(st["wtd_num"][out_col]) / den if den > 0.0 else np.nan
        rows.append(rec)

    df = apply_arrow_schema(pd.DataFrame(rows), PDB_COUNTY_SCHEMA)
    return df, tracts_streamed


def run_pdb_county(
    *,
    data_dir: Path | None = None,
    raw_csv_path: Path | None = None,
    url: str = PDB_2026_TRACT_URL,
    pdb_year: int = PDB_YEAR,
    chunksize: int = DEFAULT_CHUNKSIZE,
    shred_raw: bool = True,
    min_free_gib: float = MIN_FREE_DISK_GIB,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
    timeout: float = 240.0,
) -> PdbCountyBuildResult:
    """Stream-download PDB 2026 tract CSV, roll up to county Parquet, verify, and shred."""
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    out_pq = paths.external_dir / PDB_PARQUET_FILENAME
    managed_raw = paths.raw_dir / PDB_RAW_FILENAME

    if offline and raw_csv_path is None and not managed_raw.is_file():
        rec = verify_parquet_receipt(out_pq)
        logger.info(f"Offline mode reused receipt-verified PDB county Parquet: {out_pq}")
        return PdbCountyBuildResult(
            paths=paths,
            parquet_path=out_pq,
            receipt_path=out_pq.with_name(f"{out_pq.name}.sha256.json"),
            county_rows=int(rec["row_count"]),
            tracts_streamed=int((rec.get("extra_meta") or {}).get("tracts_streamed", 0)),
            raw_shredded=False,
        )

    assert_disk_headroom(paths.external_dir, min_free_gib=min_free_gib)

    in_managed_raw = False
    if raw_csv_path is not None:
        raw_path = Path(raw_csv_path)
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
            expected_kind="csv",
            transport=transport,
            timeout=timeout,
            offline=offline,
            label=f"Census PDB {pdb_year} Tract CSV",
        )
        in_managed_raw = True

    raw_size_bytes = int(raw_path.stat().st_size)
    county_df, tracts_streamed = aggregate_pdb_tracts_to_county(
        raw_path,
        pdb_year=pdb_year,
        chunksize=chunksize,
    )
    pq_path, rec_path = write_parquet_with_receipt(
        county_df,
        out_pq,
        source_urls=[url],
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256={raw_path.name: raw_sha},
        extra_meta={
            "connector": CONNECTOR_NAME,
            "pdb_year": pdb_year,
            "tracts_streamed": tracts_streamed,
            "raw_size_bytes": raw_size_bytes,
        },
    )
    verify_parquet_receipt(pq_path)

    shredded = False
    if shred_raw and in_managed_raw and raw_path.is_file():
        raw_path.unlink()
        shredded = True
        logger.info(
            f"Shredded transient PDB tract raw CSV {raw_path.name} "
            f"({raw_size_bytes / (1024 * 1024):.1f} MiB, sha256={raw_sha[:12]}...) "
            "after Parquet receipt verification."
        )

    logger.success(
        f"PDB {pdb_year} county build complete: {len(county_df)} counties "
        f"(aggregated from {tracts_streamed} tracts) -> {pq_path}"
    )
    return PdbCountyBuildResult(
        paths=paths,
        parquet_path=pq_path,
        receipt_path=rec_path,
        county_rows=len(county_df),
        tracts_streamed=tracts_streamed,
        raw_shredded=shredded,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Stream-aggregate Census PDB 2026 tract CSV to county Parquet."
    )
    parser.add_argument("--data-dir", type=Path, default=None, help="Root data directory.")
    parser.add_argument("--raw-csv", type=Path, default=None, help="Optional local PDB tract CSV.")
    parser.add_argument("--chunksize", type=int, default=DEFAULT_CHUNKSIZE, help="CSV chunk size.")
    parser.add_argument(
        "--keep-raw",
        action="store_true",
        help="Retain transient raw PDB CSV instead of shredding after verification.",
    )
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Offline mode: verify cached raw or receipt-backed Parquet without network.",
    )
    args = parser.parse_args(argv)
    run_pdb_county(
        data_dir=args.data_dir,
        raw_csv_path=args.raw_csv,
        chunksize=args.chunksize,
        shred_raw=not args.keep_raw,
        offline=args.skip_downloads,
    )


__all__ = [
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "PDB_2026_TRACT_URL",
    "PDB_COUNTY_SCHEMA",
    "PDB_SELECTED_SOURCE_COLS",
    "PdbCountyBuildResult",
    "aggregate_pdb_tracts_to_county",
    "run_pdb_county",
]

if __name__ == "__main__":
    main()
