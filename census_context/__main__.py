"""CLI orchestrator running all three substate census_context connectors and EAVS joins."""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from pathlib import Path

from loguru import logger
import pandas as pd

from census_context.config import (
    CENSUS_CONTEXT_RAW_DIR,
    CLEANED_DATA_DIR,
    ENRICHED_DATA_DIR,
    EXTERNAL_DATA_DIR,
    MANIFEST_PATH,
)
from census_context.cvap_county import (
    DEFAULT_ACS5_END_YEAR,
    build_county_cvap_5yr,
    join_county_cvap_to_eavs,
)
from census_context.openfema import (
    default_openfema_raw_path,
    fetch_pre_election_disasters,
    join_openfema_to_eavs,
)
from census_context.sec203 import (
    DEFAULT_DETERMINATION_YEAR,
    build_sec203_table,
    join_sec203_to_eavs,
)
from eavs.geo_bridge import GEO_BRIDGE_PATH, build_geo_bridge
from eavs.io import write_parquet_atomic

DEFAULT_YEAR: int = 2024
DEFAULT_OPENFEMA_DAYS_BEFORE: int = 95
DEFAULT_CENSUS_CONTEXT_OUT_DIR: Path = ENRICHED_DATA_DIR / "census_context"


def run_census_context_pipeline(
    *,
    year: int = DEFAULT_YEAR,
    days_before: int = DEFAULT_OPENFEMA_DAYS_BEFORE,
    acs_end_year: int = DEFAULT_ACS5_END_YEAR,
    determination_year: int = DEFAULT_DETERMINATION_YEAR,
    timeseries_parquet: Path = CLEANED_DATA_DIR / "timeseries.parquet",
    geo_bridge_parquet: Path | None = None,
    raw_dir: Path = CENSUS_CONTEXT_RAW_DIR,
    external_dir: Path = EXTERNAL_DATA_DIR,
    out_dir: Path = DEFAULT_CENSUS_CONTEXT_OUT_DIR,
    manifest_path: Path = MANIFEST_PATH,
    refresh_openfema: bool = False,
) -> dict[str, Path]:
    """Run ACS 5-yr County CVAP, VRA §203, and OpenFEMA v2 connectors + EAVS joins atomically."""
    year_int = int(year)
    days_int = int(days_before)

    ts_df = pd.read_parquet(Path(timeseries_parquet))
    ts_year = ts_df[pd.to_numeric(ts_df["Year"], errors="coerce") == year_int].copy()

    if geo_bridge_parquet is not None:
        bridge_df = pd.read_parquet(Path(geo_bridge_parquet))
    elif GEO_BRIDGE_PATH.exists():
        bridge_df = pd.read_parquet(GEO_BRIDGE_PATH)
    else:
        bridge_df = build_geo_bridge(ts_year, out_path=None)

    bridge_year = (
        bridge_df[pd.to_numeric(bridge_df["Year"], errors="coerce") == year_int].copy()
        if "Year" in bridge_df.columns
        else bridge_df.copy()
    )

    ext_root = Path(external_dir)
    out_root = Path(out_dir)
    raw_root = Path(raw_dir)

    # 1. ACS 5-yr County CVAP (B29001) + county-rollup-first EAVS join
    cvap_ext_path = ext_root / "county_cvap_5yr.parquet"
    cvap_df = build_county_cvap_5yr(
        acs_end_year=acs_end_year,
        raw_dir=raw_root,
        out_path=cvap_ext_path,
        manifest_path=manifest_path,
    )
    cvap_joined = join_county_cvap_to_eavs(cvap_df, ts_year, bridge_year, year=year_int)
    cvap_out = write_parquet_atomic(
        cvap_joined,
        out_root / f"cvap_5yr_county_{year_int}.parquet",
        single_row_group=True,
    )

    # 2. VRA Section 203 language coverage + 3-tier EAVS join
    sec_ext_path = ext_root / "vra_sec203.parquet"
    sec_df = build_sec203_table(
        determination_year=determination_year,
        raw_dir=raw_root,
        out_path=sec_ext_path,
        manifest_path=manifest_path,
    )
    sec_joined = join_sec203_to_eavs(sec_df, ts_year, bridge_year)
    sec_out = write_parquet_atomic(
        sec_joined,
        out_root / f"sec203_eavs_{year_int}.parquet",
        single_row_group=True,
    )

    # 3. OpenFEMA v2 pre-election disaster declarations + bitemporal county_fips_2020 join
    fema_ext_path = ext_root / "openfema_disasters.parquet"
    fema_raw_path = default_openfema_raw_path(year_int, days_int, raw_dir=raw_root)
    fema_df = fetch_pre_election_disasters(
        year=year_int,
        days_before=days_int,
        out_path=fema_ext_path,
        raw_cache_path=fema_raw_path,
        refresh=refresh_openfema,
        manifest_path=manifest_path,
    )
    fema_joined = join_openfema_to_eavs(
        fema_df,
        bridge_year,
        year=year_int,
        days_before=days_int,
    )
    fema_out = write_parquet_atomic(
        fema_joined,
        out_root / f"openfema_pre_election_{year_int}.parquet",
        single_row_group=True,
    )

    outputs = {
        "county_cvap_external": cvap_ext_path,
        "sec203_external": sec_ext_path,
        "openfema_external": fema_ext_path,
        "openfema_raw": fema_raw_path,
        "cvap_5yr_county": cvap_out,
        "sec203_eavs": sec_out,
        "openfema_pre_election": fema_out,
    }
    logger.success(
        f"census_context {year_int} complete: "
        f"CVAP ({len(cvap_joined):,} counties) -> {cvap_out}; "
        f"Sec203 ({len(sec_joined):,} rows) -> {sec_out}; "
        f"OpenFEMA ({len(fema_joined):,} rows) -> {fema_out}."
    )
    return outputs


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Run all three substate census_context connectors "
            "(ACS 5-yr County CVAP, VRA §203, OpenFEMA v2) and write EAVS joins atomically."
        )
    )
    parser.add_argument(
        "--year",
        type=int,
        default=DEFAULT_YEAR,
        help=f"Federal election year to join (default: {DEFAULT_YEAR}).",
    )
    parser.add_argument(
        "--days-before",
        type=int,
        default=DEFAULT_OPENFEMA_DAYS_BEFORE,
        help=(
            "Pre-election OpenFEMA window length in days "
            f"(default: {DEFAULT_OPENFEMA_DAYS_BEFORE})."
        ),
    )
    parser.add_argument(
        "--acs-end-year",
        type=int,
        default=DEFAULT_ACS5_END_YEAR,
        help=f"5-year ACS B29001 end year (default: {DEFAULT_ACS5_END_YEAR}).",
    )
    parser.add_argument(
        "--determination-year",
        type=int,
        default=DEFAULT_DETERMINATION_YEAR,
        help=f"VRA Section 203 determination year (default: {DEFAULT_DETERMINATION_YEAR}).",
    )
    parser.add_argument(
        "--timeseries-parquet",
        type=Path,
        default=CLEANED_DATA_DIR / "timeseries.parquet",
        help="Input cleaned EAVS timeseries Parquet path.",
    )
    parser.add_argument(
        "--geo-bridge-parquet",
        type=Path,
        default=None,
        help=(
            "Optional pre-built eavs_geo_bridge.parquet path "
            "(defaults to data/cleaned/eavs_geo_bridge.parquet if present, else auto-builds)."
        ),
    )
    parser.add_argument(
        "--raw-dir",
        type=Path,
        default=CENSUS_CONTEXT_RAW_DIR,
        help="Directory for cached raw Census/OpenFEMA source captures.",
    )
    parser.add_argument(
        "--external-dir",
        type=Path,
        default=EXTERNAL_DATA_DIR,
        help="Directory for external reference Parquet outputs.",
    )
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=DEFAULT_CENSUS_CONTEXT_OUT_DIR,
        help="Output directory for enriched EAVS join Parquet files.",
    )
    parser.add_argument(
        "--manifest",
        type=Path,
        default=MANIFEST_PATH,
        help="Path to census_context manifest.json.",
    )
    parser.add_argument(
        "--refresh-openfema",
        action="store_true",
        help="Force live OpenFEMA re-fetch even if raw JSON capture already exists.",
    )
    args = parser.parse_args(argv)
    run_census_context_pipeline(
        year=args.year,
        days_before=args.days_before,
        acs_end_year=args.acs_end_year,
        determination_year=args.determination_year,
        timeseries_parquet=args.timeseries_parquet,
        geo_bridge_parquet=args.geo_bridge_parquet,
        raw_dir=args.raw_dir,
        external_dir=args.external_dir,
        out_dir=args.out_dir,
        manifest_path=args.manifest,
        refresh_openfema=args.refresh_openfema,
    )


if __name__ == "__main__":
    main()
