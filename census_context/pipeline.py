"""Public pipeline orchestrator running all three canonical census_context connectors."""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from pathlib import Path

import httpx
from loguru import logger

from census_context.config import (
    CENSUS_CONTEXT_RAW_DIR,
    EXTERNAL_DATA_DIR,
    MANIFEST_PATH,
    load_manifest,
    manifest_asset_raw_path,
)
from census_context.cvap_county import (
    DEFAULT_ACS5_END_YEAR,
    build_county_cvap_5yr,
)
from census_context.openfema import (
    DEFAULT_PRE_ELECTION_DAYS,
    default_openfema_raw_path,
    fetch_pre_election_disasters,
)
from census_context.sec203 import (
    DEFAULT_DETERMINATION_YEAR,
    build_sec203_table,
)
from eavs.download import blocked_network_transport

DEFAULT_YEAR: int = 2024


def ensure_cached_raw(
    *,
    year: int = DEFAULT_YEAR,
    days_before: int = DEFAULT_PRE_ELECTION_DAYS,
    acs_end_year: int | None = None,
    sec203_year: int = DEFAULT_DETERMINATION_YEAR,
    raw_dir: Path | None = None,
    manifest_path: Path = MANIFEST_PATH,
) -> dict[str, Path]:
    """Verify all three cached raw census_context inputs exist locally; fail closed if absent."""
    if isinstance(year, bool):
        raise ValueError(f"year must be an integer, got bool {year!r}.")
    if isinstance(days_before, bool) or int(days_before) < 0:
        raise ValueError(f"days_before must be a non-negative integer, got {days_before!r}.")
    if acs_end_year is not None and isinstance(acs_end_year, bool):
        raise ValueError(f"acs_end_year must be an integer, got bool {acs_end_year!r}.")
    if isinstance(sec203_year, bool):
        raise ValueError(f"sec203_year must be an integer, got bool {sec203_year!r}.")

    raw_root = Path(CENSUS_CONTEXT_RAW_DIR if raw_dir is None else raw_dir)
    manifest = load_manifest(manifest_path)
    acs_yr = int(DEFAULT_ACS5_END_YEAR if acs_end_year is None else acs_end_year)
    sec_yr = int(sec203_year)

    paths = {
        "acs5_b29001": manifest_asset_raw_path(
            f"acs5_b29001_{acs_yr}",
            raw_dir=raw_root,
            manifest_path=manifest_path,
            manifest=manifest,
            key_prefix="acs5_b29001_",
        ),
        "vra_sec203": manifest_asset_raw_path(
            f"vra_sec203_{sec_yr}",
            raw_dir=raw_root,
            manifest_path=manifest_path,
            manifest=manifest,
            key_prefix="vra_sec203_",
        ),
        "openfema": default_openfema_raw_path(int(year), int(days_before), raw_dir=raw_root),
    }
    missing = [str(path) for path in paths.values() if not path.is_file()]
    if missing:
        raise FileNotFoundError(
            "Missing cached census_context raw file(s) required for --skip-downloads: "
            f"{missing}. Run without --skip-downloads (or `just census-context`) first."
        )
    return paths


def run_census_context_pipeline(
    *,
    year: int = DEFAULT_YEAR,
    days_before: int = DEFAULT_PRE_ELECTION_DAYS,
    acs_end_year: int = DEFAULT_ACS5_END_YEAR,
    determination_year: int = DEFAULT_DETERMINATION_YEAR,
    raw_dir: Path = CENSUS_CONTEXT_RAW_DIR,
    external_dir: Path = EXTERNAL_DATA_DIR,
    manifest_path: Path = MANIFEST_PATH,
    refresh_openfema: bool = False,
    skip_downloads: bool = False,
) -> dict[str, Path]:
    """Build canonical external ACS 5-yr County CVAP, VRA §203, and OpenFEMA v2 Parquets."""
    if skip_downloads and refresh_openfema:
        raise ValueError(
            "Conflicting flags: --skip-downloads cannot be combined with --refresh-openfema."
        )

    year_int = int(year)
    days_int = int(days_before)
    ext_root = Path(external_dir)
    raw_root = Path(raw_dir)

    offline_transport: httpx.BaseTransport | None = None
    if skip_downloads:
        ensure_cached_raw(
            year=year_int,
            days_before=days_int,
            acs_end_year=acs_end_year,
            sec203_year=determination_year,
            raw_dir=raw_root,
            manifest_path=manifest_path,
        )
        offline_transport = blocked_network_transport()

    # 1. Canonical ACS 5-yr County CVAP (B29001)
    cvap_ext_path = ext_root / "county_cvap_5yr.parquet"
    cvap_df = build_county_cvap_5yr(
        acs_end_year=acs_end_year,
        raw_dir=raw_root,
        out_path=cvap_ext_path,
        manifest_path=manifest_path,
        transport=offline_transport,
        offline=skip_downloads,
    )

    # 2. Canonical VRA Section 203 language coverage
    sec_ext_path = ext_root / "vra_sec203.parquet"
    sec_df = build_sec203_table(
        determination_year=determination_year,
        raw_dir=raw_root,
        out_path=sec_ext_path,
        manifest_path=manifest_path,
        transport=offline_transport,
        offline=skip_downloads,
    )

    # 3. Canonical OpenFEMA v2 pre-election disaster declarations
    fema_ext_path = ext_root / "openfema_disasters.parquet"
    fema_raw_path = default_openfema_raw_path(year_int, days_int, raw_dir=raw_root)
    fema_df = fetch_pre_election_disasters(
        year=year_int,
        days_before=days_int,
        out_path=fema_ext_path,
        raw_cache_path=fema_raw_path,
        refresh=False if skip_downloads else refresh_openfema,
        offline=skip_downloads,
        manifest_path=manifest_path,
        transport=offline_transport,
    )

    outputs = {
        "county_cvap_external": cvap_ext_path,
        "sec203_external": sec_ext_path,
        "openfema_external": fema_ext_path,
        "openfema_raw": fema_raw_path,
    }
    logger.success(
        f"census_context {year_int} complete: "
        f"CVAP ({len(cvap_df):,} counties) -> {cvap_ext_path}; "
        f"Sec203 ({len(sec_df):,} rows) -> {sec_ext_path}; "
        f"OpenFEMA ({len(fema_df):,} rows) -> {fema_ext_path}."
    )
    return outputs


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Run all three canonical substate census_context connectors "
            "(ACS 5-yr County CVAP, VRA §203, OpenFEMA v2) into external Parquets."
        )
    )
    parser.add_argument(
        "--year",
        type=int,
        default=DEFAULT_YEAR,
        help=f"Federal election year for OpenFEMA pre-election window (default: {DEFAULT_YEAR}).",
    )
    parser.add_argument(
        "--days-before",
        type=int,
        default=DEFAULT_PRE_ELECTION_DAYS,
        help=(
            f"Pre-election OpenFEMA window length in days (default: {DEFAULT_PRE_ELECTION_DAYS})."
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
        "--raw-dir",
        type=Path,
        default=CENSUS_CONTEXT_RAW_DIR,
        help="Directory for cached raw Census/OpenFEMA source captures.",
    )
    parser.add_argument(
        "--external-dir",
        type=Path,
        default=EXTERNAL_DATA_DIR,
        help="Directory for canonical external reference Parquet outputs.",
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
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help=(
            "Validate all cached raw inputs fail-closed and run offline with zero HTTP requests "
            "(cannot be combined with --refresh-openfema)."
        ),
    )
    args = parser.parse_args(argv)
    run_census_context_pipeline(
        year=args.year,
        days_before=args.days_before,
        acs_end_year=args.acs_end_year,
        determination_year=args.determination_year,
        raw_dir=args.raw_dir,
        external_dir=args.external_dir,
        manifest_path=args.manifest,
        refresh_openfema=args.refresh_openfema,
        skip_downloads=args.skip_downloads,
    )


if __name__ == "__main__":
    main()
