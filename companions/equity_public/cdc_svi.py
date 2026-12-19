"""Tier A zero-key connector for CDC/ATSDR Social Vulnerability Index (SVI 2022 County).

Fetches ``SVI_2022_US_county.csv`` (~2.3 MB; 2024 SVI confirmed unreleased) directly from
``svi.cdc.gov`` without an API key, masks CDC/ACS sentinel codes (``-999``, ``-999.0``,
``-555555555``) to ``NaN`` across every numeric theme, percentile, estimate, percentage, and
flag column, normalizes 5-digit ``county_fips_2022`` and 2-letter ``State_Abbr``, and writes
a receipt-backed ZSTD-3 Parquet table at ``voter_aggregate`` grain.
"""

from __future__ import annotations

import argparse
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
    CompanionPaths,
    ConnectorTier,
    EntityGrain,
    fetch_with_content_guard,
    normalize_county_fips,
    normalize_state_abbr,
    paths_for,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import DatasetSpec
from eavs.io import apply_arrow_schema, clean_opt_str, file_sha256

CONNECTOR_NAME: str = "equity_public_cdc_svi"
CONNECTOR_TIER: ConnectorTier = "A"
ENTITY_GRAIN: EntityGrain = "voter_aggregate"
CONNECTOR_SUBDIR: str = "equity_public/cdc_svi"

SVI_YEAR: int = 2022
SVI_2022_COUNTY_URL: str = (
    "https://svi.cdc.gov/Documents/Data/2022/csv/states_counties/SVI_2022_US_county.csv"
)
SVI_RAW_FILENAME: str = "SVI_2022_US_county.csv"
SVI_PARQUET_FILENAME: str = "cdc_svi_2022_county.parquet"

SVI_NUMERIC_SENTINELS: frozenset[float] = frozenset({-999.0, -555555555.0})

# Source column -> canonical voter_aggregate-safe snake_case output column.
# Note: CDC's E_MOBILE / EP_MOBILE / EPL_MOBILE are renamed to *_mobilehome so column names
# never collide with voter_aggregate PII token guards on standalone `mobile`.
_SVI_NUMERIC_COL_MAP: tuple[tuple[str, str], ...] = (
    ("AREA_SQMI", "area_sqmi"),
    ("E_TOTPOP", "e_totpop"),
    ("E_HU", "e_hu"),
    ("E_HH", "e_hh"),
    ("E_DAYPOP", "e_daypop"),
    # Theme 1: Socioeconomic Status
    ("E_POV150", "e_pov150"),
    ("EP_POV150", "ep_pov150"),
    ("EPL_POV150", "epl_pov150"),
    ("E_UNEMP", "e_unemp"),
    ("EP_UNEMP", "ep_unemp"),
    ("EPL_UNEMP", "epl_unemp"),
    ("E_HBURD", "e_hburd"),
    ("EP_HBURD", "ep_hburd"),
    ("EPL_HBURD", "epl_hburd"),
    ("E_NOHSDP", "e_nohsdp"),
    ("EP_NOHSDP", "ep_nohsdp"),
    ("EPL_NOHSDP", "epl_nohsdp"),
    ("E_UNINSUR", "e_uninsur"),
    ("EP_UNINSUR", "ep_uninsur"),
    ("EPL_UNINSUR", "epl_uninsur"),
    ("SPL_THEME1", "spl_theme1"),
    ("RPL_THEME1", "rpl_theme1"),
    ("F_THEME1", "f_theme1"),
    # Theme 2: Household Characteristics
    ("E_AGE65", "e_age65"),
    ("EP_AGE65", "ep_age65"),
    ("EPL_AGE65", "epl_age65"),
    ("E_AGE17", "e_age17"),
    ("EP_AGE17", "ep_age17"),
    ("EPL_AGE17", "epl_age17"),
    ("E_DISABL", "e_disabl"),
    ("EP_DISABL", "ep_disabl"),
    ("EPL_DISABL", "epl_disabl"),
    ("E_SNGPNT", "e_sngpnt"),
    ("EP_SNGPNT", "ep_sngpnt"),
    ("EPL_SNGPNT", "epl_sngpnt"),
    ("E_LIMENG", "e_limeng"),
    ("EP_LIMENG", "ep_limeng"),
    ("EPL_LIMENG", "epl_limeng"),
    ("SPL_THEME2", "spl_theme2"),
    ("RPL_THEME2", "rpl_theme2"),
    ("F_THEME2", "f_theme2"),
    # Theme 3: Racial & Ethnic Minority Status
    ("E_MINRTY", "e_minrty"),
    ("EP_MINRTY", "ep_minrty"),
    ("EPL_MINRTY", "epl_minrty"),
    ("SPL_THEME3", "spl_theme3"),
    ("RPL_THEME3", "rpl_theme3"),
    ("F_THEME3", "f_theme3"),
    # Theme 4: Housing Type & Transportation
    ("E_MUNIT", "e_munit"),
    ("EP_MUNIT", "ep_munit"),
    ("EPL_MUNIT", "epl_munit"),
    ("E_MOBILE", "e_mobilehome"),
    ("EP_MOBILE", "ep_mobilehome"),
    ("EPL_MOBILE", "epl_mobilehome"),
    ("E_CROWD", "e_crowd"),
    ("EP_CROWD", "ep_crowd"),
    ("EPL_CROWD", "epl_crowd"),
    ("E_NOVEH", "e_noveh"),
    ("EP_NOVEH", "ep_noveh"),
    ("EPL_NOVEH", "epl_noveh"),
    ("E_GROUPQ", "e_groupq"),
    ("EP_GROUPQ", "ep_groupq"),
    ("EPL_GROUPQ", "epl_groupq"),
    ("SPL_THEME4", "spl_theme4"),
    ("RPL_THEME4", "rpl_theme4"),
    ("F_THEME4", "f_theme4"),
    # Overall SVI Summary
    ("SPL_THEMES", "spl_themes"),
    ("RPL_THEMES", "rpl_themes"),
    ("F_TOTAL", "f_total"),
    # Adjunct SVI 2022 variables (broadband/internet gap & racial/ethnic subgroups)
    ("E_NOINT", "e_noint"),
    ("EP_NOINT", "ep_noint"),
    ("EP_AFAM", "ep_afam"),
    ("EP_HISP", "ep_hisp"),
    ("EP_ASIAN", "ep_asian"),
    ("EP_AIAN", "ep_aian"),
    ("EP_NHPI", "ep_nhpi"),
    ("EP_TWOMORE", "ep_twomore"),
    ("EP_OTHERRACE", "ep_otherrace"),
)

CDC_SVI_COUNTY_SCHEMA: pa.Schema = pa.schema(
    [
        ("county_fips_2022", pa.string()),
        ("state_fips", pa.string()),
        ("State_Abbr", pa.string()),
        ("state_name", pa.string()),
        ("county_name", pa.string()),
        ("location_label", pa.string()),
        ("svi_year", pa.int64()),
        *[(out_col, pa.float64()) for _, out_col in _SVI_NUMERIC_COL_MAP],
    ]
)

DATASET_SPECS: dict[str, DatasetSpec] = {
    "cdc_svi_2022_county": DatasetSpec(
        dataset_id="equity_public_cdc_svi_2022_county",
        table_name="cdc_svi_2022_county",
        tier=CONNECTOR_TIER,
        origin="publisher",
        entity_grain=ENTITY_GRAIN,
        primary_key=("county_fips_2022",),
        physical_name=SVI_PARQUET_FILENAME,
        description=(
            "CDC/ATSDR 2022 Social Vulnerability Index (SVI) county-level themes, percentile "
            "rankings, estimates, and flags with -999/-999.0/-555555555 sentinels masked to null."
        ),
        caveats=(
            "CDC SVI 2022 is based on 2018-2022 ACS 5-year estimates; 2024 SVI is unreleased.",
            "Sentinel values (-999, -999.0, -555555555) are masked to null across numeric columns.",
            "E_MOBILE/EP_MOBILE/EPL_MOBILE are renamed *_mobilehome to preserve voter_aggregate "
            "PII column-name hygiene.",
        ),
        tags=("equity_public", "cdc_svi"),
    ),
}


@dataclass(frozen=True)
class CdcSviBuildResult:
    """Outputs and diagnostics from :func:`run_cdc_svi`."""

    paths: CompanionPaths
    parquet_path: Path
    receipt_path: Path
    row_count: int
    masked_sentinel_cells: int


def mask_svi_sentinels(series: pd.Series) -> tuple[pd.Series, int]:
    """Convert numeric SVI series to float64 and mask ``-999``/``-999.0``/``-555555555`` to NaN."""
    numeric = pd.to_numeric(series, errors="coerce").astype("float64")
    sentinel_mask = numeric.isin(SVI_NUMERIC_SENTINELS) | ~np.isfinite(numeric)
    # Count only finite sentinel hits (not already-NaN inputs) for audit diagnostics.
    finite_sentinel_hits = int(numeric.isin(SVI_NUMERIC_SENTINELS).sum())
    cleaned = numeric.mask(sentinel_mask, np.nan)
    return cleaned, finite_sentinel_hits


def parse_cdc_svi_csv(csv_path: Path, *, svi_year: int = SVI_YEAR) -> tuple[pd.DataFrame, int]:
    """Parse CDC SVI county CSV with strict sentinel masking and FIPS/state normalization."""
    source_path = Path(csv_path)
    raw = pd.read_csv(
        source_path,
        dtype=str,
        encoding="utf-8-sig",
        keep_default_na=True,
        na_values=["", "NA", "NaN", "nan", "null", "NULL"],
        low_memory=False,
    )
    raw.columns = [str(c).strip() for c in raw.columns]

    required = {"FIPS", "ST_ABBR", "RPL_THEMES"}
    missing = sorted(required - set(raw.columns))
    if missing:
        raise ValueError(f"CDC SVI CSV {source_path} missing required column(s): {missing}.")

    if raw.empty:
        return apply_arrow_schema(pd.DataFrame(), CDC_SVI_COUNTY_SCHEMA), 0

    county_fips = normalize_county_fips(raw["FIPS"])
    if county_fips.isna().any():
        raise ValueError(f"CDC SVI CSV {source_path} contains blank/missing FIPS values.")
    if county_fips.duplicated().any():
        dups = county_fips[county_fips.duplicated()].unique().tolist()[:10]
        raise ValueError(f"CDC SVI CSV {source_path} contains duplicate county FIPS: {dups}.")

    state_abbr = normalize_state_abbr(raw["ST_ABBR"])
    state_fips = county_fips.str.slice(0, 2)

    def _opt_str(col: str) -> pd.Series:
        if col in raw.columns:
            return clean_opt_str(raw[col])
        return pd.Series([pd.NA] * len(raw), index=raw.index, dtype=pd.ArrowDtype(pa.string()))

    out_cols: dict[str, Any] = {
        "county_fips_2022": county_fips,
        "state_fips": state_fips,
        "State_Abbr": state_abbr,
        "state_name": _opt_str("STATE"),
        "county_name": _opt_str("COUNTY"),
        "location_label": _opt_str("LOCATION"),
        "svi_year": pd.Series([int(svi_year)] * len(raw), index=raw.index, dtype="int64"),
    }

    total_masked = 0
    for src_col, dst_col in _SVI_NUMERIC_COL_MAP:
        if src_col in raw.columns:
            cleaned_col, hits = mask_svi_sentinels(raw[src_col])
            out_cols[dst_col] = cleaned_col
            total_masked += hits
        else:
            out_cols[dst_col] = pd.Series(np.nan, index=raw.index, dtype="float64")

    df = pd.DataFrame(out_cols)
    df = df.sort_values("county_fips_2022", kind="mergesort").reset_index(drop=True)
    return apply_arrow_schema(df, CDC_SVI_COUNTY_SCHEMA), total_masked


def run_cdc_svi(
    *,
    data_dir: Path | None = None,
    raw_csv_path: Path | None = None,
    url: str = SVI_2022_COUNTY_URL,
    svi_year: int = SVI_YEAR,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
    timeout: float = 60.0,
) -> CdcSviBuildResult:
    """Download (or read cached) CDC SVI 2022 county CSV and emit receipt-backed Parquet."""
    paths = paths_for(data_dir, tier=CONNECTOR_TIER, subdir=CONNECTOR_SUBDIR)
    out_pq = paths.external_dir / SVI_PARQUET_FILENAME

    if raw_csv_path is not None:
        raw_path = Path(raw_csv_path)
        raw_sha = file_sha256(raw_path)
    else:
        dest_raw = paths.raw_dir / SVI_RAW_FILENAME
        if offline and not dest_raw.is_file() and out_pq.is_file():
            receipt = verify_parquet_receipt(out_pq)
            logger.info(f"Offline mode reused receipt-verified CDC SVI Parquet: {out_pq}")
            return CdcSviBuildResult(
                paths=paths,
                parquet_path=out_pq,
                receipt_path=out_pq.with_name(f"{out_pq.name}.sha256.json"),
                row_count=int(receipt["row_count"]),
                masked_sentinel_cells=int(
                    (receipt.get("extra_meta") or {}).get("masked_sentinel_cells", 0)
                ),
            )
        raw_path, raw_sha = fetch_with_content_guard(
            url,
            dest_raw,
            tier=CONNECTOR_TIER,
            expected_kind="csv",
            transport=transport,
            timeout=timeout,
            offline=offline,
            label=f"CDC SVI {svi_year} US County",
        )

    df, masked_cells = parse_cdc_svi_csv(raw_path, svi_year=svi_year)
    pq_path, rec_path = write_parquet_with_receipt(
        df,
        out_pq,
        source_urls=[url],
        entity_grain=ENTITY_GRAIN,
        tier=CONNECTOR_TIER,
        raw_sha256={raw_path.name: raw_sha},
        extra_meta={
            "connector": CONNECTOR_NAME,
            "svi_year": svi_year,
            "masked_sentinel_cells": masked_cells,
        },
    )
    verify_parquet_receipt(pq_path)
    logger.success(
        f"CDC SVI {svi_year} build complete: {len(df)} counties, "
        f"{masked_cells} sentinel cell(s) masked -> {pq_path}"
    )
    return CdcSviBuildResult(
        paths=paths,
        parquet_path=pq_path,
        receipt_path=rec_path,
        row_count=len(df),
        masked_sentinel_cells=masked_cells,
    )


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Build CDC/ATSDR SVI 2022 county Parquet table.")
    parser.add_argument("--data-dir", type=Path, default=None, help="Root data directory.")
    parser.add_argument("--raw-csv", type=Path, default=None, help="Optional local SVI CSV path.")
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Offline mode: verify cached raw or receipt-backed Parquet without network.",
    )
    args = parser.parse_args(argv)
    run_cdc_svi(data_dir=args.data_dir, raw_csv_path=args.raw_csv, offline=args.skip_downloads)


__all__ = [
    "CDC_SVI_COUNTY_SCHEMA",
    "CONNECTOR_NAME",
    "CONNECTOR_SUBDIR",
    "CONNECTOR_TIER",
    "CdcSviBuildResult",
    "DATASET_SPECS",
    "ENTITY_GRAIN",
    "SVI_2022_COUNTY_URL",
    "SVI_NUMERIC_SENTINELS",
    "mask_svi_sentinels",
    "parse_cdc_svi_csv",
    "run_cdc_svi",
]

if __name__ == "__main__":
    main()
