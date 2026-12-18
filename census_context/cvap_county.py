"""Zero-key 5-year ACS County CVAP (Table B29001) acquisition, parser, and county-rollup EAVS join.

Fetches pipe-delimited U.S. Census Bureau 5-year ACS Summary File Table B29001 (Citizen,
Voting-Age Population by Age, Total) directly from ``www2.census.gov`` without an API key.

Methodological guardrails and caveats:
1. **County-rollup-first invariant (no town-over-region division):**
   ``SUMLEVEL 060`` (Minor Civil Divisions / New England towns & WI municipalities) is **absent**
   from 5-year ACS ``B29001`` (``0`` rows in ``acsdt5y2024-b29001.dat``). ``SUMLEVEL 050``
   provides 3,222 county-equivalent rows (3,144 states + DC including Connecticut's 9 Planning
   Regions ``09110–09190``, plus 78 Puerto Rico municipios). ``join_county_cvap_to_eavs`` ALWAYS
   aggregates multi-jurisdiction EAVS units (New England towns, IL's 6 independent city boards,
   MO Kansas City + Jackson County, and WI single-county MCDs) to ``(Year, State_Abbr,
   county_fips_2022)`` *before* dividing by ``cvap_5yr_est``, and reports per-metric reporting
   jurisdiction counts (``regist_tot_reporting_jurisdictions``,
   ``regist_actv_reporting_jurisdictions``, ``turnout_tot_reporting_jurisdictions``) alongside
   ``eavs_jurisdictions_in_county`` so partial multi-jurisdiction rollups are never silent.
2. **Wisconsin partial-county flag (``is_partial_wi_county``):**
   In MCD-level cycles (e.g., 2012–2024), Wisconsin's ~58 multi-county municipalities carry
   ``county_fips_2022 = NA`` in ``eavs_geo_bridge.parquet`` and cannot be assigned to a single
   county without double-counting; ``is_partial_wi_county`` flags WI county rollups built from
   municipality rows (while whole-county 2006–2010 WI rows receive ``False``).
3. **CVAP vs. Voting-Eligible Population (VEP) gap (McDonald 2002; Fowler & Southern 2025):**
   ACS CVAP counts adult U.S. citizens residing domestically: it *includes* citizens
   disenfranchised under state felony/incompetence laws and *excludes* eligible UOCAVA citizens
   abroad. Interpret ``county_turnout_rate_cvap`` and ``county_registration_rate`` alongside
   registered-voter turnout and state-level 1-year ACS CVAP / VEP benchmarks.
4. **90% Margin of Error & rounding-grid distinction (Gordon 2026):**
   ``cvap_5yr_moe`` is Census's 90% confidence-interval half-width (``1.645 * SE``), accompanied
   by relative MOE ``cvap_5yr_rel_moe = cvap_5yr_moe / cvap_5yr_est``. Table-Based ACS Summary
   File ``B29001`` (``acsdt5yYYYY-b29001.dat``) publishes **unrounded** integer estimates
   (``cvap_rounding_grid = 1``; only 19.86% of 2024 county estimates are multiples of 5), unlike
   Census's separate CVAP Special Tabulation (``County.csv``), which applies 5-unit rounding to
   estimates and MOEs (Gordon 2026). All 5-year ACS estimates pool 60 months of samples across
   multi-year demographic shifts.
5. **OMB SPD 15 race-schema provenance:**
   ``race_schema_vintage`` is derived from ``eavs.cvap.race_schema_vintage_for_acs_year``
   (``"spd15_1997"`` for ACS end year ``< 2027``; ``"spd15_2024"`` for ``>= 2027``).
6. **Non-destructive county QA flags (raw rates preserved intact):**
   - ``cvap_high_moe_flag``: ``True`` when ``cvap_5yr_rel_moe > 0.20`` (90% MOE exceeds 20% of
     the ACS 5-year CVAP point estimate; ``False`` when ``<= 0.20`` or null). A 20% relative
     90% MOE threshold flags small rural counties where noisy 5-year ACS CVAP denominators
     produce unreliable registration and turnout rates (e.g., in 2024: Loving County TX
     ``90.9%``, Kenedy County TX ``58.4%``, McMullen County TX ``34.2%``, Edwards County TX
     ``20.9%``, and San Juan County CO ``20.5%`` — five of the six counties nationally whose
     CVAP-denominated turnout rate exceeds 1.0).
   - ``county_rate_exceeds_one_flag``: ``True`` when any CVAP-denominated county rate
     (``county_registration_rate``, ``county_active_registration_rate``, or
     ``county_turnout_rate_cvap``) exceeds ``1.0`` (raw rates remain unmasked for transparency).
   - ``is_partial_county_reporting``: ``True`` when a multi-jurisdiction county
     (``eavs_jurisdictions_in_county > 1``) has fewer reporting jurisdictions than total EAVS
     jurisdictions in that county for any key numerator
     (``regist_tot_reporting_jurisdictions``, ``regist_actv_reporting_jurisdictions``, or
     ``turnout_tot_reporting_jurisdictions``).
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
import csv
from pathlib import Path

import httpx
from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa

from census_context.config import (
    CENSUS_CONTEXT_RAW_DIR,
    COUNTY_CVAP_PARQUET_PATH,
    MANIFEST_PATH,
    apply_arrow_schema,
    download_manifest_asset,
    merge_ts_with_geo_bridge,
    write_parquet_atomic,
)
from eavs.cvap import race_schema_vintage_for_acs_year

DEFAULT_ACS5_END_YEAR: int = 2024
DEFAULT_CVAP_ROUNDING_GRID: int = 1
CVAP_HIGH_MOE_THRESHOLD: float = 0.20

CVAP_5YR_METHODOLOGY_NOTE: str = (
    "5-year ACS Table-Based Summary File B29001 county CVAP pools 60 months of survey samples, "
    "omits SUMLEVEL 060 MCDs, includes domestic citizens disenfranchised by felony/incompetence "
    "statutes while excluding overseas UOCAVA voters (CVAP != VEP; McDonald 2002; Fowler & "
    "Southern 2025), and publishes unrounded integer estimates and 90% MOEs "
    "(cvap_rounding_grid=1; distinct from Census's separate CVAP Special Tabulation County.csv "
    "which applies 5-unit rounding, Gordon 2026). Multi-jurisdiction EAVS rows are rolled up to "
    "county_fips_2022 before rate division with explicit per-metric reporting jurisdiction counts; "
    "WI municipality-based county rollups omit multi-county MCDs (is_partial_wi_county=True). "
    "Non-destructive QA flags highlight high-MOE rural denominators (cvap_high_moe_flag when "
    "cvap_5yr_rel_moe > 0.20, e.g., Loving/Kenedy/McMullen/Edwards TX and San Juan CO), "
    "rates > 1.0 (county_rate_exceeds_one_flag), and partial multi-jurisdiction rollups "
    "(is_partial_county_reporting) without masking raw rates."
)

_COUNTY_CVAP_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("county_fips_2022", pa.string()),
    ("state_fips", pa.string()),
    ("cvap_5yr_est", pa.int64()),
    ("cvap_5yr_moe", pa.int64()),
    ("cvap_5yr_vintage", pa.string()),
    ("race_schema_vintage", pa.string()),
    ("cvap_rounding_grid", pa.int64()),
    ("cvap_5yr_rel_moe", pa.float64()),
)

_JOINED_CVAP_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("county_fips_2022", pa.string()),
    ("eavs_jurisdictions_in_county", pa.int64()),
    ("regist_tot_reporting_jurisdictions", pa.int64()),
    ("regist_actv_reporting_jurisdictions", pa.int64()),
    ("turnout_tot_reporting_jurisdictions", pa.int64()),
    ("is_partial_wi_county", pa.bool_()),
    ("regist_tot", pa.float64()),
    ("regist_actv", pa.float64()),
    ("turnout_tot", pa.float64()),
    ("cvap_5yr_est", pa.int64()),
    ("cvap_5yr_moe", pa.int64()),
    ("cvap_5yr_rel_moe", pa.float64()),
    ("cvap_5yr_vintage", pa.string()),
    ("cvap_rounding_grid", pa.int64()),
    ("race_schema_vintage", pa.string()),
    ("county_registration_rate", pa.float64()),
    ("county_active_registration_rate", pa.float64()),
    ("county_turnout_rate_cvap", pa.float64()),
    ("cvap_high_moe_flag", pa.bool_()),
    ("county_rate_exceeds_one_flag", pa.bool_()),
    ("is_partial_county_reporting", pa.bool_()),
)


def _manifest_key_for_acs5_year(acs_end_year: int) -> str:
    if isinstance(acs_end_year, bool):
        raise ValueError(f"acs_end_year must be an integer, got bool {acs_end_year!r}.")
    return f"acs5_b29001_{int(acs_end_year)}"


def _parse_nonneg_int(raw_value: str, *, field_name: str, context: str) -> int:
    text = raw_value.strip()
    if not text:
        raise ValueError(f"Missing integer for {field_name} in {context}.")
    try:
        value = int(text)
    except ValueError as exc:
        raise ValueError(f"Non-integer value {raw_value!r} for {field_name} in {context}.") from exc
    if value < 0:
        raise ValueError(f"Negative value {value} for {field_name} in {context}.")
    return value


def _validate_year_filter(year: int | Sequence[int] | None) -> list[int] | None:
    if year is None:
        return None
    if isinstance(year, bool):
        raise ValueError(f"year must be an int or sequence of ints, got bool {year!r}.")
    if isinstance(year, (int, np.integer)):
        return [int(year)]
    if isinstance(year, (str, bytes)):
        raise ValueError(f"year must be an int or sequence of ints, got {year!r}.")
    years: list[int] = []
    for item in year:
        if isinstance(item, bool) or not isinstance(item, (int, np.integer)):
            raise ValueError(f"year sequence elements must be ints, got {item!r}.")
        years.append(int(item))
    return years


def download_acs5_b29001(
    *,
    acs_end_year: int = DEFAULT_ACS5_END_YEAR,
    raw_dir: Path = CENSUS_CONTEXT_RAW_DIR,
    manifest_path: Path = MANIFEST_PATH,
    transport: httpx.BaseTransport | None = None,
) -> Path:
    """Download and SHA-256-verify the pinned 5-year ACS B29001 `.dat` file."""
    key = _manifest_key_for_acs5_year(acs_end_year)
    dest, _entry = download_manifest_asset(
        manifest_key=key,
        subdir="acs5_b29001",
        version_subdir=str(int(acs_end_year)),
        raw_dir=raw_dir,
        manifest_path=manifest_path,
        key_prefix="acs5_b29001_",
        label=f"ACS 5-yr {int(acs_end_year)} B29001",
        transport=transport,
    )
    return dest


def parse_acs5_county_b29001(
    path: Path,
    *,
    acs_end_year: int = DEFAULT_ACS5_END_YEAR,
    cvap_rounding_grid: int = DEFAULT_CVAP_ROUNDING_GRID,
) -> pd.DataFrame:
    """Parse pipe-delimited 5-year ACS `acsdt5yYYYY-b29001.dat` for SUMLEVEL 050 counties."""
    source_path = Path(path)
    if isinstance(acs_end_year, bool) or int(acs_end_year) <= 0:
        raise ValueError(f"Invalid acs_end_year: {acs_end_year!r}")
    end_year = int(acs_end_year)
    if isinstance(cvap_rounding_grid, bool) or int(cvap_rounding_grid) <= 0:
        raise ValueError(f"Invalid cvap_rounding_grid: {cvap_rounding_grid!r}")
    rounding_grid = int(cvap_rounding_grid)

    vintage_label = f"{end_year - 4}-{end_year}"
    race_vintage = race_schema_vintage_for_acs_year(end_year)

    records: list[dict[str, object]] = []
    seen_fips: set[str] = set()

    with source_path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.reader(handle, delimiter="|")
        header = next(reader, None)
        if header is None or len(header) < 3:
            raise ValueError(f"Empty or truncated header in {source_path}.")
        if (header[0], header[1], header[2]) != ("GEO_ID", "B29001_E001", "B29001_M001"):
            raise ValueError(
                f"Unexpected ACS 5-yr B29001 header in {source_path}: "
                f"got {header[:3]!r}, expected ['GEO_ID', 'B29001_E001', 'B29001_M001']."
            )

        for line_no, row in enumerate(reader, start=2):
            if not row:
                continue
            geo_id = row[0].strip()
            if not geo_id.startswith("0500000US"):
                continue
            if len(row) < 3:
                raise ValueError(f"Truncated county row at line {line_no} of {source_path}.")
            county_fips = geo_id[len("0500000US") :]
            if len(county_fips) != 5 or not county_fips.isdigit():
                raise ValueError(
                    f"Malformed county GEO_ID {geo_id!r} at line {line_no} of {source_path}."
                )
            if county_fips in seen_fips:
                raise ValueError(
                    f"Duplicate county FIPS {county_fips!r} (GEO_ID={geo_id!r}) in {source_path}."
                )
            seen_fips.add(county_fips)

            ctx = f"{source_path}:{line_no} ({county_fips})"
            est = _parse_nonneg_int(row[1], field_name="B29001_E001", context=ctx)
            moe = _parse_nonneg_int(row[2], field_name="B29001_M001", context=ctx)
            rel_moe: float | None = float(moe) / float(est) if est > 0 else None

            records.append(
                {
                    "county_fips_2022": county_fips,
                    "state_fips": county_fips[:2],
                    "cvap_5yr_est": est,
                    "cvap_5yr_moe": moe,
                    "cvap_5yr_vintage": vintage_label,
                    "race_schema_vintage": race_vintage,
                    "cvap_rounding_grid": rounding_grid,
                    "cvap_5yr_rel_moe": rel_moe,
                }
            )

    df = apply_arrow_schema(pd.DataFrame(records), _COUNTY_CVAP_SCHEMA)
    if not df.empty:
        df = df.sort_values(["county_fips_2022"], kind="mergesort").reset_index(drop=True)
    return df


def build_county_cvap_5yr(
    *,
    acs_end_year: int = DEFAULT_ACS5_END_YEAR,
    raw_dir: Path = CENSUS_CONTEXT_RAW_DIR,
    out_path: Path | None = COUNTY_CVAP_PARQUET_PATH,
    manifest_path: Path = MANIFEST_PATH,
    transport: httpx.BaseTransport | None = None,
) -> pd.DataFrame:
    """Download, parse, and optionally write `county_cvap_5yr.parquet` (ZSTD-3, sorted)."""
    key = _manifest_key_for_acs5_year(acs_end_year)
    dat_path, entry = download_manifest_asset(
        manifest_key=key,
        subdir="acs5_b29001",
        version_subdir=str(int(acs_end_year)),
        raw_dir=raw_dir,
        manifest_path=manifest_path,
        key_prefix="acs5_b29001_",
        label=f"ACS 5-yr {int(acs_end_year)} B29001",
        transport=transport,
    )
    rounding_grid = int(entry.get("cvap_rounding_grid", DEFAULT_CVAP_ROUNDING_GRID))
    df = parse_acs5_county_b29001(
        dat_path,
        acs_end_year=acs_end_year,
        cvap_rounding_grid=rounding_grid,
    )
    if out_path is not None:
        target = write_parquet_atomic(df, Path(out_path))
        logger.success(f"Saved {len(df):,} county 5-yr CVAP rows to {target}.")
    return df


def _clean_nonneg_numeric(df: pd.DataFrame, col: str) -> pd.Series:
    """Coerce an optional EAVS count column to float64, masking negative sentinels to NaN."""
    if col not in df.columns:
        return pd.Series(np.nan, index=df.index, dtype="float64")
    vals = pd.to_numeric(df[col], errors="coerce").astype("float64")
    return vals.where(vals >= 0.0)


def _safe_rate(numer: pd.Series, denom: pd.Series) -> pd.Series:
    n_arr = numer.to_numpy(dtype=np.float64, na_value=np.nan)
    d_arr = denom.to_numpy(dtype=np.float64, na_value=np.nan)
    valid = (~np.isnan(n_arr)) & (~np.isnan(d_arr)) & (n_arr >= 0.0) & (d_arr > 0.0)
    with np.errstate(divide="ignore", invalid="ignore"):
        ratio = np.where(valid, n_arr / d_arr, np.nan)
    return pd.Series(ratio, index=numer.index, dtype=pd.ArrowDtype(pa.float64()))


def join_county_cvap_to_eavs(
    cvap_county_df: pd.DataFrame,
    ts_df: pd.DataFrame,
    geo_bridge_df: pd.DataFrame,
    *,
    year: int | Sequence[int] | None = 2024,
) -> pd.DataFrame:
    """Roll up EAVS rows to `(Year, State_Abbr, county_fips_2022)` FIRST, then join 5-yr CVAP.

    Enforces county-level numerator aggregation before dividing by county CVAP so sub-county
    jurisdictions (CT/MA/ME/NH/RI/VT towns, IL 6 city boards, MO Kansas City + Jackson County,
    and WI single-county MCDs) are never divided individually by a full county or CT Planning
    Region CVAP denominator. Emits per-metric reporting jurisdiction counts alongside
    `eavs_jurisdictions_in_county`, nulls negative Census controlled-MOE sentinels (e.g.
    `-555555555`), and excludes rows without a valid `county_fips_2022`.
    """
    years_filter = _validate_year_filter(year)

    req_cvap = {
        "county_fips_2022",
        "cvap_5yr_est",
        "cvap_5yr_moe",
        "cvap_5yr_vintage",
        "race_schema_vintage",
        "cvap_rounding_grid",
    }
    if missing_cvap := sorted(req_cvap - set(cvap_county_df.columns)):
        raise ValueError(f"cvap_county_df missing required column(s): {missing_cvap}")

    cvap_right = cvap_county_df.copy()
    cvap_right["county_fips_2022"] = (
        cvap_right["county_fips_2022"].astype(pd.ArrowDtype(pa.string())).str.strip()
    )
    if cvap_right["county_fips_2022"].isna().any():
        raise ValueError("cvap_county_df contains null county_fips_2022 values.")
    if cvap_right.duplicated(subset=["county_fips_2022"]).any():
        raise ValueError("cvap_county_df contains duplicate county_fips_2022 keys.")

    # Guard against negative Census controlled-MOE sentinels (e.g. -555555555) and negative est.
    est_num = pd.to_numeric(cvap_right["cvap_5yr_est"], errors="coerce")
    if (est_num < 0).fillna(False).any():
        raise ValueError("cvap_county_df contains negative cvap_5yr_est values.")
    moe_num = pd.to_numeric(cvap_right["cvap_5yr_moe"], errors="coerce")
    neg_moe_mask = (moe_num < 0).fillna(False)
    if neg_moe_mask.any():
        logger.warning(
            f"Nulling {int(neg_moe_mask.sum())} negative cvap_5yr_moe value(s) "
            "(e.g. Census controlled-MOE sentinel)."
        )
    moe_clean = moe_num.mask(neg_moe_mask)
    cvap_right["cvap_5yr_moe"] = moe_clean.round().astype(pd.ArrowDtype(pa.int64()))
    cvap_right["cvap_5yr_rel_moe"] = _safe_rate(moe_clean, est_num)

    attached = merge_ts_with_geo_bridge(
        ts_df,
        geo_bridge_df,
        bridge_cols=("county_fips_2022", "geo_resolution"),
    )
    if "Year" not in attached.columns or "State_Abbr" not in attached.columns:
        raise ValueError("ts_df must include 'Year' and 'State_Abbr' columns.")

    attached["Year"] = pd.to_numeric(attached["Year"], errors="coerce").astype("Int64")
    attached["State_Abbr"] = attached["State_Abbr"].astype("string").str.strip().str.upper()

    if years_filter is not None:
        attached = attached[attached["Year"].isin(years_filter)].copy()

    fips22 = attached["county_fips_2022"].astype("string").str.strip()
    valid_county_mask = fips22.notna() & (fips22 != "")
    excluded_rows = int((~valid_county_mask).sum())
    if excluded_rows:
        logger.debug(
            f"Excluded {excluded_rows:,} EAVS row(s) without county_fips_2022 "
            "from county CVAP rollup."
        )

    county_rows = attached.loc[valid_county_mask].copy()
    county_rows["county_fips_2022"] = fips22.loc[valid_county_mask]

    if county_rows.empty:
        return apply_arrow_schema(pd.DataFrame(), _JOINED_CVAP_SCHEMA)

    county_rows["_regist_tot"] = _clean_nonneg_numeric(county_rows, "regist_tot")
    county_rows["_regist_actv"] = _clean_nonneg_numeric(county_rows, "regist_actv")
    county_rows["_turnout_tot"] = _clean_nonneg_numeric(county_rows, "turnout_tot")

    if "geo_resolution" in county_rows.columns:
        res_clean = county_rows["geo_resolution"].astype("string").str.strip()
        county_rows["_is_wi_muni"] = (county_rows["State_Abbr"] == "WI") & (
            res_clean == "municipality_single_county"
        )
    else:
        county_rows["_is_wi_muni"] = county_rows["State_Abbr"] == "WI"

    rolled = (
        county_rows.groupby(["Year", "State_Abbr", "county_fips_2022"], sort=True, dropna=False)
        .agg(
            eavs_jurisdictions_in_county=("county_fips_2022", "size"),
            regist_tot_reporting_jurisdictions=("_regist_tot", "count"),
            regist_actv_reporting_jurisdictions=("_regist_actv", "count"),
            turnout_tot_reporting_jurisdictions=("_turnout_tot", "count"),
            is_partial_wi_county=("_is_wi_muni", "any"),
            regist_tot=("_regist_tot", lambda s: s.sum(min_count=1)),
            regist_actv=("_regist_actv", lambda s: s.sum(min_count=1)),
            turnout_tot=("_turnout_tot", lambda s: s.sum(min_count=1)),
        )
        .reset_index()
    )

    cvap_join_cols = [
        "county_fips_2022",
        "cvap_5yr_est",
        "cvap_5yr_moe",
        "cvap_5yr_rel_moe",
        "cvap_5yr_vintage",
        "cvap_rounding_grid",
        "race_schema_vintage",
    ]
    rolled["county_fips_2022"] = rolled["county_fips_2022"].astype(pd.ArrowDtype(pa.string()))
    merged = rolled.merge(
        cvap_right.loc[:, cvap_join_cols],
        on="county_fips_2022",
        how="left",
        validate="many_to_one",
    )

    denom = pd.to_numeric(merged["cvap_5yr_est"], errors="coerce")
    merged["county_registration_rate"] = _safe_rate(
        pd.to_numeric(merged["regist_tot"], errors="coerce"), denom
    )
    merged["county_active_registration_rate"] = _safe_rate(
        pd.to_numeric(merged["regist_actv"], errors="coerce"), denom
    )
    merged["county_turnout_rate_cvap"] = _safe_rate(
        pd.to_numeric(merged["turnout_tot"], errors="coerce"), denom
    )

    # Non-destructive boolean QA flags (preserve raw rates intact for downstream consumers).
    rel_moe_num = pd.to_numeric(merged["cvap_5yr_rel_moe"], errors="coerce")
    merged["cvap_high_moe_flag"] = (rel_moe_num > CVAP_HIGH_MOE_THRESHOLD).fillna(False)

    reg_rate_gt1 = (
        pd.to_numeric(merged["county_registration_rate"], errors="coerce") > 1.0
    ).fillna(False)
    actv_rate_gt1 = (
        pd.to_numeric(merged["county_active_registration_rate"], errors="coerce") > 1.0
    ).fillna(False)
    turnout_rate_gt1 = (
        pd.to_numeric(merged["county_turnout_rate_cvap"], errors="coerce") > 1.0
    ).fillna(False)
    merged["county_rate_exceeds_one_flag"] = reg_rate_gt1 | actv_rate_gt1 | turnout_rate_gt1

    total_juris = merged["eavs_jurisdictions_in_county"]
    merged["is_partial_county_reporting"] = (
        (total_juris > 1)
        & (
            (merged["regist_tot_reporting_jurisdictions"] < total_juris)
            | (merged["regist_actv_reporting_jurisdictions"] < total_juris)
            | (merged["turnout_tot_reporting_jurisdictions"] < total_juris)
        )
    ).fillna(False)

    merged = apply_arrow_schema(merged, _JOINED_CVAP_SCHEMA)
    merged = merged.sort_values(
        ["Year", "State_Abbr", "county_fips_2022"], kind="mergesort"
    ).reset_index(drop=True)
    return merged


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Download and build zero-key 5-year ACS County CVAP (Table B29001)."
    )
    parser.add_argument(
        "--acs-end-year",
        type=int,
        default=DEFAULT_ACS5_END_YEAR,
        help=f"5-year ACS end year (default: {DEFAULT_ACS5_END_YEAR}; also supports 2023).",
    )
    parser.add_argument(
        "--raw-dir",
        type=Path,
        default=CENSUS_CONTEXT_RAW_DIR,
        help="Directory for cached raw Census files.",
    )
    parser.add_argument(
        "--out",
        type=Path,
        default=COUNTY_CVAP_PARQUET_PATH,
        help="Output county CVAP Parquet path.",
    )
    parser.add_argument(
        "--manifest",
        type=Path,
        default=MANIFEST_PATH,
        help="Path to census_context manifest.json.",
    )
    parser.add_argument(
        "--download-only",
        action="store_true",
        help="Download and verify the raw .dat file without writing Parquet.",
    )
    args = parser.parse_args(argv)
    if args.download_only:
        download_acs5_b29001(
            acs_end_year=args.acs_end_year,
            raw_dir=args.raw_dir,
            manifest_path=args.manifest,
        )
        return
    build_county_cvap_5yr(
        acs_end_year=args.acs_end_year,
        raw_dir=args.raw_dir,
        out_path=args.out,
        manifest_path=args.manifest,
    )


if __name__ == "__main__":
    main()
