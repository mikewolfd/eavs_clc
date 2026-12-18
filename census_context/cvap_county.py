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
2. **Wisconsin MCD-cycle, upstream FIPS-shift errata, and partial-reporting suppression:**
   - In MCD-level cycles (e.g., 2012–2024), Wisconsin's ~58 multi-county municipalities carry
     ``county_fips_2022 = NA`` in ``eavs_geo_bridge.parquet`` and cannot be assigned to a single
     county without double-counting; ``is_partial_wi_county`` flags WI county rollups built from
     municipality rows (while whole-county 2006–2010 WI rows receive ``False``).
   - Upstream EAC FIPS-shift errata loaded from ``eavs/assets/upstream_errata.csv`` (notably
     ``VT_S_TOWN_FIPS_SHIFT`` in ``2014, 2016, 2020, 2024``) corrupt substate county rollups
     while leaving statewide totals intact.
   - Multi-jurisdiction counties with strictly partial reporting across active jurisdictions
     (``is_partial_county_reporting == True``) would divide partial numerators by full county
     CVAP denominators. Consolidated jurisdictions where all three metrics (``regist_tot``,
     ``regist_actv``, ``turnout_tot``) are null and both primary voter-base fields
     (``regist_tot`` and ``turnout_tot``) carry confirmed ``-88``/``-77`` sentinels with at least
     one ``-88`` (*Does not apply*) and no ``-99`` (*Data not available* — e.g., Maine's
     consolidated unorganized townships whose votes are reported in sibling towns) are excluded
     from the active-jurisdiction denominator across all metrics while preserving
     ``eavs_jurisdictions_in_county``. Townships whose registration counts are reported
     numerically while ``turnout_tot`` is null with a confirmed ``-88`` sentinel and no ``-99``
     (as in 2022 Maine) are excluded from the turnout active-jurisdiction denominator without
     masking 100%-reported county registration rates.
   - Whenever any of those conditions holds, ``county_registration_rate``,
     ``county_active_registration_rate``, and ``county_turnout_rate_cvap`` are masked to ``<NA>``
     and documented via ``county_rate_suppressed_reason`` with precedence
     ``"partial_wi_county_mcd_exclusion"`` -> ``"upstream_errata:<erratum_id>"`` ->
     ``"partial_county_reporting"``, while raw county counts remain preserved.
   - Hard monotonic guard: wherever both ``county_registration_rate`` and
     ``county_active_registration_rate`` are non-null and
     ``county_active_registration_rate > county_registration_rate + 1e-12``, both registration
     rates are nulled to ``<NA>`` (evaluated before ``county_rate_exceeds_one_flag``) while
     preserving raw counts and ``county_turnout_rate_cvap``.
   - ``join_county_cvap_to_eavs`` also logs a warning whenever the joined election year differs
     from the ACS 5-year end year by more than 2 years (``abs(election_year - acs_end_year) > 2``).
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
6. **County QA flags (evaluated on post-suppression rates):**
   - ``cvap_high_moe_flag``: ``True`` when ``cvap_5yr_rel_moe > 0.20`` (90% MOE exceeds 20% of
     the ACS 5-year CVAP point estimate; ``False`` when ``<= 0.20`` or null).
   - ``county_rate_exceeds_one_flag``: ``True`` when any unmasked CVAP-denominated county rate
     (``county_registration_rate``, ``county_active_registration_rate``, or
     ``county_turnout_rate_cvap``) exceeds ``1.0`` (masked rows evaluate to ``False``).
   - ``is_partial_county_reporting``: ``True`` when a multi-jurisdiction county
     (``active_jurisdictions > 1``, excluding confirmed all-``-88`` consolidated jurisdictions) has
     strictly partial reporting (``0 < reporting < active_jurisdictions``) for any key numerator
     (``regist_tot``, ``regist_actv``, or ``turnout_tot``); 0%-reported metrics whose county
     rate is already ``<NA>`` do not falsely flag 100%-reported sibling metrics.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from pathlib import Path
import re

import httpx
from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa

from census_context.config import (
    CENSUS_CONTEXT_RAW_DIR,
    COUNTY_CVAP_PARQUET_PATH,
    MANIFEST_PATH,
    download_manifest_asset,
)
from eavs.cvap import race_schema_vintage_for_acs_year
from eavs.geo_bridge import align_eavs_geo_bridge
from eavs.io import (
    apply_arrow_schema,
    col_nonneg,
    parse_acs_b29001_dat,
    safe_rate,
    write_parquet_atomic,
)
from eavs.provenance import extract_fips_shift_errata
from eavs.sentinels import sentinel_series_for_column

DEFAULT_ACS5_END_YEAR: int = 2024
DEFAULT_CVAP_ROUNDING_GRID: int = 1
CVAP_HIGH_MOE_THRESHOLD: float = 0.20
CVAP_VINTAGE_GAP_WARN_YEARS: int = 2
WI_PARTIAL_SUPPRESSION_REASON: str = "partial_wi_county_mcd_exclusion"
PARTIAL_COUNTY_REPORTING_SUPPRESSION_REASON: str = "partial_county_reporting"
_ACS_VINTAGE_END_YEAR_RE = re.compile(r"^\d{4}-(\d{4})$")

CVAP_5YR_METHODOLOGY_NOTE: str = (
    "5-year ACS Table-Based Summary File B29001 county CVAP pools 60 months of survey samples, "
    "omits SUMLEVEL 060 MCDs, includes domestic citizens disenfranchised by felony/incompetence "
    "statutes while excluding overseas UOCAVA voters (CVAP != VEP; McDonald 2002; Fowler & "
    "Southern 2025), and publishes unrounded integer estimates and 90% MOEs "
    "(cvap_rounding_grid=1; distinct from Census's separate CVAP Special Tabulation County.csv "
    "which applies 5-unit rounding, Gordon 2026). Multi-jurisdiction EAVS rows are rolled up to "
    "county_fips_2022 before rate division with explicit per-metric reporting jurisdiction counts. "
    "County CVAP rates are masked to NA with explicit county_rate_suppressed_reason (precedence: "
    "partial_wi_county_mcd_exclusion -> upstream_errata:<id> -> partial_county_reporting) for WI "
    "municipality-based county rollups omitting multi-county MCDs (is_partial_wi_county=True), "
    "state-years affected by multi-jurisdiction or statewide county FIPS-shift upstream errata "
    "(e.g., VT_S_TOWN_FIPS_SHIFT in 2014/2016/2020/2024), and strictly partial active "
    "multi-jurisdiction county rollups (is_partial_county_reporting=True; confirmed all--88 "
    "consolidated townships excluded from the active-jurisdiction denominator). QA flags "
    "highlight high-MOE rural denominators "
    "(cvap_high_moe_flag when cvap_5yr_rel_moe > 0.20), unmasked rates > 1.0 "
    "(county_rate_exceeds_one_flag, evaluated post-mask), and partial multi-jurisdiction rollups."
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
    ("county_rate_suppressed_reason", pa.string()),
    ("cvap_high_moe_flag", pa.bool_()),
    ("county_rate_exceeds_one_flag", pa.bool_()),
    ("is_partial_county_reporting", pa.bool_()),
)


def _manifest_key_for_acs5_year(acs_end_year: int) -> str:
    if isinstance(acs_end_year, bool):
        raise ValueError(f"acs_end_year must be an integer, got bool {acs_end_year!r}.")
    return f"acs5_b29001_{int(acs_end_year)}"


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
    offline: bool = False,
) -> Path:
    """Download and SHA-256-verify the pinned 5-year ACS B29001 `.dat` file."""
    key = _manifest_key_for_acs5_year(acs_end_year)
    dest, _entry = download_manifest_asset(
        manifest_key=key,
        raw_dir=raw_dir,
        manifest_path=manifest_path,
        key_prefix="acs5_b29001_",
        label=f"ACS 5-yr {int(acs_end_year)} B29001",
        transport=transport,
        offline=offline,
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

    parsed = parse_acs_b29001_dat(
        source_path,
        sumlevel="050",
        geoid_len=5,
        header_label="ACS 5-yr",
    )
    if parsed.empty:
        return apply_arrow_schema(pd.DataFrame(), _COUNTY_CVAP_SCHEMA)

    df = parsed.rename(
        columns={
            "geo_fips": "county_fips_2022",
            "cvap_est": "cvap_5yr_est",
            "cvap_moe": "cvap_5yr_moe",
        }
    )
    df["state_fips"] = df["county_fips_2022"].astype("string").str.slice(0, 2)
    df["cvap_5yr_vintage"] = vintage_label
    df["race_schema_vintage"] = race_vintage
    df["cvap_rounding_grid"] = rounding_grid
    df["cvap_5yr_rel_moe"] = safe_rate(df["cvap_5yr_moe"], df["cvap_5yr_est"])

    df = apply_arrow_schema(df, _COUNTY_CVAP_SCHEMA)
    return df.sort_values(["county_fips_2022"], kind="mergesort").reset_index(drop=True)


def build_county_cvap_5yr(
    *,
    acs_end_year: int = DEFAULT_ACS5_END_YEAR,
    raw_dir: Path = CENSUS_CONTEXT_RAW_DIR,
    out_path: Path | None = COUNTY_CVAP_PARQUET_PATH,
    manifest_path: Path = MANIFEST_PATH,
    transport: httpx.BaseTransport | None = None,
    offline: bool = False,
) -> pd.DataFrame:
    """Download, parse, and optionally write `county_cvap_5yr.parquet` (ZSTD-3, sorted)."""
    key = _manifest_key_for_acs5_year(acs_end_year)
    dat_path, entry = download_manifest_asset(
        manifest_key=key,
        raw_dir=raw_dir,
        manifest_path=manifest_path,
        key_prefix="acs5_b29001_",
        label=f"ACS 5-yr {int(acs_end_year)} B29001",
        transport=transport,
        offline=offline,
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


def _extract_row_acs_end_years(cvap_df: pd.DataFrame) -> pd.Series:
    """Extract nullable Int64 ACS end years from `acs_end_year` or `cvap_5yr_vintage`."""
    explicit = (
        pd.to_numeric(cvap_df["acs_end_year"], errors="coerce").astype("Int64")
        if "acs_end_year" in cvap_df.columns
        else pd.Series(pd.NA, index=cvap_df.index, dtype="Int64")
    )
    fallback_vals: list[int | None] = []
    for raw in cvap_df["cvap_5yr_vintage"].tolist():
        if raw is None or pd.isna(raw):
            fallback_vals.append(None)
            continue
        match = _ACS_VINTAGE_END_YEAR_RE.match(str(raw).strip())
        fallback_vals.append(int(match.group(1)) if match else None)
    fallback = pd.Series(fallback_vals, index=cvap_df.index, dtype="Int64")
    return explicit.combine_first(fallback).astype("Int64")


def join_county_cvap_to_eavs(
    cvap_county_df: pd.DataFrame,
    ts_df: pd.DataFrame,
    geo_bridge_df: pd.DataFrame | None = None,
    *,
    year: int | Sequence[int] | None = 2024,
    errata_df: pd.DataFrame | None = None,
    sentinels_df: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Roll up EAVS rows to `(Year, State_Abbr, county_fips_2022)` FIRST, then join 5-yr CVAP.

    Enforces county-level numerator aggregation before dividing by county CVAP so sub-county
    jurisdictions (CT/MA/ME/NH/RI/VT towns, IL 6 city boards, MO Kansas City + Jackson County,
    and WI single-county MCDs) are never divided individually by a full county or CT Planning
    Region CVAP denominator. Excludes confirmed consolidated `-88` jurisdictions (all three
    numeric metrics null, both primary voter-base `regist_tot` and `turnout_tot` in `{-88, -77}`
    with at least one `-88`, and no `-99`) from the active-jurisdiction denominator when
    evaluating `is_partial_county_reporting` (via inline sentinels or `sentinels_df`), while
    keeping `eavs_jurisdictions_in_county` intact. Masks CVAP-denominated county rates to `<NA>`
    (with explicit `county_rate_suppressed_reason` precedence: `partial_wi_county_mcd_exclusion` ->
    `upstream_errata:<id>` -> `partial_county_reporting`) for partial WI MCD-cycle counties,
    state-years affected by multi-jurisdiction/statewide upstream `FIPSCode`-shift errata
    (`VT_S_TOWN_FIPS_SHIFT`), and partial multi-jurisdiction county reporting, warns when
    `abs(election_year - acs_end_year) > 2`, nulls negative Census controlled-MOE sentinels
    (e.g., `-555555555`), and excludes rows without a valid `county_fips_2022`.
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
    cvap_right["cvap_5yr_rel_moe"] = safe_rate(moe_clean, est_num)
    cvap_right["_acs_end_year"] = _extract_row_acs_end_years(cvap_right)

    attached = align_eavs_geo_bridge(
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

    county_rows["_regist_tot"] = col_nonneg(county_rows, "regist_tot")
    county_rows["_regist_actv"] = col_nonneg(county_rows, "regist_actv")
    county_rows["_turnout_tot"] = col_nonneg(county_rows, "turnout_tot")

    # Identify confirmed all--88 ("Does not apply") consolidated jurisdictions (e.g., Maine
    # unorganized townships whose votes are reported in a sibling town) so they are excluded
    # from the active-jurisdiction denominator in `is_partial_county_reporting`.
    sentinels_active = sentinels_df
    if sentinels_active is not None and not sentinels_active.empty:
        if "variable" in sentinels_active.columns:
            sentinels_active = sentinels_active[
                sentinels_active["variable"].isin(["regist_tot", "regist_actv", "turnout_tot"])
            ]
        if years_filter is not None and "Year" in sentinels_active.columns:
            sentinels_active = sentinels_active[
                pd.to_numeric(sentinels_active["Year"], errors="coerce").isin(years_filter)
            ]

    sent_reg = sentinel_series_for_column(
        county_rows,
        "regist_tot",
        county_rows["regist_tot"] if "regist_tot" in county_rows.columns else None,
        sentinels_active,
    )
    sent_actv = sentinel_series_for_column(
        county_rows,
        "regist_actv",
        county_rows["regist_actv"] if "regist_actv" in county_rows.columns else None,
        sentinels_active,
    )
    sent_turn = sentinel_series_for_column(
        county_rows,
        "turnout_tot",
        county_rows["turnout_tot"] if "turnout_tot" in county_rows.columns else None,
        sentinels_active,
    )
    all_three_null = (
        county_rows["_regist_tot"].isna()
        & county_rows["_regist_actv"].isna()
        & county_rows["_turnout_tot"].isna()
    )
    primary_na_or_skip = sent_reg.isin([-88.0, -77.0]) & sent_turn.isin([-88.0, -77.0])
    primary_has_88 = (sent_reg == -88.0) | (sent_turn == -88.0)
    any_dna_99 = (sent_reg == -99.0) | (sent_actv == -99.0) | (sent_turn == -99.0)
    county_rows["_is_consolidated_88"] = (
        all_three_null & primary_na_or_skip & primary_has_88 & ~any_dna_99
    ).fillna(False)
    # Turnout-only consolidated townships (e.g., 2022 Maine unorganized townships whose
    # registration counts are reported separately while turnout_tot == -88 is consolidated into
    # a sibling town) are excluded from the turnout active-jurisdiction denominator without
    # masking 100%-reported county registration rates.
    county_rows["_is_turnout_consolidated_88"] = (
        ~county_rows["_is_consolidated_88"]
        & county_rows["_turnout_tot"].isna()
        & (sent_turn == -88.0)
        & county_rows["_regist_tot"].notna()
        & ~any_dna_99
    ).fillna(False)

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
            _consolidated_88_jurisdictions=("_is_consolidated_88", "sum"),
            _turnout_consolidated_88_jurisdictions=("_is_turnout_consolidated_88", "sum"),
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
        "_acs_end_year",
    ]
    rolled["county_fips_2022"] = rolled["county_fips_2022"].astype(pd.ArrowDtype(pa.string()))
    merged = rolled.merge(
        cvap_right.loc[:, cvap_join_cols],
        on="county_fips_2022",
        how="left",
        validate="many_to_one",
    )

    # Vintage-alignment guard: warn whenever joined election year and ACS end year diverge by > 2y.
    vintage_gap_pairs = sorted(
        {
            (int(elec_yr), int(acs_yr))
            for elec_yr, acs_yr in zip(
                merged["Year"].tolist(),
                merged["_acs_end_year"].tolist(),
                strict=True,
            )
            if elec_yr is not None
            and not pd.isna(elec_yr)
            and acs_yr is not None
            and not pd.isna(acs_yr)
            and abs(int(elec_yr) - int(acs_yr)) > CVAP_VINTAGE_GAP_WARN_YEARS
        }
    )
    if not vintage_gap_pairs and merged["_acs_end_year"].isna().all():
        right_end_years = sorted({int(v) for v in cvap_right["_acs_end_year"].dropna().tolist()})
        merged_elec_years = sorted({int(v) for v in merged["Year"].dropna().tolist()})
        vintage_gap_pairs = [
            (elec_yr, acs_yr)
            for elec_yr in merged_elec_years
            for acs_yr in right_end_years
            if abs(elec_yr - acs_yr) > CVAP_VINTAGE_GAP_WARN_YEARS
        ]
    for elec_yr, acs_yr in vintage_gap_pairs:
        logger.warning(
            f"ACS 5-yr CVAP vintage gap exceeds {CVAP_VINTAGE_GAP_WARN_YEARS} years: "
            f"joining election_year={elec_yr} against acs_end_year={acs_yr} "
            f"(gap={abs(elec_yr - acs_yr)} years); county CVAP denominators may reflect "
            "multi-year demographic shifts."
        )

    denom = pd.to_numeric(merged["cvap_5yr_est"], errors="coerce")
    merged["county_registration_rate"] = safe_rate(merged["regist_tot"], denom)
    merged["county_active_registration_rate"] = safe_rate(merged["regist_actv"], denom)
    merged["county_turnout_rate_cvap"] = safe_rate(merged["turnout_tot"], denom)

    reg_active = merged["eavs_jurisdictions_in_county"] - merged["_consolidated_88_jurisdictions"]
    turn_active = reg_active - merged["_turnout_consolidated_88_jurisdictions"]
    reg_rep = merged["regist_tot_reporting_jurisdictions"]
    actv_rep = merged["regist_actv_reporting_jurisdictions"]
    turn_rep = merged["turnout_tot_reporting_jurisdictions"]
    merged["is_partial_county_reporting"] = (
        ((reg_active > 1) & ((reg_rep > 0) & (reg_rep < reg_active)))
        | ((reg_active > 1) & ((actv_rep > 0) & (actv_rep < reg_active)))
        | ((turn_active > 1) & ((turn_rep > 0) & (turn_rep < turn_active)))
    ).fillna(False)

    # Mask corrupted/truncated county CVAP rates (partial WI MCD cycles, upstream FIPS-shift
    # errata such as VT_S_TOWN_FIPS_SHIFT, and partial multi-jurisdiction county reporting) while
    # preserving raw counts and documenting the highest-precedence suppression reason.
    fips_shift_map = extract_fips_shift_errata(errata_df)
    suppression_reasons: list[str | None] = []
    for yr_val, st_val, is_wi_partial, is_partial_rep in zip(
        merged["Year"].tolist(),
        merged["State_Abbr"].tolist(),
        merged["is_partial_wi_county"].fillna(False).tolist(),
        merged["is_partial_county_reporting"].fillna(False).tolist(),
        strict=True,
    ):
        if bool(is_wi_partial):
            suppression_reasons.append(WI_PARTIAL_SUPPRESSION_REASON)
            continue
        err_ids: list[str] = []
        if (
            yr_val is not None
            and not pd.isna(yr_val)
            and st_val is not None
            and not pd.isna(st_val)
        ):
            err_ids = fips_shift_map.get((str(st_val).strip().upper(), int(yr_val)), [])
        if err_ids:
            suppression_reasons.append("; ".join(f"upstream_errata:{err_id}" for err_id in err_ids))
        elif bool(is_partial_rep):
            suppression_reasons.append(PARTIAL_COUNTY_REPORTING_SUPPRESSION_REASON)
        else:
            suppression_reasons.append(None)

    merged["county_rate_suppressed_reason"] = pd.Series(
        suppression_reasons,
        index=merged.index,
        dtype=pd.ArrowDtype(pa.string()),
    )
    suppressed_mask = merged["county_rate_suppressed_reason"].notna()
    if suppressed_mask.any():
        for rate_col in (
            "county_registration_rate",
            "county_active_registration_rate",
            "county_turnout_rate_cvap",
        ):
            merged[rate_col] = merged[rate_col].mask(suppressed_mask, pd.NA)

    # Hard monotonic algebraic invariant: active registered voters are a subset of total
    # registered voters, so county_active_registration_rate must never exceed
    # county_registration_rate. Null both registration rates on invalid inversions while
    # preserving raw counts and county_turnout_rate_cvap.
    reg_rate_num = pd.to_numeric(merged["county_registration_rate"], errors="coerce")
    actv_rate_num = pd.to_numeric(merged["county_active_registration_rate"], errors="coerce")
    inv_mask = reg_rate_num.notna() & actv_rate_num.notna() & (actv_rate_num > reg_rate_num + 1e-12)
    if inv_mask.any():
        inv_labels = [
            f"{st} {fips} ({int(yr)})"
            for st, fips, yr in zip(
                merged.loc[inv_mask, "State_Abbr"],
                merged.loc[inv_mask, "county_fips_2022"],
                merged.loc[inv_mask, "Year"],
                strict=True,
            )
        ]
        preview = ", ".join(inv_labels[:10])
        suffix = "..." if len(inv_labels) > 10 else ""
        logger.warning(
            f"Suppressed {int(inv_mask.sum())} county registration rate pair(s) "
            "(monotonic invariant violation: county_active_registration_rate > "
            f"county_registration_rate; {preview}{suffix})"
        )
        merged["county_registration_rate"] = merged["county_registration_rate"].mask(
            inv_mask, pd.NA
        )
        merged["county_active_registration_rate"] = merged["county_active_registration_rate"].mask(
            inv_mask, pd.NA
        )

    # Boolean QA flags evaluated on post-suppression rates so masked rows evaluate to False.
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
    parser.add_argument(
        "--skip-downloads",
        action="store_true",
        help="Verify cached raw Census .dat file SHA-256 offline with zero HTTP requests.",
    )
    args = parser.parse_args(argv)
    if args.download_only:
        download_acs5_b29001(
            acs_end_year=args.acs_end_year,
            raw_dir=args.raw_dir,
            manifest_path=args.manifest,
            offline=args.skip_downloads,
        )
        return
    build_county_cvap_5yr(
        acs_end_year=args.acs_end_year,
        raw_dir=args.raw_dir,
        out_path=args.out,
        manifest_path=args.manifest,
        offline=args.skip_downloads,
    )


if __name__ == "__main__":
    main()
