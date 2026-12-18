"""Bitemporal EAVS geography bridge, `regist_tot` jump QA, and Duncan–Davis split bounds.

Maps every EAVS timeseries row (`2004–2024`) to:
- `eavs_row_id`: unique 1:1 intra-build foreign key back to `timeseries.parquet`
- `canonical_geo_id`: stable cross-cycle longitudinal entity identifier
- `county_fips_2020`: pre-2022 legacy/historical 5-digit county FIPS vintage (e.g., CT
  `09001–09015`, VA Bedford City `51515`, SD Shannon County `46113`)
- `county_fips_2022`: 2022+ modern 5-digit county / CT Planning Region vintage (e.g., CT
  `09110–09190`, VA Bedford County `51019`, SD Oglala Lakota County `46102`)
- `geo_resolution`: 7-class granularity enum (`eavs.fips.GEO_RESOLUTIONS`)
- `regist_tot_jump_flag`: consecutive-biennial-cycle (`year_diff == 2`) `regist_tot` jump QA flag
  (`> ±15%`, prior `>= 100`); flags single-cycle denominator jumps that can arise from AVR
  adoption, list maintenance purges, reporting-unit changes, or boundary shifts — NOT confirmed
  geographic boundary changes

Also provides VAP-weighted Duncan–Davis partial-identification bounds for splitting
county-level EAVS counts across congressional or legislative districts.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
import re

from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa

from eavs.config import CLEANED_DATA_DIR
from eavs.fips import (
    GEO_RESOLUTIONS,
    SYNTHETIC_COUNTY_PREFIXES,
    align_by_eavs_row_id_or_4tuple,
    assign_eavs_row_id,
    classify_geo_resolution,
    derive_county_fips,
    has_valid_eavs_row_id,
    load_ct_planning_region_map,
    load_ct_town_name_map,
    normalize_fips_series,
)
from eavs.io import PARQUET_KWARGS as PARQUET_KWARGS
from eavs.io import clean_opt_str, clean_opt_str_scalar, write_parquet_atomic

OVERRIDES_PATH: Path = Path(__file__).parent / "assets" / "historical_geo_overrides.csv"
GEO_BRIDGE_PATH: Path = CLEANED_DATA_DIR / "eavs_geo_bridge.parquet"

DEFAULT_BRIDGE_ATTACH_COLS: tuple[str, ...] = (
    "canonical_geo_id",
    "county_fips_2020",
    "county_fips_2022",
    "geo_resolution",
    "regist_tot_jump_flag",
)

_REQUIRED_OVERRIDE_COLS = (
    "state_abbr",
    "jurisdiction_name",
    "min_year",
    "max_year",
    "canonical_geo_id",
    "county_fips_2020",
    "county_fips_2022",
    "geo_resolution",
    "notes",
)
_FIPS5_RE = re.compile(r"^\d{5}$")
_SLUG_RE = re.compile(r"[^A-Z0-9]+")

# Official Census mapping from Connecticut's 169 town names to 10-digit legacy COUSUB GEOIDs
# loaded from `eavs/assets/ct_town_planning_region_fips.csv`. Used as a fallback ONLY when a
# legacy input file truncated CT town FIPSCode to 5 digits (`09001–09015`).
CT_TOWN_NAME_TO_COUSUB_FIPS: dict[str, str] = load_ct_town_name_map()


@dataclass(frozen=True)
class _GeoOverride:
    min_year: int
    max_year: int
    canonical_geo_id: str
    county_fips_2020: str | None
    county_fips_2022: str | None
    geo_resolution: str


def load_historical_overrides(path: Path = OVERRIDES_PATH) -> pd.DataFrame:
    """Load and validate the curated historical EAVS geography override table."""
    df = pd.read_csv(path, dtype=str, keep_default_na=True)
    missing = [col for col in _REQUIRED_OVERRIDE_COLS if col not in df.columns]
    if missing:
        raise ValueError(f"historical_geo_overrides CSV missing column(s): {missing}")

    out = df.loc[:, list(_REQUIRED_OVERRIDE_COLS)].copy()
    out["state_abbr"] = out["state_abbr"].astype("string").str.strip().str.upper()
    out["jurisdiction_name"] = out["jurisdiction_name"].astype("string").str.strip().str.upper()
    out["canonical_geo_id"] = out["canonical_geo_id"].astype("string").str.strip()
    out["geo_resolution"] = out["geo_resolution"].astype("string").str.strip()
    out["county_fips_2020"] = clean_opt_str(out["county_fips_2020"])
    out["county_fips_2022"] = clean_opt_str(out["county_fips_2022"])
    out["notes"] = clean_opt_str(out["notes"])
    out["min_year"] = pd.to_numeric(out["min_year"], errors="raise").astype(
        pd.ArrowDtype(pa.int64())
    )
    out["max_year"] = pd.to_numeric(out["max_year"], errors="raise").astype(
        pd.ArrowDtype(pa.int64())
    )

    for col in ("state_abbr", "jurisdiction_name", "canonical_geo_id", "geo_resolution"):
        if out[col].isna().any() or (out[col] == "").any():
            raise ValueError(f"historical_geo_overrides column '{col}' contains empty/null values.")
        out[col] = out[col].astype(pd.ArrowDtype(pa.string()))

    if (out["min_year"] > out["max_year"]).any():
        raise ValueError("historical_geo_overrides contains row(s) with min_year > max_year.")

    bad_res = sorted(set(out["geo_resolution"].tolist()) - GEO_RESOLUTIONS)
    if bad_res:
        raise ValueError(f"historical_geo_overrides contains invalid geo_resolution: {bad_res}")

    for fcol in ("county_fips_2020", "county_fips_2022"):
        non_null = out[fcol].dropna().tolist()
        bad_fips = [v for v in non_null if not _FIPS5_RE.match(str(v))]
        if bad_fips:
            raise ValueError(f"historical_geo_overrides '{fcol}' has non-5-digit FIPS: {bad_fips}")

    # Ensure year intervals do not overlap for any (state_abbr, jurisdiction_name).
    for key, grp in out.groupby(["state_abbr", "jurisdiction_name"], sort=False):
        intervals = sorted(zip(grp["min_year"].tolist(), grp["max_year"].tolist(), strict=True))
        for (_, prev_max), (curr_min, _) in zip(intervals, intervals[1:], strict=False):
            if curr_min <= prev_max:
                raise ValueError(f"Overlapping override year intervals for {key}: {intervals}")

    return out


def _index_overrides(overrides_df: pd.DataFrame) -> dict[tuple[str, str], list[_GeoOverride]]:
    index: dict[tuple[str, str], list[_GeoOverride]] = {}
    for row in overrides_df.itertuples(index=False):
        key = (str(row.state_abbr), str(row.jurisdiction_name))
        entry = _GeoOverride(
            min_year=int(row.min_year),
            max_year=int(row.max_year),
            canonical_geo_id=str(row.canonical_geo_id),
            county_fips_2020=clean_opt_str_scalar(row.county_fips_2020),
            county_fips_2022=clean_opt_str_scalar(row.county_fips_2022),
            geo_resolution=str(row.geo_resolution),
        )
        index.setdefault(key, []).append(entry)
    return index


def _match_override(
    override_index: dict[tuple[str, str], list[_GeoOverride]],
    state_abbr: str,
    jname_upper: str,
    year: int,
) -> _GeoOverride | None:
    for entry in override_index.get((state_abbr, jname_upper), ()):
        if entry.min_year <= year <= entry.max_year:
            return entry
    return None


def _name_slug(jname_upper: str) -> str:
    slug = _SLUG_RE.sub("_", jname_upper).strip("_")
    return slug or "UNKNOWN"


def flag_regist_tot_jumps(
    bridge_df: pd.DataFrame,
    ts_df: pd.DataFrame,
    *,
    metric_col: str = "regist_tot",
    max_rel_jump: float = 0.15,
    min_prior_value: float = 100.0,
) -> pd.Series:
    """Flag consecutive-biennial-cycle jumps > ±15% in `regist_tot` on `canonical_geo_id`.

    Flags single-cycle jumps in `metric_col` (default `regist_tot`, > ±15% with
    `prior >= min_prior_value`), which can arise from Automatic Voter Registration (AVR)
    adoption, list maintenance purges, reporting-unit changes, or boundary shifts — NOT
    confirmed geographic boundary changes.

    Aggregates non-negative observations of `metric_col` to `(canonical_geo_id, Year)`,
    compares each observed cycle to the immediately preceding observed cycle for the same
    `canonical_geo_id`, and returns `True` ONLY when the two cycles are strictly consecutive
    biennial elections (`current_year - prior_year == 2`), `prior >= min_prior_value`, and
    `abs(current - prior) / prior > max_rel_jump`. Non-consecutive reporting gaps (e.g.,
    `2004 -> 2012` or `2016 -> 2020` with `2018` missing) evaluate to `False`.
    """
    if bridge_df.empty or metric_col not in ts_df.columns:
        return pd.Series(False, index=bridge_df.index, dtype=pd.ArrowDtype(pa.bool_()))

    if has_valid_eavs_row_id(bridge_df, require_unique=False) and has_valid_eavs_row_id(
        ts_df, require_unique=True
    ):
        metric_map = ts_df.set_index("eavs_row_id")[metric_col]
        metric_vals = bridge_df["eavs_row_id"].map(metric_map)
    elif len(bridge_df) == len(ts_df) and bridge_df.index.equals(ts_df.index):
        metric_vals = ts_df[metric_col]
    else:
        raise ValueError(
            "flag_regist_tot_jumps requires unique 'eavs_row_id' in both DataFrames "
            "or identical index alignment between bridge_df and ts_df."
        )

    numeric = pd.to_numeric(metric_vals, errors="coerce").astype("float64")
    numeric = numeric.where(numeric >= 0.0)

    work = pd.DataFrame(
        {
            "canonical_geo_id": bridge_df["canonical_geo_id"].astype("string"),
            "Year": pd.to_numeric(bridge_df["Year"], errors="coerce").astype("Int64"),
            "_val": numeric,
        },
        index=bridge_df.index,
    )

    # Collapse same-(canonical_geo_id, Year) duplicates so same-year rows never compare against
    # each other as consecutive cycles.
    yearly = (
        work.groupby(["canonical_geo_id", "Year"], sort=True, dropna=False)["_val"]
        .sum(min_count=1)
        .reset_index()
    )
    observed = yearly.dropna(subset=["canonical_geo_id", "Year", "_val"]).sort_values(
        ["canonical_geo_id", "Year"], kind="mergesort"
    )
    if observed.empty:
        return pd.Series(False, index=bridge_df.index, dtype=pd.ArrowDtype(pa.bool_()))

    grouped_obs = observed.groupby("canonical_geo_id", sort=False)
    prior = grouped_obs["_val"].shift(1)
    prior_year = grouped_obs["Year"].shift(1)
    # Require strictly consecutive biennial cycles so multi-cycle reporting gaps
    # (e.g., 2004 -> 2012 or 2016 -> 2020) are never treated as single-cycle jumps.
    is_consecutive_biennial = (observed["Year"] - prior_year).eq(2).fillna(False)
    valid_prior = (
        prior.notna() & is_consecutive_biennial & (prior > 0.0) & (prior >= float(min_prior_value))
    )
    with np.errstate(divide="ignore", invalid="ignore"):
        rel_jump = np.where(valid_prior, (observed["_val"] - prior).abs() / prior, np.nan)
    # Guard exact boundary equality (e.g., 15.00% = 0.15) against IEEE-754 rounding drift.
    flagged = valid_prior & (rel_jump > float(max_rel_jump) + 1e-12)
    flag_lookup = pd.Series(
        flagged.fillna(False).to_numpy(dtype=bool),
        index=pd.MultiIndex.from_arrays([observed["canonical_geo_id"], observed["Year"]]),
    )
    row_keys = pd.MultiIndex.from_arrays([work["canonical_geo_id"], work["Year"]])
    mapped = row_keys.map(flag_lookup).fillna(False).astype(bool)
    return pd.Series(
        mapped.to_numpy(dtype=bool), index=bridge_df.index, dtype=pd.ArrowDtype(pa.bool_())
    )


def build_geo_bridge(
    ts: pd.DataFrame | None = None,
    *,
    out_path: Path | None = GEO_BRIDGE_PATH,
    overrides_path: Path = OVERRIDES_PATH,
    metric_col: str = "regist_tot",
    max_rel_jump: float = 0.15,
) -> pd.DataFrame:
    """Build the bitemporal EAVS geography bridge (`eavs_geo_bridge.parquet`)."""
    source_ts = (
        pd.read_parquet(CLEANED_DATA_DIR / "timeseries.parquet") if ts is None else ts.copy()
    )
    required_cols = ("Year", "State_Abbr", "FIPSCode", "Jurisdiction_Name")
    missing = [col for col in required_cols if col not in source_ts.columns]
    if missing:
        raise ValueError(f"build_geo_bridge input missing required column(s): {missing}")

    overrides_df = load_historical_overrides(overrides_path)
    override_index = _index_overrides(overrides_df)
    ct_map = load_ct_planning_region_map()

    years = pd.to_numeric(source_ts["Year"], errors="coerce").astype(pd.ArrowDtype(pa.int64()))
    states = pd.Series(
        [
            str(v).strip().upper() if v is not None and not pd.isna(v) else None
            for v in source_ts["State_Abbr"].tolist()
        ],
        index=source_ts.index,
        dtype=pd.ArrowDtype(pa.string()),
    )
    norm_fips = normalize_fips_series(source_ts["FIPSCode"])
    jnames = pd.Series(
        [
            str(v).strip() if v is not None and not pd.isna(v) else None
            for v in source_ts["Jurisdiction_Name"].tolist()
        ],
        index=source_ts.index,
        dtype=pd.ArrowDtype(pa.string()),
    )

    if has_valid_eavs_row_id(source_ts, require_unique=True):
        row_ids = source_ts["eavs_row_id"].astype(pd.ArrowDtype(pa.string()))
    else:
        row_ids = assign_eavs_row_id(
            pd.DataFrame(
                {
                    "Year": years,
                    "State_Abbr": states,
                    "FIPSCode": norm_fips,
                    "Jurisdiction_Name": jnames,
                },
                index=source_ts.index,
            )
        )

    derived_fips = derive_county_fips(norm_fips, states, jnames)

    canonical_ids: list[str] = []
    fips_2020: list[str | None] = []
    fips_2022: list[str | None] = []
    resolutions: list[str] = []

    for yr, st, code, jname, derived in zip(
        years.tolist(),
        states.tolist(),
        norm_fips.tolist(),
        jnames.tolist(),
        derived_fips.tolist(),
        strict=True,
    ):
        st_up = str(st) if st is not None and not pd.isna(st) else ""
        code_str = None if code is None or pd.isna(code) else str(code)
        jname_str = "" if jname is None or pd.isna(jname) else str(jname)
        jname_up = jname_str.upper()
        derived_str = None if derived is None or pd.isna(derived) else str(derived)
        yr_int = int(yr) if yr is not None and not pd.isna(yr) else -1

        # 1. Historical override match has highest priority.
        override = _match_override(override_index, st_up, jname_up, yr_int)
        if override is not None:
            canonical_ids.append(override.canonical_geo_id)
            fips_2020.append(override.county_fips_2020)
            fips_2022.append(override.county_fips_2022)
            resolutions.append(override.geo_resolution)
            continue

        # 2. Connecticut 169 towns -> dual bitemporal FIPS (2020 county + 2022 Planning Region).
        if code_str is not None and code_str in ct_map:
            canonical_ids.append(code_str)
            fips_2020.append(code_str[:5])
            fips_2022.append(ct_map[code_str])
            resolutions.append("municipality_single_county")
            continue

        if st_up == "CT" and jname_up in CT_TOWN_NAME_TO_COUSUB_FIPS:
            legacy_cousub = CT_TOWN_NAME_TO_COUSUB_FIPS[jname_up]
            if code_str is None or (len(code_str) == 5 and code_str == legacy_cousub[:5]):
                canonical_ids.append(legacy_cousub)
                fips_2020.append(legacy_cousub[:5])
                fips_2022.append(ct_map[legacy_cousub])
                resolutions.append("municipality_single_county")
                continue

        # 3. General resolution + cross-cycle canonical_geo_id.
        res = classify_geo_resolution(code_str, st_up, jname_str)
        c2020 = derived_str
        c2022 = derived_str

        if res == "county" and c2022 is not None:
            cid = c2022
        elif (
            code_str is not None
            and code_str.isdigit()
            and len(code_str) == 10
            and code_str[:5] not in SYNTHETIC_COUNTY_PREFIXES
        ):
            cid = code_str
        elif (
            code_str is not None
            and code_str.isdigit()
            and len(code_str) == 5
            and code_str not in SYNTHETIC_COUNTY_PREFIXES
            and not (st_up != "WI" and code_str.startswith("000"))
        ):
            if st_up == "WI":
                cid = f"WI_{code_str}"
            elif c2022 is not None:
                cid = c2022
            else:
                cid = f"{st_up}_{code_str}"
        else:
            cid = f"{st_up}_NAME_{_name_slug(jname_up)}"

        canonical_ids.append(cid)
        fips_2020.append(c2020)
        fips_2022.append(c2022)
        resolutions.append(res)

    bridge = pd.DataFrame(
        {
            "eavs_row_id": row_ids,
            "canonical_geo_id": pd.Series(
                canonical_ids, index=source_ts.index, dtype=pd.ArrowDtype(pa.string())
            ),
            "Year": years,
            "State_Abbr": states,
            "FIPSCode": norm_fips,
            "Jurisdiction_Name": jnames,
            "county_fips_2020": pd.Series(
                fips_2020, index=source_ts.index, dtype=pd.ArrowDtype(pa.string())
            ),
            "county_fips_2022": pd.Series(
                fips_2022, index=source_ts.index, dtype=pd.ArrowDtype(pa.string())
            ),
            "geo_resolution": pd.Series(
                resolutions, index=source_ts.index, dtype=pd.ArrowDtype(pa.string())
            ),
        },
        index=source_ts.index,
    )

    ts_for_qa = source_ts.assign(eavs_row_id=row_ids)
    bridge["regist_tot_jump_flag"] = flag_regist_tot_jumps(
        bridge,
        ts_for_qa,
        metric_col=metric_col,
        max_rel_jump=max_rel_jump,
    )

    bridge = bridge.sort_values(
        ["Year", "State_Abbr", "eavs_row_id"], kind="mergesort", na_position="last"
    ).reset_index(drop=True)

    if out_path is not None:
        target = write_parquet_atomic(bridge, Path(out_path), single_row_group=True)
        logger.info(f"Saved EAVS geo bridge ({len(bridge):,} rows): {target}")

    return bridge


def align_eavs_geo_bridge(
    ts_df: pd.DataFrame,
    geo_bridge_df: pd.DataFrame | None = None,
    *,
    bridge_cols: Sequence[str] | None = None,
) -> pd.DataFrame:
    """Attach bitemporal `eavs_geo_bridge` columns 1:1 onto an EAVS timeseries DataFrame.

    Auto-builds the bridge via `build_geo_bridge(ts_df, out_path=None)` when `geo_bridge_df`
    is None. Prefers exact `eavs_row_id` alignment (deriving deterministic IDs when `ts_df`
    omits `eavs_row_id` while `geo_bridge_df` carries valid unique IDs) and falls back cleanly
    to normalized 4-tuple alignment via `align_by_eavs_row_id_or_4tuple`.
    """
    requested = tuple(DEFAULT_BRIDGE_ATTACH_COLS if bridge_cols is None else bridge_cols)
    bridge = build_geo_bridge(ts_df, out_path=None) if geo_bridge_df is None else geo_bridge_df
    keep_bridge = [c for c in requested if c in bridge.columns]
    if not keep_bridge:
        return ts_df.copy()

    work = ts_df.copy()
    overlap = [c for c in keep_bridge if c in work.columns]
    if overlap:
        work = work.drop(columns=overlap)

    left_for_align = work
    if (
        not has_valid_eavs_row_id(work, require_unique=True)
        and has_valid_eavs_row_id(bridge, require_unique=True)
        and {"Year", "State_Abbr", "FIPSCode", "Jurisdiction_Name"}.issubset(work.columns)
    ):
        derived_rid = assign_eavs_row_id(work)
        bridge_rid_set = set(bridge["eavs_row_id"].astype("string").str.strip().tolist())
        if work.empty or derived_rid.isin(bridge_rid_set).any():
            left_for_align = work.assign(eavs_row_id=derived_rid)

    use_row_id = has_valid_eavs_row_id(left_for_align, require_unique=True) and (
        has_valid_eavs_row_id(bridge, require_unique=True)
    )
    aligned = align_by_eavs_row_id_or_4tuple(
        left_for_align,
        bridge,
        value_cols=keep_bridge,
        require_unique_right=use_row_id,
    )
    for col in keep_bridge:
        work[col] = aligned[col]
    return work


def allocate_split_district_with_bounds(
    county_df: pd.DataFrame,
    weights_df: pd.DataFrame,
    *,
    county_col: str = "county_fips_2022",
    district_col: str = "cd119",
    weight_col: str = "vap_weight",
    numer_col: str = "numerator",
    denom_col: str = "denominator",
    group_cols: Sequence[str] = ("Year", "State_Abbr"),
    whole_county_tol: float = 1e-6,
) -> pd.DataFrame:
    """Allocate county-level EAVS counts to split districts with Duncan–Davis bounds.

    Methodological Contract (Cho & Manski 2009; Jiang et al. 2019; Elzayn et al. 2025):
    - Point allocations and split-county bounds rely on the VAP-proportional denominator
      assumption `D_{c,d} ≈ w_c^{VAP} * D_c` for county `c` intersected with district `d`
      under block-aggregated VAP share `w_c in (0, 1]`.
    - For each valid binomial fragment (`0 <= N_c <= D_c`), deterministic Duncan–Davis
      partial-identification bounds are:
        `LB_{c,d} = max(0, N_c - (1 - w_c) * D_c)`
        `UB_{c,d} = min(N_c, w_c * D_c)`
      satisfying `0 <= dd_rate_lb <= point_rate <= dd_rate_ub <= 1` with exact equality
      (`dd_bound_width == 0`, `whole_county_denominator_share == 1.0`) when all counties in
      a district are whole (`w_c >= 1 - whole_county_tol`).
    - Point estimates are NEVER emitted without `[dd_rate_lb, dd_rate_ub]` and
      `whole_county_denominator_share`.
    - Partial-coverage fail-closed guard: every active district is left-joined against all of
      its positive-weight constituent counties in `weights_df` before masking incomplete rows.
      If any constituent county is missing from `county_df` or lacks valid non-null
      `numerator` and `denominator > 0`, `has_missing_county` is set `True` and
      `point_numerator`, `point_rate`, `dd_numerator_lb`, `dd_numerator_ub`, `dd_rate_lb`,
      `dd_rate_ub`, `dd_bound_width`, and `whole_county_denominator_share` are set to `NaN`.
    - Invalid binomial guard: if any constituent county in a district violates
      `0 <= N_c <= D_c` (e.g., `N_c > D_c`), `has_invalid_binomial_county` is set `True`
      and `point_numerator`, `point_rate`, `dd_rate_lb`, `dd_rate_ub`, `dd_bound_width`,
      `dd_numerator_lb`, and `dd_numerator_ub` are set to `NaN` for that district.
    """
    group_list = list(group_cols)
    req_county = [county_col, numer_col, denom_col, *group_list]
    missing_county = [c for c in req_county if c not in county_df.columns]
    if missing_county:
        raise ValueError(f"county_df missing required column(s): {missing_county}")

    req_weights = [county_col, district_col, weight_col]
    missing_weights = [c for c in req_weights if c not in weights_df.columns]
    if missing_weights:
        raise ValueError(f"weights_df missing required column(s): {missing_weights}")

    out_cols = [
        *group_list,
        district_col,
        "point_numerator",
        "allocated_denominator",
        "dd_numerator_lb",
        "dd_numerator_ub",
        "point_rate",
        "dd_rate_lb",
        "dd_rate_ub",
        "dd_bound_width",
        "whole_county_denominator_share",
        "n_counties_total",
        "n_counties_reporting",
        "n_counties_missing",
        "n_counties_split",
        "has_missing_county",
        "missing_county_weight_share",
        "has_invalid_binomial_county",
    ]

    w_df = weights_df.copy()
    weights = pd.to_numeric(w_df[weight_col], errors="coerce").astype("float64")
    if weights.isna().any():
        raise ValueError(f"weights_df['{weight_col}'] contains null or non-numeric weights.")
    if ((weights < 0.0) | (weights > 1.0 + 1e-6)).any():
        bad = weights[(weights < 0.0) | (weights > 1.0 + 1e-6)].tolist()
        raise ValueError(
            f"weights_df['{weight_col}'] contains weights outside [0, 1] (+1e-6 tol): {bad[:5]}"
        )
    w_df[weight_col] = weights.clip(upper=1.0)
    w_df = w_df[w_df[weight_col] > 0.0].copy()

    shared_groups = [c for c in group_list if c in w_df.columns]
    merge_keys = [county_col, *shared_groups]
    if w_df.duplicated(subset=[*merge_keys, district_col]).any():
        raise ValueError(
            f"weights_df contains duplicate ({merge_keys}, {district_col}) fragment rows."
        )

    c_df = county_df.loc[:, req_county].copy()
    if c_df.duplicated(subset=[*group_list, county_col]).any():
        raise ValueError(
            f"county_df contains duplicate ({[*group_list, county_col]}) rows; "
            "roll up to county grain before split-district allocation."
        )

    # Identify active (group, district) pairs touched by county_df, then expand to ALL
    # positive-weight constituent counties in weights_df and left-join county_df so missing
    # or null counties are accounted for explicitly rather than silently dropped.
    touched = c_df.loc[:, [*group_list, county_col]].merge(
        w_df.loc[:, [*merge_keys, district_col]],
        on=merge_keys,
        how="inner",
    )
    active_districts = touched.loc[:, [*group_list, district_col]].drop_duplicates()
    if active_districts.empty:
        return pd.DataFrame(columns=out_cols)

    expand_keys = [*shared_groups, district_col]
    full_fragments = active_districts.merge(
        w_df.loc[:, [*merge_keys, district_col, weight_col]],
        on=expand_keys,
        how="left",
    )
    merged = full_fragments.merge(
        c_df,
        on=[*group_list, county_col],
        how="left",
    )

    n_val = pd.to_numeric(merged[numer_col], errors="coerce").astype("float64")
    d_val = pd.to_numeric(merged[denom_col], errors="coerce").astype("float64")
    w_arr = merged[weight_col].to_numpy(dtype=np.float64)
    n_arr = n_val.to_numpy(dtype=np.float64)
    d_arr = d_val.to_numpy(dtype=np.float64)

    n_ok = ~np.isnan(n_arr)
    d_ok = ~np.isnan(d_arr)
    is_reporting = n_ok & d_ok & (d_arr > 0.0)
    is_invalid = (n_ok & (n_arr < 0.0)) | (d_ok & (d_arr < 0.0)) | (n_ok & d_ok & (n_arr > d_arr))
    is_whole = w_arr >= (1.0 - float(whole_county_tol))

    valid_for_bounds = is_reporting & (~is_invalid)
    merged["_w_total"] = w_arr
    merged["_w_missing"] = np.where(is_reporting, 0.0, w_arr)
    merged["_hat_n"] = np.where(is_reporting, w_arr * n_arr, 0.0)
    merged["_hat_d"] = np.where(d_ok & (d_arr >= 0.0), w_arr * d_arr, 0.0)
    merged["_whole_d"] = np.where(is_whole & d_ok & (d_arr >= 0.0), w_arr * d_arr, 0.0)
    merged["_lb_n"] = np.where(
        valid_for_bounds, np.maximum(0.0, n_arr - (1.0 - w_arr) * d_arr), 0.0
    )
    merged["_ub_n"] = np.where(valid_for_bounds, np.minimum(n_arr, w_arr * d_arr), 0.0)
    merged["_is_reporting"] = is_reporting.astype(np.int64)
    merged["_is_split"] = (~is_whole).astype(np.int64)
    merged["_is_invalid"] = is_invalid

    rollup_keys = [*group_list, district_col]
    agg = (
        merged.groupby(rollup_keys, sort=True, dropna=False)
        .agg(
            point_numerator=("_hat_n", "sum"),
            allocated_denominator=("_hat_d", "sum"),
            dd_numerator_lb=("_lb_n", "sum"),
            dd_numerator_ub=("_ub_n", "sum"),
            _whole_denom=("_whole_d", "sum"),
            _w_total=("_w_total", "sum"),
            _w_missing=("_w_missing", "sum"),
            n_counties_total=(county_col, "count"),
            n_counties_reporting=("_is_reporting", "sum"),
            n_counties_split=("_is_split", "sum"),
            has_invalid_binomial_county=("_is_invalid", "any"),
        )
        .reset_index()
    )

    agg["n_counties_total"] = agg["n_counties_total"].astype("int64")
    agg["n_counties_reporting"] = agg["n_counties_reporting"].astype("int64")
    agg["n_counties_missing"] = (agg["n_counties_total"] - agg["n_counties_reporting"]).astype(
        "int64"
    )
    agg["n_counties_split"] = agg["n_counties_split"].astype("int64")
    agg["has_missing_county"] = (agg["n_counties_missing"] > 0).astype(bool)
    agg["has_invalid_binomial_county"] = agg["has_invalid_binomial_county"].astype(bool)

    w_tot = agg["_w_total"].to_numpy(dtype=np.float64)
    w_miss = agg["_w_missing"].to_numpy(dtype=np.float64)
    with np.errstate(divide="ignore", invalid="ignore"):
        missing_w_share = np.where(w_tot > 0.0, w_miss / w_tot, np.nan)
    agg["missing_county_weight_share"] = np.clip(missing_w_share, 0.0, 1.0)

    denom = agg["allocated_denominator"].to_numpy(dtype=np.float64)
    pos_denom = denom > 0.0
    inv_dist = agg["has_invalid_binomial_county"].to_numpy(dtype=bool)
    miss_dist = agg["has_missing_county"].to_numpy(dtype=bool)
    fail_closed = inv_dist | miss_dist

    with np.errstate(divide="ignore", invalid="ignore"):
        point_rate = np.where(pos_denom, agg["point_numerator"].to_numpy() / denom, np.nan)
        dd_rate_lb = np.where(pos_denom, agg["dd_numerator_lb"].to_numpy() / denom, np.nan)
        dd_rate_ub = np.where(pos_denom, agg["dd_numerator_ub"].to_numpy() / denom, np.nan)
        whole_share = np.where(pos_denom, agg["_whole_denom"].to_numpy() / denom, np.nan)

    whole_share = np.clip(whole_share, 0.0, 1.0)
    dd_width = dd_rate_ub - dd_rate_lb

    # Fail closed whenever any constituent county is missing or violates 0 <= N <= D.
    agg["point_numerator"] = np.where(fail_closed, np.nan, agg["point_numerator"])
    agg["dd_numerator_lb"] = np.where(fail_closed, np.nan, agg["dd_numerator_lb"])
    agg["dd_numerator_ub"] = np.where(fail_closed, np.nan, agg["dd_numerator_ub"])
    agg["point_rate"] = np.where(fail_closed, np.nan, point_rate)
    agg["dd_rate_lb"] = np.where(fail_closed, np.nan, dd_rate_lb)
    agg["dd_rate_ub"] = np.where(fail_closed, np.nan, dd_rate_ub)
    agg["dd_bound_width"] = np.where(fail_closed, np.nan, dd_width)
    agg["whole_county_denominator_share"] = np.where(miss_dist, np.nan, whole_share)

    return agg.loc[:, out_cols]


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Build the bitemporal EAVS geography bridge (eavs_geo_bridge.parquet)."
    )
    parser.add_argument(
        "--input",
        type=Path,
        default=None,
        help="Input timeseries Parquet path (defaults to data/cleaned/timeseries.parquet).",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=GEO_BRIDGE_PATH,
        help="Output geo bridge Parquet path (defaults to data/cleaned/eavs_geo_bridge.parquet).",
    )
    parser.add_argument(
        "--overrides",
        type=Path,
        default=OVERRIDES_PATH,
        help="Historical geo overrides CSV path.",
    )
    parser.add_argument(
        "--metric-col",
        type=str,
        default="regist_tot",
        help="Denominator column for longitudinal single-cycle jump QA.",
    )
    parser.add_argument(
        "--max-rel-jump",
        type=float,
        default=0.15,
        help="Relative consecutive-biennial-cycle jump threshold for regist_tot jump QA.",
    )
    args = parser.parse_args(argv)
    ts_df = pd.read_parquet(args.input) if args.input is not None else None
    bridge = build_geo_bridge(
        ts_df,
        out_path=args.output,
        overrides_path=args.overrides,
        metric_col=args.metric_col,
        max_rel_jump=args.max_rel_jump,
    )
    logger.info(
        f"Geo bridge built: {len(bridge):,} rows, "
        f"{bridge['canonical_geo_id'].nunique():,} canonical entities, "
        f"{int(bridge['regist_tot_jump_flag'].sum()):,} consecutive-cycle regist_tot jumps flagged."
    )


if __name__ == "__main__":
    main()
