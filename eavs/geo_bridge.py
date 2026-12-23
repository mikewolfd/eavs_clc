"""Bitemporal EAVS geography bridge and `regist_tot` jump QA.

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
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from pathlib import Path
import re

from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa

from eavs.config import CLEANED_DATA_DIR
from eavs.fips import (
    HISTORICAL_OVERRIDES_PATH as OVERRIDES_PATH,
)
from eavs.fips import (
    SYNTHETIC_COUNTY_PREFIXES,
    SYNTHETIC_FIPS_TO_COUNTY_FIPS,
    _override_code_compatible,
    align_by_eavs_row_id_or_4tuple,
    assign_eavs_row_id,
    classify_geo_resolution,
    derive_county_fips,
    has_valid_eavs_row_id,
    index_historical_overrides,
    load_ct_planning_region_map,
    load_ct_town_name_map,
    load_historical_overrides,
    match_historical_override,
    normalize_fips_series,
)
from eavs.io import write_parquet_atomic

GEO_BRIDGE_PATH: Path = CLEANED_DATA_DIR / "eavs_geo_bridge.parquet"

DEFAULT_BRIDGE_ATTACH_COLS: tuple[str, ...] = (
    "canonical_geo_id",
    "county_fips_2020",
    "county_fips_2022",
    "geo_resolution",
    "regist_tot_jump_flag",
)

_SLUG_RE = re.compile(r"[^A-Z0-9]+")

VCU_ADMIN_GRAINS: frozenset[str] = frozenset(
    {
        "town",
        "city",
        "township",
        "village",
        "ward",
        "municipal_board",
        "county",
        "statewide",
    }
)
_NEW_ENGLAND_TOWN_STATES: frozenset[str] = frozenset({"CT", "MA", "ME", "NH", "RI", "VT"})
_WARD_RE = re.compile(r"\bWARD\s*\d+\b", re.IGNORECASE)
_NH_WARD_CODE_RE = re.compile(r"(?:\s|^)(?:0[1-9]|[1-9]\d)$")
_VILLAGE_RE = re.compile(r"(?:^VILLAGE\s+OF\s+|\bVILLAGE\b)", re.IGNORECASE)
_TOWNSHIP_RE = re.compile(
    r"(?:^(?:CHARTER\s+)?TOWNSHIP\s+OF\s+|\b(?:TOWNSHIP|TWP)\b)", re.IGNORECASE
)
_CITY_RE = re.compile(r"(?:^CITY\s+OF\s+|\bCITY\b)", re.IGNORECASE)
_TOWN_RE = re.compile(r"(?:^TOWN\s+OF\s+|\bTOWN\b)", re.IGNORECASE)
_COUNTY_NAME_RE = re.compile(r"\b(?:COUNTY|PARISH|BOROUGH)\b", re.IGNORECASE)

# Official Census mapping from Connecticut's 169 town names to 10-digit legacy COUSUB GEOIDs
# loaded from `eavs/assets/ct_town_planning_region_fips.csv`. Used as a fallback ONLY when a
# legacy input file truncated CT town FIPSCode to 5 digits (`09001–09015`).
CT_TOWN_NAME_TO_COUSUB_FIPS: dict[str, str] = load_ct_town_name_map()


def classify_vcu_admin_grain(
    state_abbr: object,
    jurisdiction_name: object,
    geo_resolution: object,
) -> str:
    """Classify a jurisdiction into the 8-value VCU administrative grain vocabulary.

    Returns one of ``VCU_ADMIN_GRAINS``: ``town``, ``city``, ``township``, ``village``,
    ``ward``, ``municipal_board``, ``county``, or ``statewide``. Shared across
    ``dim_vcu_jurisdiction`` and ``mart_9_vcu_jurisdictions`` without mutating the
    ``eavs_geo_bridge.parquet`` schema.
    """
    st = "" if state_abbr is None or pd.isna(state_abbr) else str(state_abbr).strip().upper()
    name = (
        ""
        if jurisdiction_name is None or pd.isna(jurisdiction_name)
        else re.sub(r"\s+", " ", str(jurisdiction_name).strip().upper())
    )
    res = (
        ""
        if geo_resolution is None or pd.isna(geo_resolution)
        else str(geo_resolution).strip().lower()
    )

    if res == "municipal_board":
        return "municipal_board"
    if res in {"statewide", "territory_statewide"}:
        return "statewide"
    if res == "county":
        return "county"

    if _WARD_RE.search(name) or (st == "NH" and bool(_NH_WARD_CODE_RE.search(name))):
        return "ward"
    if _VILLAGE_RE.search(name):
        return "village"
    if _TOWNSHIP_RE.search(name):
        return "township"
    if _CITY_RE.search(name):
        return "city"
    if _TOWN_RE.search(name) or st in _NEW_ENGLAND_TOWN_STATES:
        return "town"
    if res in {"municipality_single_county", "multi_county"}:
        return "town"
    if _COUNTY_NAME_RE.search(name):
        return "county"
    return "town"


def classify_vcu_admin_grain_series(
    df: pd.DataFrame,
    *,
    state_col: str = "State_Abbr",
    name_col: str = "Jurisdiction_Name",
    resolution_col: str = "geo_resolution",
) -> pd.Series:
    """Vectorized wrapper returning an Arrow string Series of ``VCU_ADMIN_GRAINS`` values."""
    if df.empty:
        return pd.Series([], index=df.index, dtype=pd.ArrowDtype(pa.string()))
    states = df[state_col].tolist() if state_col in df.columns else [None] * len(df)
    names = df[name_col].tolist() if name_col in df.columns else [None] * len(df)
    resolutions = df[resolution_col].tolist() if resolution_col in df.columns else [None] * len(df)
    vals = [
        classify_vcu_admin_grain(st, nm, res)
        for st, nm, res in zip(states, names, resolutions, strict=True)
    ]
    return pd.Series(vals, index=df.index, dtype=pd.ArrowDtype(pa.string()))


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
    override_index = index_historical_overrides(overrides_df)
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

    derived_fips = derive_county_fips(
        norm_fips, states, jnames, year=years, override_index=override_index
    )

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

        # 1. Historical override match has highest priority when FIPS code is compatible.
        override = match_historical_override(override_index, st_up, jname_up, yr_int)
        if override is not None and _override_code_compatible(override, code_str):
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
        res = classify_geo_resolution(
            code_str,
            st_up,
            jname_str,
            year=yr_int if yr_int >= 0 else None,
            override_index=override_index,
        )
        c2020 = derived_str
        c2022 = derived_str

        if res == "county" and c2022 is not None:
            cid = c2022
        elif (
            code_str is not None
            and code_str.isdigit()
            and len(code_str) == 10
            and (
                code_str[:5] not in SYNTHETIC_COUNTY_PREFIXES
                or code_str in SYNTHETIC_FIPS_TO_COUNTY_FIPS
            )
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


def load_or_build_geo_bridge(
    ts_df: pd.DataFrame,
    *,
    ts_path: Path | None = None,
    geo_bridge_path: Path | None = None,
) -> pd.DataFrame:
    """Load an explicit or sibling `eavs_geo_bridge.parquet`, or build one in memory."""
    if geo_bridge_path is not None:
        explicit = Path(geo_bridge_path)
        if not explicit.is_file():
            raise FileNotFoundError(f"Requested EAVS geo bridge not found: {explicit}")
        return pd.read_parquet(explicit)
    if ts_path is not None:
        sibling = Path(ts_path).with_name(GEO_BRIDGE_PATH.name)
        if sibling.is_file():
            return pd.read_parquet(sibling)
    return build_geo_bridge(ts_df, out_path=None)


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
        if work.empty or derived_rid.isin(bridge_rid_set).all():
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
