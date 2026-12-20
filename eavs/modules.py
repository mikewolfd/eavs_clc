"""EAVS transparency scorecards and UOCAVA cross-item anomaly module builder.

Writes the three surviving ``processed/modules/`` Parquet tables:
- ``uocava_anomalies.parquet``: jurisdiction-year UOCAVA cross-item sub-item > total anomalies.
- ``transparency_scorecard_state.parquet``: state-year Data Transparency Scorecard with closed
  1.0 asked and applicable partitions (distinguishing ``-99`` Data not available from ``-88``
  Does not apply and ``-77`` Valid skip).
- ``transparency_scorecard_jurisdiction.parquet``: jurisdiction-year Data Transparency Scorecard
  matching ``transparency_scorecard_state`` 1:1.

Coverage-gated state-cycle topic ratio formulas (drop boxes, mail curing, SDR, confirmation
notices, UOCAVA, and equipment/pollworkers) live in :mod:`eavs.state_topic_metrics` for direct
in-memory consumption by analytical marts rather than standalone ``*_state.parquet`` tables.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from pathlib import Path

from loguru import logger
import numpy as np
import pandas as pd

from eavs.config import CLEANED_DATA_DIR, PROCESSED_DATA_DIR
from eavs.io import col_nonneg, safe_rate, write_parquet_atomic
from eavs.sentinels import (
    CORE_RATE_COLUMNS,
    filter_sentinel_ledger_by_years,
    resolve_sentinel_ledger,
    sentinel_series_for_column,
)
from eavs.state_topic_metrics import detect_uocava_cross_item_anomalies

DEFAULT_TIMESERIES_PATH: Path = CLEANED_DATA_DIR / "timeseries.parquet"
DEFAULT_MODULES_DIR: Path = PROCESSED_DATA_DIR / "modules"

_ID_COLS: tuple[str, ...] = tuple(
    "eavs_row_id Year State_Full State_Abbr FIPSCode county_fips Jurisdiction_Name".split()
)
_SCORECARD_SHARE_COLS: tuple[str, ...] = tuple(
    "reported_share not_available_share not_applicable_share valid_skip_share "
    "blank_and_anomaly_share reported_of_applicable_share not_available_of_applicable_share "
    "blank_and_anomaly_of_applicable_share completeness_tier".split()
)
_HIGH_COMPLETENESS_THRESHOLD: float = 0.85
_MODERATE_COMPLETENESS_THRESHOLD: float = 0.70


def _filter_years(ts: pd.DataFrame, years: Sequence[int]) -> pd.DataFrame:
    return ts.copy() if ts.empty else ts[ts["Year"].isin(list(years))].copy()


def _attach_scorecard_shares(
    df: pd.DataFrame,
    *,
    asked: pd.Series,
    applicable: pd.Series,
    reported: pd.Series,
    not_available: pd.Series,
    not_applicable: pd.Series,
    valid_skip: pd.Series,
    blank_and_anomaly: pd.Series,
) -> pd.DataFrame:
    """Attach exact closed 1.0 share partitions over asked and applicable cells + tier."""
    df["reported_share"] = safe_rate(reported, asked).astype("float64")
    df["not_available_share"] = safe_rate(not_available, asked).astype("float64")
    df["not_applicable_share"] = safe_rate(not_applicable, asked).astype("float64")
    df["valid_skip_share"] = safe_rate(valid_skip, asked).astype("float64")
    df["blank_and_anomaly_share"] = safe_rate(blank_and_anomaly, asked).astype("float64")
    rep_appl = safe_rate(reported, applicable).astype("float64")
    df["reported_of_applicable_share"] = rep_appl
    df["not_available_of_applicable_share"] = safe_rate(not_available, applicable).astype("float64")
    df["blank_and_anomaly_of_applicable_share"] = safe_rate(blank_and_anomaly, applicable).astype(
        "float64"
    )
    tier = pd.Series(pd.NA, index=df.index, dtype="string")
    tier = tier.mask(rep_appl.notna() & (rep_appl < _MODERATE_COMPLETENESS_THRESHOLD), "low")
    tier = tier.mask(
        rep_appl.notna()
        & (rep_appl >= _MODERATE_COMPLETENESS_THRESHOLD)
        & (rep_appl < _HIGH_COMPLETENESS_THRESHOLD),
        "moderate",
    )
    df["completeness_tier"] = tier.mask(
        rep_appl.notna() & (rep_appl >= _HIGH_COMPLETENESS_THRESHOLD), "high"
    )
    return df


def build_state_transparency_scorecard(
    missingness_df: pd.DataFrame,
    *,
    core_variables: Sequence[str] = CORE_RATE_COLUMNS,
    years: Sequence[int] = (2020, 2022, 2024),
) -> pd.DataFrame:
    """Build state-year Data Transparency Scorecard with closed 1.0 share partitions."""
    count_cols = (
        "total_jurisdictions reported not_available not_applicable valid_skip "
        "not_asked negative_anomaly blank"
    ).split()
    out_cols = [
        *"State_Abbr Year variables_evaluated jurisdictions total_cells reported "
        "not_available not_applicable valid_skip not_asked negative_anomaly blank "
        "asked_cells applicable_cells".split(),
        *_SCORECARD_SHARE_COLS,
    ]
    if missingness_df.empty:
        return pd.DataFrame(columns=out_cols)
    sub = missingness_df[
        missingness_df["variable"].isin(set(core_variables))
        & missingness_df["Year"].isin(set(years))
    ].copy()
    if sub.empty:
        return pd.DataFrame(columns=out_cols)
    for col in count_cols:
        sub[col] = (
            pd.to_numeric(sub[col], errors="coerce").fillna(0).astype(np.int64)
            if col in sub.columns
            else np.int64(0)
        )

    agg = sub.groupby(["State_Abbr", "Year"], as_index=False)[count_cols].sum()
    agg = agg.rename(columns={"total_jurisdictions": "total_cells"})
    meta = sub.groupby(["State_Abbr", "Year"], as_index=False).agg(
        variables_evaluated=("variable", "nunique"), jurisdictions=("total_jurisdictions", "max")
    )
    agg = agg.merge(meta, on=["State_Abbr", "Year"], how="left")
    agg["asked_cells"] = (agg["total_cells"] - agg["not_asked"]).clip(lower=0)
    agg["applicable_cells"] = (
        agg["total_cells"] - agg["not_asked"] - agg["not_applicable"] - agg["valid_skip"]
    ).clip(lower=0)
    _attach_scorecard_shares(
        agg,
        asked=agg["asked_cells"],
        applicable=agg["applicable_cells"],
        reported=agg["reported"],
        not_available=agg["not_available"],
        not_applicable=agg["not_applicable"],
        valid_skip=agg["valid_skip"],
        blank_and_anomaly=agg["blank"] + agg["negative_anomaly"],
    )
    return agg[out_cols].sort_values(["Year", "State_Abbr"]).reset_index(drop=True)


def build_jurisdiction_transparency_scorecard(
    ts: pd.DataFrame,
    sentinels: pd.DataFrame | None = None,
    *,
    core_variables: Sequence[str] = CORE_RATE_COLUMNS,
    years: Sequence[int] = (2020, 2022, 2024),
) -> pd.DataFrame:
    """Build jurisdiction-year Data Transparency Scorecard with closed 1.0 share partitions."""
    id_cols = [c for c in _ID_COLS if c in ts.columns]
    count_cols = (
        "n_asked n_applicable n_reported n_not_available n_not_applicable "
        "n_valid_skip n_not_asked n_blank"
    ).split()
    out_cols = [*id_cols, *count_cols, *_SCORECARD_SHARE_COLS]
    sub = _filter_years(ts, years)
    vars_present = list(dict.fromkeys(v for v in core_variables if v in sub.columns))
    if sub.empty or not vars_present:
        return pd.DataFrame(columns=out_cols)

    sent_sub = filter_sentinel_ledger_by_years(sentinels, years)

    n_66, n_77, n_88, n_99, n_rep, n_blk = (np.zeros(len(sub), dtype=np.int64) for _ in range(6))
    for var in vars_present:
        s_arr = sentinel_series_for_column(
            sub,
            var,
            raw_series=sub[var],
            sentinels=sent_sub,
        ).to_numpy(dtype="float64", na_value=np.nan)
        val_ok = col_nonneg(sub, var).notna().to_numpy(dtype=bool)
        is_66, is_77, is_88, is_99 = s_arr == -66.0, s_arr == -77.0, s_arr == -88.0, s_arr == -99.0
        has_sent = is_66 | is_77 | is_88 | is_99
        n_66 += is_66
        n_77 += is_77
        n_88 += is_88
        n_99 += is_99
        n_rep += (~has_sent) & val_ok
        n_blk += (~has_sent) & (~val_ok)

    n_total = np.int64(len(vars_present))
    out = sub[id_cols].reset_index(drop=True).copy()
    out["n_asked"], out["n_applicable"] = n_total - n_66, n_total - n_66 - n_88 - n_77
    out["n_reported"], out["n_not_available"], out["n_not_applicable"] = n_rep, n_99, n_88
    out["n_valid_skip"], out["n_not_asked"], out["n_blank"] = n_77, n_66, n_blk
    _attach_scorecard_shares(
        out,
        asked=out["n_asked"],
        applicable=out["n_applicable"],
        reported=out["n_reported"],
        not_available=out["n_not_available"],
        not_applicable=out["n_not_applicable"],
        valid_skip=out["n_valid_skip"],
        blank_and_anomaly=out["n_blank"],
    )
    return out[out_cols]


def build_all_modules(
    *,
    timeseries_path: Path = DEFAULT_TIMESERIES_PATH,
    out_dir: Path = DEFAULT_MODULES_DIR,
    sentinels_path: Path | None = None,
    missingness_path: Path | None = None,
    years: Sequence[int] = (2020, 2022, 2024),
) -> dict[str, Path]:
    """Write the 3 surviving module Parquets (UOCAVA anomalies + 2 transparency scorecards)."""
    ts_path = Path(timeseries_path)
    if not ts_path.is_file():
        raise FileNotFoundError(f"Cleaned timeseries parquet not found: {ts_path}")

    def _load_optional(
        explicit: Path | None, default_path: Path, label: str
    ) -> pd.DataFrame | None:
        if explicit is not None:
            p = Path(explicit)
            if not p.is_file():
                raise FileNotFoundError(f"{label} parquet not found: {p}")
            return pd.read_parquet(p)
        return pd.read_parquet(default_path) if default_path.is_file() else None

    ts = pd.read_parquet(ts_path)
    sentinels = resolve_sentinel_ledger(ts_path, sentinels_path)
    missingness = _load_optional(
        missingness_path,
        ts_path.with_name(f"{ts_path.stem}_missingness.parquet"),
        "Missingness summary",
    )

    year_tuple = tuple(int(y) for y in years)
    ts_years = _filter_years(ts, year_tuple)
    sent_years = filter_sentinel_ledger_by_years(sentinels, year_tuple)

    uocava_anomalies = detect_uocava_cross_item_anomalies(ts_years)
    state_scorecard = build_state_transparency_scorecard(
        pd.DataFrame() if missingness is None else missingness, years=year_tuple
    )
    jurisdiction_scorecard = build_jurisdiction_transparency_scorecard(
        ts_years, sentinels=sent_years, years=year_tuple
    )

    tables: dict[str, pd.DataFrame] = {
        "uocava_anomalies": uocava_anomalies,
        "transparency_scorecard_state": state_scorecard,
        "transparency_scorecard_jurisdiction": jurisdiction_scorecard,
    }

    target_dir = Path(out_dir)
    target_dir.mkdir(parents=True, exist_ok=True)
    written: dict[str, Path] = {}
    for name, df in tables.items():
        pq_path = write_parquet_atomic(df, target_dir / f"{name}.parquet", single_row_group=True)
        written[name] = pq_path
        logger.info(f"Wrote {pq_path} ({len(df):,} rows × {len(df.columns)} cols)")

    return written


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Build surviving EAVS module Parquets (uocava_anomalies and state/jurisdiction "
            "transparency scorecards)."
        )
    )
    parser.add_argument("--input", type=Path, default=DEFAULT_TIMESERIES_PATH)
    parser.add_argument("--out-dir", type=Path, default=DEFAULT_MODULES_DIR)
    parser.add_argument("--sentinels", type=Path, default=None)
    parser.add_argument("--missingness", type=Path, default=None)
    parser.add_argument("--years", type=int, nargs="+", default=[2020, 2022, 2024])
    args = parser.parse_args(argv)
    build_all_modules(
        timeseries_path=args.input,
        out_dir=args.out_dir,
        sentinels_path=args.sentinels,
        missingness_path=args.missingness,
        years=args.years,
    )


if __name__ == "__main__":
    main()
