import argparse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
import re

from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa

from eavs.config import CLEANED_DATA_DIR, PROCESSED_DATA_DIR
from eavs.cvap import STATE_CVAP_PARQUET_PATH, load_state_cvap
from eavs.io import (
    coerce_arrow_int,
    col_nonneg,
    nonneg_float,
    safe_rate,
    write_parquet_atomic,
)
from eavs.sentinels import (
    combine_multi_slot_sentinels,
    filter_sentinel_ledger_by_years,
    resolve_sentinel_ledger,
    sentinel_series_for_column,
)

# State CVAP source: year-matched prior-year 1-year ACS Table B29001 built by
# `uv run -m eavs.cvap` into `data/external/state_cvap_1yr.parquet`.
TIMESERIES_PATH = CLEANED_DATA_DIR / "timeseries.parquet"
OUTPUT_PATH = PROCESSED_DATA_DIR / "state_rates.parquet"

YEARS = [2020, 2022, 2024]
MIN_COVERAGE_SHARE = 0.80
MIN_CVAP_COVERAGE_SHARE = 0.95
_GROUP_COLS = ["State_Full", "State_Abbr", "Year"]
_A3_NON_REJ_PARTS = (
    "reg_valid",
    "reg_prereg",
    "reg_dup",
    "reg_updt",
    "reg_injurischng",
    "reg_outjurischng",
    "reg_oth1",
    "reg_oth2",
    "reg_oth3",
)

# Columns summed to state level (raw reporting sums; rates below use matched jurisdictions).
# Column names are EAC stem names (User Guide v2.1); EAVS item codes in comments.
SUM_COLS = [
    "turnout_tot",  # F1a  — total ballots cast & counted, all modes
    "regist_tot",  # A1a  — total registered (active + inactive)
    "regist_actv",  # A1b  — EAC-preferred registration denominator
    "reg_tot",  # A3a  — registration transaction denominator (includes updates)
    "reg_valid",  # A3b  — new valid registrations (for time-consistent Issue #30 rate)
    "reg_updt",  # A3e  — 2024 registration updates (Issue #30; -66 before 2024)
    "reg_rej",  # A3f  — registration rejection numerator
    "remov_tot",  # A12a — purge numerator (all years)
    "remov_moved",  # A12b — removed: moved out of jurisdiction
    "remov_death",  # A12c — removed: death
    "remov_convic",  # A12d — removed: disqualifying felony conviction
    "remov_novote",  # A12e — removed: failure to respond / vote
    "remov_incomp",  # A12f — removed: declared mentally incompetent
    "remov_voterreq",  # A12g — removed: voter request
    "remov_duplicate",  # A12h — removed: duplicate registration (new in 2024; -66 earlier)
    "remov_oth1",  # A12i — removed: other reason 1
    "remov_oth2",  # A12j — removed: other reason 2
    "remov_oth3",  # A12k — removed: other reason 3
    "mail_trans_tot",  # C1a
    "mail_ret",  # C1b  — mail rejection denominator
    "mail_rej_tot",  # C9a  — mail rejection numerator
    "prov_tot",  # E1a  — total provisional cast
    "prov_rej",  # E1d  — use E1d not E3 sum (stable across years)
    "prov_countfull",  # E1b  — fully counted provisionals
    "prov_countpart",  # E1c  — partially counted provisionals
    "prov_oth",  # E1e  — other disposition (neither counted nor rejected)
]


def _title_fix(s: str) -> str:
    return re.sub(r"\b(Of|And)\b", lambda m: m.group().lower(), s.title())


@dataclass(frozen=True)
class MatchedCoverage:
    """Shared dual-coverage and 3-way zero-denominator accounting for matched rates."""

    group: pd.DataFrame
    both_ok: pd.Series
    zero_denom_anomaly: pd.Series
    numer_gt_denom_anomaly: pd.Series
    verified_zero: pd.Series
    row_coverage_share: pd.Series
    row_meets_coverage_threshold: pd.Series


def combine_dual_voter_base_coverage(
    primary_cov: pd.Series,
    rt_cov: pd.Series,
    rt_tot: pd.Series,
    tt_cov: pd.Series,
    tt_tot: pd.Series,
) -> tuple[pd.Series, pd.Series]:
    """Combine primary coverage with `min(regist_tot_cov, turnout_tot_cov)` dual gate.

    Takes `np.fmin` across whichever voter-base columns have positive group sum, falling back to
    `primary_cov` ONLY when neither `regist_tot` nor `turnout_tot` sums > 0 (minimal synthetic
    fixtures). Returns `(voter_base_cov, effective_cov)`.
    """
    cov_rt = safe_rate(rt_cov.fillna(0.0), rt_tot).astype("float64")
    cov_tt = safe_rate(tt_cov.fillna(0.0), tt_tot).astype("float64")
    vb_raw = pd.Series(np.fmin(cov_rt, cov_tt), index=primary_cov.index, dtype="float64")
    vb_cov = vb_raw.where(vb_raw.notna(), primary_cov)
    eff_cov = pd.Series(np.minimum(primary_cov, vb_cov), index=primary_cov.index, dtype="float64")
    return vb_cov, eff_cov


def load_timeseries(path: Path | None = None) -> pd.DataFrame:
    ts_path = TIMESERIES_PATH if path is None else Path(path)
    if not ts_path.exists():
        raise FileNotFoundError(f"Cleaned timeseries parquet not found: {ts_path}")
    logger.info(f"Loading timeseries: {ts_path}")
    return pd.read_parquet(ts_path)


def fallback_weight(
    df: pd.DataFrame,
    group_cols: Sequence[str],
    candidates: Sequence[str],
) -> pd.Series:
    """Pick per-group positive row weight from `candidates`, falling back to `1.0`."""
    weight = pd.Series(np.nan, index=df.index, dtype="float64")
    assigned = pd.Series(False, index=df.index, dtype="bool")
    gkeys = [df[c] for c in group_cols]
    for col in candidates:
        if col not in df.columns:
            continue
        cand = col_nonneg(df, col).astype("float64")
        grp_pos = cand.groupby(gkeys, dropna=False).transform("sum", min_count=1)
        use = (~assigned) & grp_pos.notna() & (grp_pos > 0)
        if use.any():
            weight = weight.where(~use, cand)
            assigned |= use
    return weight.where(assigned, 1.0)


def combine_rate_sentinels(
    numer_sentinel: pd.Series | None,
    denom_sentinel: pd.Series | None,
) -> pd.Series | None:
    """Combine numerator and denominator EAC sentinel codes for ratio missingness accounting.

    Prioritizes `-88` (Does Not Apply) whenever `denom_sentinel == -88`, keeps `numer_sentinel`
    where present (preferring `-99` from `denom_sentinel` over child `-77` valid skips), and
    fills remaining gaps from `denom_sentinel`.
    """
    if numer_sentinel is None and denom_sentinel is None:
        return None
    if denom_sentinel is None:
        assert numer_sentinel is not None
        arr = pd.to_numeric(numer_sentinel, errors="coerce").to_numpy(
            dtype="float64", na_value=np.nan
        )
        return pd.Series(arr, index=numer_sentinel.index, dtype="float64")
    if numer_sentinel is None:
        arr = pd.to_numeric(denom_sentinel, errors="coerce").to_numpy(
            dtype="float64", na_value=np.nan
        )
        return pd.Series(arr, index=denom_sentinel.index, dtype="float64")

    n_arr = pd.to_numeric(numer_sentinel, errors="coerce").to_numpy(
        dtype="float64", na_value=np.nan
    )
    d_arr = pd.to_numeric(denom_sentinel, errors="coerce").to_numpy(
        dtype="float64", na_value=np.nan
    )
    n_s = pd.Series(n_arr, index=numer_sentinel.index, dtype="float64")
    d_s = pd.Series(d_arr, index=denom_sentinel.index, dtype="float64").reindex(n_s.index)
    out = n_s.fillna(d_s)
    # If the child numerator was skipped (-77) while the denominator itself is -99 (DNA),
    # attribute missingness to -99 rather than a valid skip.
    out = out.mask(((n_s == -77.0) & (d_s == -99.0)).fillna(False), -99.0)
    # Legal denominator inapplicability (-88) makes the entire ratio inapplicable.
    out = out.mask((d_s == -88.0).fillna(False), -88.0)
    return out.astype("float64")


def weighted_sentinel_shares(
    df: pd.DataFrame,
    group_cols: Sequence[str],
    sentinel: pd.Series,
    weight: pd.Series,
) -> pd.DataFrame:
    """Compute group-level weighted shares of `-99` (not available) and `-88` (not applicable)."""
    gcols = list(group_cols)
    sent_num = pd.Series(
        pd.to_numeric(sentinel, errors="coerce").to_numpy(dtype="float64", na_value=np.nan),
        index=df.index,
        dtype="float64",
    )
    w = pd.Series(
        pd.to_numeric(weight, errors="coerce").to_numpy(dtype="float64", na_value=np.nan),
        index=df.index,
        dtype="float64",
    )
    w_ok = w.notna() & (w >= 0)
    agg = (
        df[gcols]
        .assign(
            _w_tot=w.where(w_ok),
            _w_99=w.where(w_ok & (sent_num == -99.0)),
            _w_88=w.where(w_ok & (sent_num == -88.0)),
        )
        .groupby(gcols, as_index=False)[["_w_tot", "_w_99", "_w_88"]]
        .sum(min_count=1)
    )
    return agg[gcols].assign(
        not_available_share=safe_rate(agg["_w_99"].fillna(0.0), agg["_w_tot"]).astype("float64"),
        not_applicable_share=safe_rate(agg["_w_88"].fillna(0.0), agg["_w_tot"]).astype("float64"),
    )


def load_cvap(path: Path | None = None) -> pd.DataFrame:
    """Load year-matched 1-year ACS state CVAP Parquet (`state_cvap_1yr.parquet`)."""
    if path is not None:
        target = Path(path)
        if target.suffix.lower() != ".parquet":
            raise ValueError(
                f"Unsupported CVAP file {target}: only year-matched 1-year ACS state CVAP "
                "Parquet (`uv run -m eavs.cvap`) is supported."
            )
        logger.info(f"Loading year-matched state CVAP: {target}")
        return load_state_cvap(target)

    if STATE_CVAP_PARQUET_PATH.exists():
        logger.info(f"Loading year-matched state CVAP: {STATE_CVAP_PARQUET_PATH}")
        return load_state_cvap(STATE_CVAP_PARQUET_PATH)

    logger.warning(
        f"State CVAP Parquet not found ({STATE_CVAP_PARQUET_PATH}); "
        "run `uv run -m eavs.cvap` to build year-matched 1-year ACS CVAP — skipping CVAP rates."
    )
    return pd.DataFrame()


def compute_new_app_denom(
    ts: pd.DataFrame,
    reg_rej: pd.Series | None = None,
) -> pd.Series:
    """Issue #30 time-consistent new-applicant denominator (`reg_rej + reg_valid`)."""
    rej = (
        col_nonneg(ts, "reg_rej").astype("float64")
        if reg_rej is None
        else nonneg_float(reg_rej).astype("float64")
    )
    valid = col_nonneg(ts, "reg_valid").astype("float64")
    return (rej + valid).where(rej.notna() & valid.notna())


def compute_excl_updates_denom(ts: pd.DataFrame) -> pd.Series:
    """Issue #30 (2024-only) denominator `reg_tot - reg_updt`, keeping `0` for anomaly detection."""
    reg_tot = col_nonneg(ts, "reg_tot").astype("float64")
    reg_updt = col_nonneg(ts, "reg_updt").astype("float64")
    return (reg_tot - reg_updt).where(reg_tot.notna() & reg_updt.notna() & (reg_tot >= reg_updt))


def compute_provisional_denominator(ts: pd.DataFrame) -> pd.Series:
    """EAC Appendix D provisional denominator (E1b+E1c+E1d+E1e) with incomplete-disposition guard.

    Nulls jurisdictions where:
    1. prov_rej > 0, all non-rejected parts (E1b/E1c/E1e) are NA, and prov_tot is NA or exceeds
       prov_rej (preventing bogus 100% rates such as San Bernardino CA 2022 while preserving
       NJ 2020 / OR 2022–2024 where non-rejected ballots are in E1e).
    2. Computed sum is 0.0 while both prov_tot and prov_rej are NA (e.g., TX 2022 Bell County
       with prov_countpart == 0, or SD 2024 counties with prov_countfull == 0 and -99 prov_tot/rej).
    """
    parts = ["prov_countfull", "prov_countpart", "prov_rej", "prov_oth"]
    clean = pd.DataFrame(
        {c: col_nonneg(ts, c).astype("float64") for c in parts},
        index=ts.index,
    )
    denom = clean.fillna(0.0).sum(axis=1).where(clean.notna().any(axis=1))
    other_all_na = clean[["prov_countfull", "prov_countpart", "prov_oth"]].isna().all(axis=1)
    prov_rej = clean["prov_rej"]
    prov_tot = col_nonneg(ts, "prov_tot").astype("float64")
    tot_exceeds_or_na = prov_tot.isna() | (prov_tot > prov_rej)
    incomplete = prov_rej.notna() & (prov_rej > 0) & other_all_na & tot_exceeds_or_na
    unverified_zero = (denom == 0) & prov_tot.isna() & prov_rej.isna()
    return denom.mask(incomplete | unverified_zero, np.nan)


def compute_provisional_weight(
    ts: pd.DataFrame,
    prov_denom: pd.Series | None = None,
) -> pd.Series:
    """Coverage weight `max(prov_tot, prov_denom)` preserving whichever side is non-null."""
    prov_parts = {"prov_countfull", "prov_countpart", "prov_rej", "prov_oth"}
    if prov_denom is None:
        denom = (
            compute_provisional_denominator(ts)
            if prov_parts.issubset(ts.columns)
            else col_nonneg(ts, "prov_tot").astype("float64")
        )
    else:
        denom = nonneg_float(prov_denom).astype("float64")
    if "prov_tot" not in ts.columns:
        return denom
    prov_tot = col_nonneg(ts, "prov_tot").astype("float64")
    return pd.Series(
        np.maximum(prov_tot.fillna(0.0), denom.fillna(0.0)),
        index=ts.index,
        dtype="float64",
    ).where(prov_tot.notna() | denom.notna())


def compute_provisional_denom_sentinel(
    ts: pd.DataFrame,
    prov_denom: pd.Series,
    sentinels: pd.DataFrame | None = None,
    *,
    sent_by_col: Mapping[str, pd.Series] | None = None,
) -> pd.Series:
    """Combine `prov_tot` and Appendix D part sentinels (`-99 > -88`) when `prov_denom` is NA."""
    part_cols = ("prov_countfull", "prov_countpart", "prov_oth")
    parts_sent = combine_multi_slot_sentinels(
        [
            sent_by_col[c]
            if sent_by_col is not None and c in sent_by_col
            else sentinel_series_for_column(ts, c, ts[c] if c in ts.columns else None, sentinels)
            for c in part_cols
        ],
        prov_denom,
    )
    if "prov_tot" not in ts.columns:
        return parts_sent
    raw_tot_sent = (
        sent_by_col["prov_tot"]
        if sent_by_col is not None and "prov_tot" in sent_by_col
        else sentinel_series_for_column(ts, "prov_tot", ts["prov_tot"], sentinels)
    )
    tot_f = pd.Series(
        pd.to_numeric(raw_tot_sent, errors="coerce").to_numpy(dtype="float64", na_value=np.nan),
        index=ts.index,
        dtype="float64",
    )
    is_na_denom = prov_denom.isna().fillna(False)
    out = tot_f.copy()
    out = out.mask(
        is_na_denom & (~tot_f.isin([-99.0, -88.0]).fillna(False)) & parts_sent.notna(),
        parts_sent,
    )
    out = out.mask(is_na_denom & (parts_sent == -99.0).fillna(False), -99.0)
    return out.astype("float64")


def _resolve_sentinel_fallback_weight(
    ts: pd.DataFrame,
    gcols: Sequence[str],
    sent_row: pd.Series,
    preferred: pd.Series | None,
) -> pd.Series:
    """Pick per-group fallback weight covering active sentinel rows (falling back to 1.0)."""
    cands: list[pd.Series] = []
    if preferred is not None:
        cands.append(nonneg_float(preferred).astype("float64"))
    for col in ("regist_tot", "turnout_tot"):
        if col in ts.columns:
            cands.append(col_nonneg(ts, col).astype("float64"))

    gkeys = [ts[c] for c in gcols]
    weight = pd.Series(np.nan, index=ts.index, dtype="float64")
    assigned = pd.Series(False, index=ts.index, dtype="bool")

    # Pass 1: prefer a candidate with positive group sum and positive weights on all sentinel rows.
    for cand in cands:
        grp_pos = cand.groupby(gkeys, dropna=False).transform("sum", min_count=1)
        miss_sent = (
            (sent_row & (cand.isna() | (cand <= 0)))
            .groupby(gkeys, dropna=False)
            .transform("any")
            .fillna(False)
            .to_numpy(dtype=bool)
        )
        use = (~assigned) & grp_pos.notna() & (grp_pos > 0) & (~miss_sent)
        if use.any():
            weight = weight.where(~use, cand)
            assigned |= use

    # Pass 2: if no candidate covers every active sentinel row (e.g., ME 2024 where tiny townships
    # lack both regist_tot and turnout_tot while UOCAVA-ME reports turnout_tot=6,589), pick the
    # positive-sum candidate covering the largest number of active sentinel rows (ties broken in
    # candidate order), else unit weight 1.0.
    if (~assigned).any():
        best_cov = pd.Series(-1, index=ts.index, dtype="int64")
        best_weight = pd.Series(np.nan, index=ts.index, dtype="float64")
        best_found = pd.Series(False, index=ts.index, dtype="bool")
        for cand in cands:
            grp_pos = cand.groupby(gkeys, dropna=False).transform("sum", min_count=1)
            pos_ok = (~assigned) & grp_pos.notna() & (grp_pos > 0)
            if not pos_ok.any():
                continue
            cov_cnt = (
                (sent_row & cand.notna() & (cand > 0))
                .astype(np.int64)
                .groupby(gkeys, dropna=False)
                .transform("sum")
            )
            better = pos_ok & (cov_cnt > best_cov)
            if better.any():
                best_cov = best_cov.where(~better, cov_cnt)
                best_weight = best_weight.where(~better, cand)
                best_found |= better
        weight = weight.where(~best_found, best_weight)
        assigned |= best_found

    return weight.where(assigned, 1.0)


def reconciled_reg_rej_mask(
    ts: pd.DataFrame,
    reg_rej_clean: pd.Series,
    reg_rej_sentinels: pd.Series,
) -> pd.Series:
    """Boolean mask of -88 ('Does not apply') reg_rej rows reconciled to 0 in mixed states.

    Requires ALL of:
    1. Exact Section A3 accounting reconciliation: reg_tot == sum(non-rejected A3 sub-items).
    2. reg_valid is non-null (guards prereg-only partial rows such as UT 2022 Washington County).
    3. At least one jurisdiction in the same state-year reported a valid numeric reg_rej
       (so statewide -88 non-tracking states like OR/MT/ME/SC/WI remain NA rather than 0.0%).
    """
    false_mask = pd.Series(False, index=ts.index, dtype="bool")
    if "reg_tot" not in ts.columns or "reg_valid" not in ts.columns:
        return false_mask
    parts_present = [c for c in _A3_NON_REJ_PARTS if c in ts.columns]
    if not parts_present:
        return false_mask

    reg_tot = col_nonneg(ts, "reg_tot").astype("float64")
    reg_rej_num = nonneg_float(reg_rej_clean).astype("float64")
    sent_num = pd.to_numeric(reg_rej_sentinels, errors="coerce").astype("float64")
    parts_df = pd.DataFrame(
        {c: col_nonneg(ts, c).astype("float64") for c in parts_present}, index=ts.index
    )
    has_valid_in_sy = (
        reg_rej_num.notna()
        .groupby([ts["State_Abbr"], ts["Year"]])
        .transform("any")
        .eq(True)
        .astype("bool")
    )
    reconciles = (
        reg_rej_num.isna()
        & (sent_num == -88)
        & has_valid_in_sy
        & reg_tot.notna()
        & parts_df["reg_valid"].notna()
        & np.isclose(reg_tot, parts_df.fillna(0.0).sum(axis=1))
    )
    return reconciles.fillna(False).astype("bool")


def reconcile_not_applicable_reg_rej(
    ts: pd.DataFrame,
    reg_rej_clean: pd.Series,
    reg_rej_sentinels: pd.Series,
) -> pd.Series:
    """Reconcile -88 ('Does not apply') reg_rej to 0 only when verified zero in mixed states."""
    reconciles = reconciled_reg_rej_mask(ts, reg_rej_clean, reg_rej_sentinels)
    if reconciles.any():
        logger.info(f"Reconciled {int(reconciles.sum())} zero-verified -88 reg_rej row(s) to 0.")
    return reg_rej_clean.mask(reconciles, 0.0)


def _sentinel_bad_mask(
    index: pd.Index,
    numer: pd.Series,
    clean_numer: pd.Series,
    numer_sentinel: pd.Series | None,
) -> pd.Series:
    """Return True where `numer` carries raw `-88`/`-99` or is NA with `-88`/`-99` sentinel."""
    raw_n = pd.to_numeric(numer, errors="coerce").reindex(index).astype("float64")
    sent_bad = raw_n.isin([-88.0, -99.0]).fillna(False).astype("bool")
    if numer_sentinel is not None:
        s_num = pd.to_numeric(numer_sentinel, errors="coerce").reindex(index).astype("float64")
        sent_bad = (
            sent_bad
            | (clean_numer.reindex(index).isna() & s_num.isin([-88.0, -99.0]).fillna(False))
        ).astype("bool")
    return sent_bad


def verified_zero_denom_mask(
    ts: pd.DataFrame,
    zero_denom_kind: str | None,
    denom: pd.Series,
    numer: pd.Series,
    numer_sent: pd.Series | None = None,
) -> pd.Series:
    """Identify verified zero-activity jurisdictions counted as covered in voter-base share.

    Excludes rows whose numerator is missing and carries an explicit `-88` (Does Not Apply) or
    `-99` (Data Not Available) sentinel (either via `numer_sent` or raw `numer`), so statutory
    inapplicability and missing numerators are never erased as verified zeros.
    """
    d = nonneg_float(denom).astype("float64")
    n = nonneg_float(numer).astype("float64")
    not_sent_excluded = ~_sentinel_bad_mask(ts.index, numer, n, numer_sent)
    if zero_denom_kind == "mail":
        turnout_mail = col_nonneg(ts, "turnout_mail").astype("float64")
        return ((d == 0) & (turnout_mail == 0) & ~(n > 0) & not_sent_excluded).astype("bool")
    if zero_denom_kind == "prov":
        prov_tot = col_nonneg(ts, "prov_tot").astype("float64")
        return ((d.isna() | (d == 0)) & (prov_tot == 0) & ~(n > 0) & not_sent_excluded).astype(
            "bool"
        )
    if zero_denom_kind == "reg":
        reg_tot = col_nonneg(ts, "reg_tot").astype("float64")
        return ((d.isna() | (d == 0)) & (reg_tot == 0) & ~(n > 0) & not_sent_excluded).astype(
            "bool"
        )
    return pd.Series(False, index=ts.index, dtype="bool")


def compute_matched_coverage(
    ts: pd.DataFrame,
    numer: pd.Series,
    denom: pd.Series,
    *,
    group_cols: Sequence[str] = _GROUP_COLS,
    coverage_weight: pd.Series | None = None,
    zero_denom_kind: str | None = None,
    verified_zero_denom: pd.Series | None = None,
    exempt_rows: pd.Series | None = None,
    numer_sentinel: pd.Series | None = None,
    min_coverage_share: float = MIN_COVERAGE_SHARE,
    exclude_numer_gt_denom: bool = False,
) -> MatchedCoverage:
    """Compute dual-coverage (metric weight + voter-base weight) with 3-way denom==0 partition.

    3-way denominator partition (shared by aggregate.py and state_topic_metrics.py):
    1. denom == 0 & numer > 0: excluded anomaly (not in sums, not counted as covered).
    2. denom == 0 & (numer == 0 | numer.isna()): excluded from matched rate sums (no 0/0 rows);
       counted as covered in voter_base_coverage_share iff verified_zero_denom holds AND the
       missing numerator does NOT carry an explicit `-88`/`-99` sentinel (unless `exempt_rows`
       is explicitly True, e.g. Maine domestic municipalities for `UOCAVA-ME`).
    3. denom > 0 & numer.notna(): normal matched valid row (both_ok = True), except when
       `exclude_numer_gt_denom=True` excludes strict-binomial `numer > denom` anomalies.
    """
    gcols = list(group_cols)
    n = nonneg_float(numer).astype("float64")
    d = nonneg_float(denom).astype("float64")
    w = d if coverage_weight is None else nonneg_float(coverage_weight).astype("float64")

    numer_gt_denom_anomaly = (d.notna() & (d > 0) & n.notna() & (n > d)).astype("bool")
    both_ok = (d.notna() & (d > 0) & n.notna() & (n >= 0)).astype("bool")
    if exclude_numer_gt_denom:
        if numer_gt_denom_anomaly.any():
            logger.warning(
                f"Excluded {int(numer_gt_denom_anomaly.sum())} strict-binomial row(s) with "
                "Numerator > Denominator from matched sums and coverage."
            )
        both_ok = (both_ok & ~numer_gt_denom_anomaly).astype("bool")
    zero_denom_anomaly = ((d == 0) & (n > 0)).astype("bool")
    sent_bad = _sentinel_bad_mask(ts.index, numer, n, numer_sentinel)
    exempt = (
        exempt_rows.reindex(ts.index).fillna(False).astype("bool")
        if exempt_rows is not None
        else pd.Series(False, index=ts.index, dtype="bool")
    )
    if verified_zero_denom is not None:
        vzd_raw = verified_zero_denom.reindex(ts.index).fillna(False).astype("bool")
    else:
        vzd_raw = verified_zero_denom_mask(ts, zero_denom_kind, d, numer, numer_sent=numer_sentinel)
    excl_anom = zero_denom_anomaly | (
        numer_gt_denom_anomaly
        if exclude_numer_gt_denom
        else pd.Series(False, index=ts.index, dtype="bool")
    )
    verified_zero = ((~both_ok) & (~excl_anom) & ((vzd_raw & ~sent_bad) | exempt)).astype("bool")
    vb_covered = both_ok | verified_zero

    w_ok = w.notna() & (w >= 0)
    rt = col_nonneg(ts, "regist_tot").astype("float64")
    tt = col_nonneg(ts, "turnout_tot").astype("float64")

    vb_agg = (
        ts[gcols]
        .assign(rt_tot=rt, tt_tot=tt)
        .groupby(gcols, as_index=False)[["rt_tot", "tt_tot"]]
        .sum(min_count=1)
    )
    vb_row = ts[gcols].reset_index(drop=True).merge(vb_agg, on=gcols, how="left")
    rt_tot_row = pd.Series(vb_row["rt_tot"].to_numpy(dtype="float64"), index=ts.index)
    tt_tot_row = pd.Series(vb_row["tt_tot"].to_numpy(dtype="float64"), index=ts.index)
    rt_share = safe_rate(rt, rt_tot_row).astype("float64")
    tt_share = safe_rate(tt, tt_tot_row).astype("float64")
    row_vb_share = rt_share.where(rt_share.notna(), tt_share).clip(lower=0.0, upper=1.0)
    miss_vb_share = row_vb_share.where(~vb_covered, np.nan)

    tmp = ts[gcols].assign(
        tot_w=w.where(w_ok),
        mat_w=w.where(both_ok & w_ok),
        mat_d=d.where(both_ok),
        mat_n=n.where(both_ok),
        n_ok=both_ok.astype(np.int64),
        rt_cov=rt.where(vb_covered),
        tt_cov=tt.where(vb_covered),
        miss_vb_share=miss_vb_share,
    )
    sum_cols = ["tot_w", "mat_w", "mat_d", "mat_n", "n_ok", "rt_cov", "tt_cov"]
    if numer_sentinel is not None:
        sent_num = pd.to_numeric(numer_sentinel, errors="coerce").astype("float64")
        missing_numer = w_ok & ~both_ok & ~verified_zero
        tmp = tmp.assign(
            w_99=w.where(missing_numer & (sent_num == -99)),
            w_88=w.where(missing_numer & (sent_num == -88)),
        )
        sum_cols.extend(["w_99", "w_88"])

    agg = tmp.groupby(gcols, as_index=False)[sum_cols].sum(min_count=1)
    agg = agg.merge(vb_agg, on=gcols, how="left")
    miss_max_agg = (
        tmp.groupby(gcols, as_index=False)["miss_vb_share"]
        .max()
        .rename(columns={"miss_vb_share": "_miss_max"})
    )
    agg = agg.merge(miss_max_agg, on=gcols, how="left")
    has_vb = (agg["rt_tot"].fillna(0.0) > 0.0) | (agg["tt_tot"].fillna(0.0) > 0.0)
    agg["max_missing_jurisdiction_voter_share"] = (
        agg.pop("_miss_max").fillna(0.0).where(has_vb, np.nan).astype("float64")
    )
    metric_cov = safe_rate(agg["mat_w"].fillna(0.0), agg["tot_w"]).astype("float64")
    vb_cov, eff_cov = combine_dual_voter_base_coverage(
        metric_cov, agg["rt_cov"], agg["rt_tot"], agg["tt_cov"], agg["tt_tot"]
    )
    meets = (eff_cov.notna() & (eff_cov >= min_coverage_share)).astype("bool")
    agg["metric_coverage_share"] = metric_cov
    agg["voter_base_coverage_share"] = vb_cov
    agg["coverage_share"] = eff_cov
    agg["meets_coverage_threshold"] = meets

    row_cov_df = (
        ts[gcols]
        .reset_index(drop=True)
        .merge(agg[[*gcols, "coverage_share", "meets_coverage_threshold"]], on=gcols, how="left")
    )
    return MatchedCoverage(
        group=agg,
        both_ok=both_ok,
        zero_denom_anomaly=zero_denom_anomaly,
        numer_gt_denom_anomaly=numer_gt_denom_anomaly,
        verified_zero=verified_zero,
        row_coverage_share=pd.Series(
            row_cov_df["coverage_share"].to_numpy(dtype="float64"), index=ts.index, dtype="float64"
        ),
        row_meets_coverage_threshold=pd.Series(
            row_cov_df["meets_coverage_threshold"].fillna(False).to_numpy(dtype="bool"),
            index=ts.index,
            dtype="bool",
        ),
    )


def build_matched_state_rate(
    ts: pd.DataFrame,
    group_cols: Sequence[str],
    name: str,
    numer: pd.Series,
    denom: pd.Series,
    *,
    coverage_weight: pd.Series | None = None,
    zero_denom_kind: str | None = "none",
    verified_zero_denom: pd.Series | None = None,
    exempt_rows: pd.Series | None = None,
    numer_sentinel: pd.Series | None = None,
    denom_sentinel: pd.Series | None = None,
    fallback_sentinel_weight: pd.Series | None = None,
    min_coverage_share: float = MIN_COVERAGE_SHARE,
    scale: float = 1.0,
    min_year: int | None = None,
    max_year: int | None = None,
    exclude_numer_gt_denom: bool = False,
    _include_missing_jur_share: bool = False,
) -> pd.DataFrame:
    """Compute a dual-coverage-gated matched state-year rate with sentinel fallback & -66 guard.

    - Combines numerator and denominator sentinels via `combine_rate_sentinels`.
    - Defaults `fallback_sentinel_weight` to voter-base `fallback_weight(ts, group_cols,
      ("regist_tot", "turnout_tot"))` when metric weight sums to 0/NA (all-`-88`/all-`-99` states).
    - Enforces `-66` active-cycle windows (`min_year`/`max_year`) cleanly before verified-zero
      accounting and after grouping so inactive cycles emit `NaN` for rate, coverage, and sentinel
      shares with `reporting_jurisdictions = 0`.
    """
    gcols = list(group_cols)
    has_cycle_guard = (min_year is not None or max_year is not None) and ("Year" in ts.columns)
    active_row = pd.Series(True, index=ts.index, dtype="bool")
    if has_cycle_guard:
        yr_row = pd.to_numeric(ts["Year"], errors="coerce")
        if min_year is not None:
            active_row &= (yr_row >= min_year).fillna(False).to_numpy(dtype=bool)
        if max_year is not None:
            active_row &= (yr_row <= max_year).fillna(False).to_numpy(dtype=bool)

    eff_numer = numer.where(active_row, np.nan) if has_cycle_guard else numer
    eff_denom = denom.where(active_row, np.nan) if has_cycle_guard else denom
    eff_cov_w = (
        None
        if coverage_weight is None
        else (coverage_weight.where(active_row, np.nan) if has_cycle_guard else coverage_weight)
    )
    eff_numer_sent = (
        numer_sentinel.where(active_row, np.nan)
        if numer_sentinel is not None and has_cycle_guard
        else numer_sentinel
    )
    zd_kind = None if zero_denom_kind in (None, "none") else zero_denom_kind
    if verified_zero_denom is not None:
        eff_vzd: pd.Series | None = (
            verified_zero_denom.reindex(ts.index).fillna(False).astype("bool") & active_row
            if has_cycle_guard
            else verified_zero_denom
        )
    elif zd_kind is not None:
        vzd_base = verified_zero_denom_mask(
            ts, zd_kind, eff_denom, eff_numer, numer_sent=eff_numer_sent
        )
        eff_vzd = (vzd_base & active_row).astype("bool") if has_cycle_guard else vzd_base
    else:
        eff_vzd = None

    eff_exempt = (
        exempt_rows.reindex(ts.index).fillna(False).astype("bool") & active_row
        if exempt_rows is not None and has_cycle_guard
        else exempt_rows
    )
    combined_sent = combine_rate_sentinels(numer_sentinel, denom_sentinel)
    if combined_sent is not None and has_cycle_guard:
        combined_sent = combined_sent.where(active_row, np.nan)

    mc = compute_matched_coverage(
        ts,
        eff_numer,
        eff_denom,
        group_cols=gcols,
        coverage_weight=eff_cov_w,
        zero_denom_kind=None if eff_vzd is not None else zd_kind,
        verified_zero_denom=eff_vzd,
        exempt_rows=eff_exempt,
        numer_sentinel=combined_sent,
        min_coverage_share=min_coverage_share,
        exclude_numer_gt_denom=exclude_numer_gt_denom,
    )
    agg = mc.group
    rate = safe_rate(agg["mat_n"], agg["mat_d"]).astype("float64") * scale
    suppressed = ~agg["meets_coverage_threshold"]

    inactive_grp = pd.Series(False, index=agg.index, dtype="bool")
    if has_cycle_guard and "Year" in agg.columns:
        yr_grp = pd.to_numeric(agg["Year"], errors="coerce")
        if min_year is not None:
            inactive_grp |= (yr_grp < min_year).fillna(False).to_numpy(dtype=bool)
        if max_year is not None:
            inactive_grp |= (yr_grp > max_year).fillna(False).to_numpy(dtype=bool)

    active_suppressed = rate.notna() & suppressed & (~inactive_grp)
    if active_suppressed.any():
        logger.warning(
            f"Suppressed {int(active_suppressed.sum())} row(s) for "
            f"'{name}' (coverage < {min_coverage_share:.0%})"
        )

    out = agg[gcols].copy()
    out[name] = rate.where((~suppressed) & (~inactive_grp), np.nan)
    out[f"{name}_coverage_share"] = agg["coverage_share"].where(~inactive_grp, np.nan)
    out[f"{name}_metric_coverage_share"] = agg["metric_coverage_share"].where(~inactive_grp, np.nan)
    out[f"{name}_voter_base_coverage_share"] = agg["voter_base_coverage_share"].where(
        ~inactive_grp, np.nan
    )
    out[f"{name}_reporting_jurisdictions"] = agg["n_ok"].where(~inactive_grp, 0).astype(np.int64)
    if _include_missing_jur_share:
        out[f"__{name}_max_missing_jur_share"] = agg["max_missing_jurisdiction_voter_share"].where(
            (~suppressed) & (~inactive_grp), np.nan
        )
    if combined_sent is not None:
        s99 = safe_rate(agg["w_99"].fillna(0.0), agg["tot_w"]).astype("float64")
        s88 = safe_rate(agg["w_88"].fillna(0.0), agg["tot_w"]).astype("float64")
        eff_w = (
            nonneg_float(eff_denom).astype("float64")
            if eff_cov_w is None
            else nonneg_float(eff_cov_w).astype("float64")
        )
        sent_row = (
            (~mc.both_ok) & (~mc.verified_zero) & active_row & combined_sent.isin([-99.0, -88.0])
        )
        unw_df = (
            ts[gcols]
            .assign(_unweighted_sent=(sent_row & (eff_w.isna() | (eff_w <= 0))).astype("bool"))
            .groupby(gcols, as_index=False)["_unweighted_sent"]
            .any()
        )
        has_unweighted_sent = (
            out[gcols]
            .merge(unw_df, on=gcols, how="left")["_unweighted_sent"]
            .fillna(False)
            .to_numpy(dtype=bool)
        )
        fb_w = _resolve_sentinel_fallback_weight(ts, gcols, sent_row, fallback_sentinel_weight)
        fb = out[gcols].merge(
            weighted_sentinel_shares(
                ts, gcols, combined_sent.mask(mc.both_ok | mc.verified_zero, np.nan), fb_w
            ),
            on=gcols,
            how="left",
        )
        s99 = s99.where(
            ~(s99.isna() | has_unweighted_sent),
            fb["not_available_share"].to_numpy(dtype="float64"),
        )
        s88 = s88.where(
            ~(s88.isna() | has_unweighted_sent),
            fb["not_applicable_share"].to_numpy(dtype="float64"),
        )
        out[f"{name}_not_available_share"] = s99.where(~inactive_grp, np.nan)
        out[f"{name}_not_applicable_share"] = s88.where(~inactive_grp, np.nan)
    return out


def _cvap_coverage_shares(ts: pd.DataFrame) -> pd.DataFrame:
    """Compute state-year voter-base reporting coverage for CVAP registration and turnout rates.

    When the cross-weight column is absent or zero (e.g., North Dakota where ``regist_tot`` is
    all ``-88``/null), falls back to the jurisdiction unit-response share
    (``n_reporting / n_jurisdictions``) rather than ``sum / sum == 1.0``.
    """
    rt = col_nonneg(ts, "regist_tot").astype("float64")
    tt = col_nonneg(ts, "turnout_tot").astype("float64")
    actv = col_nonneg(ts, "regist_actv").astype("float64")
    agg = (
        ts[_GROUP_COLS]
        .assign(
            n_jur=np.int64(1),
            n_rt=rt.notna().astype(np.int64),
            n_tt=tt.notna().astype(np.int64),
            n_actv=actv.notna().astype(np.int64),
            rt_sum=rt,
            tt_sum=tt,
            actv_sum=actv,
            tt_with_rt=tt.where(rt.notna()),
            rt_with_tt=rt.where(tt.notna()),
            tt_with_actv=tt.where(actv.notna()),
            rt_with_actv=rt.where(actv.notna()),
        )
        .groupby(_GROUP_COLS, as_index=False)[
            [
                "n_jur",
                "n_rt",
                "n_tt",
                "n_actv",
                "rt_sum",
                "tt_sum",
                "actv_sum",
                "tt_with_rt",
                "rt_with_tt",
                "tt_with_actv",
                "rt_with_actv",
            ]
        ]
        .sum(min_count=1)
    )
    reg_by_tt = safe_rate(agg["tt_with_rt"].fillna(0.0), agg["tt_sum"]).astype("float64")
    turn_by_rt = safe_rate(agg["rt_with_tt"].fillna(0.0), agg["rt_sum"]).astype("float64")
    actv_by_tt = safe_rate(agg["tt_with_actv"].fillna(0.0), agg["tt_sum"]).astype("float64")
    actv_by_rt = safe_rate(agg["rt_with_actv"].fillna(0.0), agg["rt_sum"]).astype("float64")
    actv_vb = pd.Series(np.fmin(actv_by_rt, actv_by_tt), index=agg.index, dtype="float64")

    reg_unit = safe_rate(agg["n_rt"], agg["n_jur"]).astype("float64")
    actv_unit = safe_rate(agg["n_actv"], agg["n_jur"]).astype("float64")
    turn_unit = safe_rate(agg["n_tt"], agg["n_jur"]).astype("float64")

    return agg[_GROUP_COLS].assign(
        registration_rate_coverage_share=reg_by_tt.where(reg_by_tt.notna(), reg_unit),
        active_registration_rate_coverage_share=actv_vb.where(actv_vb.notna(), actv_unit),
        turnout_rate_cvap_coverage_share=turn_by_rt.where(turn_by_rt.notna(), turn_unit),
    )


def _backfill_cvap_columns(df: pd.DataFrame) -> pd.DataFrame:
    int64_arrow = pd.ArrowDtype(pa.int64())
    for col in ("cvap_est", "cvap_moe"):
        if col in df.columns:
            df[col] = coerce_arrow_int(df[col], int64_arrow)
        else:
            df[col] = pd.Series(pd.NA, index=df.index, dtype=int64_arrow)
    if "cvap_vintage" in df.columns:
        df["cvap_vintage"] = pd.to_numeric(df["cvap_vintage"], errors="coerce").astype("Int64")
    else:
        df["cvap_vintage"] = pd.Series(pd.NA, index=df.index, dtype="Int64")
    if "race_schema_vintage" in df.columns:
        df["race_schema_vintage"] = df["race_schema_vintage"].astype("string")
    else:
        df["race_schema_vintage"] = pd.Series(pd.NA, index=df.index, dtype="string")
    if "has_cvap" in df.columns:
        df["has_cvap"] = df["has_cvap"].fillna(False).astype("bool")
    else:
        df["has_cvap"] = pd.Series(False, index=df.index, dtype="bool")
    return df


def _merge_cvap(state_df: pd.DataFrame, cvap_df: pd.DataFrame) -> pd.DataFrame:
    """Left-merge year-matched state CVAP onto state-year aggregates."""
    if cvap_df.empty:
        out = state_df.copy()
        out["has_cvap"] = False
        return _backfill_cvap_columns(out)

    left = state_df.copy()
    right = cvap_df.copy()

    key_cols: list[str] = []
    key_names: list[str] = []
    if "Year" in right.columns or "cvap_vintage" in right.columns:
        if "Year" not in right.columns:
            right["Year"] = (
                pd.to_numeric(right["cvap_vintage"], errors="coerce").astype("Int64") + 1
            )
        right["_cvap_year"] = pd.to_numeric(right["Year"], errors="coerce").astype("Int64")
        left["_cvap_year"] = pd.to_numeric(left["Year"], errors="coerce").astype("Int64")
        key_cols.append("_cvap_year")
        key_names.append("Year")

    if "State_Abbr" in right.columns:
        state_key = "State_Abbr"
        right["_cvap_state"] = right["State_Abbr"].astype("string").str.strip().str.upper()
        left["_cvap_state"] = left["State_Abbr"].astype("string").str.strip().str.upper()
    elif "state_join" in right.columns:
        state_key = "state_join"
        right["_cvap_state"] = right["state_join"].astype("string").str.strip()
        left["_cvap_state"] = left["State_Full"].apply(_title_fix).astype("string").str.strip()
    else:
        raise ValueError("CVAP DataFrame must include 'State_Abbr' or 'state_join'.")
    key_cols.append("_cvap_state")
    key_names.append(state_key)

    key_desc = f"({', '.join(key_names)})" if len(key_names) > 1 else key_names[0]
    if right[key_cols].isna().any().any():
        raise ValueError(f"Null {key_desc} join key in CVAP table.")
    if right.duplicated(subset=key_cols).any():
        raise ValueError(f"Duplicate {key_desc} keys in CVAP table.")

    excluded = {"Year", "State_Abbr", "State_Full", "state_join", "has_cvap", *key_cols}
    value_cols = [c for c in right.columns if c not in excluded]
    merged = left.merge(
        right[[*key_cols, *value_cols]],
        on=key_cols,
        how="left",
        indicator="_cvap_match",
    ).drop(columns=key_cols)
    if len(merged) != len(state_df):
        raise RuntimeError(f"CVAP merge changed row count: {len(state_df)} -> {len(merged)}")
    merged["has_cvap"] = merged.pop("_cvap_match").eq("both").astype("bool")
    return _backfill_cvap_columns(merged)


def aggregate_state_rates(
    ts: pd.DataFrame | None = None,
    cvap: pd.DataFrame | None = None,
    *,
    sentinels: pd.DataFrame | None = None,
    years: Sequence[int] = YEARS,
    min_coverage_share: float = MIN_COVERAGE_SHARE,
    min_cvap_coverage_share: float = MIN_CVAP_COVERAGE_SHARE,
) -> pd.DataFrame:
    """Aggregate EAVS jurisdiction records to coverage-guarded state-year rates.

    Parameters
    ----------
    min_coverage_share:
        Minimum dual-coverage share (default 0.80) required for matched-jurisdiction
        EAVS/EAVS rates where numerator and denominator share the same reporting units.
    min_cvap_coverage_share:
        Minimum numerator coverage share (default 0.95) required for full-state CVAP
        denominator rates (``registration_rate``, ``active_registration_rate``, and
        ``turnout_rate_cvap``) to prevent >5% downward bias when jurisdictions omit
        numerator counts against a full-state ACS CVAP denominator. Suppressed rates
        are set to ``NA`` while raw count and ``*_coverage_share`` columns remain intact.

    Hard Monotonic Algebraic Invariant
    ----------------------------------
    Active registered voters are a subset of total registered voters, so
    ``registration_rate`` (``regist_tot / cvap_est``) must never be strictly less than
    ``active_registration_rate`` (``regist_actv / cvap_est``). Whenever both rates are
    non-null and ``registration_rate < active_registration_rate`` (e.g., UT 2022 where
    Davis and Morgan Counties report ``regist_actv`` but ``-99`` for ``regist_tot``),
    ``registration_rate`` is unconditionally suppressed to ``NA`` at every
    ``min_cvap_coverage_share`` threshold while preserving raw counts and coverage shares.
    """
    if ts is None:
        ts = load_timeseries()
        if sentinels is None:
            sentinels = resolve_sentinel_ledger(TIMESERIES_PATH)
        if cvap is None:
            cvap = load_cvap()
    else:
        ts = ts.copy()
    if ts.empty:
        return pd.DataFrame()

    cvap_df = pd.DataFrame() if cvap is None else cvap.copy()

    year_list = list(years)
    ts = ts[ts["Year"].isin(year_list)].copy()
    if ts.empty:
        return pd.DataFrame()
    sentinels = filter_sentinel_ledger_by_years(sentinels, year_list)

    # Preserve any raw sentinel codes on uncleaned inputs before defensive masking.
    sent_cols = (
        "turnout_tot",
        "regist_tot",
        "regist_actv",
        "reg_tot",
        "reg_valid",
        "reg_updt",
        "reg_rej",
        "remov_tot",
        "mail_ret",
        "mail_rej_tot",
        "prov_tot",
        "prov_countfull",
        "prov_countpart",
        "prov_rej",
        "prov_oth",
    )
    raw_cols = {c: ts[c].copy() for c in sent_cols if c in ts.columns}
    present = [c for c in SUM_COLS if c in ts.columns]
    for col in present:
        ts[col] = pd.to_numeric(ts[col], errors="coerce")
        ts[col] = ts[col].where(ts[col] >= 0)

    state_df = ts.groupby(_GROUP_COLS)[present].sum(min_count=1).reset_index()
    int64_arrow = pd.ArrowDtype(pa.int64())
    for col in present:
        state_df[col] = coerce_arrow_int(state_df[col], int64_arrow)

    merged = _merge_cvap(state_df, cvap_df)

    merged = merged.merge(_cvap_coverage_shares(ts), on=_GROUP_COLS, how="left")
    for rate_col, num_col, cov_col in (
        ("registration_rate", "regist_tot", "registration_rate_coverage_share"),
        ("active_registration_rate", "regist_actv", "active_registration_rate_coverage_share"),
        ("turnout_rate_cvap", "turnout_tot", "turnout_rate_cvap_coverage_share"),
    ):
        raw_rate = safe_rate(
            col_nonneg(merged, num_col).astype("float64"), merged["cvap_est"]
        ).astype("float64")
        supp = merged[cov_col].isna() | (merged[cov_col] < min_cvap_coverage_share)
        if (raw_rate.notna() & supp).any():
            logger.warning(
                f"Suppressed {int((raw_rate.notna() & supp).sum())} row(s) for "
                f"'{rate_col}' (coverage < {min_cvap_coverage_share:.0%})"
            )
        merged[rate_col] = raw_rate.where(~supp, np.nan)

    # Hard monotonic algebraic invariant: active voters are a subset of total registered
    # voters, so registration_rate can never legitimately be below active_registration_rate.
    # Suppress registration_rate to NA whenever both are non-null and inverted, regardless of
    # min_cvap_coverage_share (e.g., UT 2022 partial regist_tot coverage vs full regist_actv).
    inv_mask = (
        merged["registration_rate"].notna()
        & merged["active_registration_rate"].notna()
        & (merged["registration_rate"] < merged["active_registration_rate"])
    )
    if inv_mask.any():
        inv_labels = [
            f"{st} {int(yr)}"
            for st, yr in zip(
                merged.loc[inv_mask, "State_Abbr"],
                merged.loc[inv_mask, "Year"],
                strict=True,
            )
        ]
        logger.warning(
            f"Suppressed {int(inv_mask.sum())} row(s) for 'registration_rate' "
            f"(monotonic invariant violation: registration_rate < active_registration_rate; "
            f"{', '.join(inv_labels)})"
        )
        merged["registration_rate"] = merged["registration_rate"].mask(inv_mask, np.nan)

    sent_by_col = {
        c: sentinel_series_for_column(ts, c, raw_cols.get(c), sentinels)
        for c in sent_cols
        if c in ts.columns
    }
    reg_rej_eff = (
        reconcile_not_applicable_reg_rej(ts, ts["reg_rej"], sent_by_col["reg_rej"])
        if "reg_rej" in ts.columns
        else None
    )

    # (rate_name, numer, denom, cov_weight, zero_denom_kind, numer_sent, denom_sent, min_year,
    #  exclude_numer_gt_denom)
    rate_specs: list[
        tuple[
            str,
            pd.Series,
            pd.Series,
            pd.Series | None,
            str | None,
            pd.Series | None,
            pd.Series | None,
            int | None,
            bool,
        ]
    ] = []
    if {"turnout_tot", "regist_tot"}.issubset(ts.columns):
        rate_specs.append(
            (
                "turnout_rate",
                ts["turnout_tot"],
                ts["regist_tot"],
                None,
                None,
                sent_by_col["turnout_tot"],
                sent_by_col["regist_tot"],
                None,
                False,
            )
        )
    if reg_rej_eff is not None and "reg_tot" in ts.columns:
        rate_specs.append(
            (
                "reg_rejection_rate",
                reg_rej_eff,
                ts["reg_tot"],
                None,
                "reg",
                sent_by_col["reg_rej"],
                sent_by_col["reg_tot"],
                None,
                True,
            )
        )
    if {"remov_tot", "regist_tot"}.issubset(ts.columns):
        rate_specs.append(
            (
                "purge_rate",
                ts["remov_tot"],
                ts["regist_tot"],
                None,
                None,
                sent_by_col["remov_tot"],
                sent_by_col["regist_tot"],
                None,
                False,
            )
        )
    if {"mail_rej_tot", "mail_ret"}.issubset(ts.columns):
        rate_specs.append(
            (
                "mail_rejection_rate",
                ts["mail_rej_tot"],
                ts["mail_ret"],
                None,
                "mail",
                sent_by_col["mail_rej_tot"],
                sent_by_col["mail_ret"],
                None,
                True,
            )
        )

    # Issue #30: time-consistent 2020–2024 rate = reg_rej / (reg_rej + reg_valid),
    # weighted by reg_tot for non-circular coverage.
    if reg_rej_eff is not None and {"reg_valid", "reg_tot"}.issubset(ts.columns):
        rate_specs.append(
            (
                "reg_rejection_rate_new_applicants",
                reg_rej_eff,
                compute_new_app_denom(ts, reg_rej_eff),
                ts["reg_tot"],
                "reg",
                sent_by_col["reg_rej"],
                combine_rate_sentinels(sent_by_col["reg_valid"], sent_by_col["reg_tot"]),
                None,
                True,
            )
        )

    # Issue #30 (2024-only): reg_tot - reg_updt (A3e is -66 in 2020–2022), weighted by reg_tot.
    if reg_rej_eff is not None and {"reg_tot", "reg_updt"}.issubset(ts.columns):
        rate_specs.append(
            (
                "reg_rejection_rate_excl_updates",
                reg_rej_eff,
                compute_excl_updates_denom(ts),
                ts["reg_tot"],
                "reg",
                sent_by_col["reg_rej"],
                combine_rate_sentinels(sent_by_col["reg_updt"], sent_by_col["reg_tot"]),
                2024,
                True,
            )
        )

    # EAC Appendix D denominator (E1b+E1c+E1d+E1e) with incomplete-disposition guard.
    prov_parts = {"prov_countfull", "prov_countpart", "prov_rej", "prov_oth"}
    if prov_parts.issubset(ts.columns):
        prov_denom = compute_provisional_denominator(ts)
        prov_denom_sent = compute_provisional_denom_sentinel(
            ts, prov_denom, sent_by_col=sent_by_col
        )
        rate_specs.append(
            (
                "provisional_rejection_rate",
                ts["prov_rej"],
                prov_denom,
                compute_provisional_weight(ts, prov_denom),
                "prov",
                sent_by_col["prov_rej"],
                prov_denom_sent,
                None,
                True,
            )
        )

    missing_jur_cols: list[str] = []
    for (
        name,
        numer,
        denom,
        cov_weight,
        zd_kind,
        n_sent,
        d_sent,
        min_yr,
        excl_gt,
    ) in rate_specs:
        rate_df = build_matched_state_rate(
            ts,
            _GROUP_COLS,
            name,
            numer,
            denom,
            coverage_weight=cov_weight,
            zero_denom_kind=zd_kind,
            numer_sentinel=n_sent,
            denom_sentinel=d_sent,
            min_coverage_share=min_coverage_share,
            min_year=min_yr,
            exclude_numer_gt_denom=excl_gt,
            _include_missing_jur_share=True,
        )
        merged = merged.merge(rate_df, on=_GROUP_COLS, how="left")
        missing_jur_cols.append(f"__{name}_max_missing_jur_share")

    if {"turnout_tot", "regist_tot", "regist_actv"}.issubset(merged.columns):
        reg_tot_f = col_nonneg(ts, "regist_tot").astype("float64")
        reg_actv_f = col_nonneg(ts, "regist_actv").astype("float64")
        actv_cov_weight = pd.Series(
            np.maximum(reg_tot_f.fillna(0.0), reg_actv_f.fillna(0.0)),
            index=ts.index,
            dtype="float64",
        ).where(reg_tot_f.notna() | reg_actv_f.notna())
        actv_df = build_matched_state_rate(
            ts,
            _GROUP_COLS,
            "turnout_rate_regist_actv",
            ts["turnout_tot"],
            ts["regist_actv"],
            coverage_weight=actv_cov_weight,
            numer_sentinel=sent_by_col["turnout_tot"],
            denom_sentinel=combine_rate_sentinels(
                sent_by_col["regist_actv"], sent_by_col["regist_tot"]
            ),
            min_coverage_share=min_coverage_share,
            _include_missing_jur_share=True,
        )
        merged = merged.merge(actv_df, on=_GROUP_COLS, how="left")
        _fallback = (
            (merged["regist_actv"].isna() & merged["regist_tot"].notna())
            | (merged["regist_actv"] == merged["regist_tot"]).fillna(False)
        ).astype("bool")
        merged["uses_regist_tot_fallback"] = _fallback
        actv_miss_col = "__turnout_rate_regist_actv_max_missing_jur_share"
        if actv_miss_col in merged.columns:
            merged[actv_miss_col] = merged[actv_miss_col].where(~_fallback, np.nan)
            missing_jur_cols.append(actv_miss_col)
        for suffix in (
            "",
            "_coverage_share",
            "_metric_coverage_share",
            "_voter_base_coverage_share",
            "_reporting_jurisdictions",
            "_not_available_share",
            "_not_applicable_share",
        ):
            actv_col = f"turnout_rate_regist_actv{suffix}"
            tot_col = f"turnout_rate{suffix}"
            if actv_col in merged.columns and tot_col in merged.columns:
                merged[actv_col] = merged[actv_col].where(~_fallback, merged[tot_col])

    # Non-breaking large-jurisdiction omission telemetry across published dual-coverage rates.
    present_miss_cols = [c for c in missing_jur_cols if c in merged.columns]
    if present_miss_cols:
        miss_frame = merged[present_miss_cols]
        max_miss = miss_frame.max(axis=1, skipna=True).astype("float64")
        col_to_metric = {
            c: c.removeprefix("__").removesuffix("_max_missing_jur_share")
            for c in present_miss_cols
        }
        sorted_cols = sorted(present_miss_cols, key=lambda c: col_to_metric[c])
        metric_lists: list[str | None] = []
        arr_by_col = [
            pd.to_numeric(miss_frame[c], errors="coerce").to_numpy(dtype="float64", na_value=np.nan)
            for c in sorted_cols
        ]
        names_sorted = [col_to_metric[c] for c in sorted_cols]
        for row_idx in range(len(merged)):
            flagged_names = [
                names_sorted[j]
                for j, arr in enumerate(arr_by_col)
                if np.isfinite(arr[row_idx]) and arr[row_idx] >= 0.05
            ]
            metric_lists.append(";".join(flagged_names) if flagged_names else None)
        merged = merged.drop(columns=present_miss_cols)
    else:
        max_miss = pd.Series(np.nan, index=merged.index, dtype="float64")
        metric_lists = [None] * len(merged)
    merged["max_missing_jurisdiction_voter_share"] = max_miss.clip(lower=0.0, upper=1.0)
    merged["has_large_missing_jurisdiction_flag"] = (
        (merged["max_missing_jurisdiction_voter_share"] >= 0.05).fillna(False).astype("bool")
    )
    merged["large_missing_jurisdiction_metrics"] = pd.Series(
        metric_lists, index=merged.index, dtype=pd.ArrowDtype(pa.string())
    )

    # Mandatory Dual Turnout Contract (Nyhan et al. 2017): always expose all three turnout
    # columns even on minimal synthetic inputs that omit regist_tot or regist_actv.
    for col in ("turnout_rate", "turnout_rate_regist_actv"):
        if col not in merged.columns:
            merged[col] = np.nan

    logger.info(
        f"Aggregated {len(merged)} state-year rows "
        f"({merged['State_Abbr'].nunique()} states, years={year_list})"
    )
    return merged


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Aggregate cleaned EAVS timeseries to coverage-guarded state-year rates."
    )
    parser.add_argument(
        "--timeseries-path",
        type=Path,
        default=None,
        help=f"Input cleaned timeseries Parquet path (default: {TIMESERIES_PATH}).",
    )
    parser.add_argument(
        "--cvap-path",
        type=Path,
        default=None,
        help=(
            "Optional year-matched state CVAP Parquet path "
            f"(default: {STATE_CVAP_PARQUET_PATH} when present)."
        ),
    )
    parser.add_argument(
        "--no-cvap",
        action="store_true",
        help="Skip state CVAP loading (leave CVAP columns NA without looking up default CVAP).",
    )
    parser.add_argument(
        "--sentinels-path",
        type=Path,
        default=None,
        help="Optional sentinel ledger Parquet path (default: sibling *_sentinels.parquet).",
    )
    parser.add_argument(
        "--out-path",
        type=Path,
        default=None,
        help=f"Output state rates Parquet path (default: {OUTPUT_PATH}).",
    )
    args = parser.parse_args(argv)
    if args.no_cvap and args.cvap_path is not None:
        parser.error("--no-cvap cannot be combined with --cvap-path.")

    logger.info("Starting state-level aggregation")
    ts_path = TIMESERIES_PATH if args.timeseries_path is None else Path(args.timeseries_path)
    ts = load_timeseries(ts_path)
    sentinels = resolve_sentinel_ledger(ts_path, args.sentinels_path)

    cvap = None if args.no_cvap else load_cvap(args.cvap_path)
    df = aggregate_state_rates(ts=ts, cvap=cvap, sentinels=sentinels)
    if df.empty:
        raise ValueError("Aggregation produced no output rows.")

    target_out = OUTPUT_PATH if args.out_path is None else Path(args.out_path)
    out_path = write_parquet_atomic(df, target_out, single_row_group=True)
    logger.info(f"Saved: {out_path}")

    if "cvap_est" not in df.columns or df["cvap_est"].isna().all():
        logger.info(
            "CVAP data absent — registration_rate, active_registration_rate, and "
            "turnout_rate_cvap are NA (skipping registration_rate > 1.0 check)."
        )
        return

    over_one = df[df["registration_rate"] > 1.0][["State_Abbr", "Year", "registration_rate"]]
    if not over_one.empty:
        logger.warning(f"States with registration_rate > 1.0:\n{over_one.to_string(index=False)}")
    else:
        logger.info("No states with registration_rate > 1.0")


if __name__ == "__main__":
    main()
