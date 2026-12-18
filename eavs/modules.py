"""Domain-module state and jurisdiction metrics for untapped EAVS sections.

PR-6a covers:
- Section B: UOCAVA transmittal, return, count, rejection, FPCA/FWAB, structural AL 2024
  quarantine, dedicated statewide UOCAVA reporting unit coverage (e.g. Maine UOCAVA-ME),
  verified-zero valid-skip exemption, and cross-item jurisdiction anomaly auditing.
- Section C: Mail ballot curing (2022/2024 cycle-guarded) and ballot drop boxes (2022+).
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from loguru import logger
import numpy as np
import pandas as pd

from eavs.aggregate import (
    MIN_COVERAGE_SHARE,
    _nonneg_float,
    _safe_rate,
    compute_matched_coverage,
    sentinel_series_for_column,
)

UOCAVA_QUARANTINE_THRESHOLD: float = 0.50
UOCAVA_QUARANTINE_REASON: str = "trans_tot_equals_mail_trans_tot_with_missing_retrn"

_UOCAVA_REJ_SUBITEMS: tuple[tuple[str, str], ...] = (
    ("rej_late_tot", "rej_late_gt_rej_tot"),
    ("rej_sign_tot", "rej_sign_gt_rej_tot"),
    ("rej_postmark_tot", "rej_postmark_gt_rej_tot"),
    ("rej_oth_tot", "rej_oth_gt_rej_tot"),
)
_UOCAVA_RAW_SUM_COLS: tuple[str, ...] = (
    "trans_tot",
    "retrn_tot",
    "count_tot",
    "rej_tot",
    "rej_late_tot",
    "rej_sign_tot",
    "rej_postmark_tot",
    "rej_oth_tot",
    "fpca_tot",
    "fpca_rej_tot",
    "fwab_rec_tot",
    "fwab_count_tot",
    "fwab_rej_tot",
)
_ID_COLS: tuple[str, ...] = (
    "eavs_row_id",
    "Year",
    "State_Full",
    "State_Abbr",
    "FIPSCode",
    "county_fips",
    "Jurisdiction_Name",
)


@dataclass(frozen=True)
class _RateSpec:
    name: str
    numer: pd.Series
    denom: pd.Series
    coverage_weight: pd.Series | None = None
    zero_denom_kind: str | None = None
    verified_zero_denom: pd.Series | None = None
    numer_sentinel: pd.Series | None = None
    fallback_sentinel_weight: pd.Series | None = None
    scale: float = 1.0


def _group_cols_for(df: pd.DataFrame) -> list[str]:
    return (
        ["State_Full", "State_Abbr", "Year"]
        if "State_Full" in df.columns
        else [
            "State_Abbr",
            "Year",
        ]
    )


def _filter_years(ts: pd.DataFrame, years: Sequence[int]) -> pd.DataFrame:
    if ts.empty:
        return ts.copy()
    return ts[ts["Year"].isin(list(years))].copy()


def _mask_cycle(
    series: pd.Series,
    years: pd.Series,
    *,
    min_year: int | None = None,
    max_year: int | None = None,
    exclude_years: Sequence[int] = (),
) -> pd.Series:
    """Enforce EAC -66 active-cycle windows even on 0-filled synthetic fixtures."""
    yr = pd.to_numeric(years, errors="coerce")
    active = pd.Series(True, index=series.index, dtype="bool")
    if min_year is not None:
        active &= yr >= min_year
    if max_year is not None:
        active &= yr <= max_year
    if exclude_years:
        active &= ~yr.isin(list(exclude_years))
    return series.where(active, np.nan)


def _col_sentinel(
    sub: pd.DataFrame,
    col: str,
    sentinels: pd.DataFrame | None,
    *,
    min_year: int | None = None,
    max_year: int | None = None,
    exclude_years: Sequence[int] = (),
) -> pd.Series:
    """Look up plain float64 sentinel codes for `col`, respecting active-cycle guards."""
    raw = sub[col] if col in sub.columns else None
    sent = sentinel_series_for_column(sub, col, raw, sentinels)
    if min_year is not None or max_year is not None or exclude_years:
        sent = _mask_cycle(
            sent,
            sub["Year"],
            min_year=min_year,
            max_year=max_year,
            exclude_years=exclude_years,
        )
    return sent


def _propagate_parent_not_applicable(child: pd.Series, parent: pd.Series) -> pd.Series:
    """Map child valid-skip (-77) to -88 when parent is -88, Arrow-safe via fillna(False)."""
    c = pd.Series(
        pd.to_numeric(child, errors="coerce").to_numpy(dtype="float64", na_value=np.nan),
        index=child.index,
        dtype="float64",
    )
    p = pd.Series(
        pd.to_numeric(parent, errors="coerce").to_numpy(dtype="float64", na_value=np.nan),
        index=parent.index,
        dtype="float64",
    )
    mask = ((c == -77.0) & (p == -88.0)).fillna(False).to_numpy(dtype=bool)
    return c.mask(mask, -88.0)


def _fallback_weight(
    df: pd.DataFrame,
    group_cols: list[str],
    preferred_cols: Sequence[str],
) -> pd.Series:
    """Pick per-(state, year) positive row weight from preferred_cols, else 1.0."""
    weight = pd.Series(np.nan, index=df.index, dtype="float64")
    assigned = pd.Series(False, index=df.index, dtype="bool")
    gkeys = [df[c] for c in group_cols]
    for col in preferred_cols:
        if col not in df.columns:
            continue
        cand = _nonneg_float(df, col)
        grp_pos = cand.groupby(gkeys, dropna=False).transform("sum", min_count=1)
        use = (~assigned) & grp_pos.notna() & (grp_pos > 0)
        if use.any():
            weight = weight.where(~use, cand)
            assigned |= use
    return weight.where(assigned, 1.0)


def _weighted_sentinel_shares(
    df: pd.DataFrame,
    group_cols: list[str],
    sentinel: pd.Series,
    weight: pd.Series,
) -> pd.DataFrame:
    """Compute state-year weighted shares of -99 (not available) and -88 (not applicable)."""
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
    tmp = df[group_cols].assign(
        _w_tot=w.where(w_ok),
        _w_99=w.where(w_ok & (sent_num == -99.0)),
        _w_88=w.where(w_ok & (sent_num == -88.0)),
    )
    agg = tmp.groupby(group_cols, as_index=False)[["_w_tot", "_w_99", "_w_88"]].sum(min_count=1)
    return agg[group_cols].assign(
        _fb_99=_safe_rate(agg["_w_99"].fillna(0.0), agg["_w_tot"]),
        _fb_88=_safe_rate(agg["_w_88"].fillna(0.0), agg["_w_tot"]),
    )


def _matched_module_rate(
    ts: pd.DataFrame,
    spec: _RateSpec,
    *,
    group_cols: list[str],
    min_coverage_share: float = MIN_COVERAGE_SHARE,
) -> pd.DataFrame:
    """Compute a dual-coverage-gated matched state-year rate with sentinel shares."""
    mc = compute_matched_coverage(
        ts,
        spec.numer,
        spec.denom,
        group_cols=group_cols,
        coverage_weight=spec.coverage_weight,
        zero_denom_kind=spec.zero_denom_kind,
        verified_zero_denom=spec.verified_zero_denom,
        numer_sentinel=spec.numer_sentinel,
        min_coverage_share=min_coverage_share,
    )
    agg = mc.group
    rate = _safe_rate(agg["mat_n"], agg["mat_d"]) * spec.scale
    suppressed = ~agg["meets_coverage_threshold"]
    out = agg[group_cols].copy()
    out[spec.name] = rate.where(~suppressed, np.nan)
    out[f"{spec.name}_coverage_share"] = agg["coverage_share"]
    out[f"{spec.name}_metric_coverage_share"] = agg["metric_coverage_share"]
    out[f"{spec.name}_voter_base_coverage_share"] = agg["voter_base_coverage_share"]
    out[f"{spec.name}_reporting_jurisdictions"] = agg["n_ok"]
    if spec.numer_sentinel is not None:
        s99 = _safe_rate(agg["w_99"].fillna(0.0), agg["tot_w"])
        s88 = _safe_rate(agg["w_88"].fillna(0.0), agg["tot_w"])
        if spec.fallback_sentinel_weight is not None:
            fb = _weighted_sentinel_shares(
                ts, group_cols, spec.numer_sentinel, spec.fallback_sentinel_weight
            )
            merged_fb = out[group_cols].merge(fb, on=group_cols, how="left")
            s99 = s99.where(s99.notna(), merged_fb["_fb_99"].to_numpy(dtype="float64"))
            s88 = s88.where(s88.notna(), merged_fb["_fb_88"].to_numpy(dtype="float64"))
        out[f"{spec.name}_not_available_share"] = s99
        out[f"{spec.name}_not_applicable_share"] = s88
    return out


def _merge_rate_specs(
    state_df: pd.DataFrame,
    sub: pd.DataFrame,
    group_cols: list[str],
    specs: Sequence[_RateSpec],
    min_coverage_share: float,
) -> pd.DataFrame:
    out = state_df
    for spec in specs:
        rate_df = _matched_module_rate(
            sub, spec, group_cols=group_cols, min_coverage_share=min_coverage_share
        )
        out = out.merge(rate_df, on=group_cols, how="left")
    return out


def _is_statewide_uocava_fips(fips_series: pd.Series) -> pd.Series:
    """True for 2-digit state FIPS or statewide/placeholder 5-/10-digit FIPS (e.g. 00023, 23)."""
    norm = fips_series.astype("string").str.strip()
    is_digits = norm.str.isdigit().fillna(False)
    length = norm.str.len().fillna(0)
    return (
        (
            is_digits
            & (
                (length == 2)
                | ((length == 5) & (norm.str.startswith("000") | (norm.str.slice(2, 5) == "000")))
                | ((length == 10) & (norm.str.slice(2, 5) == "000"))
            )
        )
        .fillna(False)
        .astype("bool")
    )


def _uocava_statewide_unit_exempt_mask(
    sub: pd.DataFrame,
    group_cols: list[str],
    trans: pd.Series,
    regist_tot: pd.Series,
) -> pd.Series:
    """Mark municipal rows structurally exempt when a dedicated statewide UOCAVA unit reports.

    Triggers when a state-year has >=1 statewide/2-digit-FIPS `UOCAVA-*` row with
    `trans_tot > 0` and `regist_tot.isna()` AND zero non-dedicated rows with `trans_tot > 0`
    (e.g. Maine `UOCAVA-ME` in 2020/2022/2024). Genuine partial states like IL 2022 have
    county/municipal rows with `trans_tot > 0` and remain suppressed.
    """
    if "Jurisdiction_Name" not in sub.columns:
        return pd.Series(False, index=sub.index, dtype="bool")
    is_uocava_name = (
        sub["Jurisdiction_Name"]
        .astype("string")
        .str.strip()
        .str.upper()
        .str.startswith("UOCAVA")
        .fillna(False)
        .astype("bool")
    )
    is_statewide_fips = (
        _is_statewide_uocava_fips(sub["FIPSCode"])
        if "FIPSCode" in sub.columns
        else pd.Series(True, index=sub.index, dtype="bool")
    )
    is_dedicated = is_uocava_name & is_statewide_fips & (trans > 0) & regist_tot.isna()
    gkeys = [sub[c] for c in group_cols]
    has_dedicated = is_dedicated.groupby(gkeys, dropna=False).transform("any").fillna(False)
    other_pos_trans = (
        ((~is_dedicated) & (trans > 0)).groupby(gkeys, dropna=False).transform("any").fillna(False)
    )
    return (has_dedicated & (~other_pos_trans) & (~is_dedicated)).astype("bool")


def detect_uocava_structural_quarantine(
    ts: pd.DataFrame,
    *,
    threshold: float = UOCAVA_QUARANTINE_THRESHOLD,
) -> pd.DataFrame:
    """Detect state-years where UOCAVA trans_tot duplicates domestic mail_trans_tot.

    Empirically verified on 2020–2024 EAVS: catches AL 2024 (67/67 = 100% of reporting
    jurisdictions have trans_tot == mail_trans_tot > 0 with missing retrn_tot) with 0
    false positives across all other 166 state-years.
    """
    gcols = _group_cols_for(ts)
    if ts.empty:
        return pd.DataFrame(
            columns=[
                *gcols,
                "uocava_pos_trans_jurisdictions",
                "uocava_eq_mail_missing_retrn_count",
                "uocava_eq_mail_missing_retrn_share",
                "uocava_structural_quarantine_flag",
                "uocava_quarantine_reason",
            ]
        )

    trans = _nonneg_float(ts, "trans_tot")
    retrn = _nonneg_float(ts, "retrn_tot")
    pos_trans = trans.notna() & (trans > 0)
    if "mail_trans_tot" in ts.columns:
        mail_trans = _nonneg_float(ts, "mail_trans_tot")
        suspect = pos_trans & mail_trans.notna() & np.isclose(trans, mail_trans) & retrn.isna()
    else:
        suspect = pd.Series(False, index=ts.index, dtype="bool")

    agg = (
        ts[gcols]
        .assign(
            uocava_pos_trans_jurisdictions=pos_trans.astype(np.int64),
            uocava_eq_mail_missing_retrn_count=suspect.astype(np.int64),
        )
        .groupby(gcols, as_index=False)[
            ["uocava_pos_trans_jurisdictions", "uocava_eq_mail_missing_retrn_count"]
        ]
        .sum()
    )
    share = _safe_rate(
        agg["uocava_eq_mail_missing_retrn_count"], agg["uocava_pos_trans_jurisdictions"]
    ).fillna(0.0)
    flagged = (agg["uocava_pos_trans_jurisdictions"] > 0) & (share >= threshold)
    agg["uocava_eq_mail_missing_retrn_share"] = share
    agg["uocava_structural_quarantine_flag"] = flagged.astype("bool")
    agg["uocava_quarantine_reason"] = pd.Series(
        np.where(flagged, UOCAVA_QUARANTINE_REASON, None), index=agg.index, dtype="string"
    )
    return agg


def detect_uocava_cross_item_anomalies(ts: pd.DataFrame) -> pd.DataFrame:
    """Flag jurisdiction-years where UOCAVA sub-items exceed totals or counts exceed returns.

    Catches Harris County TX 2024 (rej_late_tot=585 > rej_tot=359) as well as single-reason,
    sub-item sum, count > returned, rejected > returned, and returned > transmitted conflicts.
    """
    id_cols = [c for c in _ID_COLS if c in ts.columns]
    out_cols = [*id_cols, "anomaly_type", "subitem_value", "total_value"]
    if ts.empty:
        return pd.DataFrame(columns=out_cols)

    trans = _nonneg_float(ts, "trans_tot")
    retrn = _nonneg_float(ts, "retrn_tot")
    count = _nonneg_float(ts, "count_tot")
    rej = _nonneg_float(ts, "rej_tot")

    frames: list[pd.DataFrame] = []

    def _emit(mask: pd.Series, anomaly_type: str, sub_vals: pd.Series, tot_vals: pd.Series) -> None:
        m = mask.fillna(False).astype("bool")
        if not m.any():
            return
        chunk = ts.loc[m, id_cols].copy()
        chunk["anomaly_type"] = anomaly_type
        chunk["subitem_value"] = sub_vals.loc[m].astype("float64").to_numpy()
        chunk["total_value"] = tot_vals.loc[m].astype("float64").to_numpy()
        frames.append(chunk)

    sub_df = pd.DataFrame(index=ts.index)
    for col, anom_name in _UOCAVA_REJ_SUBITEMS:
        s = _nonneg_float(ts, col)
        sub_df[col] = s
        _emit(s.notna() & rej.notna() & (s > rej + 1e-9), anom_name, s, rej)

    any_sub = sub_df.notna().any(axis=1)
    sub_sum = sub_df.fillna(0.0).sum(axis=1)
    _emit(
        any_sub & rej.notna() & (sub_sum > rej + 1e-9), "rej_subitems_sum_gt_rej_tot", sub_sum, rej
    )
    _emit(
        count.notna() & retrn.notna() & (count > retrn + 1e-9), "count_gt_retrn_tot", count, retrn
    )
    _emit(rej.notna() & retrn.notna() & (rej > retrn + 1e-9), "rej_gt_retrn_tot", rej, retrn)
    _emit(
        retrn.notna() & trans.notna() & (retrn > trans + 1e-9), "retrn_gt_trans_tot", retrn, trans
    )

    if not frames:
        return pd.DataFrame(columns=out_cols)
    out = pd.concat(frames, ignore_index=True)
    out["anomaly_type"] = out["anomaly_type"].astype("string")
    return out[out_cols]


def compute_uocava_metrics(
    ts: pd.DataFrame,
    *,
    sentinels: pd.DataFrame | None = None,
    years: Sequence[int] = (2020, 2022, 2024),
    min_coverage_share: float = MIN_COVERAGE_SHARE,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Compute state-year UOCAVA metrics and jurisdiction-level cross-item anomalies.

    Applies:
    1. State-year structural quarantine (>=50% trans_tot == mail_trans_tot > 0 with missing
       retrn_tot; catches AL 2024 with 0 false positives elsewhere), nulling derived UOCAVA
       rates and *_clean totals while retaining *_raw totals for auditability.
    2. Dedicated statewide UOCAVA unit coverage (Maine `UOCAVA-ME`) and strict verified-zero
       exemption (`trans_tot == 0`, or `retrn_tot == 0` for count/rejection rates) without
       failing open on missing (`NaN` / `-99`) denominators.
    3. Cross-item jurisdiction anomaly auditing (`anomalies_df` + anomaly count columns).
       Jurisdiction cross-item anomalies (e.g., Harris County TX `rej_late_tot > rej_tot`) are
       retained in raw EAVS state sums and rates to preserve published EAC totals while surfaced
       explicitly in `anomalies_df`.
    """
    sub = _filter_years(ts, years)
    if sub.empty:
        return pd.DataFrame(), detect_uocava_cross_item_anomalies(sub)

    gcols = _group_cols_for(sub)
    sent_cols = (
        "retrn_tot",
        "count_tot",
        "rej_tot",
        "rej_late_tot",
        "rej_sign_tot",
        "fpca_rej_tot",
    )
    sent_by_col = {c: _col_sentinel(sub, c, sentinels) for c in sent_cols}

    trans = _nonneg_float(sub, "trans_tot")
    retrn = _nonneg_float(sub, "retrn_tot")
    count = _nonneg_float(sub, "count_tot")
    rej = _nonneg_float(sub, "rej_tot")
    rej_late = _nonneg_float(sub, "rej_late_tot")
    rej_sign = _nonneg_float(sub, "rej_sign_tot")
    fpca_tot = _nonneg_float(sub, "fpca_tot")
    fpca_rej = _nonneg_float(sub, "fpca_rej_tot")
    regist_tot = _nonneg_float(sub, "regist_tot")

    quarantine_df = detect_uocava_structural_quarantine(sub)
    anomalies_df = detect_uocava_cross_item_anomalies(sub)
    uocava_exempt = _uocava_statewide_unit_exempt_mask(sub, gcols, trans, regist_tot)

    sum_frame = sub[gcols].copy()
    for col in _UOCAVA_RAW_SUM_COLS:
        s = _nonneg_float(sub, col)
        if col == "fwab_rej_tot":
            s = _mask_cycle(s, sub["Year"], min_year=2008, max_year=2022, exclude_years=(2018,))
        sum_frame[f"{col}_raw"] = s
    raw_sum_names = [f"{col}_raw" for col in _UOCAVA_RAW_SUM_COLS]
    state_df = sum_frame.groupby(gcols, as_index=False)[raw_sum_names].sum(min_count=1)
    state_df = state_df.merge(quarantine_df, on=gcols, how="left")

    specs = (
        _RateSpec(
            "uocava_return_rate",
            retrn,
            trans,
            verified_zero_denom=((trans == 0) | uocava_exempt) & ~(retrn > 0),
            numer_sentinel=sent_by_col["retrn_tot"],
        ),
        _RateSpec(
            "uocava_count_rate",
            count,
            retrn,
            verified_zero_denom=((trans == 0) | (retrn == 0) | uocava_exempt) & ~(count > 0),
            numer_sentinel=sent_by_col["count_tot"],
        ),
        _RateSpec(
            "uocava_rejection_rate",
            rej,
            retrn,
            verified_zero_denom=((trans == 0) | (retrn == 0) | uocava_exempt) & ~(rej > 0),
            numer_sentinel=sent_by_col["rej_tot"],
        ),
        _RateSpec(
            "uocava_late_rejection_share",
            rej_late,
            rej,
            verified_zero_denom=((trans == 0) | (retrn == 0) | (rej == 0) | uocava_exempt)
            & ~(rej_late > 0),
            numer_sentinel=sent_by_col["rej_late_tot"],
        ),
        _RateSpec(
            "uocava_signature_rejection_share",
            rej_sign,
            rej,
            verified_zero_denom=((trans == 0) | (retrn == 0) | (rej == 0) | uocava_exempt)
            & ~(rej_sign > 0),
            numer_sentinel=sent_by_col["rej_sign_tot"],
        ),
        _RateSpec(
            "fpca_rejection_rate",
            fpca_rej,
            fpca_tot,
            verified_zero_denom=((fpca_tot == 0) | uocava_exempt) & ~(fpca_rej > 0),
            numer_sentinel=sent_by_col["fpca_rej_tot"],
        ),
    )
    state_df = _merge_rate_specs(state_df, sub, gcols, specs, min_coverage_share)

    q_mask = state_df["uocava_structural_quarantine_flag"].fillna(False).astype("bool")
    for base_col in ("trans_tot", "retrn_tot", "count_tot", "rej_tot"):
        state_df[f"{base_col}_clean"] = state_df[f"{base_col}_raw"].mask(q_mask, np.nan)
    if q_mask.any():
        quarantined_labels = [
            f"{st} {int(yr)}"
            for st, yr in zip(
                state_df.loc[q_mask, "State_Abbr"], state_df.loc[q_mask, "Year"], strict=True
            )
        ]
        logger.warning(
            f"Quarantined {int(q_mask.sum())} UOCAVA state-year(s) "
            f"({', '.join(quarantined_labels)}): {UOCAVA_QUARANTINE_REASON}"
        )
        for spec in specs:
            state_df[spec.name] = state_df[spec.name].mask(q_mask, np.nan)

    if anomalies_df.empty:
        state_df["uocava_cross_item_anomaly_count"] = np.int64(0)
        state_df["uocava_cross_item_anomaly_jurisdictions"] = np.int64(0)
    else:
        anom_key_cols = [c for c in gcols if c in anomalies_df.columns]
        anom_counts = (
            anomalies_df.groupby(anom_key_cols, as_index=False)
            .size()
            .rename(columns={"size": "uocava_cross_item_anomaly_count"})
        )
        j_key = (
            "eavs_row_id"
            if "eavs_row_id" in anomalies_df.columns
            else next(
                (c for c in ("FIPSCode", "Jurisdiction_Name") if c in anomalies_df.columns), None
            )
        )
        if j_key is not None:
            anom_j = (
                anomalies_df.groupby(anom_key_cols, as_index=False)[j_key]
                .nunique()
                .rename(columns={j_key: "uocava_cross_item_anomaly_jurisdictions"})
            )
            anom_counts = anom_counts.merge(anom_j, on=anom_key_cols, how="left")
        else:
            anom_counts["uocava_cross_item_anomaly_jurisdictions"] = anom_counts[
                "uocava_cross_item_anomaly_count"
            ]
        state_df = state_df.merge(anom_counts, on=anom_key_cols, how="left")
        state_df["uocava_cross_item_anomaly_count"] = (
            state_df["uocava_cross_item_anomaly_count"].fillna(0).astype(np.int64)
        )
        state_df["uocava_cross_item_anomaly_jurisdictions"] = (
            state_df["uocava_cross_item_anomaly_jurisdictions"].fillna(0).astype(np.int64)
        )
    return state_df, anomalies_df


def compute_mail_curing_metrics(
    ts: pd.DataFrame,
    *,
    sentinels: pd.DataFrame | None = None,
    years: Sequence[int] = (2022, 2024),
    min_coverage_share: float = MIN_COVERAGE_SHARE,
) -> pd.DataFrame:
    """Compute cycle-guarded state-year mail ballot curing metrics (2022/2024).

    Cycle rules (-66 guards):
    - mail_cure_tot & mail_cure_rej: active 2024+ (-66 in 2020–2022).
    - mail_cure_count: active 2022+ (-66 in 2020).
    """
    sub = _filter_years(ts, years)
    if sub.empty:
        return pd.DataFrame()

    gcols = _group_cols_for(sub)
    sent_tot = _col_sentinel(sub, "mail_cure_tot", sentinels, min_year=2024)
    sent_count = _col_sentinel(sub, "mail_cure_count", sentinels, min_year=2022)
    sent_rej = _col_sentinel(sub, "mail_cure_rej", sentinels, min_year=2024)
    eff_sent_count = _propagate_parent_not_applicable(sent_count, sent_tot)
    eff_sent_rej = _propagate_parent_not_applicable(sent_rej, sent_tot)

    cure_tot = _mask_cycle(_nonneg_float(sub, "mail_cure_tot"), sub["Year"], min_year=2024)
    cure_count = _mask_cycle(_nonneg_float(sub, "mail_cure_count"), sub["Year"], min_year=2022)
    cure_rej = _mask_cycle(_nonneg_float(sub, "mail_cure_rej"), sub["Year"], min_year=2024)
    mail_ret = _nonneg_float(sub, "mail_ret")
    fb_w = _fallback_weight(sub, gcols, ("mail_ret", "regist_tot", "turnout_tot"))

    state_df = (
        sub[gcols]
        .assign(mail_cure_tot=cure_tot, mail_cure_count=cure_count, mail_cure_rej=cure_rej)
        .groupby(gcols, as_index=False)[["mail_cure_tot", "mail_cure_count", "mail_cure_rej"]]
        .sum(min_count=1)
    )
    specs = (
        _RateSpec(
            "mail_cure_success_rate",
            cure_count,
            cure_tot,
            verified_zero_denom=(cure_tot == 0) & ~(cure_count > 0),
            numer_sentinel=eff_sent_count,
            fallback_sentinel_weight=fb_w,
        ),
        _RateSpec(
            "mail_cure_rejection_rate",
            cure_rej,
            cure_tot,
            verified_zero_denom=(cure_tot == 0) & ~(cure_rej > 0),
            numer_sentinel=eff_sent_rej,
            fallback_sentinel_weight=fb_w,
        ),
        _RateSpec(
            "cured_share_of_returned_mail",
            cure_count,
            mail_ret,
            zero_denom_kind="mail",
            numer_sentinel=eff_sent_count,
            fallback_sentinel_weight=fb_w,
        ),
    )
    state_df = _merge_rate_specs(state_df, sub, gcols, specs, min_coverage_share)

    primary_sent = sent_tot.where(pd.to_numeric(sub["Year"], errors="coerce") >= 2024, sent_count)
    cure_sent_df = _weighted_sentinel_shares(sub, gcols, primary_sent, fb_w).rename(
        columns={
            "_fb_99": "mail_cure_not_available_share",
            "_fb_88": "mail_cure_not_applicable_share",
        }
    )
    return state_df.merge(cure_sent_df, on=gcols, how="left")


def compute_dropbox_metrics(
    ts: pd.DataFrame,
    *,
    sentinels: pd.DataFrame | None = None,
    years: Sequence[int] = (2022, 2024),
    min_coverage_share: float = MIN_COVERAGE_SHARE,
) -> pd.DataFrame:
    """Compute cycle-guarded state-year ballot drop box metrics (active 2022+; -66 in 2020)."""
    sub = _filter_years(ts, years)
    if sub.empty:
        return pd.DataFrame()

    gcols = _group_cols_for(sub)
    sent_db_ret = _col_sentinel(sub, "mail_ret_dropbox_tot", sentinels, min_year=2022)
    sent_db_tot = _col_sentinel(sub, "dropbox_tot", sentinels, min_year=2022)

    dropbox_tot = _mask_cycle(_nonneg_float(sub, "dropbox_tot"), sub["Year"], min_year=2022)
    dropbox_ed = _mask_cycle(_nonneg_float(sub, "dropbox_ed_tot"), sub["Year"], min_year=2022)
    dropbox_ev = _mask_cycle(_nonneg_float(sub, "dropbox_ev_tot"), sub["Year"], min_year=2022)
    mail_ret_db = _mask_cycle(
        _nonneg_float(sub, "mail_ret_dropbox_tot"), sub["Year"], min_year=2022
    )
    mail_ret = _nonneg_float(sub, "mail_ret")
    regist_tot = _nonneg_float(sub, "regist_tot")
    fb_w = _fallback_weight(sub, gcols, ("mail_ret", "regist_tot", "turnout_tot"))

    state_df = (
        sub[gcols]
        .assign(
            dropbox_tot=dropbox_tot,
            dropbox_ed_tot=dropbox_ed,
            dropbox_ev_tot=dropbox_ev,
            mail_ret_dropbox_tot=mail_ret_db,
        )
        .groupby(gcols, as_index=False)[
            ["dropbox_tot", "dropbox_ed_tot", "dropbox_ev_tot", "mail_ret_dropbox_tot"]
        ]
        .sum(min_count=1)
    )
    specs = (
        _RateSpec(
            "dropbox_mail_return_share",
            mail_ret_db,
            mail_ret,
            coverage_weight=mail_ret,
            zero_denom_kind="mail",
            numer_sentinel=sent_db_ret,
            fallback_sentinel_weight=fb_w,
        ),
        _RateSpec(
            "dropboxes_per_100k_registered",
            dropbox_tot,
            regist_tot,
            numer_sentinel=sent_db_tot,
            fallback_sentinel_weight=_fallback_weight(sub, gcols, ("regist_tot", "turnout_tot")),
            scale=100_000.0,
        ),
    )
    return _merge_rate_specs(state_df, sub, gcols, specs, min_coverage_share)
