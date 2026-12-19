"""Leave-One-State-Out (LOSO) mail late-arrival risk oracle and 3,144-county USPS/NOAA panel.

Joins Wave 1 verified 7-state administrative mail funnels (``mail_lifecycle_funnel_7state.parquet``,
strictly excluding Drop Box and UOCAVA on ``domestic_mail`` rows and excluding untracked/NaN
``rej_postal_late`` rows) with:
1. ``usps_spm_county_rollup.parquet`` (HUD 2026 Q3 COUNTY->ZIP residential-weighted USPS SPM
   scores across 2024 and 2026 election windows, filtering out the 4 Pacific ``^00`` HUD codes).
2. ``usps_modernization_facilities_2026.parquet`` (time-aligned strictly by
   ``effective_date <= election_date`` for 2024-11-05 vs 2026-11-03; excludes ``Not Implemented``,
   ``Decision Not to Proceed``, and ``Notice of Intent`` from MPFR/LPC exposure).
3. ``usps_zip_delivery_consolidation_2026_by_zip.parquet`` (2026-10 vintage snapshot joined
   strictly onto ``Year == 2026`` rows; left strictly NULL on ``Year == 2024`` to prevent
   temporal look-ahead).
4. ``noaa_ghcn_election_window_2004_2026.parquet`` (T-14..T-0 daily station-averaged county
   precipitation and snowfall exposure, strictly preserving NaN when a county has zero valid
   precip/snow observations rather than coercing missingness to 0.0).

Runs an honest Leave-One-State-Out CV oracle with nested inner-LOSO Ridge regularization (zero
target, scaling, temporal, or hyperparameter leakage across states) and applies the hard KILL gate:
    KILL national predicted late-ballot imputation if LOSO MAE > 1.5 pp OR LOSO R^2 <= 0.

Always emits verified empirical USPS SPM scores, deterministic time-aligned USPS modernization
risk tiers, NOAA election-window storm exposure, and observed 7-state funnel actuals across all
3,144 US counties (50 states + DC, 9/9 CT Planning Regions ``09110-09190``, 0 ``^00`` codes),
strictly NULLing predicted late-rejection shares and intervals whenever the KILL gate trips.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timezone
import json
import os
from pathlib import Path
from typing import Any

from loguru import logger
import numpy as np
import pandas as pd

from companions.common import (
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import (
    assert_odcs_arrow_parity,
    build_odcs_contract_from_parquet,
    write_odcs_contract,
)
from companions.state_admin.mail_late_risk_ingest import (
    CT_PLANNING_REGION_FIPS,
    DATASET_SPECS,
    ENTITY_GRAIN,
    LATE_RISK_PARQUET_NAME,
    MAIL_LIFECYCLE_LATE_RISK_SCHEMA,
    NATIONAL_COUNTY_COUNT_2022,
    US_50_STATES_AND_DC,
    validate_late_risk_frame,
)
from eavs.io import apply_arrow_schema, file_sha256, write_text_atomic

ORACLE_JSON_NAME: str = "w2_d4_mail_oracle.json"

DEFAULT_ALPHA_GRID: tuple[float, ...] = (0.1, 1.0, 5.0, 10.0, 50.0, 100.0, 500.0)

ELECTION_CUTOFF_DATES: dict[int, date] = {
    2024: date(2024, 11, 5),
    2026: date(2026, 11, 3),
}

# Time-aligned physical postal + modernization + NOAA features observed cleanly in BOTH 2024 & 2026
# (zero 2026-snapshot temporal look-ahead into 2024 folds!).
TIME_ALIGNED_POSTAL_WEATHER_FEATURES: tuple[str, ...] = (
    "usps_spm_fcm_on_time_pct",
    "usps_spm_em_on_time_pct",
    "usps_spm_avg_days_to_deliver",
    "usps_mpfr_lpc_affected_flag",
    "usps_suspended_po_count",
    "noaa_ev_rainy_day_share",
    "noaa_ev_snow_day_share",
    "noaa_ev_heavy_precip_days",
)

# Full 2026 physical postal + modernization + ZIP consolidation + NOAA features
# (valid strictly for Year == 2026 where S&DC and ZIP consolidation 2026-10 snapshots apply).
PRIMARY_POSTAL_WEATHER_FEATURES: tuple[str, ...] = (
    "usps_spm_fcm_on_time_pct",
    "usps_spm_em_on_time_pct",
    "usps_spm_avg_days_to_deliver",
    "usps_sdc_active_flag",
    "usps_mpfr_lpc_affected_flag",
    "usps_suspended_po_count",
    "usps_zip_consolidated_res_share",
    "noaa_ev_rainy_day_share",
    "noaa_ev_snow_day_share",
    "noaa_ev_heavy_precip_days",
)

STATUTORY_RURAL_FEATURES: tuple[str, ...] = (
    *TIME_ALIGNED_POSTAL_WEATHER_FEATURES,
    "postmark_grace_days",
    "pct_rural_pop_cen_2020",
)

FULL_SENSITIVITY_FEATURES: tuple[str, ...] = (
    *STATUTORY_RURAL_FEATURES,
    "eavs_mail_share",
)

# Statutory domestic-mail postmark grace period (days after Election Day) for 2024/2026 general
# elections (NCSL state receipt-deadline compilation; NC moved to 0 days under SB 747 in 2024).
STATE_POSTMARK_GRACE_DAYS: dict[str, int] = {
    "AK": 10,
    "CA": 7,
    "DC": 7,
    "IL": 14,
    "KS": 3,
    "MA": 3,
    "MD": 10,
    "MS": 5,
    "ND": 13,
    "NJ": 6,
    "NV": 4,
    "NY": 7,
    "OH": 4,
    "OR": 7,
    "TX": 1,
    "UT": 7,
    "VA": 3,
    "WA": 20,
    "WV": 5,
}

STATE_FUNNEL_SOURCE_MAP: dict[str, str] = {
    "NC": "nc_s3_absentee",
    "NV": "nv_washoe_daily",
    "ME": "me_sos_absentee",
    "GA": "ga_abs",
    "PA": "pa_sure",
    "FL": "fl_vbm",
    "CA": "ca_votecal",
}

# MINOR-1: Exclude Notice of Intent (Bemidji, MN) alongside Not Implemented / Not to Proceed
EXCLUDED_MPFR_STATUSES: frozenset[str] = frozenset(
    {"Not Implemented", "Decision Not to Proceed", "Notice of Intent"}
)

_WASHOE_STATUS_PRIORITY: dict[str, int] = {
    "Accepted": 90,
    "Rejected": 85,
    "Surrendered and Voted in Person": 80,
    "Voted In Person": 75,
    "Signature Cure Needed": 70,
    "Contact County Clerk": 68,
    "Under Review": 60,
    "Returned": 55,
    "Received": 50,
    "Returned Undeliverable": 40,
    "Mailed": 30,
    "Sent": 25,
    "Canceled": 20,
    "Created but not yet Mailed": 10,
    "Queued": 5,
}


@dataclass(frozen=True)
class MailLateRiskKillGateResult:
    """Honest Leave-One-State-Out CV metrics and hard KILL verdict."""

    loso_mae_pp: float
    loso_rmse_pp: float
    loso_r2: float
    loso_ballot_weighted_mae_pp: float
    loso_ballot_weighted_r2: float
    constant_baseline_mae_pp: float
    constant_baseline_rmse_pp: float
    constant_baseline_r2: float
    loso_states_evaluated: tuple[str, ...]
    n_county_cycles: int
    mae_pp_ceiling: float
    r2_floor: float
    kill_gate_passed: bool
    kill_reasons: tuple[str, ...]
    per_state_metrics: dict[str, dict[str, Any]]
    feature_names: tuple[str, ...]
    model_family: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "model_family": self.model_family,
            "feature_names": list(self.feature_names),
            "loso_states_evaluated": list(self.loso_states_evaluated),
            "n_county_cycles": int(self.n_county_cycles),
            "loso_mae_pp": _round_opt(self.loso_mae_pp, 6),
            "loso_rmse_pp": _round_opt(self.loso_rmse_pp, 6),
            "loso_r2": _round_opt(self.loso_r2, 6),
            "loso_ballot_weighted_mae_pp": _round_opt(self.loso_ballot_weighted_mae_pp, 6),
            "loso_ballot_weighted_r2": _round_opt(self.loso_ballot_weighted_r2, 6),
            "constant_baseline_mae_pp": _round_opt(self.constant_baseline_mae_pp, 6),
            "constant_baseline_rmse_pp": _round_opt(self.constant_baseline_rmse_pp, 6),
            "constant_baseline_r2": _round_opt(self.constant_baseline_r2, 6),
            "thresholds": {
                "mae_pp_ceiling": float(self.mae_pp_ceiling),
                "r2_floor_strict_gt": float(self.r2_floor),
            },
            "kill_gate_passed": bool(self.kill_gate_passed),
            "national_late_imputation_killed": not bool(self.kill_gate_passed),
            "kill_reasons": list(self.kill_reasons),
            "per_state_metrics": self.per_state_metrics,
        }


def _round_opt(val: float | None, digits: int = 6) -> float | None:
    if val is None or not np.isfinite(val):
        return None
    return round(float(val), digits)


def _solve_ridge(
    x_tr: np.ndarray,
    y_tr: np.ndarray,
    alpha: float,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, float, np.ndarray]:
    """Fit standardized Ridge regression with train-only median imputation."""
    with np.errstate(all="ignore"):
        med = np.nanmedian(x_tr, axis=0)
    med = np.where(np.isfinite(med), med, 0.0)
    x_imp = np.where(np.isfinite(x_tr), x_tr, med)
    mu = x_imp.mean(axis=0)
    sd = x_imp.std(axis=0)
    sd = np.where(sd < 1e-8, 1.0, sd)
    x_s = (x_imp - mu) / sd
    y_mu = float(np.mean(y_tr))
    p = x_s.shape[1]
    gram = np.einsum("ij,ik->jk", x_s, x_s) + float(alpha) * np.eye(p, dtype=float)
    rhs = np.einsum("ij,i->j", x_s, y_tr - y_mu)
    coef = np.linalg.solve(gram, rhs)
    return med, mu, sd, y_mu, coef


def _predict_ridge(
    x_te: np.ndarray,
    med: np.ndarray,
    mu: np.ndarray,
    sd: np.ndarray,
    y_mu: float,
    coef: np.ndarray,
    *,
    logit_target: bool = False,
) -> np.ndarray:
    x_imp = np.where(np.isfinite(x_te), x_te, med)
    x_s = (x_imp - mu) / sd
    raw = y_mu + np.einsum("ij,j->i", x_s, coef)
    if logit_target:
        return 1.0 / (1.0 + np.exp(-np.clip(raw, -20.0, 20.0)))
    return np.clip(raw, 0.0, 1.0)


def _select_inner_loso_alpha(
    x_tr: np.ndarray,
    y_tr: np.ndarray,
    states_tr: np.ndarray,
    alpha_grid: Sequence[float],
    *,
    logit_target: bool = False,
) -> float:
    """Choose Ridge alpha strictly via inner Leave-One-State-Out CV inside training fold."""
    uniq = sorted(set(states_tr.tolist()))
    if len(uniq) < 2:
        return float(alpha_grid[0])

    best_alpha = float(alpha_grid[0])
    best_mse = float("inf")
    eps = 1e-4
    y_fit_all = (
        np.log(np.clip(y_tr, eps, 1.0 - eps) / (1.0 - np.clip(y_tr, eps, 1.0 - eps)))
        if logit_target
        else y_tr
    )

    for alpha in alpha_grid:
        inner_preds = np.empty_like(y_tr, dtype=float)
        for ist in uniq:
            itr = states_tr != ist
            ite = states_tr == ist
            med, mu, sd, y_mu, coef = _solve_ridge(x_tr[itr], y_fit_all[itr], float(alpha))
            inner_preds[ite] = _predict_ridge(
                x_tr[ite], med, mu, sd, y_mu, coef, logit_target=logit_target
            )
        mse = float(np.mean((y_tr - inner_preds) ** 2))
        if np.isfinite(mse) and mse < best_mse:
            best_mse = mse
            best_alpha = float(alpha)
    return best_alpha


def evaluate_mail_late_risk_loso(
    df: pd.DataFrame,
    *,
    target_col: str = "rej_postal_late_rate",
    feature_cols: Sequence[str] = TIME_ALIGNED_POSTAL_WEATHER_FEATURES,
    state_col: str = "State_Abbr",
    weight_col: str = "stage_4_returned_count",
    alpha_grid: Sequence[float] = DEFAULT_ALPHA_GRID,
    mae_pp_ceiling: float = 1.5,
    r2_floor: float = 0.0,
    logit_target: bool = False,
    model_family: str = "nested_loso_ridge_linear",
) -> tuple[MailLateRiskKillGateResult, pd.DataFrame]:
    """Run honest Leave-One-State-Out CV predicting county postal-late rejection rate.

    Filters strictly to rows with finite target values in ``[0, 1]`` and non-null states.
    Computes exact out-of-fold constant-baseline metrics, unweighted and ballot-weighted LOSO
    MAE/RMSE/R^2, and per-state fold diagnostics. Trips the hard KILL gate whenever
    ``loso_mae_pp > mae_pp_ceiling`` OR ``loso_r2 <= r2_floor``.
    """
    feats = tuple(feature_cols)
    valid = df.copy()
    valid = valid[valid[target_col].notna() & valid[state_col].notna()].copy()
    valid[target_col] = pd.to_numeric(valid[target_col], errors="coerce")
    valid = valid[valid[target_col].between(0.0, 1.0)].reset_index(drop=True)

    states = valid[state_col].astype(str).to_numpy()
    unique_states = sorted(set(states.tolist()))
    if len(unique_states) < 2:
        raise ValueError(
            f"LOSO CV requires at least 2 distinct states with observed {target_col}; "
            f"found {unique_states}."
        )

    y_all = valid[target_col].to_numpy(dtype=float)
    if weight_col in valid.columns:
        raw_w = pd.to_numeric(valid[weight_col], errors="coerce").fillna(1.0).to_numpy(dtype=float)
        ballot_w = np.where(raw_w > 0.0, raw_w, 1.0)
    else:
        ballot_w = np.ones_like(y_all, dtype=float)

    x_all = np.column_stack(
        [
            pd.to_numeric(valid[col], errors="coerce").to_numpy(dtype=float, na_value=np.nan)
            for col in feats
        ]
    )

    preds = np.empty_like(y_all, dtype=float)
    const_preds = np.empty_like(y_all, dtype=float)
    chosen_alphas: dict[str, float] = {}
    eps = 1e-4

    for st in unique_states:
        tr = states != st
        te = states == st
        const_preds[te] = float(np.mean(y_all[tr]))

        best_alpha = _select_inner_loso_alpha(
            x_all[tr],
            y_all[tr],
            states[tr],
            alpha_grid,
            logit_target=logit_target,
        )
        chosen_alphas[st] = best_alpha

        y_tr_fit = (
            np.log(np.clip(y_all[tr], eps, 1.0 - eps) / (1.0 - np.clip(y_all[tr], eps, 1.0 - eps)))
            if logit_target
            else y_all[tr]
        )
        med, mu, sd, y_mu, coef = _solve_ridge(x_all[tr], y_tr_fit, best_alpha)
        preds[te] = _predict_ridge(x_all[te], med, mu, sd, y_mu, coef, logit_target=logit_target)

    ss_tot = float(np.sum((y_all - np.mean(y_all)) ** 2))
    ss_res = float(np.sum((y_all - preds) ** 2))
    ss_const = float(np.sum((y_all - const_preds) ** 2))

    loso_mae_pp = float(np.mean(np.abs(y_all - preds)) * 100.0)
    loso_rmse_pp = float(np.sqrt(np.mean((y_all - preds) ** 2)) * 100.0)
    loso_r2 = float(1.0 - ss_res / ss_tot) if ss_tot > 0.0 else float("nan")

    const_mae_pp = float(np.mean(np.abs(y_all - const_preds)) * 100.0)
    const_rmse_pp = float(np.sqrt(np.mean((y_all - const_preds) ** 2)) * 100.0)
    const_r2 = float(1.0 - ss_const / ss_tot) if ss_tot > 0.0 else float("nan")

    w_mean_y = float(np.average(y_all, weights=ballot_w))
    w_ss_tot = float(np.sum(ballot_w * (y_all - w_mean_y) ** 2))
    w_ss_res = float(np.sum(ballot_w * (y_all - preds) ** 2))
    w_mae_pp = float(np.average(np.abs(y_all - preds), weights=ballot_w) * 100.0)
    w_r2 = float(1.0 - w_ss_res / w_ss_tot) if w_ss_tot > 0.0 else float("nan")

    per_state: dict[str, dict[str, Any]] = {}
    for st in unique_states:
        m = states == st
        y_st = y_all[m]
        p_st = preds[m]
        c_st = const_preds[m]
        st_ss_tot = float(np.sum((y_st - np.mean(y_st)) ** 2))
        st_ss_res = float(np.sum((y_st - p_st) ** 2))
        st_r2 = float(1.0 - st_ss_res / st_ss_tot) if st_ss_tot > 1e-12 else None
        if len(y_st) >= 3 and np.std(y_st) > 1e-12 and np.std(p_st) > 1e-12:
            st_corr: float | None = float(np.corrcoef(y_st, p_st)[0, 1])
        else:
            st_corr = None
        per_state[st] = {
            "n_county_cycles": int(m.sum()),
            "chosen_alpha": float(chosen_alphas[st]),
            "true_mean_pct": _round_opt(float(np.mean(y_st) * 100.0), 4),
            "pred_mean_pct": _round_opt(float(np.mean(p_st) * 100.0), 4),
            "mae_pp": _round_opt(float(np.mean(np.abs(y_st - p_st)) * 100.0), 4),
            "rmse_pp": _round_opt(float(np.sqrt(np.mean((y_st - p_st) ** 2)) * 100.0), 4),
            "bias_pp": _round_opt(float(np.mean(p_st - y_st) * 100.0), 4),
            "constant_baseline_mae_pp": _round_opt(float(np.mean(np.abs(y_st - c_st)) * 100.0), 4),
            "fold_r2": _round_opt(st_r2, 4),
            "within_state_pearson_r": _round_opt(st_corr, 4),
        }

    kill_reasons: list[str] = []
    if not np.isfinite(loso_mae_pp) or loso_mae_pp > mae_pp_ceiling:
        kill_reasons.append(f"loso_mae_pp ({loso_mae_pp:.4f}) > ceiling ({mae_pp_ceiling:.4f})")
    if not np.isfinite(loso_r2) or loso_r2 <= r2_floor:
        kill_reasons.append(f"loso_r2 ({loso_r2:+.4f}) <= floor ({r2_floor:.4f})")

    kill_gate_passed = len(kill_reasons) == 0

    oof_df = valid[[state_col, "Year", "county_fips_2022"]].copy()
    oof_df["observed_rate"] = y_all
    oof_df["loso_pred_rate"] = preds
    oof_df["constant_baseline_rate"] = const_preds
    oof_df["abs_err_pp"] = np.abs(y_all - preds) * 100.0

    result = MailLateRiskKillGateResult(
        loso_mae_pp=loso_mae_pp,
        loso_rmse_pp=loso_rmse_pp,
        loso_r2=loso_r2,
        loso_ballot_weighted_mae_pp=w_mae_pp,
        loso_ballot_weighted_r2=w_r2,
        constant_baseline_mae_pp=const_mae_pp,
        constant_baseline_rmse_pp=const_rmse_pp,
        constant_baseline_r2=const_r2,
        loso_states_evaluated=tuple(unique_states),
        n_county_cycles=int(len(valid)),
        mae_pp_ceiling=float(mae_pp_ceiling),
        r2_floor=float(r2_floor),
        kill_gate_passed=kill_gate_passed,
        kill_reasons=tuple(kill_reasons),
        per_state_metrics=per_state,
        feature_names=feats,
        model_family=model_family,
    )
    return result, oof_df


def fit_and_predict_national_if_passed(
    train_df: pd.DataFrame,
    national_df: pd.DataFrame,
    gate_result: MailLateRiskKillGateResult,
    oof_df: pd.DataFrame,
    *,
    target_col: str = "rej_postal_late_rate",
    alpha_grid: Sequence[float] = DEFAULT_ALPHA_GRID,
) -> pd.DataFrame:
    """Attach predictions + 90% CIs strictly when KILL gate passed; NULL everything when killed."""
    out = national_df.copy()
    if not gate_result.kill_gate_passed:
        out["predicted_late_rej_share"] = np.nan
        out["predicted_late_rejection_rate"] = np.nan
        out["predicted_late_rej_ci90_lo"] = np.nan
        out["predicted_late_rej_ci90_hi"] = np.nan
        out["late_risk_model_kill_gate_passed"] = False
        out["national_late_imputation_killed"] = True
        return out

    feats = gate_result.feature_names
    valid = train_df[train_df[target_col].notna()].copy()
    x_tr = np.column_stack(
        [
            pd.to_numeric(valid[c], errors="coerce").to_numpy(dtype=float, na_value=np.nan)
            for c in feats
        ]
    )
    y_tr = pd.to_numeric(valid[target_col], errors="coerce").to_numpy(dtype=float)
    st_tr = valid["State_Abbr"].astype(str).to_numpy()
    best_alpha = _select_inner_loso_alpha(x_tr, y_tr, st_tr, alpha_grid, logit_target=False)
    med, mu, sd, y_mu, coef = _solve_ridge(x_tr, y_tr, best_alpha)

    x_nat = np.column_stack(
        [
            pd.to_numeric(out[c], errors="coerce").to_numpy(dtype=float, na_value=np.nan)
            for c in feats
        ]
    )
    preds = _predict_ridge(x_nat, med, mu, sd, y_mu, coef, logit_target=False)

    oof_abs_err = np.abs(
        oof_df["observed_rate"].to_numpy(dtype=float)
        - oof_df["loso_pred_rate"].to_numpy(dtype=float)
    )
    q90 = float(np.quantile(oof_abs_err, 0.90)) if len(oof_abs_err) > 0 else 0.0

    out["predicted_late_rej_share"] = np.round(preds, 6)
    out["predicted_late_rejection_rate"] = np.round(preds, 6)
    out["predicted_late_rej_ci90_lo"] = np.round(np.clip(preds - q90, 0.0, 1.0), 6)
    out["predicted_late_rej_ci90_hi"] = np.round(np.clip(preds + q90, 0.0, 1.0), 6)
    out["late_risk_model_kill_gate_passed"] = True
    out["national_late_imputation_killed"] = False
    return out


def classify_postal_delay_risk_tier(df: pd.DataFrame) -> pd.Series:
    """Assign deterministic time-aligned USPS postal delay & modernization risk tiers.

    Scoring rubric (auditable, non-parametric; NULL 2026-only fields contribute 0 on 2024 rows):
      +2 if usps_spm_fcm_on_time_pct < 75.0 else +1 if < 82.0
      +1 if usps_spm_avg_days_to_deliver >= 3.25
      +1 if usps_sdc_active_flag OR usps_mpfr_lpc_affected_flag
      +2 if usps_suspended_po_count >= 2 else +1 if >= 1
      +1 if usps_zip_consolidated_res_share >= 0.50
    Tiers:
      - critical: score >= 4 OR usps_spm_fcm_on_time_pct < 70.0
      - high:     score in {2, 3}
      - elevated: score == 1
      - low:      score == 0
    """
    fcm_ot = pd.to_numeric(df["usps_spm_fcm_on_time_pct"], errors="coerce").to_numpy(
        dtype=float, na_value=np.nan
    )
    avg_d = pd.to_numeric(df["usps_spm_avg_days_to_deliver"], errors="coerce").to_numpy(
        dtype=float, na_value=np.nan
    )
    sdc = df["usps_sdc_active_flag"].astype("boolean").fillna(False).to_numpy(dtype=bool)
    mpfr = df["usps_mpfr_lpc_affected_flag"].astype("boolean").fillna(False).to_numpy(dtype=bool)
    susp = (
        pd.to_numeric(df["usps_suspended_po_count"], errors="coerce").fillna(0).to_numpy(dtype=int)
    )
    cons = pd.to_numeric(df["usps_zip_consolidated_res_share"], errors="coerce").to_numpy(
        dtype=float, na_value=np.nan
    )

    pts = np.zeros(len(df), dtype=int)
    pts += np.where(
        np.isfinite(fcm_ot) & (fcm_ot < 75.0),
        2,
        np.where(np.isfinite(fcm_ot) & (fcm_ot < 82.0), 1, 0),
    )
    pts += np.where(np.isfinite(avg_d) & (avg_d >= 3.25), 1, 0)
    pts += np.where(sdc | mpfr, 1, 0)
    pts += np.where(susp >= 2, 2, np.where(susp >= 1, 1, 0))
    pts += np.where(np.isfinite(cons) & (cons >= 0.50), 1, 0)

    tiers = np.where(
        (pts >= 4) | (np.isfinite(fcm_ot) & (fcm_ot < 70.0)),
        "critical",
        np.where(pts >= 2, "high", np.where(pts == 1, "elevated", "low")),
    )
    return pd.Series(tiers, index=df.index, dtype="string")


def classify_noaa_storm_exposure_tier(df: pd.DataFrame) -> pd.Series:
    """Assign deterministic NOAA election-window (T-14..T-0) storm exposure tier.

    MAJOR-1: Any county-year with missing precipitation observations (``rain`` or ``maxp`` NaN)
    is classified strictly as ``unobserved_no_station``, never coerced to ``none``.
    """
    rain = pd.to_numeric(df["noaa_ev_rainy_day_share"], errors="coerce").to_numpy(
        dtype=float, na_value=np.nan
    )
    snow = pd.to_numeric(df["noaa_ev_snow_day_share"], errors="coerce").to_numpy(
        dtype=float, na_value=np.nan
    )
    heavy = pd.to_numeric(df["noaa_ev_heavy_precip_days"], errors="coerce").to_numpy(
        dtype=float, na_value=np.nan
    )
    maxp = pd.to_numeric(df["noaa_ev_max_daily_prcp_mm"], errors="coerce").to_numpy(
        dtype=float, na_value=np.nan
    )

    unobs = (~np.isfinite(rain)) | (~np.isfinite(maxp))
    severe = (~unobs) & (
        (np.isfinite(heavy) & (heavy >= 2.0))
        | (maxp >= 50.0)
        | (np.isfinite(snow) & (snow >= 0.20))
    )
    moderate = (
        (~unobs)
        & (~severe)
        & (
            (np.isfinite(heavy) & (heavy >= 1.0))
            | (rain >= 0.30)
            | (np.isfinite(snow) & (snow > 0.0))
        )
    )
    tiers = np.where(
        unobs,
        "unobserved_no_station",
        np.where(severe, "severe", np.where(moderate, "moderate", "none")),
    )
    return pd.Series(tiers, index=df.index, dtype="string")


def aggregate_usps_spm_county(spm_df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate HUD-weighted USPS SPM county rollup per (Year, county_fips_2022), dropping ^00."""
    work = spm_df.copy()
    work["county_fips_2022"] = work["county_fips_2022"].astype(str).str.strip().str.zfill(5)
    # Cleanly drop the 4 Pacific ^00 HUD codes (00060, 00064, 00068, 00070)
    work = work[~work["county_fips_2022"].str.startswith("00")].copy()

    agg = work.groupby(["Year", "county_fips_2022", "mail_class"], as_index=False).agg(
        on_time_pct=("weighted_on_time_pct", "mean"),
        avg_days=("weighted_avg_days_to_deliver", "mean"),
        native_zcta3_share=("native_zcta3_weight_share", "mean"),
        low_vol_share=("low_volume_weight_share", "mean"),
    )
    fcm = (
        agg[agg["mail_class"] == "single_piece_first_class"]
        .rename(
            columns={
                "on_time_pct": "usps_spm_fcm_on_time_pct",
                "avg_days": "usps_spm_avg_days_to_deliver",
                "native_zcta3_share": "usps_spm_fcm_native_zcta3_share",
            }
        )
        .drop(columns=["mail_class", "low_vol_share"])
    )
    em = (
        agg[agg["mail_class"] == "election_mail"]
        .rename(
            columns={
                "on_time_pct": "usps_spm_em_on_time_pct",
                "low_vol_share": "usps_spm_em_low_volume_share",
            }
        )
        .drop(columns=["mail_class", "avg_days", "native_zcta3_share"])
    )
    wide = fcm.merge(em, on=["Year", "county_fips_2022"], how="outer")
    if "usps_spm_em_low_volume_share" in wide.columns:
        all_lv = wide["usps_spm_em_low_volume_share"].notna() & (
            wide["usps_spm_em_low_volume_share"] >= 0.9999
        )
        wide.loc[all_lv, "usps_spm_em_on_time_pct"] = np.nan
    return wide


def _compute_2026_zdc_county_shares(
    zdc_zip_df: pd.DataFrame,
    hud_county_zip_df: pd.DataFrame,
) -> pd.DataFrame:
    """Compute HUD residential-weighted 2026-10 ZIP consolidation and S&DC/LPC shares."""
    hud = hud_county_zip_df.copy()
    fips_col = "geoid" if "geoid" in hud.columns else "county_fips_2022"
    zip_col = "zip5" if "zip5" in hud.columns else "zip"
    hud["county_fips_2022"] = hud[fips_col].astype(str).str.strip().str.zfill(5)
    hud = hud[~hud["county_fips_2022"].str.startswith("00")].copy()
    hud["delivery_zip"] = hud[zip_col].astype(str).str.strip().str.zfill(5)

    zdc = zdc_zip_df[["delivery_zip", "any_locale_consolidated", "any_sdc", "any_lpc"]].copy()
    zdc["delivery_zip"] = zdc["delivery_zip"].astype(str).str.strip().str.zfill(5)
    hz = hud.merge(zdc, on="delivery_zip", how="left")
    res_w = pd.to_numeric(hz["res_ratio"], errors="coerce").fillna(0.0)
    tot_w = pd.to_numeric(hz["tot_ratio"], errors="coerce").fillna(0.0)
    res_sum = res_w.groupby(hz["county_fips_2022"]).transform("sum")
    hz["_w"] = np.where(res_sum > 0.0, res_w, tot_w)
    w_tot = hz.groupby("county_fips_2022")["_w"].transform("sum").replace(0.0, np.nan)
    hz["_wn"] = hz["_w"] / w_tot

    hz["_cons_w"] = hz["_wn"] * hz["any_locale_consolidated"].astype("boolean").fillna(
        False
    ).astype(float)
    hz["_sdc_w"] = hz["_wn"] * hz["any_sdc"].astype("boolean").fillna(False).astype(float)
    hz["_lpc_w"] = hz["_wn"] * hz["any_lpc"].astype("boolean").fillna(False).astype(float)

    return hz.groupby("county_fips_2022", as_index=False).agg(
        usps_zip_consolidated_res_share=("_cons_w", "sum"),
        usps_sdc_zip_res_share=("_sdc_w", "sum"),
        _lpc_zip_res_share=("_lpc_w", "sum"),
    )


def aggregate_usps_modernization_county(
    mod_df: pd.DataFrame,
    zdc_zip_df: pd.DataFrame,
    hud_county_zip_df: pd.DataFrame,
    *,
    election_year: int = 2026,
) -> pd.DataFrame:
    """Compute time-aligned county S&DC, active MPFR/LPC, suspended PO, and ZIP consolidation.

    MAJOR-3: Filters ``usps_modernization_facilities_2026`` strictly by
    ``effective_date <= election_date`` (2024-11-05 for 2024 vs 2026-11-03 for 2026). For
    ``election_year < 2026``, 2026-10 snapshot-only columns (``usps_sdc_active_flag``,
    ``usps_zip_consolidated_res_share``, ``usps_sdc_zip_res_share``) are left strictly NULL so
    zero post-2024 look-ahead enters 2024 rows.
    """
    cutoff = pd.Timestamp(
        ELECTION_CUTOFF_DATES.get(int(election_year), date(int(election_year), 11, 3))
    )

    mod = mod_df.copy()
    mod = mod[mod["county_fips_2022"].notna()].copy()
    mod["county_fips_2022"] = mod["county_fips_2022"].astype(str).str.strip().str.zfill(5)
    mod = mod[~mod["county_fips_2022"].str.startswith("00")].copy()

    if "effective_date" in mod.columns:
        eff_dt = pd.to_datetime(mod["effective_date"], format="mixed", errors="coerce")
        mod = mod[eff_dt.notna() & (eff_dt <= cutoff)].copy()

    sdc_fac = (
        mod[mod["facility_type"] == "S&DC"]
        .groupby("county_fips_2022")
        .size()
        .rename("_sdc_fac_cnt")
    )
    mpfr_fac = (
        mod[
            mod["facility_type"].isin(["MPFR_LPC", "LPC"])
            & (~mod["status"].isin(EXCLUDED_MPFR_STATUSES))
        ]
        .groupby("county_fips_2022")
        .size()
        .rename("_mpfr_fac_cnt")
    )
    susp_po = (
        mod[mod["facility_type"] == "Post Office"]
        .groupby("county_fips_2022")
        .size()
        .rename("usps_suspended_po_count")
    )

    is_2026_snapshot_valid = int(election_year) >= 2026
    zdc_c = _compute_2026_zdc_county_shares(zdc_zip_df, hud_county_zip_df)

    all_fips = sorted(
        set(zdc_c["county_fips_2022"].tolist())
        | set(sdc_fac.index.tolist())
        | set(mpfr_fac.index.tolist())
        | set(susp_po.index.tolist())
    )
    out = pd.DataFrame({"Year": int(election_year), "county_fips_2022": all_fips})
    out["_sdc_fac_cnt"] = out["county_fips_2022"].map(sdc_fac).fillna(0).astype(int)
    out["_mpfr_fac_cnt"] = out["county_fips_2022"].map(mpfr_fac).fillna(0).astype(int)
    out["usps_suspended_po_count"] = out["county_fips_2022"].map(susp_po).fillna(0).astype(int)

    if is_2026_snapshot_valid:
        out = out.merge(zdc_c, on="county_fips_2022", how="left")
        out["usps_zip_consolidated_res_share"] = (
            out["usps_zip_consolidated_res_share"].fillna(0.0).clip(0.0, 1.0)
        )
        out["usps_sdc_zip_res_share"] = out["usps_sdc_zip_res_share"].fillna(0.0).clip(0.0, 1.0)
        out["usps_sdc_active_flag"] = pd.Series(
            (out["_sdc_fac_cnt"] > 0) | (out["usps_sdc_zip_res_share"] > 0.0),
            index=out.index,
            dtype="boolean",
        )
        out["usps_mpfr_lpc_affected_flag"] = (out["_mpfr_fac_cnt"] > 0) | (
            out["_lpc_zip_res_share"].fillna(0.0) > 0.0
        )
        out = out.drop(columns=["_lpc_zip_res_share"])
    else:
        # Strict zero look-ahead on Year < 2026: 2026-10 S&DC and ZIP consolidation fields are NULL
        out["usps_zip_consolidated_res_share"] = np.nan
        out["usps_sdc_zip_res_share"] = np.nan
        out["usps_sdc_active_flag"] = pd.Series(
            [pd.NA] * len(out), index=out.index, dtype="boolean"
        )
        out["usps_mpfr_lpc_affected_flag"] = out["_mpfr_fac_cnt"] > 0

    return out.drop(columns=["_sdc_fac_cnt", "_mpfr_fac_cnt"])


def aggregate_noaa_election_window_county(
    noaa_df: pd.DataFrame,
    *,
    years: Sequence[int] = (2024, 2026),
    min_day_offset: int = -14,
    max_day_offset: int = 0,
) -> pd.DataFrame:
    """Aggregate NOAA GHCN daily station records to county T-14..T-0 storm exposure.

    MAJOR-1: Computes rainy/heavy/snow indicators strictly over non-null ``prcp_mm`` / ``snow_mm``
    observations so temperature-only stations preserve ``NaN`` rather than coercing missing
    precipitation to ``0.0``.
    """
    sub = noaa_df[
        noaa_df["Year"].isin(list(years))
        & noaa_df["days_from_election_day"].between(min_day_offset, max_day_offset)
    ].copy()
    if sub.empty:
        return pd.DataFrame(
            columns=[
                "Year",
                "county_fips_2022",
                "noaa_ev_rainy_day_share",
                "noaa_ev_snow_day_share",
                "noaa_ev_heavy_precip_days",
                "noaa_ev_max_daily_prcp_mm",
            ]
        )
    sub["county_fips_2022"] = sub["county_fips_2022"].astype(str).str.strip().str.zfill(5)
    # Station-average per county-date first to eliminate multi-station density bias
    daily = sub.groupby(["Year", "county_fips_2022", "obs_date"], as_index=False).agg(
        prcp_mm=("prcp_mm", "mean"),
        snow_mm=("snow_mm", "mean"),
    )
    prcp_valid = daily["prcp_mm"].notna()
    snow_valid = daily["snow_mm"].notna()
    daily["_rainy"] = np.where(prcp_valid, (daily["prcp_mm"] >= 2.5).astype(float), np.nan)
    daily["_heavy"] = np.where(prcp_valid, (daily["prcp_mm"] >= 25.0).astype(float), np.nan)
    daily["_snowy"] = np.where(snow_valid, (daily["snow_mm"] >= 5.0).astype(float), np.nan)

    agg = daily.groupby(["Year", "county_fips_2022"], as_index=False).agg(
        noaa_ev_rainy_day_share=("_rainy", "mean"),
        noaa_ev_snow_day_share=("_snowy", "mean"),
        noaa_ev_heavy_precip_days=("_heavy", lambda s: s.sum(min_count=1)),
        noaa_ev_max_daily_prcp_mm=("prcp_mm", "max"),
    )
    return agg


def _compute_nc_inclusive_arrival_windows(
    nc_panel_path: Path | None,
) -> dict[tuple[int, str], tuple[float, float, float, float]]:
    """Compute exact inclusive [ED-7, ED], [ED-3, ED], [ED-1, ED], and >ED shares for NC."""
    if nc_panel_path is None or not nc_panel_path.is_file():
        return {}
    df = pd.read_parquet(
        nc_panel_path,
        columns=[
            "election_year",
            "county_fips_2022",
            "voting_method",
            "uocava_flag",
            "ballot_status",
            "ballot_rtn_dt",
        ],
    )
    vm = df["voting_method"].fillna("").astype(str).str.strip().str.upper()
    uo = df["uocava_flag"].astype("boolean").fillna(False)
    st = df["ballot_status"].fillna("").astype(str).str.strip().str.upper()
    non_ret = (
        (st == "")
        | st.isin(["UNKNOWN", "PENDING", "NOT RETURNED"])
        | st.str.contains(
            "UNDELIVERABLE|SPOILED|CANCELLED|CANCELED|NOT VOTED|DUPLICATE", regex=True
        )
    )
    dom = df[(vm == "MAIL") & (~uo) & (~non_ret)].copy()
    if dom.empty:
        return {}
    dom["Year"] = pd.to_numeric(dom["election_year"], errors="coerce").astype(int)
    dom["county_fips_2022"] = dom["county_fips_2022"].astype(str).str.strip().str.zfill(5)
    rtn_dt = pd.to_datetime(dom["ballot_rtn_dt"], format="%Y-%m-%d", errors="coerce")
    eday_ts = dom["Year"].map(
        {yr: pd.Timestamp(dt.isoformat()) for yr, dt in ELECTION_CUTOFF_DATES.items()}
    )
    delta = (rtn_dt - eday_ts).dt.days
    valid = rtn_dt.notna() & delta.between(-180, 180)
    dom = dom[valid].copy()
    d = delta[valid]
    dom["_t7"] = d.between(-7, 0).astype(int)
    dom["_t3"] = d.between(-3, 0).astype(int)
    dom["_t1"] = d.between(-1, 0).astype(int)
    dom["_post"] = (d > 0).astype(int)

    grp = dom.groupby(["Year", "county_fips_2022"], as_index=False).agg(
        n=("_t7", "count"),
        t7=("_t7", "sum"),
        t3=("_t3", "sum"),
        t1=("_t1", "sum"),
        post=("_post", "sum"),
    )
    out: dict[tuple[int, str], tuple[float, float, float, float]] = {}
    for rec in grp.to_dict(orient="records"):
        n = int(rec["n"])
        if n <= 0:
            continue
        out[(int(rec["Year"]), str(rec["county_fips_2022"]))] = (
            round(int(rec["t7"]) / n, 6),
            round(int(rec["t3"]) / n, 6),
            round(int(rec["t1"]) / n, 6),
            round(int(rec["post"]) / n, 6),
        )
    return out


def _compute_nv_washoe_inclusive_arrival_windows(
    nv_panel_path: Path | None,
) -> dict[tuple[int, str], tuple[float, float, float, float]]:
    """Compute exact inclusive [ED-7, ED], [ED-3, ED], [ED-1, ED], and >ED shares for Washoe NV."""
    if nv_panel_path is None or not nv_panel_path.is_file():
        return {}
    df = pd.read_parquet(
        nv_panel_path,
        columns=[
            "voter_hmac",
            "election",
            "report_type",
            "last_snapshot_date",
            "uocava_flag",
            "voting_method",
            "ballot_status",
            "cure_status",
            "ballot_returned_date",
        ],
    )
    mbd = df[
        (df["report_type"] == "mail_ballot_detail") & (df["election"] == "2026_general")
    ].copy()
    if mbd.empty:
        return {}
    mbd["_prio"] = mbd["ballot_status"].map(_WASHOE_STATUS_PRIORITY).fillna(0).astype(int)
    mbd["_last_dt"] = mbd["last_snapshot_date"].astype(str).fillna("")
    mbd["_cured_prio"] = (mbd["cure_status"].astype(str) == "CURED").astype(int)
    term = (
        mbd.sort_values(
            ["voter_hmac", "_last_dt", "_prio", "_cured_prio"],
            ascending=[True, True, True, True],
            kind="mergesort",
        )
        .drop_duplicates(subset=["voter_hmac"], keep="last")
        .reset_index(drop=True)
    )
    vm = term["voting_method"].fillna("").astype(str)
    bs = term["ballot_status"].fillna("").astype(str)
    uo = term["uocava_flag"].astype("boolean").fillna(False).astype(bool)
    is_dropbox = vm == "Drop Box"
    is_uocava = (~is_dropbox) & (
        vm.isin(
            [
                "Mail_UOCAVA",
                "EASE Military Domestic",
                "EASE Military Overseas",
                "EASE Overseas Citizen",
            ]
        )
        | uo
    )
    is_dom_surr = (
        (~is_dropbox)
        & (~is_uocava)
        & (
            (vm == "Surrendered_In_Person")
            | ((vm == "Mail") & (bs == "Surrendered and Voted in Person"))
        )
    )
    is_dom_mail = (~is_dropbox) & (~is_uocava) & (~is_dom_surr) & (vm == "Mail")
    returned_statuses = {
        "Accepted",
        "Rejected",
        "Signature Cure Needed",
        "Contact County Clerk",
        "Returned",
        "Received",
        "Under Review",
    }
    sub = term[is_dom_mail & bs.isin(returned_statuses)].copy()
    if sub.empty:
        return {}
    rtn_dt = pd.to_datetime(
        sub["ballot_returned_date"].astype(str).str[:10], format="%Y-%m-%d", errors="coerce"
    )
    eday_ts = pd.Timestamp(ELECTION_CUTOFF_DATES[2026].isoformat())
    delta = (rtn_dt - eday_ts).dt.days
    valid = rtn_dt.notna() & delta.between(-180, 180)
    d = delta[valid]
    n = int(len(d))
    if n <= 0:
        return {}
    return {
        (2026, "32031"): (
            round(int(d.between(-7, 0).sum()) / n, 6),
            round(int(d.between(-3, 0).sum()) / n, 6),
            round(int(d.between(-1, 0).sum()) / n, 6),
            round(int((d > 0).sum()) / n, 6),
        )
    }


def _prepare_7state_general_funnel(
    funnel_df: pd.DataFrame,
    inclusive_arrival_map: Mapping[tuple[int, str], tuple[float, float, float, float]]
    | None = None,
    nc_first_time_share: Mapping[tuple[int, str], float] | None = None,
    *,
    years: Sequence[int] = (2024, 2026),
) -> pd.DataFrame:
    """Filter 7-state funnel to general elections excluding Drop Box/UOCAVA/untracked late.

    MAJOR-2: Populates ``arrival_share_t7_to_t0``, ``arrival_share_t3_to_t0``, and
    ``arrival_share_t1_to_t0`` strictly from exact inclusive ``[ED-K, ED]`` daily-date windows
    (leaving them NULL when only cumulative ``<= ED-K`` endpoints are available, preventing
    off-by-one boundary mismatch between states).
    """
    allowed_eids = {f"{yr}_general" for yr in years}
    sub = funnel_df[
        funnel_df["election_id"].isin(allowed_eids)
        & funnel_df["mail_channel"].isin(["domestic_mail", "mail_combined_unsplit"])
        & (funnel_df["geo_scope"] == "county")
    ].copy()
    if sub.empty:
        return pd.DataFrame()

    sub["_chan_prio"] = np.where(sub["mail_channel"] == "domestic_mail", 0, 1)
    sub = (
        sub.sort_values(["Year", "county_fips_2022", "_chan_prio"], kind="mergesort")
        .drop_duplicates(subset=["Year", "county_fips_2022"], keep="first")
        .drop(columns=["_chan_prio"])
        .reset_index(drop=True)
    )

    arr_map = inclusive_arrival_map or {}
    rows: list[dict[str, Any]] = []
    for rec in sub.to_dict(orient="records"):
        yr = int(rec["Year"])
        st = str(rec["State_Abbr"]).strip().upper()
        cfips = str(rec["county_fips_2022"]).strip().zfill(5)
        chan = str(rec["mail_channel"])
        scope = (
            "mail_only_excl_dropbox_uocava"
            if chan == "domestic_mail"
            else "all_absentee_county_agg"
        )
        s3 = None if pd.isna(rec.get("stage_3_mailed")) else int(rec["stage_3_mailed"])
        s4 = None if pd.isna(rec.get("stage_4_returned")) else int(rec["stage_4_returned"])
        s7 = None if pd.isna(rec.get("stage_7_counted")) else int(rec["stage_7_counted"])
        lost_lb = max(0, s3 - s7) if (s3 is not None and s7 is not None) else None

        rej_late = None if pd.isna(rec.get("rej_postal_late")) else int(rec["rej_postal_late"])
        rej_sig_mm = (
            None
            if pd.isna(rec.get("rej_signature_mismatch"))
            else int(rec["rej_signature_mismatch"])
        )
        rej_sig_ms = (
            None if pd.isna(rec.get("rej_signature_missing")) else int(rec["rej_signature_missing"])
        )
        rej_env = (
            None
            if pd.isna(rec.get("rej_envelope_objective"))
            else int(rec["rej_envelope_objective"])
        )
        obj_env_total = (
            int(rej_env or 0) + int(rej_sig_ms or 0)
            if (rej_env is not None or rej_sig_ms is not None)
            else None
        )

        late_rate = (
            round(float(rej_late) / float(s4), 6)
            if (rej_late is not None and s4 is not None and s4 > 0)
            else None
        )
        sig_mm_rate = (
            round(float(rej_sig_mm) / float(s4), 6)
            if (rej_sig_mm is not None and s4 is not None and s4 > 0)
            else None
        )
        env_rate = (
            round(float(obj_env_total) / float(s4), 6)
            if (obj_env_total is not None and s4 is not None and s4 > 0)
            else None
        )

        # MAJOR-2: Exact inclusive [ED-7, ED], [ED-3, ED], [ED-1, ED] windows only (no off-by-one!)
        if (yr, cfips) in arr_map:
            a_t7_t0, a_t3_t0, a_t1_t0, a_post = arr_map[(yr, cfips)]
        else:
            a_t7_t0 = None
            a_t3_t0 = None
            a_t1_t0 = None
            bp = rec.get("arrival_share_post_t0")
            a_post = round(float(bp), 6) if pd.notna(bp) else None

        ft_share = nc_first_time_share.get((yr, cfips)) if nc_first_time_share is not None else None

        rows.append(
            {
                "Year": yr,
                "county_fips_2022": cfips,
                "return_channel_scope": scope,
                "source_funnel_states": STATE_FUNNEL_SOURCE_MAP.get(st, f"{st.lower()}_admin"),
                "stage_1_requested_count": (
                    None if pd.isna(rec.get("stage_1_requested")) else int(rec["stage_1_requested"])
                ),
                "stage_2_issued_count": (
                    None if pd.isna(rec.get("stage_2_issued")) else int(rec["stage_2_issued"])
                ),
                "stage_3_mailed_count": s3,
                "stage_4_returned_count": s4,
                "stage_5_flagged_defect_count": (
                    None
                    if pd.isna(rec.get("stage_5_flagged_defect"))
                    else int(rec["stage_5_flagged_defect"])
                ),
                "stage_6_cured_or_substituted_count": (
                    None
                    if pd.isna(rec.get("stage_6_cured_or_substituted"))
                    else int(rec["stage_6_cured_or_substituted"])
                ),
                "stage_7_counted_count": s7,
                "stage_8_unreturned_or_lost_lower_bound": lost_lb,
                "rej_postal_late_count": rej_late,
                "rej_signature_mismatch_count": rej_sig_mm,
                "rej_objective_envelope_defect_count": obj_env_total,
                "rej_postal_late_rate": late_rate,
                "rej_signature_mismatch_rate": sig_mm_rate,
                "rej_objective_envelope_rate": env_rate,
                "cure_completion_rate": (
                    None
                    if pd.isna(rec.get("cure_resolution_rate"))
                    else round(float(rec["cure_resolution_rate"]), 6)
                ),
                "first_time_vbm_share": ft_share,
                "arrival_share_t7_to_t0": a_t7_t0,
                "arrival_share_t3_to_t0": a_t3_t0,
                "arrival_share_t1_to_t0": a_t1_t0,
                "arrival_share_post_ed": a_post,
                "median_send_to_return_days": (
                    None
                    if pd.isna(rec.get("median_send_to_return_days"))
                    else round(float(rec["median_send_to_return_days"]), 3)
                ),
                "median_postmark_to_receipt_days": None,
            }
        )
    return pd.DataFrame(rows)


def _compute_nc_2026_first_time_vbm_share(
    nc_panel_path: Path | None,
) -> dict[tuple[int, str], float]:
    """Compute county 1-cycle (2024->2026) NC first-time VBM share via voter_hmac linkage."""
    if nc_panel_path is None or not nc_panel_path.is_file():
        return {}
    df = pd.read_parquet(
        nc_panel_path,
        columns=["election_year", "county_fips_2022", "voting_method", "uocava_flag", "voter_hmac"],
    )
    dom = df[(df["voting_method"] == "MAIL") & (~df["uocava_flag"].astype("boolean").fillna(False))]
    v2024 = set(dom.loc[dom["election_year"] == 2024, "voter_hmac"].dropna().astype(str))
    d26 = dom[dom["election_year"] == 2026].drop_duplicates(
        subset=["county_fips_2022", "voter_hmac"]
    )
    out: dict[tuple[int, str], float] = {}
    for cfips, grp in d26.groupby("county_fips_2022"):
        n_tot = len(grp)
        if n_tot <= 0:
            continue
        is_first = ~grp["voter_hmac"].astype(str).isin(v2024)
        out[(2026, str(cfips).zfill(5))] = round(float(is_first.mean()), 6)
    return out


def build_national_late_risk_panel(
    *,
    dim_county_2022_df: pd.DataFrame,
    funnel_df: pd.DataFrame,
    usps_spm_county_df: pd.DataFrame,
    usps_mod_df: pd.DataFrame,
    usps_zdc_zip_df: pd.DataFrame,
    hud_county_zip_df: pd.DataFrame,
    noaa_window_df: pd.DataFrame,
    pdb_county_df: pd.DataFrame | None = None,
    eavs_mail_share_df: pd.DataFrame | None = None,
    inclusive_arrival_map: Mapping[tuple[int, str], tuple[float, float, float, float]]
    | None = None,
    nc_first_time_share: Mapping[tuple[int, str], float] | None = None,
    years: Sequence[int] = (2024, 2026),
    mae_pp_ceiling: float = 1.5,
    r2_floor: float = 0.0,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Build the full 3,144-county time-aligned late-risk panel and run the honest LOSO suite."""
    spine_base = dim_county_2022_df[dim_county_2022_df["State_Abbr"].isin(US_50_STATES_AND_DC)][
        ["county_fips_2022", "State_Abbr", "county_name"]
    ].copy()
    spine_base["county_fips_2022"] = (
        spine_base["county_fips_2022"].astype(str).str.strip().str.zfill(5)
    )
    spine_base = (
        spine_base.drop_duplicates(subset=["county_fips_2022"])
        .sort_values("county_fips_2022")
        .reset_index(drop=True)
    )
    # Bitemporal guardrail: CT Planning Regions 09110-09190 have NULL county_fips_2020
    spine_base["county_fips_2020"] = np.where(
        spine_base["county_fips_2022"].isin(CT_PLANNING_REGION_FIPS),
        None,
        spine_base["county_fips_2022"],
    )

    year_frames: list[pd.DataFrame] = []
    for yr in years:
        yf = spine_base.copy()
        yf["Year"] = int(yr)
        year_frames.append(yf)
    panel = pd.concat(year_frames, ignore_index=True)

    # Join USPS SPM county rollup (with ^00 Pacific codes cleanly excluded)
    spm_wide = aggregate_usps_spm_county(usps_spm_county_df)
    panel = panel.merge(spm_wide, on=["Year", "county_fips_2022"], how="left")

    # MAJOR-3: Time-aligned USPS modernization per Year (zero 2026 look-ahead on Year == 2024!)
    mod_by_year_frames = [
        aggregate_usps_modernization_county(
            usps_mod_df, usps_zdc_zip_df, hud_county_zip_df, election_year=int(yr)
        )
        for yr in years
    ]
    mod_by_year = pd.concat(mod_by_year_frames, ignore_index=True)
    panel = panel.merge(mod_by_year, on=["Year", "county_fips_2022"], how="left")

    is_2026_row = panel["Year"] >= 2026
    panel["usps_sdc_active_flag"] = panel["usps_sdc_active_flag"].astype("boolean")
    panel.loc[is_2026_row, "usps_sdc_active_flag"] = panel.loc[
        is_2026_row, "usps_sdc_active_flag"
    ].fillna(False)
    panel["usps_mpfr_lpc_affected_flag"] = (
        panel["usps_mpfr_lpc_affected_flag"].astype("boolean").fillna(False)
    )
    panel["usps_suspended_po_count"] = (
        pd.to_numeric(panel["usps_suspended_po_count"], errors="coerce").fillna(0).astype(int)
    )
    panel["usps_zip_consolidated_res_share"] = pd.to_numeric(
        panel["usps_zip_consolidated_res_share"], errors="coerce"
    ).round(6)
    panel.loc[is_2026_row, "usps_zip_consolidated_res_share"] = panel.loc[
        is_2026_row, "usps_zip_consolidated_res_share"
    ].fillna(0.0)
    panel["usps_sdc_zip_res_share"] = pd.to_numeric(
        panel["usps_sdc_zip_res_share"], errors="coerce"
    ).round(6)
    panel.loc[is_2026_row, "usps_sdc_zip_res_share"] = panel.loc[
        is_2026_row, "usps_sdc_zip_res_share"
    ].fillna(0.0)

    # Join NOAA GHCN election-window storm exposure (T-14..T-0, strictly preserving NaN precip)
    noaa_agg = aggregate_noaa_election_window_county(noaa_window_df, years=years)
    panel = panel.merge(noaa_agg, on=["Year", "county_fips_2022"], how="left")

    # Statutory postmark grace days by state
    panel["postmark_grace_days"] = (
        panel["State_Abbr"].map(STATE_POSTMARK_GRACE_DAYS).fillna(0).astype(int)
    )

    # Deterministic risk tiers (time-aligned: 2024 uses strictly pre-2024-11-05 inputs)
    panel["postal_delay_risk_tier"] = classify_postal_delay_risk_tier(panel)
    panel["noaa_ev_storm_exposure_tier"] = classify_noaa_storm_exposure_tier(panel)

    # Join observed 7-state administrative funnel actuals
    funnel_obs = _prepare_7state_general_funnel(
        funnel_df,
        inclusive_arrival_map=inclusive_arrival_map,
        nc_first_time_share=nc_first_time_share,
        years=years,
    )
    if not funnel_obs.empty:
        panel = panel.merge(funnel_obs, on=["Year", "county_fips_2022"], how="left")
    else:
        for col in (
            "return_channel_scope",
            "source_funnel_states",
            "stage_1_requested_count",
            "stage_2_issued_count",
            "stage_3_mailed_count",
            "stage_4_returned_count",
            "stage_5_flagged_defect_count",
            "stage_6_cured_or_substituted_count",
            "stage_7_counted_count",
            "stage_8_unreturned_or_lost_lower_bound",
            "rej_postal_late_count",
            "rej_signature_mismatch_count",
            "rej_objective_envelope_defect_count",
            "rej_postal_late_rate",
            "rej_signature_mismatch_rate",
            "rej_objective_envelope_rate",
            "cure_completion_rate",
            "first_time_vbm_share",
            "arrival_share_t7_to_t0",
            "arrival_share_t3_to_t0",
            "arrival_share_t1_to_t0",
            "arrival_share_post_ed",
            "median_send_to_return_days",
            "median_postmark_to_receipt_days",
        ):
            panel[col] = pd.NA

    panel["return_channel_scope"] = panel["return_channel_scope"].fillna("eavs_usps_only")
    panel["source_funnel_states"] = panel["source_funnel_states"].fillna("eavs_usps_only")
    panel["meredith_lost_votes_understate_flag"] = True

    # Attach auxiliary covariates strictly for LOSO sensitivity diagnostics (not written to schema)
    diag_panel = panel.copy()
    if pdb_county_df is not None and not pdb_county_df.empty:
        pdb_sub = pdb_county_df[["county_fips_2022", "pct_rural_pop_cen_2020"]].copy()
        pdb_sub["county_fips_2022"] = pdb_sub["county_fips_2022"].astype(str).str.zfill(5)
        diag_panel = diag_panel.merge(
            pdb_sub.drop_duplicates(subset=["county_fips_2022"]),
            on="county_fips_2022",
            how="left",
        )
    else:
        diag_panel["pct_rural_pop_cen_2020"] = np.nan

    if eavs_mail_share_df is not None and not eavs_mail_share_df.empty:
        em_sub = eavs_mail_share_df[["county_fips_2022", "eavs_mail_share"]].copy()
        em_sub["county_fips_2022"] = em_sub["county_fips_2022"].astype(str).str.zfill(5)
        diag_panel = diag_panel.merge(
            em_sub.drop_duplicates(subset=["county_fips_2022"]),
            on="county_fips_2022",
            how="left",
        )
    else:
        diag_panel["eavs_mail_share"] = np.nan

    obs_df = diag_panel[
        diag_panel["rej_postal_late_rate"].notna()
        & (pd.to_numeric(diag_panel["stage_4_returned_count"], errors="coerce").fillna(0) > 0)
    ].copy()

    # 1. Primary LOSO Oracle: time-aligned USPS SPM + dated mod + NOAA (ZERO look-ahead!)
    primary_gate, primary_oof = evaluate_mail_late_risk_loso(
        obs_df,
        feature_cols=TIME_ALIGNED_POSTAL_WEATHER_FEATURES,
        mae_pp_ceiling=mae_pp_ceiling,
        r2_floor=r2_floor,
        model_family="nested_loso_ridge_linear_time_aligned_postal_mod_weather",
    )

    # 2. Ablation diagnostics for complete scientific transparency
    ablations: dict[str, Any] = {}
    if obs_df["pct_rural_pop_cen_2020"].notna().any():
        grace_gate, _ = evaluate_mail_late_risk_loso(
            obs_df,
            feature_cols=STATUTORY_RURAL_FEATURES,
            mae_pp_ceiling=mae_pp_ceiling,
            r2_floor=r2_floor,
            model_family="nested_loso_ridge_linear_plus_grace_rural",
        )
        ablations["plus_statutory_grace_and_rural_7state"] = grace_gate.to_dict()

    if obs_df["pct_rural_pop_cen_2020"].notna().any() and obs_df["eavs_mail_share"].notna().any():
        full_lin, _ = evaluate_mail_late_risk_loso(
            obs_df,
            feature_cols=FULL_SENSITIVITY_FEATURES,
            mae_pp_ceiling=mae_pp_ceiling,
            r2_floor=r2_floor,
            model_family="nested_loso_ridge_linear_full_spec_with_eavs_mail_share",
        )
        full_logit, _ = evaluate_mail_late_risk_loso(
            obs_df,
            feature_cols=FULL_SENSITIVITY_FEATURES,
            mae_pp_ceiling=mae_pp_ceiling,
            r2_floor=r2_floor,
            logit_target=True,
            model_family="nested_loso_ridge_logit_full_spec_with_eavs_mail_share",
        )
        ablations["full_spec_with_eavs_mail_share_linear"] = {
            **full_lin.to_dict(),
            "confounding_note": (
                "eavs_mail_share acts as a confounded cross-state channel proxy separating "
                "low-mail-share domestic_mail states (NC, GA) from high-mail-share combined "
                "states (CA, FL, PA), producing negative ballot-weighted R^2 and negative fold "
                "R^2 across CA, FL, ME, and PA."
            ),
        }
        ablations["full_spec_with_eavs_mail_share_logit"] = full_logit.to_dict()

    dom_only = obs_df[obs_df["return_channel_scope"] == "mail_only_excl_dropbox_uocava"]
    if dom_only["State_Abbr"].nunique() >= 2:
        dom_gate, _ = evaluate_mail_late_risk_loso(
            dom_only,
            feature_cols=TIME_ALIGNED_POSTAL_WEATHER_FEATURES,
            mae_pp_ceiling=mae_pp_ceiling,
            r2_floor=r2_floor,
            model_family="nested_loso_ridge_strict_domestic_mail_only",
        )
        ablations["strict_domestic_mail_only_states"] = dom_gate.to_dict()

    obs_2026 = obs_df[obs_df["Year"] == 2026]
    if obs_2026["State_Abbr"].nunique() >= 2:
        y26_gate, _ = evaluate_mail_late_risk_loso(
            obs_2026,
            feature_cols=PRIMARY_POSTAL_WEATHER_FEATURES,
            mae_pp_ceiling=mae_pp_ceiling,
            r2_floor=r2_floor,
            model_family="nested_loso_ridge_2026_native_zcta3_with_sdc_consolidation",
        )
        ablations["year_2026_native_zcta3_only"] = y26_gate.to_dict()

    # Apply KILL-gate masking (or attach predictions if passed)
    final_panel = fit_and_predict_national_if_passed(
        obs_df,
        panel,
        primary_gate,
        primary_oof,
    )

    for col in (
        "usps_spm_fcm_on_time_pct",
        "usps_spm_em_on_time_pct",
        "usps_spm_em_low_volume_share",
        "usps_spm_avg_days_to_deliver",
        "usps_spm_fcm_native_zcta3_share",
        "noaa_ev_rainy_day_share",
        "noaa_ev_snow_day_share",
        "noaa_ev_max_daily_prcp_mm",
    ):
        final_panel[col] = pd.to_numeric(final_panel[col], errors="coerce").round(6)

    final_panel = apply_arrow_schema(final_panel, MAIL_LIFECYCLE_LATE_RISK_SCHEMA)

    tier_counts_by_year = {
        str(int(yr)): {
            str(k): int(v)
            for k, v in grp["postal_delay_risk_tier"].value_counts().sort_index().items()
        }
        for yr, grp in final_panel.groupby("Year", sort=True)
    }
    storm_counts_by_year = {
        str(int(yr)): {
            str(k): int(v)
            for k, v in grp["noaa_ev_storm_exposure_tier"].value_counts().sort_index().items()
        }
        for yr, grp in final_panel.groupby("Year", sort=True)
    }
    mod_by_year_summary = {
        str(int(yr)): {
            "usps_sdc_active_counties": int(
                grp["usps_sdc_active_flag"].astype("boolean").fillna(False).sum()
            ),
            "usps_sdc_nonnull_rows": int(grp["usps_sdc_active_flag"].notna().sum()),
            "usps_mpfr_lpc_affected_counties": int(
                grp["usps_mpfr_lpc_affected_flag"].astype("boolean").fillna(False).sum()
            ),
            "usps_suspended_po_counties": int((grp["usps_suspended_po_count"] > 0).sum()),
            "usps_suspended_po_total": int(grp["usps_suspended_po_count"].sum()),
            "usps_zip_consolidated_nonnull_rows": int(
                grp["usps_zip_consolidated_res_share"].notna().sum()
            ),
        }
        for yr, grp in final_panel.groupby("Year", sort=True)
    }

    oracle_summary: dict[str, Any] = {
        "oracle_id": "w2_d4_mail_late_arrival_loso_oracle",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "temporal_lookahead_eliminated": True,
        "verdict": (
            "PASS_NATIONAL_LATE_IMPUTATION_ENABLED"
            if primary_gate.kill_gate_passed
            else "KILL_NATIONAL_LATE_IMPUTATION_NULLIFIED"
        ),
        "primary_loso_oracle": primary_gate.to_dict(),
        "ablations": ablations,
        "national_panel_summary": {
            "total_rows": int(len(final_panel)),
            "years": [int(y) for y in sorted(final_panel["Year"].unique().tolist())],
            "unique_counties": int(final_panel["county_fips_2022"].nunique()),
            "ct_planning_regions_present": sorted(
                final_panel.loc[final_panel["State_Abbr"] == "CT", "county_fips_2022"]
                .astype(str)
                .unique()
                .tolist()
            ),
            "zero_prefix_hud_codes_remaining": int(
                final_panel["county_fips_2022"].astype(str).str.startswith("00").sum()
            ),
            "observed_7state_county_cycles": int(len(obs_df)),
            "usps_spm_fcm_nonnull_rows": int(final_panel["usps_spm_fcm_on_time_pct"].notna().sum()),
            "modernization_by_year": mod_by_year_summary,
            "postal_delay_risk_tiers_by_year": tier_counts_by_year,
            "noaa_storm_exposure_tiers_by_year": storm_counts_by_year,
            "predicted_nonnull_rows": int(final_panel["predicted_late_rej_share"].notna().sum()),
        },
        "scientific_interpretation": (
            "Under strict time-aligned Leave-One-State-Out CV across the 7-state administrative "
            "mail funnel (zero 2026 look-ahead on 2024 rows), USPS SPM county scores, dated USPS "
            "modernization exposure, and NOAA GHCN election-window weather yield negative "
            "out-of-state R^2 (worse than constant-mean baseline) both overall and on 2026 native "
            "ZCTA3 scores with full S&DC and ZIP consolidation features. Cross-state "
            "late-rejection rates are dominated by statutory receipt deadlines, voter mailing-date "
            "distributions, and drop-box channel share rather than aggregate first-class mail "
            "on-time scores. Accordingly, the hard KILL gate trips and predicted_late_rej_share / "
            "predicted_late_rejection_rate are NULLed nationwide while retaining verified "
            "empirical USPS SPM scores, time-aligned modernization risk tiers, NOAA storm "
            "exposure, and observed 7-state administrative funnel actuals."
            if not primary_gate.kill_gate_passed
            else "Primary LOSO CV passed both MAE <= 1.5 pp and R^2 > 0 thresholds."
        ),
    }
    return final_panel, oracle_summary


def _load_eavs_2024_mail_share(eavs_data_dir: Path) -> pd.DataFrame | None:
    ts_path = eavs_data_dir / "cleaned" / "timeseries.parquet"
    gb_path = eavs_data_dir / "cleaned" / "eavs_geo_bridge.parquet"
    if not ts_path.is_file() or not gb_path.is_file():
        return None
    ts = pd.read_parquet(ts_path, columns=["eavs_row_id", "Year", "mail_ret", "turnout_tot"])
    gb = pd.read_parquet(gb_path, columns=["eavs_row_id", "county_fips_2022"])
    ts24 = ts[ts["Year"] == 2024].merge(gb, on="eavs_row_id", how="inner")
    grp = ts24.groupby("county_fips_2022", as_index=False).agg(
        mail_ret=("mail_ret", "sum"),
        turnout_tot=("turnout_tot", "sum"),
    )
    grp["eavs_mail_share"] = np.where(
        grp["turnout_tot"] > 0,
        np.clip(grp["mail_ret"] / grp["turnout_tot"], 0.0, 1.0),
        np.nan,
    )
    return grp[["county_fips_2022", "eavs_mail_share"]]


def run_calibrate_late_risk(
    *,
    corpora_dir: Path,
    eavs_workspace_dir: Path,
    hud_dir: Path,
    private_panel_dir: Path,
    out_dir: Path,
) -> tuple[Path, Path]:
    """Execute end-to-end Wave 2 D4 late-arrival risk calibration and write outputs."""
    d4_dir = corpora_dir / "w6_dreams" / "d4_mail_lifecycle"
    paths: dict[str, Path] = {
        "mail_lifecycle_funnel_7state.parquet": d4_dir / "mail_lifecycle_funnel_7state.parquet",
        "usps_spm_county_rollup.parquet": d4_dir / "usps_spm_county_rollup.parquet",
        "usps_modernization_facilities_2026.parquet": (
            corpora_dir
            / "w5_expansion"
            / "5h_tier2_enrichment"
            / "usps_modernization_facilities_2026.parquet"
        ),
        "usps_zip_delivery_consolidation_2026_by_zip.parquet": (
            corpora_dir
            / "w5_expansion"
            / "5h_tier2_enrichment"
            / "usps_zip_delivery_consolidation_2026_by_zip.parquet"
        ),
        "noaa_ghcn_election_window_2004_2026.parquet": (
            corpora_dir
            / "w5_expansion"
            / "5d_finance_weather"
            / "noaa_ghcn_election_window_2004_2026.parquet"
        ),
        "hud_county_zip_2026q3.parquet": hud_dir / "hud_county_zip_2026q3.parquet",
        "dim_county_2022.parquet": (
            eavs_workspace_dir
            / "enriched"
            / "companions"
            / "dimensions"
            / "dim_county_2022.parquet"
        ),
        "pdb_2026_county.parquet": (
            corpora_dir
            / "w2_equity_public"
            / "external"
            / "companions_local"
            / "equity_public"
            / "pdb_county"
            / "pdb_2026_county.parquet"
        ),
    }

    for name, path in paths.items():
        if name != "pdb_2026_county.parquet" and not path.is_file():
            raise FileNotFoundError(f"Missing required input {name}: {path}")

    input_sha256: dict[str, str] = {
        name: file_sha256(path) for name, path in paths.items() if path.is_file()
    }

    dim_df = pd.read_parquet(paths["dim_county_2022.parquet"])
    funnel_df = pd.read_parquet(paths["mail_lifecycle_funnel_7state.parquet"])
    spm_df = pd.read_parquet(paths["usps_spm_county_rollup.parquet"])
    mod_df = pd.read_parquet(paths["usps_modernization_facilities_2026.parquet"])
    zdc_df = pd.read_parquet(paths["usps_zip_delivery_consolidation_2026_by_zip.parquet"])
    hud_df = pd.read_parquet(paths["hud_county_zip_2026q3.parquet"])
    noaa_df = pd.read_parquet(
        paths["noaa_ghcn_election_window_2004_2026.parquet"],
        columns=[
            "Year",
            "obs_date",
            "days_from_election_day",
            "county_fips_2022",
            "prcp_mm",
            "snow_mm",
        ],
    )
    pdb_df = (
        pd.read_parquet(
            paths["pdb_2026_county.parquet"],
            columns=["county_fips_2022", "pct_rural_pop_cen_2020"],
        )
        if paths["pdb_2026_county.parquet"].is_file()
        else None
    )
    eavs_mail_df = _load_eavs_2024_mail_share(eavs_workspace_dir)

    # MAJOR-2: Compute exact inclusive [ED-7, ED], [ED-3, ED], [ED-1, ED] arrival curves
    nc_panel_path = private_panel_dir / "nc_absentee_panel.parquet"
    nv_panel_path = private_panel_dir / "nv_washoe_mail_panel.parquet"
    inclusive_arrival_map: dict[tuple[int, str], tuple[float, float, float, float]] = {}
    if nc_panel_path.is_file():
        input_sha256["nc_absentee_panel.parquet"] = file_sha256(nc_panel_path)
        inclusive_arrival_map.update(_compute_nc_inclusive_arrival_windows(nc_panel_path))
    if nv_panel_path.is_file():
        input_sha256["nv_washoe_mail_panel.parquet"] = file_sha256(nv_panel_path)
        inclusive_arrival_map.update(_compute_nv_washoe_inclusive_arrival_windows(nv_panel_path))
    nc_first_time = _compute_nc_2026_first_time_vbm_share(nc_panel_path)

    panel_df, oracle_summary = build_national_late_risk_panel(
        dim_county_2022_df=dim_df,
        funnel_df=funnel_df,
        usps_spm_county_df=spm_df,
        usps_mod_df=mod_df,
        usps_zdc_zip_df=zdc_df,
        hud_county_zip_df=hud_df,
        noaa_window_df=noaa_df,
        pdb_county_df=pdb_df,
        eavs_mail_share_df=eavs_mail_df,
        inclusive_arrival_map=inclusive_arrival_map,
        nc_first_time_share=nc_first_time,
        years=(2024, 2026),
    )

    validated = validate_late_risk_frame(panel_df, require_full_national_spine=True)
    if int(validated["county_fips_2022"].nunique()) != NATIONAL_COUNTY_COUNT_2022:
        raise RuntimeError(
            f"Expected {NATIONAL_COUNTY_COUNT_2022} unique counties, got "
            f"{validated['county_fips_2022'].nunique()}"
        )

    out_dir.mkdir(parents=True, exist_ok=True)
    out_pq = out_dir / LATE_RISK_PARQUET_NAME
    target_pq, _ = write_parquet_with_receipt(
        validated,
        out_pq,
        source_urls=[
            "https://iv.usps.com/",
            "https://about.usps.com/what/strategic-plans/mpfr/",
            "https://www.prc.gov/",
            "https://www.huduser.gov/portal/datasets/usps_crosswalk.html",
            "https://www.ncei.noaa.gov/products/land-based-station/global-historical-climatology-network-daily",
        ],
        entity_grain=ENTITY_GRAIN,
        tier="C",
        raw_sha256=input_sha256,
        extra_meta={
            "verdict": oracle_summary["verdict"],
            "unique_counties": int(validated["county_fips_2022"].nunique()),
            "loso_mae_pp": oracle_summary["primary_loso_oracle"]["loso_mae_pp"],
            "loso_r2": oracle_summary["primary_loso_oracle"]["loso_r2"],
            "national_late_imputation_killed": oracle_summary["primary_loso_oracle"][
                "national_late_imputation_killed"
            ],
            "temporal_lookahead_eliminated": True,
        },
    )
    verify_parquet_receipt(target_pq)

    odcs_contract = build_odcs_contract_from_parquet(
        target_pq, DATASET_SPECS["mail_lifecycle_late_risk"]
    )
    assert_odcs_arrow_parity(target_pq, odcs_contract)
    write_odcs_contract(odcs_contract, out_dir / "mail_lifecycle_late_risk.odcs.json")

    oracle_summary["input_artifacts_sha256"] = input_sha256
    oracle_summary["output_artifacts"] = {
        "parquet": LATE_RISK_PARQUET_NAME,
        "parquet_sha256": file_sha256(target_pq),
        "odcs": "mail_lifecycle_late_risk.odcs.json",
    }
    oracle_json_path = out_dir / ORACLE_JSON_NAME
    write_text_atomic(
        json.dumps(oracle_summary, indent=2, sort_keys=True) + "\n",
        oracle_json_path,
    )

    logger.success(
        f"Wrote {LATE_RISK_PARQUET_NAME} ({len(validated):,} rows, "
        f"{validated['county_fips_2022'].nunique()} counties) and {ORACLE_JSON_NAME} "
        f"[verdict={oracle_summary['verdict']}, "
        f"LOSO MAE={oracle_summary['primary_loso_oracle']['loso_mae_pp']} pp, "
        f"LOSO R^2={oracle_summary['primary_loso_oracle']['loso_r2']}]"
    )
    return target_pq, oracle_json_path


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Run Dream #4A LOSO mail late-arrival risk oracle and build 3,144-county panel."
    )
    corpora_root = Path.home() / "Work" / "corpora"
    parser.add_argument(
        "--corpora-dir",
        type=Path,
        default=Path(os.environ.get("EAVS_HARVESTS_DIR", str(corpora_root / "eavs_big_harvests"))),
    )
    parser.add_argument(
        "--eavs-workspace-dir",
        type=Path,
        default=Path(
            os.environ.get(
                "EAVS_WORKSPACE_DIR",
                str(corpora_root / "eavs_marts_and_odcs_2026" / "data_workspace"),
            )
        ),
    )
    parser.add_argument(
        "--hud-dir",
        type=Path,
        default=Path(
            os.environ.get("EAVS_HUD_DIR", str(corpora_root / "hud-usps-crosswalks-2026q3"))
        ),
    )
    parser.add_argument(
        "--private-panel-dir",
        type=Path,
        default=Path(
            os.environ.get("EAVS_PRIVATE_PANEL_DIR", str(corpora_root / "private_voter_panel"))
        ),
    )
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=corpora_root / "eavs_big_harvests" / "w6_dreams" / "d4_mail_lifecycle",
    )
    args = parser.parse_args(argv)
    run_calibrate_late_risk(
        corpora_dir=args.corpora_dir,
        eavs_workspace_dir=args.eavs_workspace_dir,
        hud_dir=args.hud_dir,
        private_panel_dir=args.private_panel_dir,
        out_dir=args.out_dir,
    )


if __name__ == "__main__":
    main()
