"""Wave 2 Stream W2-D2: Dream #2 Harmonizer Runner & Blind ALFIN Calibration Oracle.

Builds and verifies both L2/L3 Dream #2 Parquets:
  - ``county_election_budgets_harmonized.parquet``
  - ``election_vendor_checkbooks.parquet``

Then runs an honest, leakage-free blind calibration oracle evaluating whether Census ALFIN
Code 89 (General Government NEC) + total direct general expenditure + county covariates can
reliably predict 4-year cycle-smoothed per-active-voter county election operating spending
across overlapping 2012-2017 Mohr + 2017-2023 CA SCO + 2012-2023 NY OSC panels under BOTH:
  1. 5-fold grouped-by-county CV (all years of a county stay strictly in train or test)
  2. Leave-One-State-Out (LOSO) CV across every state with >= 10 complete 4-year counties

Hard KILL Gate (strictly evaluated in original per-active-voter USD space, NEVER raw total
dollars and NEVER log-space R^2):
  - KILL ALFIN-imputed national county election spending if grouped-county OR LOSO R^2 < 0.70
    OR MAPE > 25% (0.25).
  - When KILL trips, set ``alfin_national_imputation_killed = True`` in
    ``w2_d2_calibration_oracle.json`` and publish ALFIN strictly as a county fiscal-capacity
    denominator (``election_share_of_county_budget``) with zero imputed national county
    election dollars.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from dataclasses import asdict, dataclass
import json
from pathlib import Path
from typing import Any, Literal

from loguru import logger
import numpy as np
import pandas as pd
import pyarrow.parquet as pq

from companions.common import (
    assert_disk_headroom,
    assert_entity_grain_pii_clean,
    verify_parquet_receipt,
)
from companions.finance import budget_harmonizer
from companions.odcs import assert_concept_type_consistency, assert_odcs_arrow_parity
from eavs.io import file_sha256, write_text_atomic

DEFAULT_FEATURE_COLS: tuple[str, ...] = (
    "log_alfin_code89_per_active_voter",
    "log_alfin_total_exp_per_active_voter",
    "code89_share_of_total_exp",
    "log_eavs_active_voters",
    "eavs_mail_share",
    "rucc_2013",
    "log_med_hhd_inc",
    "alfin_survey_kind_is_census5yr",
)

ALL_UNITS_FEATURE_COLS: tuple[str, ...] = (
    "log_alfin_all_code89_per_active_voter",
    "log_alfin_all_total_exp_per_active_voter",
    "all_code89_share_of_total_exp",
    "log_eavs_active_voters",
    "eavs_mail_share",
    "rucc_2013",
    "log_med_hhd_inc",
    "alfin_survey_kind_is_census5yr",
)

DEFAULT_R2_FLOOR: float = 0.70
DEFAULT_MAPE_CEILING: float = 0.25
DEFAULT_RANDOM_SEED: int = 20260401
DEFAULT_RIDGE_ALPHA: float = 1.0


@dataclass(frozen=True)
class FinanceKillGateResult:
    """Blind grouped-county and LOSO calibration metrics plus hard KILL-gate verdict."""

    grouped_county_r2: float
    grouped_county_mape: float
    loso_r2: float
    loso_mape: float
    n_counties: int
    n_states: int
    n_cycle4_obs: int
    kill_gate_passed: bool
    alfin_national_imputation_killed: bool
    fallback_mode: str
    eval_states: tuple[str, ...] = ()
    per_state_loso: tuple[dict[str, Any], ...] = ()


def _svd_ridge_fit_predict(
    x_train: np.ndarray,
    y_train: np.ndarray,
    x_test: np.ndarray,
    *,
    ridge_alpha: float = DEFAULT_RIDGE_ALPHA,
    log_target: bool = False,
    add_quadratic: bool = False,
) -> np.ndarray:
    """Fit SVD-based Ridge regression strictly on training fold statistics (zero leakage).

    Uses ``np.linalg.svd`` rather than forming ``X.T @ X`` directly for better numerical
    conditioning and zero Apple Accelerate BLAS spurious matmul warnings.
    """
    # Compute training-only column medians for missing feature imputation.
    with np.errstate(all="ignore"):
        col_med = np.nanmedian(x_train, axis=0)
    col_med = np.where(np.isfinite(col_med), col_med, 0.0)

    xtr = np.where(np.isfinite(x_train), x_train, col_med)
    xte = np.where(np.isfinite(x_test), x_test, col_med)

    mu = np.mean(xtr, axis=0)
    sd = np.std(xtr, axis=0)
    sd = np.where(sd < 1e-12, 1.0, sd)
    ztr = (xtr - mu) / sd
    zte = (xte - mu) / sd

    if add_quadratic:
        ztr = np.hstack([ztr, ztr * ztr])
        zte = np.hstack([zte, zte * zte])
        q_mu = np.mean(ztr, axis=0)
        q_sd = np.std(ztr, axis=0)
        q_sd = np.where(q_sd < 1e-12, 1.0, q_sd)
        ztr = (ztr - q_mu) / q_sd
        zte = (zte - q_mu) / q_sd

    target = np.log(np.maximum(y_train, 1e-9)) if log_target else y_train.astype("float64")
    t_mean = float(np.mean(target))
    t_centered = target - t_mean

    # SVD of centered standardized design matrix Z = U diag(s) Vt; unpenalized intercept = t_mean.
    u, s, vt = np.linalg.svd(ztr, full_matrices=False)
    denom = (s * s) + float(ridge_alpha)
    shrink = np.where(denom > 0.0, s / denom, 0.0)
    ut_t = np.einsum("ij,i->j", u, t_centered)
    coef = np.einsum("ji,j->i", vt, shrink * ut_t)

    pred_train = t_mean + np.einsum("ij,j->i", ztr, coef)
    pred_test = t_mean + np.einsum("ij,j->i", zte, coef)

    if log_target:
        resid = target - pred_train
        # Duan smearing retransformation strictly estimated from training residuals.
        smear = float(np.mean(np.exp(np.clip(resid, -20.0, 20.0))))
        return np.exp(np.clip(pred_test, -20.0, 20.0)) * smear
    return pred_test


def _compute_regression_metrics(y_true: np.ndarray, y_pred: np.ndarray) -> tuple[float, float]:
    """Compute R^2 and MAPE strictly in original per-active-voter USD space."""
    y = np.asarray(y_true, dtype="float64")
    yhat = np.asarray(y_pred, dtype="float64")
    if len(y) == 0:
        return float("nan"), float("nan")
    ss_res = float(np.sum((y - yhat) ** 2))
    ss_tot = float(np.sum((y - float(np.mean(y))) ** 2))
    r2 = float(1.0 - ss_res / ss_tot) if ss_tot > 0.0 else float("nan")
    pos = y > 0.0
    mape = float(np.mean(np.abs(y[pos] - yhat[pos]) / y[pos])) if np.any(pos) else float("nan")
    return r2, mape


def evaluate_alfin_kill_gate(
    cal_df: pd.DataFrame,
    *,
    target_col: str = "cycle4_operating_spend_per_active_voter",
    feature_cols: Sequence[str] = DEFAULT_FEATURE_COLS,
    n_county_folds: int = 5,
    min_state_counties: int = 10,
    random_seed: int = DEFAULT_RANDOM_SEED,
    ridge_alpha: float = DEFAULT_RIDGE_ALPHA,
    log_target: bool = False,
    add_quadratic: bool = False,
    r2_floor: float = DEFAULT_R2_FLOOR,
    mape_ceiling: float = DEFAULT_MAPE_CEILING,
) -> tuple[FinanceKillGateResult, pd.DataFrame]:
    """Run BOTH grouped-by-county K-fold CV and Leave-One-State-Out (LOSO) CV.

    Splits:
    1. Grouped-by-county CV: strictly grouped on ``county_fips_2022`` so every year for a
       county stays in train or test (zero county-year leakage).
    2. Leave-One-State-Out (LOSO) CV: strictly grouped on ``State_Abbr`` across every state
       with ``>= min_state_counties`` complete 4-year counties.

    Scoring & KILL Rule:
    - Computed strictly in original per-active-voter USD space (never log-space R^2 and never
      raw total dollars).
    - ``kill_gate_passed = (grouped_county_r2 >= r2_floor and
      grouped_county_mape <= mape_ceiling and loso_r2 >= r2_floor and
      loso_mape <= mape_ceiling)``.
    """
    required = {"county_fips_2022", "State_Abbr", target_col, *feature_cols}
    missing = sorted(required - set(cal_df.columns))
    if missing:
        raise ValueError(f"Calibration frame missing required column(s): {', '.join(missing)}")

    df = cal_df.copy()
    df[target_col] = pd.to_numeric(df[target_col], errors="coerce").astype("float64")
    df = df[
        df["county_fips_2022"].notna()
        & df["State_Abbr"].notna()
        & df[target_col].notna()
        & (df[target_col] > 0.0)
    ].reset_index(drop=True)

    if df.empty:
        raise ValueError("Calibration frame has zero valid positive target observations.")

    x_mat = (
        df.loc[:, list(feature_cols)]
        .apply(pd.to_numeric, errors="coerce")
        .to_numpy(dtype="float64")
    )
    y_vec = df[target_col].to_numpy(dtype="float64")
    counties = df["county_fips_2022"].astype(str).to_numpy()
    states = df["State_Abbr"].astype(str).to_numpy()

    uniq_counties = np.sort(np.unique(counties))
    n_counties = int(len(uniq_counties))
    n_states = int(len(np.unique(states)))
    if n_counties < n_county_folds:
        raise ValueError(
            f"Need at least {n_county_folds} distinct counties for grouped CV, got {n_counties}."
        )

    # 1. Deterministic 5-fold grouped-by-county CV (zero county-year leakage).
    rng = np.random.default_rng(random_seed)
    perm_counties = rng.permutation(uniq_counties)
    fold_by_county = {str(c): int(i % n_county_folds) for i, c in enumerate(perm_counties)}
    county_fold_ids = np.array([fold_by_county[c] for c in counties], dtype="int64")

    yhat_grouped = np.full(len(y_vec), np.nan, dtype="float64")
    for fold in range(n_county_folds):
        te = county_fold_ids == fold
        tr = ~te
        yhat_grouped[te] = _svd_ridge_fit_predict(
            x_mat[tr],
            y_vec[tr],
            x_mat[te],
            ridge_alpha=ridge_alpha,
            log_target=log_target,
            add_quadratic=add_quadratic,
        )
    grouped_r2, grouped_mape = _compute_regression_metrics(y_vec, yhat_grouped)

    # 2. Leave-One-State-Out (LOSO) CV over states with >= min_state_counties distinct counties.
    state_county_counts = df.groupby("State_Abbr")["county_fips_2022"].nunique()
    eval_states = tuple(
        sorted(str(s) for s in state_county_counts[state_county_counts >= min_state_counties].index)
    )
    if len(eval_states) < 2:
        raise ValueError(
            f"Need at least 2 states with >= {min_state_counties} counties for LOSO CV, "
            f"found {list(eval_states)}."
        )

    yhat_loso = np.full(len(y_vec), np.nan, dtype="float64")
    per_state_rows: list[dict[str, Any]] = []
    for st in eval_states:
        te = states == st
        tr = ~te
        preds_st = _svd_ridge_fit_predict(
            x_mat[tr],
            y_vec[tr],
            x_mat[te],
            ridge_alpha=ridge_alpha,
            log_target=log_target,
            add_quadratic=add_quadratic,
        )
        yhat_loso[te] = preds_st
        st_r2, st_mape = _compute_regression_metrics(y_vec[te], preds_st)
        per_state_rows.append(
            {
                "State_Abbr": st,
                "n_obs": int(np.sum(te)),
                "n_counties": int(state_county_counts[st]),
                "y_mean_usd": round(float(np.mean(y_vec[te])), 4),
                "y_hat_mean_usd": round(float(np.mean(preds_st)), 4),
                "loso_r2": round(st_r2, 6),
                "loso_mape": round(st_mape, 6),
            }
        )

    loso_mask = np.isfinite(yhat_loso)
    loso_r2, loso_mape = _compute_regression_metrics(y_vec[loso_mask], yhat_loso[loso_mask])

    kill_gate_passed = bool(
        np.isfinite(grouped_r2)
        and np.isfinite(grouped_mape)
        and np.isfinite(loso_r2)
        and np.isfinite(loso_mape)
        and grouped_r2 >= r2_floor
        and grouped_mape <= mape_ceiling
        and loso_r2 >= r2_floor
        and loso_mape <= mape_ceiling
    )
    fallback_mode = (
        "calibrated_enabled" if kill_gate_passed else "direct_coa_and_alfin_denominator_only"
    )

    result = FinanceKillGateResult(
        grouped_county_r2=float(grouped_r2),
        grouped_county_mape=float(grouped_mape),
        loso_r2=float(loso_r2),
        loso_mape=float(loso_mape),
        n_counties=n_counties,
        n_states=n_states,
        n_cycle4_obs=int(len(y_vec)),
        kill_gate_passed=kill_gate_passed,
        alfin_national_imputation_killed=not kill_gate_passed,
        fallback_mode=fallback_mode,
        eval_states=eval_states,
        per_state_loso=tuple(per_state_rows),
    )

    preds_df = pd.DataFrame(
        {
            "Year": df["Year"] if "Year" in df.columns else pd.Series(pd.NA, index=df.index),
            "State_Abbr": df["State_Abbr"],
            "county_fips_2022": df["county_fips_2022"],
            "source_system": (
                df["source_system"]
                if "source_system" in df.columns
                else pd.Series("unknown", index=df.index)
            ),
            "county_fold_id": county_fold_ids,
            "y_true": y_vec,
            "y_hat_grouped_county": yhat_grouped,
            "y_hat_loso": yhat_loso,
        }
    )
    return result, preds_df


def build_cycle4_calibration_frame(
    mohr_general_path: Path,
    mohr_opcap_path: Path,
    ca_sco_annual_path: Path,
    alfin_units_path: Path,
    eavs_timeseries_path: Path,
    eavs_geo_bridge_path: Path,
    *,
    state_comptrollers_path: Path | None = None,
    dim_county_2022_path: Path | None = None,
    pdb_county_path: Path | None = None,
    mode: Literal["operating", "total"] = "operating",
    min_cycle_years: int = 4,
    harmonized_df: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Build leakage-free 4-year cycle-smoothed per-active-voter panel across 2012-2023."""
    ts_schema_names = set(pq.ParquetFile(eavs_timeseries_path).schema_arrow.names)
    ts_cols = [
        c
        for c in (
            "eavs_row_id",
            "Year",
            "State_Abbr",
            "regist_actv",
            "regist_tot",
            "turnout_tot",
            "turnout_mail",
            "turnout_allmail",
            "mail_count",
        )
        if c in ts_schema_names
    ]
    gb_schema_names = set(pq.ParquetFile(eavs_geo_bridge_path).schema_arrow.names)
    gb_cols = [
        c
        for c in ("eavs_row_id", "county_fips_2022", "regist_tot_jump_flag")
        if c in gb_schema_names
    ]
    eavs_county_df = budget_harmonizer.build_eavs_county_voter_panel(
        pd.read_parquet(eavs_timeseries_path, columns=ts_cols),
        pd.read_parquet(eavs_geo_bridge_path, columns=gb_cols),
    )

    mg_df = pd.read_parquet(mohr_general_path)
    alfin_raw = pd.read_parquet(alfin_units_path)
    dim_df = pd.read_parquet(dim_county_2022_path) if dim_county_2022_path else None

    if harmonized_df is None:
        mo_df = pd.read_parquet(mohr_opcap_path)
        ca_df = pd.read_parquet(ca_sco_annual_path)
        sc_df = pd.read_parquet(state_comptrollers_path) if state_comptrollers_path else None
        harmonized_df = budget_harmonizer.build_county_election_budgets_harmonized(
            mohr_general_df=mg_df,
            mohr_opcap_df=mo_df,
            ca_sco_df=ca_df,
            state_comptrollers_df=sc_df,
            alfin_units_df=alfin_raw,
            eavs_county_df=eavs_county_df,
            dim_county_2022_df=dim_df,
        )

    # Filter strictly to clean, unquarantined election_only actual expenditures with complete
    # 4-year cycles in the 2012-2023 ALFIN overlap window (excludes NYC 36061 5-borough rows,
    # >10x cross-source transcription outliers, and EAVS denominator jump/inversion anomalies).
    dq_ok = (
        harmonized_df["data_quality_flag"].isna()
        if "data_quality_flag" in harmonized_df.columns
        else pd.Series(True, index=harmonized_df.index)
    )
    eavs_ok = (
        ~harmonized_df["eavs_denominator_anomaly_flag"].fillna(False).astype(bool)
        if "eavs_denominator_anomaly_flag" in harmonized_df.columns
        else pd.Series(True, index=harmonized_df.index)
    )
    base = harmonized_df[
        (harmonized_df["coa_scope_grade"] == "election_only")
        & (harmonized_df["spend_basis"] == "actual_expenditure")
        & (harmonized_df["cycle4_years_observed"] >= min_cycle_years)
        & (harmonized_df["Year"] >= 2012)
        & (harmonized_df["Year"] <= 2023)
        & dq_ok
        & eavs_ok
    ].copy()

    if mode == "operating":
        sub = base[
            base["source_system"].isin({"mohr_mit_opcap", "ny_osc_st3"})
            & (base["cost_class"] == "split_op_cap")
            & base["cycle4_operating_spend_per_active_voter"].notna()
            & (base["cycle4_operating_spend_per_active_voter"] > 0.0)
        ].copy()
        # Prefer authoritative NY OSC ST-3 over any overlapping source for (Year, county).
        prio = {"ny_osc_st3": 1, "mohr_mit_opcap": 2}
    else:
        sub = base[
            base["source_system"].isin({"mohr_general", "ca_sco", "ny_osc_st3"})
            & base["cycle4_total_spend_per_active_voter"].notna()
            & (base["cycle4_total_spend_per_active_voter"] > 0.0)
        ].copy()
        prio = {"ny_osc_st3": 1, "ca_sco": 1, "mohr_general": 2}

    sub["_prio"] = sub["source_system"].map(prio).fillna(99)
    sub = (
        sub.sort_values(["Year", "county_fips_2022", "_prio"])
        .drop_duplicates(subset=["Year", "county_fips_2022"], keep="first")
        .drop(columns=["_prio"])
    )

    # Attach all-local-units ALFIN columns alongside county-gov ALFIN for sensitivity audits.
    au_all = alfin_raw[alfin_raw["county_fips_2022"].notna()][
        ["Year", "county_fips_2022", "code_89_total_usd", "total_general_expenditure_usd"]
    ].drop_duplicates(subset=["Year", "county_fips_2022"])
    sub = sub.merge(au_all, on=["Year", "county_fips_2022"], how="inner")

    # Attach EAVS mail share on nearest prior even EAVS year.
    ev_mail = eavs_county_df[["Year", "county_fips_2022", "eavs_mail_share"]].rename(
        columns={"Year": "_eavs_yr"}
    )
    sub["_eavs_yr"] = sub["Year"].apply(
        lambda y: min(2024, int(y) if int(y) % 2 == 0 else int(y) - 1)
    )
    sub = sub.merge(ev_mail, on=["_eavs_yr", "county_fips_2022"], how="left").drop(
        columns=["_eavs_yr"]
    )

    # Attach RUCC 2013 from Mohr general finance (county-invariant code).
    if "rucc_2013" in mg_df.columns:
        rucc_df = (
            mg_df[mg_df["county_fips_2022"].notna() & mg_df["rucc_2013"].notna()]
            .groupby("county_fips_2022", as_index=False)["rucc_2013"]
            .first()
        )
        sub = sub.merge(rucc_df, on="county_fips_2022", how="left")
    else:
        sub["rucc_2013"] = np.nan

    # Attach median household income from Census PDB county file if available.
    if pdb_county_path is not None and Path(pdb_county_path).is_file():
        pdb_df = pd.read_parquet(
            pdb_county_path, columns=["county_fips_2022", "med_hhd_inc_acs_20_24"]
        ).drop_duplicates(subset=["county_fips_2022"])
        sub = sub.merge(pdb_df, on="county_fips_2022", how="left")
    else:
        sub["med_hhd_inc_acs_20_24"] = np.nan

    # Require valid positive ALFIN denominator (and budget share < 1.0) & positive active voters.
    sub = sub[
        sub["alfin_code89_general_gov_usd"].notna()
        & (sub["alfin_code89_general_gov_usd"] > 0.0)
        & sub["alfin_total_direct_exp_usd"].notna()
        & (sub["alfin_total_direct_exp_usd"] > 0.0)
        & sub["election_share_of_county_budget"].notna()
        & (sub["election_share_of_county_budget"] < 1.0)
        & sub["eavs_active_voters"].notna()
        & (sub["eavs_active_voters"] > 0.0)
    ].copy()

    actv = sub["eavs_active_voters"].astype("float64")
    c89 = sub["alfin_code89_general_gov_usd"].astype("float64")
    tot_exp = sub["alfin_total_direct_exp_usd"].astype("float64")
    all_c89 = pd.to_numeric(sub["code_89_total_usd"], errors="coerce").clip(lower=0.0)
    all_tot = pd.to_numeric(sub["total_general_expenditure_usd"], errors="coerce").where(
        lambda s: s > 0.0, np.nan
    )

    sub["log_alfin_code89_per_active_voter"] = np.log1p(np.maximum(c89 / actv, 0.0))
    sub["log_alfin_total_exp_per_active_voter"] = np.log1p(np.maximum(tot_exp / actv, 0.0))
    sub["code89_share_of_total_exp"] = c89 / tot_exp
    sub["log_alfin_all_code89_per_active_voter"] = np.log1p(np.maximum(all_c89 / actv, 0.0))
    sub["log_alfin_all_total_exp_per_active_voter"] = np.log1p(np.maximum(all_tot / actv, 0.0))
    sub["all_code89_share_of_total_exp"] = all_c89 / all_tot
    sub["log_eavs_active_voters"] = np.log1p(actv)
    sub["rucc_2013"] = pd.to_numeric(sub["rucc_2013"], errors="coerce").astype("float64")
    sub["log_med_hhd_inc"] = np.log1p(
        pd.to_numeric(sub["med_hhd_inc_acs_20_24"], errors="coerce").clip(lower=0.0)
    )
    sub["alfin_survey_kind_is_census5yr"] = (
        sub["alfin_survey_kind"].astype(str) == "census_5yr"
    ).astype("float64")

    return sub.sort_values(["State_Abbr", "county_fips_2022", "Year"]).reset_index(drop=True)


def _raw_dollars_scale_trap_diagnostic(cal_df: pd.DataFrame) -> dict[str, Any]:
    """Negative control showing how raw total dollars inflate R^2 via population scale."""
    df = cal_df[
        cal_df["cycle4_operating_spend_usd"].notna()
        & (cal_df["cycle4_operating_spend_usd"] > 0.0)
        & cal_df["alfin_code89_general_gov_usd"].notna()
        & cal_df["alfin_total_direct_exp_usd"].notna()
    ].copy()
    if df.empty:
        return {}
    df["annualized_raw_operating_usd"] = df["cycle4_operating_spend_usd"] / 4.0
    res, _ = evaluate_alfin_kill_gate(
        df,
        target_col="annualized_raw_operating_usd",
        feature_cols=(
            "alfin_code89_general_gov_usd",
            "alfin_total_direct_exp_usd",
            "eavs_active_voters",
        ),
        r2_floor=DEFAULT_R2_FLOOR,
        mape_ceiling=DEFAULT_MAPE_CEILING,
    )
    return {
        "purpose": (
            "Negative control ONLY (never used for KILL gate): demonstrates how regressing raw "
            "total USD on raw ALFIN dollars and active voters inflates R^2 via county population "
            "scale even when per-active-voter operating spend fails both grouped-county and LOSO."
        ),
        "raw_total_usd_grouped_county_r2": round(res.grouped_county_r2, 6),
        "raw_total_usd_grouped_county_mape": round(res.grouped_county_mape, 6),
        "raw_total_usd_loso_r2": round(res.loso_r2, 6),
        "raw_total_usd_loso_mape": round(res.loso_mape, 6),
    }


def _serialize_gate(res: FinanceKillGateResult) -> dict[str, Any]:
    d = asdict(res)
    for k in ("grouped_county_r2", "grouped_county_mape", "loso_r2", "loso_mape"):
        d[k] = round(float(d[k]), 6)
    d["eval_states"] = list(res.eval_states)
    d["per_state_loso"] = list(res.per_state_loso)
    return d


def run_w2_d2_pipeline(
    *,
    output_dir: Path,
    mohr_general_path: Path,
    mohr_opcap_path: Path,
    ca_sco_path: Path,
    state_comptrollers_path: Path,
    alfin_units_path: Path,
    vendor_checkbooks_path: Path,
    eavs_timeseries_path: Path,
    eavs_geo_bridge_path: Path,
    dim_county_2022_path: Path,
    mi_wa_va_rollup_path: Path | None = None,
    mi_wa_va_actuals_path: Path | None = None,
    vendor_checkbooks_v2_path: Path | None = None,
    pdb_county_path: Path | None = None,
) -> dict[str, Any]:
    """Build verified Dream #2 L2/L3 Parquets and emit ``w2_d2_calibration_oracle.json``."""
    out_root = Path(output_dir).resolve()
    out_root.mkdir(parents=True, exist_ok=True)
    free_gib_start = assert_disk_headroom(out_root)

    # 1. Build and verify both L2/L3 Parquet tables.
    build_res = budget_harmonizer.build_budget_harmonizer_outputs(
        output_dir=out_root,
        mohr_general_path=mohr_general_path,
        mohr_opcap_path=mohr_opcap_path,
        ca_sco_path=ca_sco_path,
        state_comptrollers_path=state_comptrollers_path,
        mi_wa_va_rollup_path=mi_wa_va_rollup_path,
        mi_wa_va_actuals_path=mi_wa_va_actuals_path,
        alfin_units_path=alfin_units_path,
        vendor_checkbooks_path=vendor_checkbooks_path,
        vendor_checkbooks_v2_path=vendor_checkbooks_v2_path,
        eavs_timeseries_path=eavs_timeseries_path,
        eavs_geo_bridge_path=eavs_geo_bridge_path,
        dim_county_2022_path=dim_county_2022_path,
    )

    budgets_df = pd.read_parquet(build_res.budgets_parquet_path)
    vendors_df = pd.read_parquet(build_res.vendors_parquet_path)

    budgets_receipt = verify_parquet_receipt(build_res.budgets_parquet_path)
    vendors_receipt = verify_parquet_receipt(build_res.vendors_parquet_path)
    assert_entity_grain_pii_clean(
        budgets_df, entity_grain="voter_aggregate", context="county_election_budgets_harmonized"
    )
    assert_entity_grain_pii_clean(
        vendors_df, entity_grain="voter_aggregate", context="election_vendor_checkbooks"
    )
    budgets_contract = json.loads(build_res.budgets_odcs_path.read_text(encoding="utf-8"))
    vendors_contract = json.loads(build_res.vendors_odcs_path.read_text(encoding="utf-8"))
    assert_odcs_arrow_parity(build_res.budgets_parquet_path, budgets_contract)
    assert_odcs_arrow_parity(build_res.vendors_parquet_path, vendors_contract)
    assert_concept_type_consistency([budgets_contract, vendors_contract])

    # 2. Build leakage-free 4-year cycle calibration panels and run honest blind CV oracle.
    primary_op_df = build_cycle4_calibration_frame(
        mohr_general_path=mohr_general_path,
        mohr_opcap_path=mohr_opcap_path,
        ca_sco_annual_path=ca_sco_path,
        alfin_units_path=alfin_units_path,
        eavs_timeseries_path=eavs_timeseries_path,
        eavs_geo_bridge_path=eavs_geo_bridge_path,
        state_comptrollers_path=state_comptrollers_path,
        dim_county_2022_path=dim_county_2022_path,
        pdb_county_path=pdb_county_path,
        mode="operating",
        harmonized_df=budgets_df,
    )
    secondary_tot_df = build_cycle4_calibration_frame(
        mohr_general_path=mohr_general_path,
        mohr_opcap_path=mohr_opcap_path,
        ca_sco_annual_path=ca_sco_path,
        alfin_units_path=alfin_units_path,
        eavs_timeseries_path=eavs_timeseries_path,
        eavs_geo_bridge_path=eavs_geo_bridge_path,
        state_comptrollers_path=state_comptrollers_path,
        dim_county_2022_path=dim_county_2022_path,
        pdb_county_path=pdb_county_path,
        mode="total",
        harmonized_df=budgets_df,
    )

    primary_linear, _ = evaluate_alfin_kill_gate(
        primary_op_df,
        target_col="cycle4_operating_spend_per_active_voter",
        feature_cols=DEFAULT_FEATURE_COLS,
        log_target=False,
    )
    primary_log, _ = evaluate_alfin_kill_gate(
        primary_op_df,
        target_col="cycle4_operating_spend_per_active_voter",
        feature_cols=DEFAULT_FEATURE_COLS,
        log_target=True,
    )
    primary_all_units, _ = evaluate_alfin_kill_gate(
        primary_op_df,
        target_col="cycle4_operating_spend_per_active_voter",
        feature_cols=ALL_UNITS_FEATURE_COLS,
        log_target=False,
    )
    primary_quad, _ = evaluate_alfin_kill_gate(
        primary_op_df,
        target_col="cycle4_operating_spend_per_active_voter",
        feature_cols=DEFAULT_FEATURE_COLS,
        log_target=False,
        add_quadratic=True,
    )

    secondary_linear, _ = evaluate_alfin_kill_gate(
        secondary_tot_df,
        target_col="cycle4_total_spend_per_active_voter",
        feature_cols=DEFAULT_FEATURE_COLS,
        log_target=False,
    )
    secondary_log, _ = evaluate_alfin_kill_gate(
        secondary_tot_df,
        target_col="cycle4_total_spend_per_active_voter",
        feature_cols=DEFAULT_FEATURE_COLS,
        log_target=True,
    )

    # Governing KILL decision: require primary operating-only panel to pass BOTH grouped-county
    # and LOSO thresholds; also confirm no sensitivity variant clears the bar.
    any_passed = any(
        r.kill_gate_passed
        for r in (
            primary_linear,
            primary_log,
            primary_all_units,
            primary_quad,
            secondary_linear,
            secondary_log,
        )
    )
    governing_passed = bool(primary_linear.kill_gate_passed)
    alfin_killed = not governing_passed

    input_hashes: dict[str, str] = {}
    for p in (
        mohr_general_path,
        mohr_opcap_path,
        ca_sco_path,
        state_comptrollers_path,
        alfin_units_path,
        vendor_checkbooks_path,
        eavs_timeseries_path,
        eavs_geo_bridge_path,
        dim_county_2022_path,
    ):
        input_hashes[Path(p).name] = file_sha256(Path(p))
    for opt_p in (mi_wa_va_rollup_path, mi_wa_va_actuals_path, vendor_checkbooks_v2_path):
        if opt_p is not None and Path(opt_p).is_file():
            input_hashes[Path(opt_p).name] = file_sha256(Path(opt_p))
    if pdb_county_path is not None and Path(pdb_county_path).is_file():
        input_hashes[Path(pdb_county_path).name] = file_sha256(Path(pdb_county_path))

    free_gib_end = assert_disk_headroom(out_root)
    oracle_payload: dict[str, Any] = {
        "stream": "W2-D2",
        "alfin_national_imputation_killed": alfin_killed,
        "kill_gate_passed": governing_passed,
        "any_sensitivity_variant_passed": any_passed,
        "fallback_mode": (
            "calibrated_enabled" if governing_passed else "direct_coa_and_alfin_denominator_only"
        ),
        "imputed_national_county_election_dollars_published": False,
        "kill_gate_thresholds": {
            "r2_floor": DEFAULT_R2_FLOOR,
            "mape_ceiling": DEFAULT_MAPE_CEILING,
            "n_county_folds": 5,
            "min_state_counties_loso": 10,
            "random_seed": DEFAULT_RANDOM_SEED,
        },
        "primary_operating_panel": {
            "target_col": "cycle4_operating_spend_per_active_voter",
            "sources": sorted(primary_op_df["source_system"].unique().tolist()),
            "year_range": [
                int(primary_op_df["Year"].min()),
                int(primary_op_df["Year"].max()),
            ],
            "source_row_counts": {
                str(k): int(v)
                for k, v in primary_op_df["source_system"].value_counts().sort_index().items()
            },
            "linear_ridge_county_gov_alfin": _serialize_gate(primary_linear),
            "sensitivity_variants": {
                "log_target_duan_smearing_ridge": {
                    "grouped_county_r2": round(primary_log.grouped_county_r2, 6),
                    "grouped_county_mape": round(primary_log.grouped_county_mape, 6),
                    "loso_r2": round(primary_log.loso_r2, 6),
                    "loso_mape": round(primary_log.loso_mape, 6),
                    "kill_gate_passed": primary_log.kill_gate_passed,
                },
                "all_local_units_alfin_ridge": {
                    "grouped_county_r2": round(primary_all_units.grouped_county_r2, 6),
                    "grouped_county_mape": round(primary_all_units.grouped_county_mape, 6),
                    "loso_r2": round(primary_all_units.loso_r2, 6),
                    "loso_mape": round(primary_all_units.loso_mape, 6),
                    "kill_gate_passed": primary_all_units.kill_gate_passed,
                },
                "quadratic_features_ridge": {
                    "grouped_county_r2": round(primary_quad.grouped_county_r2, 6),
                    "grouped_county_mape": round(primary_quad.grouped_county_mape, 6),
                    "loso_r2": round(primary_quad.loso_r2, 6),
                    "loso_mape": round(primary_quad.loso_mape, 6),
                    "kill_gate_passed": primary_quad.kill_gate_passed,
                },
            },
        },
        "secondary_total_spend_panel": {
            "target_col": "cycle4_total_spend_per_active_voter",
            "sources": sorted(secondary_tot_df["source_system"].unique().tolist()),
            "year_range": [
                int(secondary_tot_df["Year"].min()),
                int(secondary_tot_df["Year"].max()),
            ],
            "source_row_counts": {
                str(k): int(v)
                for k, v in secondary_tot_df["source_system"].value_counts().sort_index().items()
            },
            "linear_ridge_county_gov_alfin": _serialize_gate(secondary_linear),
            "log_target_duan_smearing_ridge": {
                "grouped_county_r2": round(secondary_log.grouped_county_r2, 6),
                "grouped_county_mape": round(secondary_log.grouped_county_mape, 6),
                "loso_r2": round(secondary_log.loso_r2, 6),
                "loso_mape": round(secondary_log.loso_mape, 6),
                "kill_gate_passed": secondary_log.kill_gate_passed,
            },
        },
        "raw_dollars_scale_trap_diagnostic": _raw_dollars_scale_trap_diagnostic(primary_op_df),
        "harmonized_outputs": {
            "county_election_budgets_harmonized": {
                "parquet": build_res.budgets_parquet_path.name,
                "odcs": build_res.budgets_odcs_path.name,
                "row_count": build_res.budgets_row_count,
                "col_count": int(len(budgets_df.columns)),
                "size_bytes": int(build_res.budgets_parquet_path.stat().st_size),
                "parquet_sha256": budgets_receipt["parquet_sha256"],
                "source_system_counts": build_res.source_system_counts,
                "coa_scope_counts": build_res.coa_scope_counts,
                "preferred_source_rows": int(budgets_df["is_preferred_source"].sum()),
                "headline_comparable_rows": int(budgets_df["is_headline_comparable"].sum()),
                "headline_duplicate_county_years": int(
                    budgets_df.loc[budgets_df["is_headline_comparable"]]
                    .duplicated(subset=["county_fips_2022", "Year"])
                    .sum()
                ),
                "data_quality_flag_counts": {
                    str(k): int(v)
                    for k, v in budgets_df["data_quality_flag"]
                    .dropna()
                    .value_counts()
                    .sort_index()
                    .items()
                },
                "eavs_denominator_anomaly_rows": int(
                    budgets_df["eavs_denominator_anomaly_flag"].sum()
                ),
                "election_share_gte_1_rows": int(
                    (budgets_df["election_share_of_county_budget"] >= 1.0).sum()
                ),
                "alfin_code89_zero_rows": int(
                    (budgets_df["alfin_code89_general_gov_usd"] == 0.0).sum()
                ),
                "cycle4_operating_per_voter_rows": int(
                    budgets_df["cycle4_operating_spend_per_active_voter"].notna().sum()
                ),
            },
            "election_vendor_checkbooks": {
                "parquet": build_res.vendors_parquet_path.name,
                "odcs": build_res.vendors_odcs_path.name,
                "row_count": build_res.vendors_row_count,
                "col_count": int(len(vendors_df.columns)),
                "size_bytes": int(build_res.vendors_parquet_path.stat().st_size),
                "parquet_sha256": vendors_receipt["parquet_sha256"],
                "award_or_paid_basis_counts": build_res.vendor_basis_counts,
                "product_category_counts": {
                    str(k): int(v)
                    for k, v in vendors_df["product_category"].value_counts().sort_index().items()
                },
                "liberty_vote_rows": int(
                    vendors_df["vendor_raw"].str.contains("LIBERTY", case=False, na=False).sum()
                ),
                "single_county_per_voter_rows": int(
                    vendors_df["vendor_usd_per_registered_voter"].notna().sum()
                ),
                "contract_term_years_populated_rows": int(
                    vendors_df["contract_term_years"].notna().sum()
                ),
                "annualized_per_voter_rows": int(
                    vendors_df["annualized_vendor_usd_per_registered_voter"].notna().sum()
                ),
                "nyc_multi_county_rows": int(
                    (
                        vendors_df["jurisdiction_fips"] == budget_harmonizer.NYC_MULTI_COUNTY_FIPS
                    ).sum()
                ),
            },
            "concept_type_consistency_ok": True,
            "odcs_arrow_parity_ok": True,
            "pii_clean_ok": True,
        },
        "input_artifact_sha256": input_hashes,
        "free_gib_start": round(free_gib_start, 2),
        "free_gib_end": round(free_gib_end, 2),
    }

    oracle_json = json.dumps(oracle_payload, indent=2, sort_keys=True) + "\n"
    users_prefix = "/" + "Users" + "/"
    home_prefix = "/" + "home" + "/"
    if users_prefix in oracle_json or home_prefix in oracle_json:
        raise RuntimeError("Host absolute path leaked into w2_d2_calibration_oracle.json.")
    if "\u2014" in oracle_json or "\u2013" in oracle_json:
        raise RuntimeError("Em or en dash leaked into w2_d2_calibration_oracle.json.")

    write_text_atomic(oracle_json, out_root / "w2_d2_calibration_oracle.json")
    logger.info(
        f"W2-D2 oracle complete: alfin_national_imputation_killed={alfin_killed} "
        f"(primary grouped R2={primary_linear.grouped_county_r2:.4f}, "
        f"MAPE={primary_linear.grouped_county_mape:.4f}; "
        f"LOSO R2={primary_linear.loso_r2:.4f}, MAPE={primary_linear.loso_mape:.4f})"
    )
    return oracle_payload


def main(argv: Sequence[str] | None = None) -> None:
    """CLI entrypoint for Wave 2 Stream W2-D2 harmonization and blind calibration oracle."""
    parser = argparse.ArgumentParser(
        description="Build Dream #2 harmonized L2/L3 tables and run blind ALFIN calibration oracle."
    )
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--mohr-general", type=Path, required=True)
    parser.add_argument("--mohr-opcap", type=Path, required=True)
    parser.add_argument("--ca-sco", type=Path, required=True)
    parser.add_argument("--state-comptrollers", type=Path, required=True)
    parser.add_argument("--alfin-units", type=Path, required=True)
    parser.add_argument("--vendor-checkbooks", type=Path, required=True)
    parser.add_argument("--eavs-timeseries", type=Path, required=True)
    parser.add_argument("--eavs-geo-bridge", type=Path, required=True)
    parser.add_argument("--dim-county-2022", type=Path, required=True)
    parser.add_argument("--mi-wa-va-rollup", type=Path, default=None)
    parser.add_argument("--mi-wa-va-actuals", type=Path, default=None)
    parser.add_argument("--vendor-checkbooks-v2", type=Path, default=None)
    parser.add_argument("--pdb-county", type=Path, default=None)
    args = parser.parse_args(argv)

    summary = run_w2_d2_pipeline(
        output_dir=args.output_dir,
        mohr_general_path=args.mohr_general,
        mohr_opcap_path=args.mohr_opcap,
        ca_sco_path=args.ca_sco,
        state_comptrollers_path=args.state_comptrollers,
        alfin_units_path=args.alfin_units,
        vendor_checkbooks_path=args.vendor_checkbooks,
        eavs_timeseries_path=args.eavs_timeseries,
        eavs_geo_bridge_path=args.eavs_geo_bridge,
        dim_county_2022_path=args.dim_county_2022,
        mi_wa_va_rollup_path=args.mi_wa_va_rollup,
        mi_wa_va_actuals_path=args.mi_wa_va_actuals,
        vendor_checkbooks_v2_path=args.vendor_checkbooks_v2,
        pdb_county_path=args.pdb_county,
    )
    print(json.dumps(summary, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
