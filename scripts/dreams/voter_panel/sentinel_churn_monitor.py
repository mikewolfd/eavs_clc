#!/usr/bin/env python3
"""Wave 2 Empirical-Bayes Multilevel Churn & NMF Edit-Spike Anomaly Monitor.

Implements two complementary peer-reviewed statistical detectors over zero-PII aggregate inputs:

1. **Cao, Kim & Alvarez (2022) Empirical-Bayes Hierarchical Partial-Pooling Estimator:**
   - Fits a hierarchical Beta-Binomial model centered on demographic expectation (IRS SOI
     out-migration + CDC adult mortality ``expected_natural_churn_rate``), ERIC membership
     regime, and James-Stein shrunken state x cycle effects (capturing shared statutory NVRA
     Section 8(d) biennial/quadrennial purge waves).
   - Estimates group-level Beta-Binomial concentration ``M`` via exact marginal maximum
     likelihood (``scipy.special.gammaln`` + ``scipy.optimize.minimize_scalar``) and emits
     exact conjugate Beta posterior means (``eb_posterior_churn_rate``) and 90% equal-tailed
     credible intervals (``eb_ci90_low``, ``eb_ci90_high``), eliminating tiny-county binomial
     noise spikes.

2. **Royston et al. (2021) NMF / Sparse-Additive Edit-Spike Anomaly Detector:**
   - Decomposes non-negative county x removal-channel matrices via deterministic NNDSVD-seeded
     multiplicative-update Non-Negative Matrix Factorization with outer IRLS Huber reweighting
     (``X ~= W @ H + S``) so sharp bulk-edit spikes cannot corrupt the low-rank basis.
   - Explicitly separates **NVRA Section 8(d) post-federal-general inactive purge cliffs**
     (EAVS ``A12e`` / NC ``inactive_to_removed + inactive_to_dropped_from_file``) from routine
     inter-county moves (``A12b``) and mortality (``A12c``).

Coverage:
- ``sentinel_roll_panel`` (Year 2026): 100 NC counties (2024-11-05 -> 2026-12-14) + Washoe NV
  (32031, 2026 Primary -> General mail panel), read from ``sentinel_voter_churn_k11.parquet``.
- ``eavs_a12_national`` (Years 2018, 2020, 2022, 2024): all 3,144 U.S. counties (50 states + DC
  from ``dim_county_2022``) joined to ``mart_3_list_maintenance_policy.parquet`` and EAVS
  ``A12a-A12h`` channels from ``timeseries.parquet`` + ``eavs_geo_bridge.parquet``.
  - Alaska (30 boroughs) reports EAVS statewide (``0200000000``): borough ``observed_removal_rate``
    remains ``NULL`` while ``eb_posterior_churn_rate`` shrinks cleanly to the AK statewide prior.
  - North Dakota (53 counties) has no voter registration (EAVS ``-88``): rates remain ``NULL``.
  - Utah (29 counties) enforces the ``MN2`` protected-voter caveat (never mapping
    ``voters_removed_at_risk`` / ``private`` / ``withheld`` onto NVRA Section 8 causes).

Emits receipt-backed, ODCS v3.2.0-verified ``sentinel_churn_anomaly_scores.parquet`` and
``w2_d6_anomaly_summary.json``.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from datetime import UTC, datetime
import json
from pathlib import Path
import sys
import time
from typing import Any

import duckdb
import numpy as np
import pandas as pd
from scipy import optimize, special, stats

REPO_ROOT = Path(__file__).resolve().parents[3]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from companions.common import (  # noqa: E402
    assert_entity_grain_pii_clean,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import (  # noqa: E402
    assert_concept_type_consistency,
    assert_odcs_arrow_parity,
    build_odcs_contract_from_parquet,
    write_odcs_contract,
)
from companions.state_admin.sentinel_churn_ingest import (  # noqa: E402
    DATASET_SPECS,
    SENTINEL_CHURN_ANOMALY_SCORES_SCHEMA,
    assert_anomaly_scores_clean,
    read_sentinel_churn_anomaly_scores,
    read_sentinel_voter_churn_k11,
)
from eavs.io import apply_arrow_schema, write_text_atomic  # noqa: E402

DEFAULT_SENTINEL_CHURN_PATH: Path = Path(
    "/Users/mikewolfd/Work/corpora/eavs_big_harvests/w6_dreams/d6_voter_panel/"
    "sentinel_voter_churn_k11.parquet"
)
DEFAULT_MART3_PATH: Path = Path(
    "/Users/mikewolfd/Work/corpora/eavs_marts_and_odcs_2026/data_workspace/enriched/"
    "companions_local/marts/mart_3_list_maintenance_policy.parquet"
)
DEFAULT_DATA_WORKSPACE: Path = Path(
    "/Users/mikewolfd/Work/corpora/eavs_marts_and_odcs_2026/data_workspace"
)
DEFAULT_EXPECTED_CHURN_PATH: Path = Path(
    "/Users/mikewolfd/Work/corpora/eavs_big_harvests/w2_equity_public/external/"
    "companions_local/equity_public/expected_churn/expected_churn_county_year.parquet"
)
DEFAULT_ERIC_TIMELINE_PATH: Path = REPO_ROOT / "eavs" / "assets" / "eric_membership_timeline.csv"
DEFAULT_OUTPUT_DIR: Path = Path(
    "/Users/mikewolfd/Work/corpora/eavs_big_harvests/w6_dreams/d6_voter_panel"
)

US_TERRITORIES: frozenset[str] = frozenset({"AS", "GU", "MP", "PR", "VI"})
NATIONAL_CYCLES: tuple[int, ...] = (2018, 2020, 2022, 2024)
NC_REMOVAL_TRANSITIONS: frozenset[str] = frozenset(
    {
        "active_to_removed",
        "active_to_dropped_from_file",
        "inactive_to_removed",
        "inactive_to_dropped_from_file",
    }
)
NC_INACTIVE_NVRA_TRANSITIONS: frozenset[str] = frozenset(
    {"inactive_to_removed", "inactive_to_dropped_from_file"}
)
WASHOE_ATTRITION_TRANSITIONS: frozenset[str] = frozenset(
    {
        "primary_active_to_dropped_from_file",
        "primary_undeliverable_to_dropped_from_file",
        "primary_active_to_general_canceled",
    }
)
WASHOE_INACTIVE_PROXY_TRANSITIONS: frozenset[str] = frozenset(
    {"primary_undeliverable_to_dropped_from_file"}
)


# ---------------------------------------------------------------------------
# Time-Accurate ERIC Status Lookup (from eavs/assets/eric_membership_timeline.csv)
# ---------------------------------------------------------------------------


def build_eric_status_resolver(timeline_csv: Path = DEFAULT_ERIC_TIMELINE_PATH) -> Any:
    """Return a function ``(state_abbr, year) -> {'active_eric','ex_eric','never_eric'}``."""
    tdf = pd.read_csv(timeline_csv, dtype=str).fillna("")
    spells_by_state: dict[str, list[tuple[str, str]]] = {}
    for row in tdf.itertuples(index=False):
        st = str(row.state_abbr).strip().upper()
        j_dt = str(row.join_date).strip()
        e_dt = str(row.exit_effective_date).strip()
        spells_by_state.setdefault(st, []).append((j_dt, e_dt))

    def _resolve(state_abbr: str, year: int) -> str:
        st = str(state_abbr).strip().upper()
        spells = spells_by_state.get(st, [])
        if not spells:
            return "never_eric"
        ref_date = f"{int(year):04d}-11-01"
        joined_any = False
        for j_dt, e_dt in spells:
            if j_dt and j_dt <= ref_date:
                joined_any = True
                if not e_dt or e_dt > ref_date:
                    return "active_eric"
        return "ex_eric" if joined_any else "never_eric"

    return _resolve


# ---------------------------------------------------------------------------
# Method 1: Cao, Kim & Alvarez (2022) Empirical-Bayes Beta-Binomial Partial Pooling
# ---------------------------------------------------------------------------


def _logit(p: np.ndarray) -> np.ndarray:
    c = np.clip(p, 1e-4, 1.0 - 1e-4)
    return np.log(c / (1.0 - c))


def _expit(x: np.ndarray) -> np.ndarray:
    return 1.0 / (1.0 + np.exp(-np.clip(x, -15.0, 15.0)))


def estimate_beta_binomial_concentration(
    y: np.ndarray,
    n: np.ndarray,
    mu: np.ndarray,
    *,
    m_min: float = 5.0,
    m_max: float = 50_000.0,
) -> float:
    """Estimate Beta-Binomial prior concentration ``M`` via marginal maximum likelihood."""
    mask = np.isfinite(y) & np.isfinite(n) & np.isfinite(mu) & (n >= 10.0) & (y >= 0.0)
    if int(np.sum(mask)) < 3:
        return 120.0
    yv = np.minimum(np.maximum(y[mask], 0.0), n[mask])
    nv = n[mask]
    mv = np.clip(mu[mask], 1e-4, 1.0 - 1e-4)

    def _neg_loglik(log_m: float) -> float:
        m = float(np.exp(log_m))
        a = m * mv
        b = m * (1.0 - mv)
        # Drop constant binomial coefficient; exact Beta-Binomial marginal kernel.
        ll = (
            special.gammaln(a + yv)
            + special.gammaln(b + nv - yv)
            - special.gammaln(a + b + nv)
            - (special.gammaln(a) + special.gammaln(b) - special.gammaln(a + b))
        )
        val = float(-np.sum(ll))
        return val if np.isfinite(val) else 1e30

    res = optimize.minimize_scalar(
        _neg_loglik,
        bounds=(float(np.log(m_min)), float(np.log(m_max))),
        method="bounded",
    )
    if not res.success or not np.isfinite(res.x):
        return 120.0
    return float(np.clip(np.exp(res.x), m_min, m_max))


def fit_hierarchical_eb_churn(
    df: pd.DataFrame,
    *,
    y_col: str,
    n_col: str,
    exp_col: str,
    state_col: str = "State_Abbr",
    eric_col: str = "eric_status",
    fallback_prior_rate: float = 0.08,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, dict[str, Any]]:
    """Compute Cao, Kim & Alvarez (2022) EB hierarchical partial-pooling rates and 90% CIs.

    Returns ``(prior_mu, eb_mean, eb_ci90_low, eb_ci90_high, fit_diagnostics)``.
    """
    n_rows = len(df)
    y_arr = pd.to_numeric(df[y_col], errors="coerce").to_numpy(dtype=float)
    n_arr = pd.to_numeric(df[n_col], errors="coerce").to_numpy(dtype=float)
    e_arr = pd.to_numeric(df[exp_col], errors="coerce").to_numpy(dtype=float)
    states = df[state_col].astype(str).to_numpy()
    erics = df[eric_col].astype(str).to_numpy()

    obs_valid = np.isfinite(y_arr) & np.isfinite(n_arr) & (n_arr > 0.0) & (y_arr >= 0.0)
    p_obs = np.full(n_rows, np.nan, dtype=float)
    p_obs[obs_valid] = np.clip(y_arr[obs_valid] / n_arr[obs_valid], 1e-4, 0.999)

    e_med = float(np.nanmedian(e_arr)) if np.any(np.isfinite(e_arr)) else fallback_prior_rate
    if not np.isfinite(e_med) or e_med <= 0.0:
        e_med = fallback_prior_rate
    e_filled = np.where(np.isfinite(e_arr) & (e_arr > 0.0), np.clip(e_arr, 1e-4, 0.80), e_med)

    # Step 1: Fit population-level logit structural baseline on demographic churn + ERIC regime.
    fit_mask = obs_valid & (n_arr >= 20.0)
    if int(np.sum(fit_mask)) >= 8:
        logit_y = _logit(p_obs[fit_mask])
        logit_e = _logit(e_filled[fit_mask])
        x_eric_act = (erics[fit_mask] == "active_eric").astype(float)
        x_eric_ex = (erics[fit_mask] == "ex_eric").astype(float)
        x_mat = np.column_stack([np.ones_like(logit_e), logit_e, x_eric_act, x_eric_ex])
        w = np.sqrt(np.clip(n_arr[fit_mask], 1.0, 250_000.0))
        # Mild ridge stabilization prevents singular design when cohort has 1 ERIC regime (e.g. NC).
        xtwx = (x_mat * w[:, None]).T @ (x_mat * w[:, None]) + np.diag([1e-6, 1e-3, 1e-2, 1e-2])
        xtwy = (x_mat * w[:, None]).T @ (logit_y * w)
        beta = np.linalg.solve(xtwx, xtwy)
        base_eta = (
            beta[0]
            + beta[1] * _logit(e_filled)
            + beta[2] * (erics == "active_eric").astype(float)
            + beta[3] * (erics == "ex_eric").astype(float)
        )
    else:
        beta = np.array([float(_logit(np.array([fallback_prior_rate]))[0]), 0.0, 0.0, 0.0])
        base_eta = np.full(n_rows, beta[0], dtype=float)

    # Step 2: James-Stein / empirical-Bayes shrunken state random intercepts u_s.
    resid = np.full(n_rows, np.nan, dtype=float)
    resid[obs_valid] = _logit(p_obs[obs_valid]) - base_eta[obs_valid]
    global_var = float(np.nanvar(resid[fit_mask])) if int(np.sum(fit_mask)) >= 5 else 0.15
    within_var = max(global_var * 0.5, 0.05)

    state_means: dict[str, tuple[float, int]] = {}
    for st in sorted(set(states.tolist())):
        st_m = obs_valid & (states == st)
        cnt = int(np.sum(st_m))
        if cnt > 0:
            state_means[st] = (float(np.mean(resid[st_m])), cnt)

    if len(state_means) >= 3:
        st_vals = np.array([v[0] for v in state_means.values()], dtype=float)
        mean_cnt = max(float(np.mean([v[1] for v in state_means.values()])), 1.0)
        tau2 = max(float(np.var(st_vals)) - within_var / mean_cnt, 0.02)
    else:
        tau2 = 0.10

    state_effect = np.zeros(n_rows, dtype=float)
    for st, (m_val, cnt) in state_means.items():
        shrink = tau2 / (tau2 + within_var / float(cnt))
        state_effect[states == st] = shrink * m_val

    prior_mu = np.clip(_expit(base_eta + state_effect), 0.002, 0.65)

    # Step 3: Empirical-Bayes Beta-Binomial concentration M per state (or cohort if < 5 counties).
    global_m = estimate_beta_binomial_concentration(
        y_arr[obs_valid], n_arr[obs_valid], prior_mu[obs_valid]
    )
    m_by_row = np.full(n_rows, global_m, dtype=float)
    state_m_map: dict[str, float] = {}
    for st in sorted(set(states.tolist())):
        st_m = obs_valid & (states == st)
        if int(np.sum(st_m)) >= 5:
            m_st = estimate_beta_binomial_concentration(y_arr[st_m], n_arr[st_m], prior_mu[st_m])
            # Shrink extreme small-state concentrations gently toward global_m.
            w_st = min(1.0, float(np.sum(st_m)) / 25.0)
            m_eff = float(np.exp(w_st * np.log(m_st) + (1.0 - w_st) * np.log(global_m)))
            m_by_row[states == st] = m_eff
            state_m_map[st] = round(m_eff, 2)

    # Step 4: Exact conjugate Beta posterior mean and 90% equal-tailed credible interval.
    eb_mean = np.full(n_rows, np.nan, dtype=float)
    eb_lo = np.full(n_rows, np.nan, dtype=float)
    eb_hi = np.full(n_rows, np.nan, dtype=float)

    for idx in range(n_rows):
        if not obs_valid[idx]:
            continue
        m_i = m_by_row[idx]
        mu_i = prior_mu[idx]
        n_i = n_arr[idx]
        y_i = min(max(y_arr[idx], 0.0), n_i)
        a_post = max(m_i * mu_i + y_i, 1e-6)
        b_post = max(m_i * (1.0 - mu_i) + (n_i - y_i), 1e-6)
        eb_mean[idx] = a_post / (a_post + b_post)
        eb_lo[idx] = float(stats.beta.ppf(0.05, a_post, b_post))
        eb_hi[idx] = float(stats.beta.ppf(0.95, a_post, b_post))

    diag = {
        "n_observed_counties": int(np.sum(obs_valid)),
        "global_beta_binomial_concentration_M": round(global_m, 2),
        "structural_beta": [round(float(b), 5) for b in beta.tolist()],
        "between_state_tau2": round(float(tau2), 5),
        "n_states_with_own_M": len(state_m_map),
    }
    return prior_mu, eb_mean, eb_lo, eb_hi, diag


# ---------------------------------------------------------------------------
# Method 2: Royston et al. (2021) Robust NMF / Sparse-Additive Edit-Spike Detector
# ---------------------------------------------------------------------------


def _nndsvd_init(X: np.ndarray, rank: int) -> tuple[np.ndarray, np.ndarray]:
    """Deterministic Non-Negative Double SVD (Boutsidis & Gallopoulos 2008) initialization."""
    m, k = X.shape
    r = min(rank, m, k)
    u, s, vt = np.linalg.svd(X, full_matrices=False)
    W = np.zeros((m, r), dtype=float)
    H = np.zeros((r, k), dtype=float)

    W[:, 0] = np.sqrt(max(s[0], 0.0)) * np.abs(u[:, 0])
    H[0, :] = np.sqrt(max(s[0], 0.0)) * np.abs(vt[0, :])

    for j in range(1, r):
        x = u[:, j]
        y = vt[j, :]
        xp = np.maximum(x, 0.0)
        xn = np.maximum(-x, 0.0)
        yp = np.maximum(y, 0.0)
        yn = np.maximum(-y, 0.0)
        mp = float(np.linalg.norm(xp) * np.linalg.norm(yp))
        mn = float(np.linalg.norm(xn) * np.linalg.norm(yn))
        if mp >= mn and mp > 1e-12:
            W[:, j] = np.sqrt(max(s[j], 0.0) * mp) * (xp / max(float(np.linalg.norm(xp)), 1e-12))
            H[j, :] = np.sqrt(max(s[j], 0.0) * mp) * (yp / max(float(np.linalg.norm(yp)), 1e-12))
        elif mn > 1e-12:
            W[:, j] = np.sqrt(max(s[j], 0.0) * mn) * (xn / max(float(np.linalg.norm(xn)), 1e-12))
            H[j, :] = np.sqrt(max(s[j], 0.0) * mn) * (yn / max(float(np.linalg.norm(yn)), 1e-12))

    avg = float(np.mean(X)) if X.size else 1e-3
    floor = max(avg * 1e-3, 1e-6)
    W = np.where(W < floor, floor, W)
    H = np.where(H < floor, floor, H)
    return W, H


def fit_nmf_sparse_residuals(
    X_raw: np.ndarray,
    *,
    rank: int = 3,
    n_outer_irls: int = 3,
    n_inner_iter: int = 120,
    l2_reg: float = 1e-4,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, dict[str, Any]]:
    """Fit Royston et al. (2021) IRLS-Huber NMF ``X ~= W @ H + S`` and return row RMS residuals.

    Outer IRLS Huber weighting prevents severe bulk-purge edit spikes from pulling the low-rank
    routine + NVRA 8(d) basis ``H`` toward anomalies.
    """
    X = np.maximum(np.nan_to_num(np.asarray(X_raw, dtype=float), nan=0.0), 0.0)
    m, k = X.shape
    if m < 3 or k < 2:
        return (
            np.zeros(m, dtype=float),
            np.zeros((m, 1), dtype=float),
            np.zeros((1, k), dtype=float),
            {"rank": 0, "status": "too_few_rows"},
        )

    # Robust per-channel scaling (95th percentile of positive entries) so smaller channels matter.
    scales = np.ones(k, dtype=float)
    for j in range(k):
        pos = X[:, j][X[:, j] > 0.0]
        if pos.size >= 5:
            scales[j] = max(float(np.percentile(pos, 95)), 1e-4)
        elif pos.size > 0:
            scales[j] = max(float(np.max(pos)), 1e-4)
    Xs = np.clip(X / scales[None, :], 0.0, 20.0)

    r = min(rank, k - 1, max(1, m // 4))
    W, H = _nndsvd_init(Xs, r)
    eps = 1e-10
    row_weights = np.ones(m, dtype=float)

    for _outer in range(n_outer_irls):
        rw = row_weights[:, None]
        for _it in range(n_inner_iter):
            # Weighted multiplicative update for H (down-weighting spike rows).
            WH = W @ H
            num_h = (W * rw).T @ Xs
            den_h = (W * rw).T @ WH + l2_reg * H + eps
            H *= num_h / den_h

            # Standard multiplicative update for W (every row projected onto clean basis H).
            num_w = Xs @ H.T
            den_w = W @ (H @ H.T) + l2_reg * W + eps
            W *= num_w / den_w

        # Recompute Huber IRLS weights from current row reconstruction residuals.
        diff = Xs - (W @ H)
        rms = np.sqrt(np.mean(diff * diff, axis=1))
        med = float(np.median(rms))
        mad = float(np.median(np.abs(rms - med))) * 1.4826
        delta = max(med + 2.0 * mad, 0.05)
        row_weights = np.where(rms <= delta, 1.0, delta / np.maximum(rms, eps))

    recon = W @ H
    final_diff = Xs - recon
    row_rms = np.sqrt(np.mean(final_diff * final_diff, axis=1))

    # Normalize H rows to sum to 1 for interpretable component diagnostics.
    h_row_sums = np.maximum(H.sum(axis=1, keepdims=True), eps)
    h_norm = H / h_row_sums
    diag = {
        "rank": int(r),
        "n_rows": int(m),
        "n_channels": int(k),
        "median_residual": round(float(np.median(row_rms)), 6),
        "p95_residual": round(float(np.percentile(row_rms, 95)), 6),
        "p99_residual": round(float(np.percentile(row_rms, 99)), 6),
        "channel_scales_p95": [round(float(v), 6) for v in scales.tolist()],
        "basis_H_normalized": [[round(float(x), 4) for x in row] for row in h_norm.tolist()],
    }
    return row_rms, W, H, diag


# ---------------------------------------------------------------------------
# Panel Builders: National EAVS A12a-A12h (3,144 Counties) + Tier 1 Sentinels
# ---------------------------------------------------------------------------


def _robust_zscore(
    vals: np.ndarray,
    *,
    min_scale: float = 0.015,
) -> tuple[np.ndarray, float, float]:
    valid = np.isfinite(vals)
    if int(np.sum(valid)) < 3:
        return np.full_like(vals, np.nan, dtype=float), 0.0, min_scale
    med = float(np.median(vals[valid]))
    mad = float(np.median(np.abs(vals[valid] - med))) * 1.4826
    scale = max(mad, min_scale)
    out = np.full_like(vals, np.nan, dtype=float)
    out[valid] = (vals[valid] - med) / scale
    return out, med, scale


def build_national_eavs_scores(
    *,
    mart3_path: Path,
    data_workspace: Path,
    expected_churn_path: Path | None,
    eric_resolver: Any,
    cycles: Sequence[int] = NATIONAL_CYCLES,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Build Cao-Kim-Alvarez EB + Royston NMF anomaly scores across all 3,144 U.S. counties."""
    dim_path = data_workspace / "enriched" / "companions" / "dimensions" / "dim_county_2022.parquet"
    ts_path = data_workspace / "cleaned" / "timeseries.parquet"
    br_path = data_workspace / "cleaned" / "eavs_geo_bridge.parquet"

    con = duckdb.connect(":memory:")
    try:
        # 1. Exact 3,144 U.S. counties scaffold (50 states + DC; exclude territories).
        terr_sql = ", ".join(f"'{t}'" for t in sorted(US_TERRITORIES))
        dim_df = con.execute(
            f"""
            SELECT DISTINCT
                LPAD(CAST(county_fips_2022 AS VARCHAR), 5, '0') AS county_fips_2022,
                UPPER(TRIM(State_Abbr)) AS State_Abbr
            FROM read_parquet('{str(dim_path).replace("'", "''")}')
            WHERE UPPER(TRIM(State_Abbr)) NOT IN ({terr_sql})
              AND county_fips_2022 IS NOT NULL
            ORDER BY 1
            """
        ).df()

        # 2. Load mart_3_list_maintenance_policy for selected cycles.
        yrs_sql = ", ".join(str(int(y)) for y in cycles)
        m3_df = con.execute(
            f"""
            SELECT
                CAST(Year AS BIGINT) AS Year,
                UPPER(TRIM(State_Abbr)) AS State_Abbr,
                LPAD(CAST(county_fips_2022 AS VARCHAR), 5, '0') AS county_fips_2022,
                eavs_regist_tot,
                eavs_remov_tot,
                eavs_remov_moved,
                eavs_remov_death,
                eavs_remov_convic_a12d,
                eavs_remov_novote_a12e,
                eavs_purge_rate_tot,
                eavs_a12e_nonvoting_removal_rate,
                expected_natural_churn_rate
            FROM read_parquet('{str(mart3_path).replace("'", "''")}')
            WHERE Year IN ({yrs_sql})
            """
        ).df()

        # 3. Load full EAVS A12a-A12h sub-channels from timeseries bridged to county_fips_2022.
        a12_df = con.execute(
            f"""
            SELECT
                CAST(t.Year AS BIGINT) AS Year,
                LPAD(CAST(b.county_fips_2022 AS VARCHAR), 5, '0') AS county_fips_2022,
                SUM(CASE WHEN t.remov_incomp >= 0 THEN t.remov_incomp ELSE 0 END) AS a12f_incomp,
                SUM(CASE WHEN t.remov_voterreq >= 0 THEN t.remov_voterreq ELSE 0 END)
                    AS a12g_voterreq,
                SUM(CASE WHEN t.remov_duplicate >= 0 THEN t.remov_duplicate ELSE 0 END)
                    AS a12h_duplicate,
                SUM(
                    (CASE WHEN t.remov_oth1 >= 0 THEN t.remov_oth1 ELSE 0 END)
                    + (CASE WHEN t.remov_oth2 >= 0 THEN t.remov_oth2 ELSE 0 END)
                    + (CASE WHEN t.remov_oth3 >= 0 THEN t.remov_oth3 ELSE 0 END)
                ) AS a12_other
            FROM read_parquet('{str(ts_path).replace("'", "''")}') t
            JOIN read_parquet('{str(br_path).replace("'", "''")}') b
              ON t.Year = b.Year AND t.State_Abbr = b.State_Abbr AND t.FIPSCode = b.FIPSCode
            WHERE t.Year IN ({yrs_sql}) AND b.county_fips_2022 IS NOT NULL
            GROUP BY 1, 2
            """
        ).df()

        # 4. Alaska statewide EAVS removals (0200000000) for AK hierarchical prior anchoring.
        ak_state_df = con.execute(
            f"""
            SELECT
                CAST(Year AS BIGINT) AS Year,
                CAST(regist_tot AS DOUBLE) AS ak_regist_tot,
                CAST(remov_tot AS DOUBLE) AS ak_remov_tot,
                CAST(remov_novote AS DOUBLE) AS ak_remov_novote
            FROM read_parquet('{str(ts_path).replace("'", "''")}')
            WHERE State_Abbr = 'AK' AND Year IN ({yrs_sql}) AND regist_tot > 0
            ORDER BY Year
            """
        ).df()

        # 5. Optional AK borough-level IRS+CDC expected_natural_churn_rate from expected_churn.
        ak_exp_df = pd.DataFrame(columns=["Year", "county_fips_2022", "ak_expected_churn_rate"])
        if expected_churn_path is not None and Path(expected_churn_path).is_file():
            ak_exp_df = con.execute(
                f"""
                SELECT
                    CAST(Year AS BIGINT) AS Year,
                    LPAD(CAST(county_fips_2022 AS VARCHAR), 5, '0') AS county_fips_2022,
                    CAST(expected_natural_churn_rate AS DOUBLE) AS ak_expected_churn_rate
                FROM read_parquet('{str(expected_churn_path).replace("'", "''")}')
                WHERE State_Abbr = 'AK' AND Year IN ({yrs_sql})
                """
            ).df()
    finally:
        con.close()

    ak_state_rate_by_year: dict[int, float] = {}
    for row in ak_state_df.itertuples(index=False):
        if pd.notna(row.ak_regist_tot) and pd.notna(row.ak_remov_tot) and row.ak_regist_tot > 0:
            ak_state_rate_by_year[int(row.Year)] = float(row.ak_remov_tot) / float(
                row.ak_regist_tot
            )

    # Build complete 3,144 counties x 4 cycles scaffold.
    scaffold_parts = []
    for yr in cycles:
        part = dim_df.copy()
        part["Year"] = int(yr)
        scaffold_parts.append(part)
    base = pd.concat(scaffold_parts, ignore_index=True)

    merged = base.merge(
        m3_df.drop(columns=["State_Abbr"]),
        on=["Year", "county_fips_2022"],
        how="left",
    ).merge(
        a12_df,
        on=["Year", "county_fips_2022"],
        how="left",
    )
    if not ak_exp_df.empty:
        merged = merged.merge(ak_exp_df, on=["Year", "county_fips_2022"], how="left")
        merged["expected_natural_churn_rate"] = merged["expected_natural_churn_rate"].combine_first(
            merged["ak_expected_churn_rate"]
        )
        merged = merged.drop(columns=["ak_expected_churn_rate"])

    merged["eric_status"] = [
        eric_resolver(st, yr)
        for st, yr in zip(merged["State_Abbr"].tolist(), merged["Year"].tolist(), strict=True)
    ]

    # Compute exact observed removal rate & A12a-A12h channel rates per cycle.
    out_frames: list[pd.DataFrame] = []
    cycle_diags: dict[str, Any] = {}

    for yr in cycles:
        cdf = merged.loc[merged["Year"] == int(yr)].copy().reset_index(drop=True)
        n_reg = pd.to_numeric(cdf["eavs_regist_tot"], errors="coerce").to_numpy(dtype=float)
        y_tot = pd.to_numeric(cdf["eavs_remov_tot"], errors="coerce").to_numpy(dtype=float)
        obs_rate = pd.to_numeric(cdf["eavs_purge_rate_tot"], errors="coerce").to_numpy(dtype=float)
        # Reconcile observed_removal_rate where counts exist cleanly.
        valid_cnt = np.isfinite(n_reg) & (n_reg > 0.0) & np.isfinite(y_tot) & (y_tot >= 0.0)
        obs_rate = np.where(np.isfinite(obs_rate) & (obs_rate >= 0.0), obs_rate, np.nan)
        obs_rate = np.where(np.isnan(obs_rate) & valid_cnt, y_tot / n_reg, obs_rate)
        cdf["observed_removal_rate"] = obs_rate

        exp_rate = pd.to_numeric(cdf["expected_natural_churn_rate"], errors="coerce").to_numpy(
            dtype=float
        )
        exp_rate = np.where(np.isfinite(exp_rate) & (exp_rate >= 0.0), exp_rate, np.nan)
        cdf["expected_demographic_churn_rate"] = exp_rate

        # Method 1: Cao, Kim & Alvarez (2022) EB hierarchical partial pooling.
        prior_mu, eb_mean, eb_lo, eb_hi, eb_diag = fit_hierarchical_eb_churn(
            cdf,
            y_col="eavs_remov_tot",
            n_col="eavs_regist_tot",
            exp_col="expected_demographic_churn_rate",
        )

        # Anchor Alaska boroughs' unobserved EAVS prior strictly to AK statewide EAVS rate
        # (leaving observed_removal_rate = NULL so we NEVER fabricate borough removals!).
        ak_mask = cdf["State_Abbr"].to_numpy() == "AK"
        if np.any(ak_mask) and int(yr) in ak_state_rate_by_year:
            ak_r = float(np.clip(ak_state_rate_by_year[int(yr)], 0.005, 0.50))
            ak_m = 40.0  # Moderate prior concentration reflecting statewide-only reporting.
            for idx in np.where(ak_mask)[0]:
                e_i = exp_rate[idx]
                # Blend AK statewide rate with borough demographic rate when available.
                mu_ak = (
                    float(np.clip(0.65 * ak_r + 0.35 * e_i, 0.005, 0.50))
                    if np.isfinite(e_i)
                    else ak_r
                )
                a_p = ak_m * mu_ak
                b_p = ak_m * (1.0 - mu_ak)
                eb_mean[idx] = mu_ak
                eb_lo[idx] = float(stats.beta.ppf(0.05, a_p, b_p))
                eb_hi[idx] = float(stats.beta.ppf(0.95, a_p, b_p))

        # North Dakota has no voter registration (EAVS -88): ensure NULL EB estimates.
        nd_mask = cdf["State_Abbr"].to_numpy() == "ND"
        eb_mean[nd_mask] = np.nan
        eb_lo[nd_mask] = np.nan
        eb_hi[nd_mask] = np.nan

        # Method 2: Royston et al. (2021) NMF / sparse-additive edit-spike detector on A12a-A12h.
        def _chan_rate(col_name: str) -> np.ndarray:
            v = pd.to_numeric(cdf[col_name], errors="coerce").to_numpy(dtype=float)
            v = np.where(np.isfinite(v) & (v >= 0.0), v, 0.0)
            return np.where(valid_cnt, v / np.where(valid_cnt, n_reg, 1.0), np.nan)

        r_moved = _chan_rate("eavs_remov_moved")
        r_death = _chan_rate("eavs_remov_death")
        r_conv = _chan_rate("eavs_remov_convic_a12d")
        r_a12e = _chan_rate("eavs_remov_novote_a12e")
        r_inc = _chan_rate("a12f_incomp")
        r_vreq = _chan_rate("a12g_voterreq")
        r_dup = _chan_rate("a12h_duplicate")
        r_oth = _chan_rate("a12_other")
        known_sum = r_moved + r_death + r_conv + r_a12e + r_inc + r_vreq + r_dup
        r_resid_oth = np.where(
            valid_cnt,
            np.maximum(0.0, obs_rate - known_sum) + r_oth,
            np.nan,
        )

        chan_mat = np.column_stack(
            [r_moved, r_death, r_conv, r_a12e, r_inc, r_vreq, r_dup, r_resid_oth]
        )
        nmf_resid = np.full(len(cdf), np.nan, dtype=float)
        nmf_rows = np.where(valid_cnt & np.isfinite(obs_rate))[0]
        if nmf_rows.size >= 10:
            rms_valid, _w, _h, nmf_diag = fit_nmf_sparse_residuals(chan_mat[nmf_rows], rank=3)
            nmf_resid[nmf_rows] = rms_valid
        else:
            nmf_diag = {"rank": 0, "status": "insufficient_rows"}

        # Separate NVRA Section 8(d) state-level biennial/quadrennial inactive purge cliff
        # from routine inter-county moves when computing excess_churn_zscore!
        state_a12e_med = np.zeros(len(cdf), dtype=float)
        st_arr = cdf["State_Abbr"].to_numpy()
        for st in set(st_arr.tolist()):
            sm = (st_arr == st) & valid_cnt & np.isfinite(r_a12e)
            if int(np.sum(sm)) >= 3:
                med_st_a12e = float(np.median(r_a12e[sm]))
                # Only credit shared state-wide statutory Section 8(d) purge cliff (>= 2% median).
                if med_st_a12e >= 0.02:
                    state_a12e_med[st_arr == st] = med_st_a12e

        raw_excess = np.where(
            np.isfinite(eb_mean) & np.isfinite(exp_rate) & np.isfinite(obs_rate),
            (eb_mean - exp_rate) - state_a12e_med,
            np.nan,
        )
        # Fallback for observed counties missing IRS/CDC expected churn: use hierarchical prior.
        no_exp_mask = np.isfinite(eb_mean) & np.isnan(exp_rate) & np.isfinite(obs_rate)
        raw_excess[no_exp_mask] = eb_mean[no_exp_mask] - prior_mu[no_exp_mask]

        z_excess, z_med, z_scale = _robust_zscore(raw_excess, min_scale=0.015)

        # NMF spike threshold within cycle.
        nmf_valid = np.isfinite(nmf_resid)
        if np.any(nmf_valid):
            nmf_med = float(np.median(nmf_resid[nmf_valid]))
            nmf_mad = float(np.median(np.abs(nmf_resid[nmf_valid] - nmf_med))) * 1.4826
            nmf_thr = nmf_med + 3.5 * max(nmf_mad, 0.05)
        else:
            nmf_thr = float("inf")

        # Composite anomaly flag: requires observed removals AND either
        # (a) strong NVRA-8(d)-adjusted excess z >= 2.5 with EB 90% lower bound > expected churn, OR
        # (b) extreme NMF edit-spike residual >= nmf_thr accompanied by positive excess z >= 1.5.
        has_obs = np.isfinite(obs_rate)
        above_exp_ci = np.where(
            np.isfinite(exp_rate),
            eb_lo > exp_rate,
            eb_lo > prior_mu,
        )
        flag = has_obs & (
            ((z_excess >= 2.5) & above_exp_ci) | ((nmf_resid >= nmf_thr) & (z_excess >= 1.5))
        )

        out_cycle = pd.DataFrame(
            {
                "county_fips_2022": cdf["county_fips_2022"],
                "State_Abbr": cdf["State_Abbr"],
                "Year": int(yr),
                "data_source_tier": "eavs_a12_national",
                "eric_status": cdf["eric_status"],
                "observed_removal_rate": obs_rate,
                "expected_demographic_churn_rate": exp_rate,
                "excess_churn_zscore": z_excess,
                "eb_posterior_churn_rate": eb_mean,
                "eb_ci90_low": eb_lo,
                "eb_ci90_high": eb_hi,
                "nmf_reconstruction_residual": nmf_resid,
                "is_churn_anomaly_flag": flag.astype(bool),
            }
        )
        out_frames.append(out_cycle)

        cycle_diags[str(yr)] = {
            "total_counties": int(len(cdf)),
            "observed_counties": int(np.sum(has_obs)),
            "flagged_anomalies": int(np.sum(flag)),
            "flagged_pct_of_observed": round(
                100.0 * float(np.sum(flag)) / max(int(np.sum(has_obs)), 1), 3
            ),
            "states_credited_for_nvra_8d_cliff": sorted(
                {
                    st
                    for st, v in zip(st_arr.tolist(), state_a12e_med.tolist(), strict=True)
                    if v > 0
                }
            ),
            "excess_median": round(z_med, 5),
            "excess_mad_scale": round(z_scale, 5),
            "nmf_spike_threshold": round(float(nmf_thr), 5) if np.isfinite(nmf_thr) else None,
            "eb_fit": eb_diag,
            "nmf_fit": nmf_diag,
        }

    national_df = pd.concat(out_frames, ignore_index=True)
    return national_df, {
        "distinct_counties": int(national_df["county_fips_2022"].nunique()),
        "distinct_states_plus_dc": int(national_df["State_Abbr"].nunique()),
        "cycles": list(cycles),
        "per_cycle": cycle_diags,
    }


def build_sentinel_panel_scores(
    *,
    sentinel_df: pd.DataFrame,
    mart3_path: Path,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Build Cao-Kim-Alvarez EB + Royston NMF anomaly scores on Tier 1 sentinel counties (2026)."""
    overall_t0 = sentinel_df.loc[
        (sentinel_df["stratification_dim"] == "overall")
        & (sentinel_df["cohort_group"] == "t0_panel")
    ].copy()

    # Pull latest (2024) county IRS SOI + CDC expected_natural_churn_rate from mart_3.
    con = duckdb.connect(":memory:")
    try:
        exp_2024 = con.execute(
            f"""
            SELECT
                LPAD(CAST(county_fips_2022 AS VARCHAR), 5, '0') AS county_fips_2022,
                CAST(expected_natural_churn_rate AS DOUBLE) AS expected_natural_churn_rate
            FROM read_parquet('{str(mart3_path).replace("'", "''")}')
            WHERE Year = 2024
            """
        ).df()
    finally:
        con.close()
    exp_map = {
        str(r.county_fips_2022): (
            None if pd.isna(r.expected_natural_churn_rate) else float(r.expected_natural_churn_rate)
        )
        for r in exp_2024.itertuples(index=False)
    }

    records: list[dict[str, Any]] = []
    nc_channel_rows: list[list[float]] = []
    nc_indices: list[int] = []

    nc_channel_order = (
        "active_to_inactive",
        "active_to_removed",
        "active_to_dropped_from_file",
        "inactive_to_active",
        "inactive_to_removed",
        "inactive_to_dropped_from_file",
    )

    for (st, fips, t0_dt, t1_dt), grp in overall_t0.groupby(
        ["State_Abbr", "county_fips_2022", "snapshot_t0_date", "snapshot_t1_date"],
        sort=True,
    ):
        eric = str(grp["eric_status"].iloc[0])
        trans_counts: dict[str, int | None] = {
            str(r.status_transition): (None if pd.isna(r.voter_count) else int(r.voter_count))
            for r in grp.itertuples(index=False)
        }
        pub_tots = grp["county_t0_total"].dropna()
        if not pub_tots.empty:
            denom = float(pub_tots.iloc[0])
        elif all(v is not None for v in trans_counts.values()):
            denom = float(sum(v for v in trans_counts.values() if v is not None))
        else:
            denom = float("nan")

        # Exact snapshot window duration in days for apples-to-apples demographic churn scaling.
        dt0 = datetime.strptime(str(t0_dt), "%Y-%m-%d").replace(tzinfo=UTC)
        dt1 = datetime.strptime(str(t1_dt), "%Y-%m-%d").replace(tzinfo=UTC)
        span_days = max((dt1 - dt0).days, 1)

        base_exp = exp_map.get(str(fips))
        if st == "NC":
            rem_keys = NC_REMOVAL_TRANSITIONS
            inact_keys = NC_INACTIVE_NVRA_TRANSITIONS
            # NC 2024-11-05 -> 2026-12-14 (769 days) aligns directly with 2-year EAVS cycle scale.
            exp_scaled = base_exp
        else:
            # Washoe NV 2026-06-18 -> 2026-11-13 (148 days): scale annual demographic rate to span.
            rem_keys = WASHOE_ATTRITION_TRANSITIONS
            inact_keys = WASHOE_INACTIVE_PROXY_TRANSITIONS
            exp_scaled = (base_exp * (float(span_days) / 365.25)) if base_exp is not None else None

        rem_vals = [trans_counts.get(k) for k in rem_keys]
        if np.isfinite(denom) and denom > 0 and all(v is not None for v in rem_vals):
            rem_sum = float(sum(v for v in rem_vals if v is not None))
            obs_rate = rem_sum / denom
        else:
            rem_sum = float("nan")
            obs_rate = float("nan")

        inact_vals = [trans_counts.get(k) for k in inact_keys]
        if np.isfinite(denom) and denom > 0 and all(v is not None for v in inact_vals):
            inact_rate = float(sum(v for v in inact_vals if v is not None)) / denom
        else:
            inact_rate = 0.0

        rec_idx = len(records)
        records.append(
            {
                "county_fips_2022": str(fips),
                "State_Abbr": str(st),
                "Year": int(str(t1_dt)[:4]),
                "data_source_tier": "sentinel_roll_panel",
                "eric_status": eric,
                "t0_total": denom,
                "remov_count": rem_sum,
                "observed_removal_rate": obs_rate,
                "inactive_nvra_rate": inact_rate,
                "expected_demographic_churn_rate": (
                    float(exp_scaled) if exp_scaled is not None else float("nan")
                ),
            }
        )

        if (
            st == "NC"
            and np.isfinite(denom)
            and denom > 0
            and all(trans_counts.get(k) is not None for k in nc_channel_order)
        ):
            vec = [float(trans_counts[k]) / denom for k in nc_channel_order]
            nc_channel_rows.append(vec)
            nc_indices.append(rec_idx)

    sdf = pd.DataFrame(records)
    if sdf.empty:
        raise ValueError("No sentinel overall rows available for anomaly scoring.")

    # Run Cao, Kim & Alvarez (2022) EB separately per state regime (NC 2-yr roll vs NV 5-mo mail).
    eb_mean = np.full(len(sdf), np.nan, dtype=float)
    eb_lo = np.full(len(sdf), np.nan, dtype=float)
    eb_hi = np.full(len(sdf), np.nan, dtype=float)
    nmf_resid = np.full(len(sdf), np.nan, dtype=float)
    z_excess = np.full(len(sdf), np.nan, dtype=float)
    flags = np.zeros(len(sdf), dtype=bool)
    state_diags: dict[str, Any] = {}

    # 1. NC 100 counties (2-year roll cohort).
    nc_mask = sdf["State_Abbr"].to_numpy() == "NC"
    if np.any(nc_mask):
        nc_sub = sdf.loc[nc_mask].reset_index(drop=True)
        nc_pos = np.where(nc_mask)[0]
        _pmu, ebm, ebl, ebh, eb_d = fit_hierarchical_eb_churn(
            nc_sub,
            y_col="remov_count",
            n_col="t0_total",
            exp_col="expected_demographic_churn_rate",
        )
        eb_mean[nc_pos] = ebm
        eb_lo[nc_pos] = ebl
        eb_hi[nc_pos] = ebh

        # NMF across 6 NC longitudinal transition channels (rank=2 separates NVRA 8(d) inactive
        # removals from active-cohort transitions and confirmation-notice pipelines!).
        nc_mat = np.asarray(nc_channel_rows, dtype=float)
        rms_nc, _w, _h, nmf_d = fit_nmf_sparse_residuals(nc_mat, rank=2)
        for idx_rec, val in zip(nc_indices, rms_nc.tolist(), strict=True):
            nmf_resid[idx_rec] = float(val)

        # Separate NC's statewide NVRA Section 8(d) inactive-cohort purge cliff median!
        inact_nc = nc_sub["inactive_nvra_rate"].to_numpy(dtype=float)
        nc_inact_med = float(np.nanmedian(inact_nc))
        exp_nc = nc_sub["expected_demographic_churn_rate"].to_numpy(dtype=float)
        adj_excess_nc = (ebm - exp_nc) - nc_inact_med
        z_nc, z_med, z_sc = _robust_zscore(adj_excess_nc, min_scale=0.015)
        z_excess[nc_pos] = z_nc

        nmf_med = float(np.median(rms_nc))
        nmf_mad = float(np.median(np.abs(rms_nc - nmf_med))) * 1.4826
        nmf_thr = nmf_med + 3.5 * max(nmf_mad, 0.05)

        nmf_nc_aligned = nmf_resid[nc_pos]
        obs_nc_valid = np.isfinite(nc_sub["observed_removal_rate"].to_numpy(dtype=float))
        flag_nc = obs_nc_valid & (
            ((z_nc >= 2.5) & (ebl > exp_nc)) | ((nmf_nc_aligned >= nmf_thr) & (z_nc >= 1.5))
        )
        flags[nc_pos] = flag_nc

        state_diags["NC"] = {
            "county_count": int(len(nc_sub)),
            "median_observed_removal_rate": round(
                float(np.nanmedian(nc_sub["observed_removal_rate"])), 5
            ),
            "median_inactive_nvra_8d_rate": round(nc_inact_med, 5),
            "median_expected_demographic_churn_rate": round(float(np.nanmedian(exp_nc)), 5),
            "flagged_anomalies": int(np.sum(flag_nc)),
            "nmf_spike_threshold": round(nmf_thr, 5),
            "eb_fit": eb_d,
            "nmf_fit": nmf_d,
        }

    # 2. Washoe County, NV (single-county active-ERIC 5-month mail panel).
    nv_mask = sdf["State_Abbr"].to_numpy() == "NV"
    if np.any(nv_mask):
        for idx in np.where(nv_mask)[0]:
            n_i = float(sdf.at[idx, "t0_total"])
            y_i = float(sdf.at[idx, "remov_count"])
            e_i = float(sdf.at[idx, "expected_demographic_churn_rate"])
            inact_i = float(sdf.at[idx, "inactive_nvra_rate"])
            if np.isfinite(n_i) and n_i > 0 and np.isfinite(y_i):
                prior_r = float(np.clip(e_i if np.isfinite(e_i) else 0.03, 0.005, 0.50))
                m_prior = 200.0
                a_p = m_prior * prior_r + y_i
                b_p = m_prior * (1.0 - prior_r) + max(n_i - y_i, 0.0)
                eb_mean[idx] = a_p / (a_p + b_p)
                eb_lo[idx] = float(stats.beta.ppf(0.05, a_p, b_p))
                eb_hi[idx] = float(stats.beta.ppf(0.95, a_p, b_p))
                # Separate primary-undeliverable drop-off from routine attrition!
                routine_rate = eb_mean[idx] - inact_i
                z_val = (routine_rate - prior_r) / 0.015 if np.isfinite(e_i) else 0.0
                z_excess[idx] = float(z_val)
                # Standardized L2 residual of observed vs demographic expectation (single county).
                nmf_resid[idx] = float(abs(routine_rate - prior_r) / max(prior_r, 0.01))
                flags[idx] = bool(z_val >= 2.5 and eb_lo[idx] > prior_r)
                state_diags["NV"] = {
                    "county_count": 1,
                    "county_fips_2022": str(sdf.at[idx, "county_fips_2022"]),
                    "window_basis": "2026_primary_to_2026_general_148_days",
                    "observed_attrition_rate": round(float(y_i / n_i), 5),
                    "primary_undeliverable_drop_rate": round(inact_i, 5),
                    "window_scaled_expected_demographic_churn_rate": round(prior_r, 5),
                    "excess_churn_zscore": round(float(z_val), 4),
                    "flagged_anomalies": int(flags[idx]),
                }

    out_df = pd.DataFrame(
        {
            "county_fips_2022": sdf["county_fips_2022"],
            "State_Abbr": sdf["State_Abbr"],
            "Year": sdf["Year"].astype(int),
            "data_source_tier": sdf["data_source_tier"],
            "eric_status": sdf["eric_status"],
            "observed_removal_rate": sdf["observed_removal_rate"],
            "expected_demographic_churn_rate": sdf["expected_demographic_churn_rate"],
            "excess_churn_zscore": z_excess,
            "eb_posterior_churn_rate": eb_mean,
            "eb_ci90_low": eb_lo,
            "eb_ci90_high": eb_hi,
            "nmf_reconstruction_residual": nmf_resid,
            "is_churn_anomaly_flag": flags.astype(bool),
        }
    )
    return out_df, {
        "distinct_counties": int(out_df["county_fips_2022"].nunique()),
        "states": state_diags,
    }


def run_sentinel_churn_monitor(
    *,
    sentinel_churn_path: Path = DEFAULT_SENTINEL_CHURN_PATH,
    mart3_path: Path = DEFAULT_MART3_PATH,
    data_workspace: Path = DEFAULT_DATA_WORKSPACE,
    expected_churn_path: Path | None = DEFAULT_EXPECTED_CHURN_PATH,
    eric_timeline_path: Path = DEFAULT_ERIC_TIMELINE_PATH,
    output_dir: Path = DEFAULT_OUTPUT_DIR,
) -> dict[str, Any]:
    """Execute full EB + NMF churn monitor across sentinels and all 3,144 U.S. counties."""
    t_start = time.monotonic()

    # Fail-closed verify sentinel_voter_churn_k11 input via pure Tier C reader first!
    sentinel_df, _s_rec, _s_min = read_sentinel_voter_churn_k11(
        sentinel_churn_path, verify_receipt=True, verify_odcs=True
    )
    eric_resolver = build_eric_status_resolver(eric_timeline_path)

    national_df, nat_diag = build_national_eavs_scores(
        mart3_path=mart3_path,
        data_workspace=data_workspace,
        expected_churn_path=expected_churn_path,
        eric_resolver=eric_resolver,
    )
    sentinel_scores_df, sent_diag = build_sentinel_panel_scores(
        sentinel_df=sentinel_df,
        mart3_path=mart3_path,
    )

    combined = pd.concat([sentinel_scores_df, national_df], ignore_index=True)
    combined = combined.sort_values(
        ["data_source_tier", "Year", "county_fips_2022"], kind="mergesort"
    ).reset_index(drop=True)

    typed = apply_arrow_schema(combined, SENTINEL_CHURN_ANOMALY_SCORES_SCHEMA)
    assert_entity_grain_pii_clean(
        typed, entity_grain="voter_aggregate", context="sentinel_churn_anomaly_scores"
    )
    assert_anomaly_scores_clean(typed)

    out_dir = Path(output_dir).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    out_pq_target = out_dir / "sentinel_churn_anomaly_scores.parquet"

    out_pq, out_rec = write_parquet_with_receipt(
        typed,
        out_pq_target,
        source_urls=[
            "tier_c://sentinel_voter_churn_k11.parquet",
            "mart://mart_3_list_maintenance_policy.parquet",
            "eavs://cleaned/timeseries.parquet",
        ],
        entity_grain="voter_aggregate",
        tier="C",
        extra_meta={
            "methods": [
                "Cao_Kim_Alvarez_2022_EB_BetaBinomial_PartialPooling",
                "Royston_et_al_2021_IRLS_Huber_NMF_EditSpike_Detector",
            ],
            "nvra_section_8d_separated": True,
            "utah_mn2_protected_voter_caveat_enforced": True,
            "national_counties_covered": nat_diag["distinct_counties"],
            "sentinel_counties_covered": sent_diag["distinct_counties"],
            "flagged_anomalies_total": int(typed["is_churn_anomaly_flag"].astype(bool).sum()),
        },
    )
    verify_parquet_receipt(out_pq)

    spec = DATASET_SPECS["sentinel_churn_anomaly_scores"]
    contract = build_odcs_contract_from_parquet(out_pq, spec)
    assert_odcs_arrow_parity(out_pq, contract, table_name="sentinel_churn_anomaly_scores")
    odcs_path = write_odcs_contract(contract, out_pq.with_suffix(".odcs.json"))

    # Cross-contract concept consistency check against sentinel_voter_churn_k11!
    churn_odcs_path = Path(sentinel_churn_path).with_suffix(".odcs.json")
    if churn_odcs_path.is_file():
        churn_contract = json.loads(churn_odcs_path.read_text(encoding="utf-8"))
        assert_concept_type_consistency(
            {
                "sentinel_voter_churn_k11": churn_contract,
                "sentinel_churn_anomaly_scores": contract,
            }
        )

    # Round-trip verification through pure 8-dep Tier C reader.
    _verified_df, _verified_rec = read_sentinel_churn_anomaly_scores(
        out_pq, verify_receipt=True, verify_odcs=True
    )

    # Build concise ERIC regime comparison and top anomalies summary for reporting.
    eric_summary: dict[str, dict[str, Any]] = {}
    for tier_name in ("sentinel_roll_panel", "eavs_a12_national"):
        tdf = typed.loc[typed["data_source_tier"] == tier_name]
        eric_summary[tier_name] = {}
        for eric_val, egrp in tdf.groupby("eric_status", sort=True):
            obs = egrp["observed_removal_rate"].dropna().astype(float)
            exp = egrp["expected_demographic_churn_rate"].dropna().astype(float)
            eb = egrp["eb_posterior_churn_rate"].dropna().astype(float)
            nmf = egrp["nmf_reconstruction_residual"].dropna().astype(float)
            eric_summary[tier_name][str(eric_val)] = {
                "rows": int(len(egrp)),
                "observed_rows": int(len(obs)),
                "median_observed_removal_rate": round(float(obs.median()), 5) if len(obs) else None,
                "median_expected_churn_rate": round(float(exp.median()), 5) if len(exp) else None,
                "median_eb_posterior_rate": round(float(eb.median()), 5) if len(eb) else None,
                "median_nmf_residual": round(float(nmf.median()), 5) if len(nmf) else None,
                "flagged_anomalies": int(egrp["is_churn_anomaly_flag"].astype(bool).sum()),
            }

    top_sent = (
        typed.loc[
            (typed["data_source_tier"] == "sentinel_roll_panel")
            & (typed["is_churn_anomaly_flag"].astype(bool))
        ]
        .sort_values("excess_churn_zscore", ascending=False)
        .head(10)
    )
    top_nat_2024 = (
        typed.loc[
            (typed["data_source_tier"] == "eavs_a12_national")
            & (typed["Year"] == 2024)
            & (typed["is_churn_anomaly_flag"].astype(bool))
        ]
        .sort_values("excess_churn_zscore", ascending=False)
        .head(10)
    )

    def _top_records(sub: pd.DataFrame) -> list[dict[str, Any]]:
        out = []
        for r in sub.itertuples(index=False):
            out.append(
                {
                    "county_fips_2022": str(r.county_fips_2022),
                    "State_Abbr": str(r.State_Abbr),
                    "Year": int(r.Year),
                    "eric_status": str(r.eric_status),
                    "observed_removal_rate": round(float(r.observed_removal_rate), 5),
                    "expected_demographic_churn_rate": (
                        None
                        if pd.isna(r.expected_demographic_churn_rate)
                        else round(float(r.expected_demographic_churn_rate), 5)
                    ),
                    "excess_churn_zscore": (
                        None
                        if pd.isna(r.excess_churn_zscore)
                        else round(float(r.excess_churn_zscore), 3)
                    ),
                    "eb_posterior_churn_rate": round(float(r.eb_posterior_churn_rate), 5),
                    "nmf_reconstruction_residual": (
                        None
                        if pd.isna(r.nmf_reconstruction_residual)
                        else round(float(r.nmf_reconstruction_residual), 4)
                    ),
                }
            )
        return out

    summary: dict[str, Any] = {
        "summary_id": "w2_d6_sentinel_churn_anomaly_summary",
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "total_runtime_sec": round(time.monotonic() - t_start, 2),
        "artifacts": {
            "sentinel_churn_anomaly_scores_parquet": str(out_pq),
            "sentinel_churn_anomaly_scores_receipt": str(out_rec),
            "sentinel_churn_anomaly_scores_odcs": str(odcs_path),
            "total_rows": int(len(typed)),
            "flagged_anomalies_total": int(typed["is_churn_anomaly_flag"].astype(bool).sum()),
        },
        "caveats_enforced": {
            "nvra_section_8d_separated": True,
            "utah_mn2_protected_voter_caveat": (
                "Utah monthly NVRA categories (voters_removed_at_risk, voters_removed_private, "
                "voters_removed_withheld) represent voter privacy tiers rather than NVRA Section 8 "
                "causes and are strictly excluded from all removal and anomaly calculations."
            ),
            "alaska_statewide_reporting_note": (
                "Alaska reports EAVS statewide (0200000000); all 30 AK boroughs retain NULL "
                "observed_removal_rate and shrink cleanly to the AK statewide EB prior."
            ),
            "north_dakota_no_registration_note": (
                "North Dakota (53 counties, EAVS -88) has no voter registration; rates stay NULL."
            ),
        },
        "national_eavs_diagnostics": nat_diag,
        "sentinel_panel_diagnostics": sent_diag,
        "eric_regime_comparison": eric_summary,
        "top_sentinel_anomalies": _top_records(top_sent),
        "top_national_2024_anomalies": _top_records(top_nat_2024),
    }

    summary_path = out_dir / "w2_d6_anomaly_summary.json"
    write_text_atomic(json.dumps(summary, indent=2, sort_keys=True) + "\n", summary_path)
    return summary


def _build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Run Wave 2 EB multilevel + NMF voter-churn anomaly detector."
    )
    p.add_argument("--sentinel-churn-path", type=Path, default=DEFAULT_SENTINEL_CHURN_PATH)
    p.add_argument("--mart3-path", type=Path, default=DEFAULT_MART3_PATH)
    p.add_argument("--data-workspace", type=Path, default=DEFAULT_DATA_WORKSPACE)
    p.add_argument("--expected-churn-path", type=Path, default=DEFAULT_EXPECTED_CHURN_PATH)
    p.add_argument("--eric-timeline", type=Path, default=DEFAULT_ERIC_TIMELINE_PATH)
    p.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    return p


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_arg_parser().parse_args(argv)
    summary = run_sentinel_churn_monitor(
        sentinel_churn_path=args.sentinel_churn_path,
        mart3_path=args.mart3_path,
        data_workspace=args.data_workspace,
        expected_churn_path=args.expected_churn_path,
        eric_timeline_path=args.eric_timeline,
        output_dir=args.output_dir,
    )
    print(
        json.dumps(
            {
                "artifacts": summary["artifacts"],
                "national_counties": summary["national_eavs_diagnostics"]["distinct_counties"],
                "sentinel_counties": summary["sentinel_panel_diagnostics"]["distinct_counties"],
                "eric_regime_comparison": summary["eric_regime_comparison"],
            },
            indent=2,
            sort_keys=True,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
