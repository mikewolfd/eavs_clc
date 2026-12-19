"""Individual-level SPAE 2024 hierarchical MRP wait-time model and blind holdout oracle.

Fits hierarchical partial-pooling MRP models (Ghitza & Gelman 2013) directly on individual-level
MIT SPAE 2024 in-person wait-time microdata (``spae_2024_mrp_design_matrix.parquet``, filtered
strictly to ``spae_wait_bin_valid == True`` = 6,416 unique respondents / 9,260 HUD-fractional
county links) paired with verified county operational shock features
(``county_polling_shock_features.parquet``, 3,144 counties including 9/9 CT Planning Regions).

Model specification (R1-D5 MN2 & R2-D5 audit fixes):
- Separate county covariates (zero raw ``registered_voters / polling_places`` wait proxies):
  ``log1p(inperson_ed_voters_per_site)``, ``log1p(inperson_voters_per_pollworker)`` (requiring
  both ED and EV turnout finite), ``log1p(pop_density_sqmi)``, ``lodes_commute_inflow_share``,
  ``log1p(lodes_jobs_to_res_ratio)``, ``consolidation_load_spike_gt100pct``,
  ``distance_jump_gt025mi``, ``vote_center_indicator``, ``eavs_early_ev_share_2024``,
  ``eavs_mail_share_2024``, ``log1p(noaa_ed_prcp_mean_mm)``, ``noaa_ed_freeze_flag``,
  ``has_paperless_dre_2024``, BPC equipment vintage, Census PDB rural share, CDC SVI overall
  percentile, and CT-bridged CES turnout.
- Individual demographic and voting-mode factors: ``age_band``, ``gender_label``,
  ``race_eth_omb1997``, ``educ_band``, ``income_band``, and ``is_early_in_person``.
- Nested hierarchical random effects: state random intercepts (51 states+DC) and county random
  intercepts estimated via Schur-complement Laplace-EM (MacKay fixed-point) Empirical Bayes
  strictly inside each training fold, with verified expected Fisher information cross-blocks.
- Three coherent heads on the SPAE 5-bin ordinal/probability scale (strictly separated from
  continuous live wait telemetry):
  (a) Hierarchical ordered cumulative logit over ``q12 in {1..5}`` -> 5-bin ordinal midpoint
      expectation (``{0, 5, 20, 45, 75}`` min).
  (b) Hierarchical binary logit for ``P(wait > 30 min)`` (``spae_wait_over_30m_flag``).
  (c) Hierarchical binary logit for ``P(wait > 60 min)`` (``spae_wait_over_60m_flag``).

Honest blind holdout oracle and hard KILL gate:
1. 5-fold county-grouped CV across all N=213 counties (``wait_valid_n >= 10``) with ZERO
   cross-ZIP respondent leakage across folds, evaluating ``effective_n``-weighted Spearman rank
   correlation and empirical 90% posterior predictive interval coverage.
2. 51-state Leave-One-State-Out (LOSO) CV drawing ONE shared ``u_state ~ N(0, tau_state^2)``
   across all counties in the held-out state PLUS independent per-county
   ``u_county ~ N(0, tau_county^2)`` aggregated via county in-person turnout weights plus
   state-level finite-sample SPAE survey noise.
3. Hard KILL gate: if ``effective_n``-weighted county Spearman < 0.60 OR empirical 90% PPI
   coverage < 85%, sets ``mrp_point_estimates_killed = True`` in ``w2_d5_mrp_oracle.json`` and
   strictly NULLs synthetic county MRP point estimates in ``polling_wait_times_mrp_county.parquet``
   while preserving verified descriptive shock flags, state-level MRP benchmarks, direct SPAE
   audit columns, and strictly cycle-scoped live telemetry hooks.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from dataclasses import asdict, dataclass
import json
import math
from pathlib import Path
from typing import Any

from loguru import logger
import numpy as np
import pandas as pd

from companions.benchmarks.survey_spae_hud import SPAE_2024_URL
from companions.common import (
    MIN_FREE_DISK_GIB,
    assert_disk_headroom,
    normalize_county_fips,
    normalize_state_abbr,
    verify_parquet_receipt,
    write_parquet_with_receipt,
)
from companions.odcs import build_odcs_contract_from_parquet, write_odcs_contract
from companions.shocks_polls.wait_times_ingest import load_wait_times_telemetry
from companions.shocks_polls.wait_times_mrp_ingest import (
    DATASET_SPECS,
    MIN_TELEMETRY_REPORTING_SHARE,
    MIN_TELEMETRY_REPORTING_SITES,
    MRP_SYNTHETIC_COUNTY_COLUMNS,
    WAIT_TIMES_MRP_COUNTY_PARQUET_NAME,
    normalize_polling_wait_times_mrp_county,
)
from eavs.io import file_sha256, write_text_atomic

ORACLE_JSON_NAME: str = "w2_d5_mrp_oracle.json"
TARGET_YEAR: int = 2024

SPAE_WAIT_MIDPOINTS: np.ndarray = np.array([0.0, 5.0, 20.0, 45.0, 75.0], dtype=np.float64)
AGE_LEVELS: tuple[str, ...] = ("18-29", "30-44", "45-64", "65+")
GENDER_LEVELS: tuple[str, ...] = ("female", "male")
RACE_LEVELS: tuple[str, ...] = ("white", "black", "hispanic", "asian", "other")
EDUC_LEVELS: tuple[str, ...] = ("hs_or_less", "some_college_2yr", "bachelors", "postgrad")
INCOME_LEVELS: tuple[str, ...] = (
    "under_40k",
    "40k_to_80k",
    "80k_to_150k",
    "150k_plus",
    "prefer_not_to_say",
)

# Reference categories omitted from fixed-effect dummy coding.
_AGE_DUMMIES: tuple[str, ...] = ("18-29", "30-44", "65+")
_RACE_DUMMIES: tuple[str, ...] = ("black", "hispanic", "asian", "other")
_EDUC_DUMMIES: tuple[str, ...] = ("hs_or_less", "bachelors", "postgrad")
_INCOME_DUMMIES: tuple[str, ...] = ("under_40k", "80k_to_150k", "150k_plus", "prefer_not_to_say")

_COUNTY_CONT_SPECS: tuple[str, ...] = (
    "log_ed_voters_per_site",
    "log_voters_per_pollworker",
    "log_pop_density_sqmi",
    "lodes_commute_inflow_share",
    "log_lodes_jobs_to_res",
    "eavs_early_ev_share_2024",
    "eavs_mail_share_2024",
    "log_noaa_ed_prcp_mm",
    "bpc_equipment_age_years",
    "pct_rural_pop_cen_2020",
    "cdc_svi_rpl_themes",
    "ces_vv_turnout_rate",
)

_COUNTY_BIN_SPECS: tuple[str, ...] = (
    "consolidation_load_spike_gt100pct",
    "distance_jump_gt025mi",
    "vote_center_indicator",
    "noaa_ed_freeze_flag",
    "has_paperless_dre_2024",
)

_ONE_TO_ONE_BRIDGE_RELATIONS: frozenset[str] = frozenset({"unchanged", "renamed_1to1"})


def _expit(x: np.ndarray | float) -> np.ndarray:
    arr = np.asarray(x, dtype=np.float64)
    clipped = np.clip(arr, -500.0, 500.0)
    return 1.0 / (1.0 + np.exp(-clipped))


def _logit(p: np.ndarray | float) -> np.ndarray:
    arr = np.clip(np.asarray(p, dtype=np.float64), 1e-12, 1.0 - 1e-12)
    return np.log(arr / (1.0 - arr))


def _norm_cdf(z: np.ndarray) -> np.ndarray:
    arr = np.asarray(z, dtype=np.float64)
    flat = np.array([0.5 * (1.0 + math.erf(float(v) / math.sqrt(2.0))) for v in arr.ravel()])
    return flat.reshape(arr.shape)


def _rankdata(vals: np.ndarray) -> np.ndarray:
    """Compute average mid-ranks in pure NumPy (matching scipy.stats.rankdata)."""
    arr = np.asarray(vals, dtype=np.float64)
    n = arr.size
    if n == 0:
        return np.array([], dtype=np.float64)
    order = np.argsort(arr, kind="mergesort")
    sorted_arr = arr[order]
    ranks = np.empty(n, dtype=np.float64)
    i = 0
    while i < n:
        j = i + 1
        while j < n and sorted_arr[j] == sorted_arr[i]:
            j += 1
        avg_rank = 0.5 * (i + 1 + j)
        ranks[order[i:j]] = avg_rank
        i = j
    return ranks


def _spearman_unweighted(x: np.ndarray, y: np.ndarray) -> float:
    xv = np.asarray(x, dtype=np.float64)
    yv = np.asarray(y, dtype=np.float64)
    valid = np.isfinite(xv) & np.isfinite(yv)
    if int(valid.sum()) < 3:
        return float("nan")
    rx = _rankdata(xv[valid])
    ry = _rankdata(yv[valid])
    rx_c = rx - np.mean(rx)
    ry_c = ry - np.mean(ry)
    denom = float(np.sqrt(np.sum(rx_c**2) * np.sum(ry_c**2)))
    if denom <= 1e-15:
        return 0.0
    return float(np.clip(np.sum(rx_c * ry_c) / denom, -1.0, 1.0))


@dataclass(frozen=True)
class WaitMrpKillGateResult:
    """Honest out-of-sample blind holdout oracle verdict for Dream #5 county MRP."""

    county_cv_weighted_spearman: float
    county_cv_ppi90_coverage: float
    county_cv_over30_weighted_spearman: float
    county_cv_over30_ppi90_coverage: float
    county_cv_wait_eff_n_spearman: float
    county_cv_unweighted_spearman: float
    county_cv_rmse_minutes: float
    county_cv_mae_minutes: float
    loso_state_spearman: float
    loso_state_ppi90_coverage: float
    loso_state_over30_spearman: float
    loso_state_over30_ppi90_coverage: float
    n_eval_counties: int
    n_eval_states: int
    sum_effective_n: float
    sum_wait_effective_n: float
    spearman_floor: float
    ppi90_coverage_floor: float
    kill_gate_passed: bool
    mrp_point_estimates_killed: bool
    kill_reasons: tuple[str, ...]


def weighted_spearman(x: np.ndarray, y: np.ndarray, weights: np.ndarray) -> float:
    """Compute weighted Spearman rank correlation with mid-ranks."""
    xv = np.asarray(x, dtype=np.float64)
    yv = np.asarray(y, dtype=np.float64)
    wv = np.asarray(weights, dtype=np.float64)
    valid = np.isfinite(xv) & np.isfinite(yv) & np.isfinite(wv) & (wv > 0.0)
    if int(valid.sum()) < 3:
        return float("nan")
    rx = _rankdata(xv[valid])
    ry = _rankdata(yv[valid])
    w = wv[valid]
    w = w / np.sum(w)
    mx = float(np.sum(w * rx))
    my = float(np.sum(w * ry))
    vx = float(np.sum(w * (rx - mx) ** 2))
    vy = float(np.sum(w * (ry - my) ** 2))
    if vx <= 1e-15 or vy <= 1e-15:
        return 0.0
    cov = float(np.sum(w * (rx - mx) * (ry - my)))
    return float(np.clip(cov / np.sqrt(vx * vy), -1.0, 1.0))


def resolve_county_fips_2020_map(bridge_df: pd.DataFrame) -> dict[str, str]:
    """Return strict 1:1 county_fips_2022 -> county_fips_2020 map (excluding CT splits)."""
    br = bridge_df.copy()
    br["county_fips_2022"] = normalize_county_fips(br["county_fips_2022"])
    br["county_fips_2020"] = normalize_county_fips(br["county_fips_2020"])
    one_to_one = br.loc[
        br["bitemporal_relation_type"].isin(_ONE_TO_ONE_BRIDGE_RELATIONS)
        & br["county_fips_2022"].notna()
        & br["county_fips_2020"].notna()
    ]
    return (
        one_to_one.drop_duplicates(subset=["county_fips_2022"], keep="first")
        .set_index("county_fips_2022")["county_fips_2020"]
        .to_dict()
    )


def classify_voting_model(
    *,
    mail_share: float | None,
    early_share: float | None,
    ed_share: float | None,
    vote_center_indicator: bool | None,
) -> str:
    """Deterministically classify county voting model, separating all_mail_vote_center."""
    has_mail = mail_share is not None and pd.notna(mail_share)
    has_vc = vote_center_indicator is not None and pd.notna(vote_center_indicator)
    is_mail_primary = has_mail and float(mail_share) >= 0.70
    if is_mail_primary and has_vc and bool(vote_center_indicator):
        return "all_mail_vote_center"
    if is_mail_primary:
        return "all_mail_primary"
    if has_vc and bool(vote_center_indicator):
        return "vote_center"
    if (
        early_share is not None
        and pd.notna(early_share)
        and ed_share is not None
        and pd.notna(ed_share)
        and float(early_share) >= 0.30
        and float(ed_share) >= 0.20
    ):
        return "hybrid"
    if has_vc and not bool(vote_center_indicator):
        return "precinct_traditional"
    return "unknown"


def _standardize_county_covariates(
    df: pd.DataFrame,
    ref_stats: dict[str, tuple[float, float, float]] | None = None,
) -> tuple[np.ndarray, list[str], dict[str, tuple[float, float, float]]]:
    """Build standardized county covariate matrix using strictly training-fold statistics."""
    ed_t = pd.to_numeric(df["eavs_turnout_ed_2024"], errors="coerce").to_numpy(dtype=np.float64)
    ev_t = pd.to_numeric(df["eavs_turnout_ev_2024"], errors="coerce").to_numpy(dtype=np.float64)
    pw_t = pd.to_numeric(df["eavs_pworker_tot_2024"], errors="coerce").to_numpy(dtype=np.float64)
    # MINOR-1: Require BOTH ED and EV turnout finite before summing in-person voters/pollworker.
    both_inperson = np.isfinite(ed_t) & np.isfinite(ev_t)
    inperson_t = np.where(both_inperson, ed_t + ev_t, np.nan)
    v_per_pw = np.where(
        np.isfinite(inperson_t) & np.isfinite(pw_t) & (pw_t > 0.0),
        inperson_t / np.maximum(pw_t, 1.0),
        np.nan,
    )
    raw_cont: dict[str, np.ndarray] = {
        "log_ed_voters_per_site": np.log1p(
            np.clip(
                pd.to_numeric(df["inperson_ed_voters_per_site"], errors="coerce").to_numpy(
                    dtype=np.float64
                ),
                0.0,
                None,
            )
        ),
        "log_voters_per_pollworker": np.log1p(np.clip(v_per_pw, 0.0, None)),
        "log_pop_density_sqmi": np.log1p(
            np.clip(
                pd.to_numeric(df["pop_density_sqmi"], errors="coerce").to_numpy(dtype=np.float64),
                0.0,
                None,
            )
        ),
        "lodes_commute_inflow_share": pd.to_numeric(
            df["lodes_commute_inflow_share"], errors="coerce"
        ).to_numpy(dtype=np.float64),
        "log_lodes_jobs_to_res": np.log1p(
            np.clip(
                pd.to_numeric(df["lodes_jobs_to_res_ratio"], errors="coerce").to_numpy(
                    dtype=np.float64
                ),
                0.0,
                None,
            )
        ),
        "eavs_early_ev_share_2024": pd.to_numeric(
            df["eavs_early_ev_share_2024"], errors="coerce"
        ).to_numpy(dtype=np.float64),
        "eavs_mail_share_2024": pd.to_numeric(df["eavs_mail_share_2024"], errors="coerce").to_numpy(
            dtype=np.float64
        ),
        "log_noaa_ed_prcp_mm": np.log1p(
            np.clip(
                pd.to_numeric(df["noaa_ed_prcp_mean_mm"], errors="coerce").to_numpy(
                    dtype=np.float64
                ),
                0.0,
                None,
            )
        ),
        "bpc_equipment_age_years": pd.to_numeric(
            df["bpc_equipment_age_years"], errors="coerce"
        ).to_numpy(dtype=np.float64),
        "pct_rural_pop_cen_2020": pd.to_numeric(
            df["pct_rural_pop_cen_2020"], errors="coerce"
        ).to_numpy(dtype=np.float64),
        "cdc_svi_rpl_themes": pd.to_numeric(df["cdc_svi_rpl_themes"], errors="coerce").to_numpy(
            dtype=np.float64
        ),
        "ces_vv_turnout_rate": pd.to_numeric(df["ces_vv_turnout_rate"], errors="coerce").to_numpy(
            dtype=np.float64
        ),
    }

    stats_out: dict[str, tuple[float, float, float]] = {} if ref_stats is None else dict(ref_stats)
    cols: list[str] = []
    arrays: list[np.ndarray] = []

    for name in _COUNTY_CONT_SPECS:
        arr = raw_cont[name]
        if ref_stats is None:
            med = float(np.nanmedian(arr)) if np.isfinite(arr).any() else 0.0
            filled = np.where(np.isfinite(arr), arr, med)
            mu = float(np.mean(filled))
            sd = float(np.std(filled))
            if not np.isfinite(sd) or sd < 1e-8:
                sd = 1.0
            stats_out[name] = (med, mu, sd)
        else:
            med, mu, sd = stats_out[name]
            filled = np.where(np.isfinite(arr), arr, med)
        arrays.append(np.clip((filled - mu) / sd, -6.0, 6.0))
        cols.append(name)

    for bcol in _COUNTY_BIN_SPECS:
        vals = df[bcol].fillna(False).astype(bool).to_numpy(dtype=np.float64)
        arrays.append(vals)
        cols.append(bcol)

    return np.column_stack(arrays), cols, stats_out


def _build_individual_design_matrix(df: pd.DataFrame) -> tuple[np.ndarray, list[str]]:
    """Build individual demographic and voting-mode fixed-effect design matrix."""
    cols: list[str] = []
    arrays: list[np.ndarray] = []

    arrays.append((df["voting_mode_label"] == "in_person_early").to_numpy(dtype=np.float64))
    cols.append("is_early_in_person")

    for lvl in _AGE_DUMMIES:
        arrays.append((df["age_band"] == lvl).to_numpy(dtype=np.float64))
        cols.append(f"age_{lvl}")

    arrays.append((df["gender_label"] == "male").to_numpy(dtype=np.float64))
    cols.append("gender_male")

    for lvl in _RACE_DUMMIES:
        arrays.append((df["race_eth_omb1997"] == lvl).to_numpy(dtype=np.float64))
        cols.append(f"race_{lvl}")

    for lvl in _EDUC_DUMMIES:
        arrays.append((df["educ_band"] == lvl).to_numpy(dtype=np.float64))
        cols.append(f"educ_{lvl}")

    for lvl in _INCOME_DUMMIES:
        arrays.append((df["income_band"] == lvl).to_numpy(dtype=np.float64))
        cols.append(f"income_{lvl}")

    return np.column_stack(arrays), cols


def _build_demo_cell_matrix() -> tuple[np.ndarray, pd.DataFrame]:
    """Enumerate the 160 (age x gender x race x educ) demographic cell design rows."""
    rows: list[dict[str, str]] = []
    for age in AGE_LEVELS:
        for gender in GENDER_LEVELS:
            for race in RACE_LEVELS:
                for educ in EDUC_LEVELS:
                    rows.append(
                        {
                            "age_band": age,
                            "gender_label": gender,
                            "race_eth_omb1997": race,
                            "educ_band": educ,
                        }
                    )
    cell_df = pd.DataFrame(rows)
    arrays: list[np.ndarray] = []
    for lvl in _AGE_DUMMIES:
        arrays.append((cell_df["age_band"] == lvl).to_numpy(dtype=np.float64))
    arrays.append((cell_df["gender_label"] == "male").to_numpy(dtype=np.float64))
    for lvl in _RACE_DUMMIES:
        arrays.append((cell_df["race_eth_omb1997"] == lvl).to_numpy(dtype=np.float64))
    for lvl in _EDUC_DUMMIES:
        arrays.append((cell_df["educ_band"] == lvl).to_numpy(dtype=np.float64))
    return np.column_stack(arrays), cell_df


def _rake_4d_marginals(
    seed_4d: np.ndarray,
    m_age: np.ndarray,
    m_gender: np.ndarray,
    m_race: np.ndarray,
    m_educ: np.ndarray,
    *,
    max_iter: int = 25,
    tol: float = 1e-6,
) -> np.ndarray:
    """Iterative Proportional Fitting (IPF) raking of 4D demographic table per county."""
    n_counties = m_age.shape[0]
    table = np.broadcast_to(seed_4d[None, :, :, :, :], (n_counties, 4, 2, 5, 4)).copy()
    eps = 1e-12
    targets = (m_age, m_gender, m_race, m_educ)
    axes_sum = ((2, 3, 4), (1, 3, 4), (1, 2, 4), (1, 2, 3))
    shapes = (
        (n_counties, 4, 1, 1, 1),
        (n_counties, 1, 2, 1, 1),
        (n_counties, 1, 1, 5, 1),
        (n_counties, 1, 1, 1, 4),
    )
    for _ in range(max_iter):
        max_err = 0.0
        for target, sum_ax, bshape in zip(targets, axes_sum, shapes, strict=True):
            cur = np.sum(table, axis=sum_ax)
            err = float(np.max(np.abs(cur - target)))
            if err > max_err:
                max_err = err
            ratio = np.where(cur > eps, target / np.maximum(cur, eps), 0.0)
            table *= ratio.reshape(bshape)
        if max_err < tol:
            break
    totals = np.sum(table, axis=(1, 2, 3, 4), keepdims=True)
    table = np.where(totals > eps, table / np.maximum(totals, eps), 1.0 / 160.0)
    return table.reshape(n_counties, 160)


def _compute_county_income_marginals(
    med_hhd_inc: np.ndarray,
    pns_share: float,
) -> np.ndarray:
    """Compute smooth 5-bin county income shares anchored to county ACS median household income."""
    sigma = 0.78
    med_fallback = float(np.nanmedian(med_hhd_inc)) if np.isfinite(med_hhd_inc).any() else 65_000.0
    med = np.where(np.isfinite(med_hhd_inc) & (med_hhd_inc > 5_000.0), med_hhd_inc, med_fallback)
    mu = np.log(med)
    c40 = _norm_cdf((np.log(40_000.0) - mu) / sigma)
    c80 = _norm_cdf((np.log(80_000.0) - mu) / sigma)
    c150 = _norm_cdf((np.log(150_000.0) - mu) / sigma)
    scale = max(1.0 - float(np.clip(pns_share, 0.0, 0.25)), 0.75)
    p_u40 = np.clip(c40, 0.01, 0.97) * scale
    p_40_80 = np.clip(c80 - c40, 0.01, 0.97) * scale
    p_80_150 = np.clip(c150 - c80, 0.01, 0.97) * scale
    p_150p = np.clip(1.0 - c150, 0.01, 0.97) * scale
    p_pns = np.full_like(p_u40, 1.0 - scale)
    mat = np.column_stack([p_u40, p_40_80, p_80_150, p_150p, p_pns])
    mat = mat / np.sum(mat, axis=1, keepdims=True)
    return mat


def build_county_enriched_features_and_marginals(
    *,
    shock_features_df: pd.DataFrame,
    cvap_county_path: Path,
    healthy_elections_acs_path: Path,
    pdb_county_path: Path,
    cdc_svi_path: Path,
    bpc_equip_age_path: Path,
    county_bridge_path: Path,
) -> tuple[pd.DataFrame, dict[str, np.ndarray]]:
    """Assemble enriched 3,144-county covariate table and exact ACS/CVAP demographic marginals."""
    cf = shock_features_df.copy()
    cf["county_fips_2022"] = normalize_county_fips(cf["county_fips_2022"])
    cf["State_Abbr"] = normalize_state_abbr(cf["State_Abbr"])
    cf = cf.sort_values("county_fips_2022", kind="mergesort").reset_index(drop=True)

    # 1. BLOCKER-1: Strict 1:1 county_fips_2020 map (CT Planning Regions stay NULL).
    bridge = pd.read_parquet(county_bridge_path)
    bridge["county_fips_2022"] = normalize_county_fips(bridge["county_fips_2022"])
    bridge["county_fips_2020"] = normalize_county_fips(bridge["county_fips_2020"])
    f20_map = resolve_county_fips_2020_map(bridge)
    cf["county_fips_2020"] = cf["county_fips_2022"].map(f20_map)

    # 2. PDB 2026 county rural share and median household income.
    pdb = pd.read_parquet(
        pdb_county_path,
        columns=["county_fips_2022", "pct_rural_pop_cen_2020", "med_hhd_inc_acs_20_24"],
    )
    pdb["county_fips_2022"] = normalize_county_fips(pdb["county_fips_2022"])
    cf = cf.merge(pdb.drop_duplicates("county_fips_2022"), on="county_fips_2022", how="left")

    # 3. CDC SVI 2022 overall vulnerability percentile.
    svi = pd.read_parquet(cdc_svi_path, columns=["county_fips_2022", "rpl_themes"])
    svi["county_fips_2022"] = normalize_county_fips(svi["county_fips_2022"])
    svi = svi.rename(columns={"rpl_themes": "cdc_svi_rpl_themes"})
    cf = cf.merge(svi.drop_duplicates("county_fips_2022"), on="county_fips_2022", how="left")

    # 4. BPC state-level weighted equipment vintage (years in use).
    bpc = pd.read_parquet(bpc_equip_age_path, columns=["State_Abbr", "weighted_years_in_use"])
    bpc["State_Abbr"] = normalize_state_abbr(bpc["State_Abbr"])
    bpc = bpc.rename(columns={"weighted_years_in_use": "bpc_equipment_age_years"})
    cf = cf.merge(bpc.drop_duplicates("State_Abbr"), on="State_Abbr", how="left")

    # 5. Deterministic voting_model label (distinguishing all_mail_vote_center).
    cf["voting_model"] = pd.Series(
        [
            classify_voting_model(
                mail_share=row["eavs_mail_share_2024"],
                early_share=row["eavs_early_ev_share_2024"],
                ed_share=row["eavs_inperson_ed_share_2024"],
                vote_center_indicator=row["vote_center_indicator"],
            )
            for _, row in cf.iterrows()
        ],
        dtype="string",
    )

    # 6. CVAP 2020-2024 5-cat OMB 1997 race/ethnicity marginals (3,144/3,144 counties).
    cvap = pd.read_parquet(
        cvap_county_path,
        columns=["county_fips_2022", "lnnumber", "cvap_est"],
    )
    cvap["county_fips_2022"] = normalize_county_fips(cvap["county_fips_2022"])
    cvap_piv = (
        cvap.loc[cvap["lnnumber"].isin([1, 4, 5, 7, 13])]
        .pivot_table(index="county_fips_2022", columns="lnnumber", values="cvap_est", aggfunc="sum")
        .reindex(cf["county_fips_2022"])
        .fillna(0.0)
    )
    tot_cvap = np.maximum(cvap_piv[1].to_numpy(dtype=np.float64), 1.0)
    cf["cvap_total_2024"] = tot_cvap
    r_white = np.clip(cvap_piv[7].to_numpy(dtype=np.float64) / tot_cvap, 0.0, 1.0)
    r_black = np.clip(cvap_piv[5].to_numpy(dtype=np.float64) / tot_cvap, 0.0, 1.0)
    r_hisp = np.clip(cvap_piv[13].to_numpy(dtype=np.float64) / tot_cvap, 0.0, 1.0)
    r_asian = np.clip(cvap_piv[4].to_numpy(dtype=np.float64) / tot_cvap, 0.0, 1.0)
    r_other = np.clip(1.0 - (r_white + r_black + r_hisp + r_asian), 0.001, 1.0)
    m_race = np.column_stack([r_white, r_black, r_hisp, r_asian, r_other])
    m_race = np.maximum(m_race, 1e-4)
    m_race = m_race / np.sum(m_race, axis=1, keepdims=True)

    # 7. Healthy Elections ACS county demographics (bridging CT 09001-09015 -> 09110-09190 & AK).
    he = pd.read_parquet(healthy_elections_acs_path)
    he["fips20"] = normalize_county_fips(he["Geo_FIPS"])
    he = he.loc[he["fips20"].notna()].drop_duplicates("fips20").copy()

    def _num(frame: pd.DataFrame, col: str) -> np.ndarray:
        return pd.to_numeric(frame[col], errors="coerce").fillna(0.0).to_numpy(dtype=np.float64)

    he_counts = pd.DataFrame({"fips20": he["fips20"]})
    he_counts["male_18p"] = (
        _num(he, "male18to24pop")
        + _num(he, "male25to34pop")
        + _num(he, "male35to44pop")
        + _num(he, "male45to54pop")
        + _num(he, "male55to64pop")
        + _num(he, "male65to74pop")
        + _num(he, "male75to84pop")
        + _num(he, "male85over_pop")
    )
    he_counts["female_18p"] = (
        _num(he, "female18to24pop")
        + _num(he, "female25to34pop")
        + _num(he, "female35to44pop")
        + _num(he, "female45to54pop")
        + _num(he, "female55to64pop")
        + _num(he, "female65to74pop")
        + _num(he, "female75to84pop")
        + _num(he, "female85over_pop")
    )
    he_counts["age_18_29"] = (
        _num(he, "male18to24pop")
        + _num(he, "female18to24pop")
        + 0.5 * (_num(he, "male25to34pop") + _num(he, "female25to34pop"))
    )
    he_counts["age_30_44"] = (
        0.5 * (_num(he, "male25to34pop") + _num(he, "female25to34pop"))
        + _num(he, "male35to44pop")
        + _num(he, "female35to44pop")
    )
    he_counts["age_45_64"] = (
        _num(he, "male45to54pop")
        + _num(he, "female45to54pop")
        + _num(he, "male55to64pop")
        + _num(he, "female55to64pop")
    )
    he_counts["age_65p"] = (
        _num(he, "male65to74pop")
        + _num(he, "female65to74pop")
        + _num(he, "male75to84pop")
        + _num(he, "female75to84pop")
        + _num(he, "male85over_pop")
        + _num(he, "female85over_pop")
    )
    he_counts["educ_hs_less"] = _num(he, "less_than_hs") + _num(he, "high_school")
    he_counts["educ_some_col"] = _num(he, "some_college")
    he_counts["educ_bach"] = _num(he, "college_degree")
    he_counts["educ_postgrad"] = (
        _num(he, "masters_degree") + _num(he, "prof_degree") + _num(he, "phd_degree")
    )

    count_cols = [c for c in he_counts.columns if c != "fips20"]
    he_22 = he_counts.rename(columns={"fips20": "county_fips_2022"}).set_index("county_fips_2022")

    ct_br = bridge.loc[bridge["State_Abbr"] == "CT"].merge(
        he_counts, left_on="county_fips_2020", right_on="fips20", how="inner"
    )
    for col in count_cols:
        ct_br[col] = ct_br[col] * ct_br["voter_share_of_2020_county"].astype(float)
    ct_agg = ct_br.groupby("county_fips_2022")[count_cols].sum()

    ak_extra_rows: dict[str, pd.Series] = {}
    if "02261" in he_22.index:
        for child_fips in ("02063", "02066"):
            if child_fips not in he_22.index:
                ak_extra_rows[child_fips] = he_22.loc["02261"]
    extra_frames = [ct_agg]
    if ak_extra_rows:
        extra_frames.append(pd.DataFrame.from_dict(ak_extra_rows, orient="index"))
    he_full = pd.concat([he_22, *extra_frames], axis=0)
    he_full = he_full[~he_full.index.duplicated(keep="last")].reindex(cf["county_fips_2022"])

    for col in count_cols:
        if he_full[col].isna().any():
            he_full[col] = he_full[col].fillna(float(he_full[col].median()))

    m_age = he_full[["age_18_29", "age_30_44", "age_45_64", "age_65p"]].to_numpy(dtype=np.float64)
    m_age = np.maximum(m_age, 1e-4)
    m_age = m_age / np.sum(m_age, axis=1, keepdims=True)

    m_gender = he_full[["female_18p", "male_18p"]].to_numpy(dtype=np.float64)
    m_gender = np.maximum(m_gender, 1e-4)
    m_gender = m_gender / np.sum(m_gender, axis=1, keepdims=True)

    m_educ = he_full[["educ_hs_less", "educ_some_col", "educ_bach", "educ_postgrad"]].to_numpy(
        dtype=np.float64
    )
    m_educ = np.maximum(m_educ, 1e-4)
    m_educ = m_educ / np.sum(m_educ, axis=1, keepdims=True)

    ed_s = pd.to_numeric(cf["eavs_inperson_ed_share_2024"], errors="coerce").to_numpy(
        dtype=np.float64
    )
    ev_s = pd.to_numeric(cf["eavs_early_ev_share_2024"], errors="coerce").to_numpy(dtype=np.float64)
    inperson_tot = ed_s + ev_s
    raw_early_cond = np.where(
        np.isfinite(inperson_tot) & (inperson_tot > 0.01),
        ev_s / np.maximum(inperson_tot, 1e-6),
        np.nan,
    )
    cf["_raw_early_cond"] = raw_early_cond
    st_early_med = cf.groupby("State_Abbr")["_raw_early_cond"].transform("median")
    early_cond = (
        cf["_raw_early_cond"]
        .fillna(st_early_med)
        .fillna(0.41)
        .clip(0.02, 0.98)
        .to_numpy(dtype=np.float64)
    )
    cf = cf.drop(columns=["_raw_early_cond"])

    inperson_votes = pd.to_numeric(cf["eavs_turnout_ed_2024"], errors="coerce").fillna(
        0.0
    ).to_numpy(float) + pd.to_numeric(cf["eavs_turnout_ev_2024"], errors="coerce").fillna(
        0.0
    ).to_numpy(float)
    inperson_votes = np.where(inperson_votes > 0.0, inperson_votes, cf["cvap_total_2024"] * 0.5)
    cf["inperson_rollup_weight"] = inperson_votes

    marginals = {
        "m_age": m_age,
        "m_gender": m_gender,
        "m_race": m_race,
        "m_educ": m_educ,
        "early_inperson_share": early_cond,
        "med_hhd_inc": pd.to_numeric(cf["med_hhd_inc_acs_20_24"], errors="coerce").to_numpy(
            dtype=np.float64
        ),
    }
    return cf, marginals


def _estimate_4d_seed_and_pns(train_df: pd.DataFrame) -> tuple[np.ndarray, float]:
    """Compute weighted national 4D demographic seed table strictly on the training fold."""
    seed = np.full((4, 2, 5, 4), 1e-3, dtype=np.float64)
    age_idx = {k: i for i, k in enumerate(AGE_LEVELS)}
    gen_idx = {k: i for i, k in enumerate(GENDER_LEVELS)}
    race_idx = {k: i for i, k in enumerate(RACE_LEVELS)}
    educ_idx = {k: i for i, k in enumerate(EDUC_LEVELS)}

    w_col = (
        train_df["mrp_weight_final"].to_numpy(dtype=np.float64)
        if "mrp_weight_final" in train_df.columns
        else train_df["mrp_weight_stacked"].to_numpy(dtype=np.float64)
    )
    w_col = np.where(np.isfinite(w_col) & (w_col > 0.0), w_col, 0.0)
    a_arr = train_df["age_band"].map(age_idx).fillna(-1).to_numpy(dtype=np.int64)
    g_arr = train_df["gender_label"].map(gen_idx).fillna(-1).to_numpy(dtype=np.int64)
    r_arr = train_df["race_eth_omb1997"].map(race_idx).fillna(-1).to_numpy(dtype=np.int64)
    e_arr = train_df["educ_band"].map(educ_idx).fillna(-1).to_numpy(dtype=np.int64)
    valid = (a_arr >= 0) & (g_arr >= 0) & (r_arr >= 0) & (e_arr >= 0) & (w_col > 0.0)
    np.add.at(seed, (a_arr[valid], g_arr[valid], r_arr[valid], e_arr[valid]), w_col[valid])
    seed /= np.sum(seed)

    pns_mask = (train_df["income_band"] == "prefer_not_to_say").to_numpy(dtype=np.float64)
    pns_share = float(np.sum(w_col * pns_mask) / max(float(np.sum(w_col)), 1e-9))
    return seed, float(np.clip(pns_share, 0.01, 0.25))


def _kish_scaled_weights(raw_weights: np.ndarray, obs_ids: np.ndarray) -> np.ndarray:
    """Scale fractional survey weights to match the Kish effective sample size."""
    w = np.asarray(raw_weights, dtype=np.float64)
    df_w = pd.DataFrame({"obs": obs_ids, "w": w}).groupby("obs", sort=False)["w"].sum()
    w_resp = df_w.to_numpy(dtype=np.float64)
    w_sum = float(np.sum(w_resp))
    w_sq = float(np.sum(w_resp**2))
    if w_sum <= 0.0 or w_sq <= 0.0:
        return w
    n_eff = (w_sum**2) / w_sq
    return w * (n_eff / w_sum)


@dataclass
class HierarchicalBinaryFit:
    """Fitted hierarchical binary logit with Schur-complement Laplace covariance."""

    intercept: float
    beta: np.ndarray
    u_state: np.ndarray
    u_county: np.ndarray
    cov_p: np.ndarray
    var_county: np.ndarray
    tau_state: float
    tau_county: float
    state_to_idx: dict[str, int]
    county_to_idx: dict[str, int]


@dataclass
class HierarchicalOrderedFit:
    """Fitted hierarchical 5-bin ordered cumulative logit with Schur-complement Laplace cov."""

    thresholds: np.ndarray
    beta: np.ndarray
    u_state: np.ndarray
    u_county: np.ndarray
    cov_p: np.ndarray
    var_county: np.ndarray
    tau_state: float
    tau_county: float
    state_to_idx: dict[str, int]
    county_to_idx: dict[str, int]


def _fit_hierarchical_binary_logit(
    X_fixed: np.ndarray,
    y: np.ndarray,
    weights: np.ndarray,
    state_idx: np.ndarray,
    county_idx: np.ndarray,
    n_states: int,
    n_counties: int,
    state_to_idx: dict[str, int],
    county_to_idx: dict[str, int],
    *,
    beta_prior_sd: float = 1.5,
    n_em_iters: int = 5,
) -> HierarchicalBinaryFit:
    """Fit nested state+county hierarchical logistic model via Schur-complement Laplace-EM."""
    from scipy import optimize

    n_obs, p_beta = X_fixed.shape
    p_main = 1 + p_beta + n_states
    n_total = p_main + n_counties

    A_p = np.zeros((n_obs, p_main), dtype=np.float64)
    A_p[:, 0] = 1.0
    A_p[:, 1 : 1 + p_beta] = X_fixed
    A_p[np.arange(n_obs), 1 + p_beta + state_idx] = 1.0

    tau_state_sq = 0.25
    tau_county_sq = 0.16
    beta_prec = 1.0 / (beta_prior_sd**2)

    p_bar = float(np.clip(np.average(y, weights=weights), 0.005, 0.995))
    params = np.zeros(n_total, dtype=np.float64)
    params[0] = float(_logit(p_bar))

    cov_p = np.eye(p_main, dtype=np.float64) * 0.01
    var_c = np.full(n_counties, tau_county_sq, dtype=np.float64)

    for _em in range(n_em_iters):
        prec = np.zeros(n_total, dtype=np.float64)
        prec[1 : 1 + p_beta] = beta_prec
        prec[1 + p_beta : p_main] = 1.0 / max(tau_state_sq, 1e-4)
        prec[p_main:] = 1.0 / max(tau_county_sq, 1e-4)

        def _obj_grad(theta: np.ndarray) -> tuple[float, np.ndarray]:
            th_p = theta[:p_main]
            u_c = theta[p_main:]
            eta = A_p @ th_p + u_c[county_idx]
            nll = float(np.sum(weights * (np.logaddexp(0.0, eta) - y * eta)))
            pen = 0.5 * float(np.sum(prec * (theta**2)))
            prob = _expit(eta)
            diff = weights * (prob - y)
            grad = np.empty_like(theta)
            grad[:p_main] = A_p.T @ diff + prec[:p_main] * th_p
            grad_c = np.bincount(county_idx, weights=diff, minlength=n_counties)
            grad[p_main:] = grad_c + prec[p_main:] * u_c
            return nll + pen, grad

        res = optimize.minimize(
            _obj_grad,
            params,
            jac=True,
            method="L-BFGS-B",
            options={"maxiter": 250, "ftol": 1e-9},
        )
        params = res.x

        eta = A_p @ params[:p_main] + params[p_main:][county_idx]
        prob = _expit(eta)
        w_h = weights * prob * (1.0 - prob)

        H_pp = (A_p.T * w_h) @ A_p + np.diag(prec[:p_main])
        d_cc = np.bincount(county_idx, weights=w_h, minlength=n_counties) + prec[p_main:]
        inv_d_cc = 1.0 / np.maximum(d_cc, 1e-8)

        H_cp = np.zeros((n_counties, p_main), dtype=np.float64)
        np.add.at(H_cp, county_idx, A_p * w_h[:, None])

        schur = H_pp - (H_cp.T * inv_d_cc) @ H_cp
        schur = 0.5 * (schur + schur.T) + np.eye(p_main) * 1e-8
        cov_p = np.linalg.inv(schur)
        cov_p = 0.5 * (cov_p + cov_p.T)

        h_cov_h = np.sum((H_cp @ cov_p) * H_cp, axis=1)
        var_c = np.maximum(inv_d_cc + (inv_d_cc**2) * h_cov_h, 1e-8)

        u_st = params[1 + p_beta : p_main]
        var_st = np.maximum(np.diag(cov_p)[1 + p_beta : p_main], 0.0)
        gamma_st = float(np.sum(np.clip(1.0 - var_st / max(tau_state_sq, 1e-6), 0.0, 1.0)))
        if gamma_st > 1.0:
            new_tau_st_sq = float(np.clip(np.sum(u_st**2) / gamma_st, 0.01**2, 2.5**2))
        else:
            new_tau_st_sq = float(np.clip(np.mean(u_st**2 + var_st), 0.01**2, 2.5**2))

        u_ct = params[p_main:]
        gamma_ct = float(np.sum(np.clip(1.0 - var_c / max(tau_county_sq, 1e-6), 0.0, 1.0)))
        if gamma_ct > 1.0:
            new_tau_ct_sq = float(np.clip(np.sum(u_ct**2) / gamma_ct, 0.02**2, 2.0**2))
        else:
            new_tau_ct_sq = float(np.clip(np.mean(u_ct**2 + var_c), 0.02**2, 2.0**2))

        rel_change = max(
            abs(new_tau_st_sq - tau_state_sq) / max(tau_state_sq, 1e-6),
            abs(new_tau_ct_sq - tau_county_sq) / max(tau_county_sq, 1e-6),
        )
        tau_state_sq = new_tau_st_sq
        tau_county_sq = new_tau_ct_sq
        if rel_change < 1e-2:
            break

    return HierarchicalBinaryFit(
        intercept=float(params[0]),
        beta=params[1 : 1 + p_beta].copy(),
        u_state=params[1 + p_beta : p_main].copy(),
        u_county=params[p_main:].copy(),
        cov_p=cov_p,
        var_county=var_c,
        tau_state=float(np.sqrt(tau_state_sq)),
        tau_county=float(np.sqrt(tau_county_sq)),
        state_to_idx=state_to_idx,
        county_to_idx=county_to_idx,
    )


def _unpack_ordered_thresholds(t_raw: np.ndarray) -> np.ndarray:
    """Map unconstrained [a1, log_d2, log_d3, log_d4] to strictly increasing thresholds."""
    a1 = t_raw[0]
    d2 = np.exp(np.clip(t_raw[1], -8.0, 4.0))
    d3 = np.exp(np.clip(t_raw[2], -8.0, 4.0))
    d4 = np.exp(np.clip(t_raw[3], -8.0, 4.0))
    return np.array([a1, a1 + d2, a1 + d2 + d3, a1 + d2 + d3 + d4], dtype=np.float64)


def _ordered_probs_from_eta(thresholds: np.ndarray, eta: np.ndarray) -> np.ndarray:
    """Compute 5-bin ordered cumulative logit probabilities P(Y = k | eta), shape (..., 5)."""
    c1 = _expit(thresholds[0] - eta)
    c2 = _expit(thresholds[1] - eta)
    c3 = _expit(thresholds[2] - eta)
    c4 = _expit(thresholds[3] - eta)
    p1 = c1
    p2 = np.maximum(c2 - c1, 1e-12)
    p3 = np.maximum(c3 - c2, 1e-12)
    p4 = np.maximum(c4 - c3, 1e-12)
    p5 = np.maximum(1.0 - c4, 1e-12)
    probs = np.stack([p1, p2, p3, p4, p5], axis=-1)
    probs /= np.sum(probs, axis=-1, keepdims=True)
    return probs


def compute_ordered_logit_expected_fisher_blocks(
    params: np.ndarray,
    A_lin: np.ndarray,
    county_idx: np.ndarray,
    weights: np.ndarray,
    prec: np.ndarray,
    n_counties: int,
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Compute exact expected Fisher information blocks (H_pp, H_cp, d_cc) for ordered logit.

    Matches the exact second derivative of expected penalized NLL
    ``E_{Y ~ P(params)}[-log P(Y | theta)] + 0.5 * sum(prec * theta^2)`` at ``theta = params``.
    """
    n_obs, p_lin = A_lin.shape
    p_thresh = 4
    p_main = p_thresh + p_lin

    t_raw = params[:p_thresh]
    alpha = _unpack_ordered_thresholds(t_raw)
    eta = A_lin @ params[p_thresh:p_main] + params[p_main:][county_idx]
    F_inner = _expit(alpha[None, :] - eta[:, None])
    f_inner = F_inner * (1.0 - F_inner)

    F_pad = np.column_stack([np.zeros(n_obs), F_inner, np.ones(n_obs)])
    f_pad = np.column_stack([np.zeros(n_obs), f_inner, np.zeros(n_obs)])
    P_bins = np.maximum(F_pad[:, 1:] - F_pad[:, :-1], 1e-12)

    d2 = np.exp(np.clip(t_raw[1], -8.0, 4.0))
    d3 = np.exp(np.clip(t_raw[2], -8.0, 4.0))
    d4 = np.exp(np.clip(t_raw[3], -8.0, 4.0))
    J_at = np.array(
        [
            [1.0, 0.0, 0.0, 0.0],
            [1.0, d2, 0.0, 0.0],
            [1.0, d2, d3, 0.0],
            [1.0, d2, d3, d4],
        ],
        dtype=np.float64,
    )

    # MAJOR-1 FIX: s_eta = -d log P_k / d eta = (f_{k+1} - f_k) / P_k has opposite sign to
    # s_a = +d log P_k / d alpha = (1[j==k]*f_{k+1} - 1[j==k-1]*f_k) / P_k, so the cross-block
    # E[(d log P / d alpha)(d log P / d eta)] subtracts (wk_pk * s_eta) * s_a!
    I_eta = np.zeros(n_obs, dtype=np.float64)
    I_a_eta = np.zeros((n_obs, 4), dtype=np.float64)
    I_aa = np.zeros((4, 4), dtype=np.float64)
    for k in range(5):
        pk = P_bins[:, k]
        fk_hi = f_pad[:, k + 1]
        fk_lo = f_pad[:, k]
        s_eta = (fk_hi - fk_lo) / pk
        wk_pk = weights * pk
        I_eta += wk_pk * (s_eta**2)
        s_a = np.zeros((n_obs, 4), dtype=np.float64)
        if k < 4:
            s_a[:, k] += fk_hi / pk
        if k > 0:
            s_a[:, k - 1] -= fk_lo / pk
        I_a_eta -= (wk_pk * s_eta)[:, None] * s_a
        I_aa += (s_a.T * wk_pk) @ s_a

    I_tt = J_at.T @ I_aa @ J_at
    I_t_eta = I_a_eta @ J_at

    H_pp = np.zeros((p_main, p_main), dtype=np.float64)
    H_pp[:p_thresh, :p_thresh] = I_tt
    H_pp[:p_thresh, p_thresh:] = I_t_eta.T @ A_lin
    H_pp[p_thresh:, :p_thresh] = H_pp[:p_thresh, p_thresh:].T
    H_pp[p_thresh:, p_thresh:] = (A_lin.T * I_eta) @ A_lin
    H_pp += np.diag(prec[:p_main])

    d_cc = np.bincount(county_idx, weights=I_eta, minlength=n_counties) + prec[p_main:]

    H_cp = np.zeros((n_counties, p_main), dtype=np.float64)
    np.add.at(H_cp, county_idx, np.column_stack([I_t_eta, A_lin * I_eta[:, None]]))
    return H_pp, H_cp, d_cc


def _fit_hierarchical_ordered_logit(
    X_fixed: np.ndarray,
    y_code: np.ndarray,
    weights: np.ndarray,
    state_idx: np.ndarray,
    county_idx: np.ndarray,
    n_states: int,
    n_counties: int,
    state_to_idx: dict[str, int],
    county_to_idx: dict[str, int],
    *,
    beta_prior_sd: float = 1.5,
    n_em_iters: int = 5,
) -> HierarchicalOrderedFit:
    """Fit nested state+county hierarchical 5-bin cumulative logit via Laplace-EM."""
    from scipy import optimize

    n_obs, p_beta = X_fixed.shape
    p_thresh = 4
    p_lin = p_beta + n_states
    p_main = p_thresh + p_lin
    n_total = p_main + n_counties

    A_lin = np.zeros((n_obs, p_lin), dtype=np.float64)
    A_lin[:, :p_beta] = X_fixed
    A_lin[np.arange(n_obs), p_beta + state_idx] = 1.0

    y0 = (np.asarray(y_code, dtype=np.int64) - 1).clip(0, 4)
    cum_shares = np.array(
        [float(np.clip(np.average(y0 <= k, weights=weights), 0.01, 0.99)) for k in range(4)],
        dtype=np.float64,
    )
    a_init = _logit(cum_shares)
    params = np.zeros(n_total, dtype=np.float64)
    params[0] = a_init[0]
    params[1] = np.log(max(a_init[1] - a_init[0], 0.1))
    params[2] = np.log(max(a_init[2] - a_init[1], 0.1))
    params[3] = np.log(max(a_init[3] - a_init[2], 0.1))

    tau_state_sq = 0.25
    tau_county_sq = 0.16
    beta_prec = 1.0 / (beta_prior_sd**2)

    cov_p = np.eye(p_main, dtype=np.float64) * 0.01
    var_c = np.full(n_counties, tau_county_sq, dtype=np.float64)
    idx_obs = np.arange(n_obs)

    for _em in range(n_em_iters):
        prec = np.zeros(n_total, dtype=np.float64)
        prec[p_thresh : p_thresh + p_beta] = beta_prec
        prec[p_thresh + p_beta : p_main] = 1.0 / max(tau_state_sq, 1e-4)
        prec[p_main:] = 1.0 / max(tau_county_sq, 1e-4)

        def _obj_grad(theta: np.ndarray) -> tuple[float, np.ndarray]:
            t_raw = theta[:p_thresh]
            th_lin = theta[p_thresh:p_main]
            u_c = theta[p_main:]
            alpha = _unpack_ordered_thresholds(t_raw)
            eta = A_lin @ th_lin + u_c[county_idx]

            F_inner = _expit(alpha[None, :] - eta[:, None])
            F_hi = np.where(y0 < 4, F_inner[idx_obs, np.minimum(y0, 3)], 1.0)
            F_lo = np.where(y0 > 0, F_inner[idx_obs, np.maximum(y0 - 1, 0)], 0.0)
            p_y = np.maximum(F_hi - F_lo, 1e-12)

            nll = -float(np.sum(weights * np.log(p_y)))
            pen = 0.5 * float(np.sum(prec * (theta**2)))

            f_hi = np.where(y0 < 4, F_hi * (1.0 - F_hi), 0.0)
            f_lo = np.where(y0 > 0, F_lo * (1.0 - F_lo), 0.0)
            d_nll_d_eta = weights * (f_hi - f_lo) / p_y

            grad_alpha = np.zeros(4, dtype=np.float64)
            for k in range(4):
                m_hi = y0 == k
                m_lo = y0 == (k + 1)
                g_k = 0.0
                if np.any(m_hi):
                    g_k -= float(np.sum(weights[m_hi] * f_hi[m_hi] / p_y[m_hi]))
                if np.any(m_lo):
                    g_k += float(np.sum(weights[m_lo] * f_lo[m_lo] / p_y[m_lo]))
                grad_alpha[k] = g_k

            d2 = np.exp(np.clip(t_raw[1], -8.0, 4.0))
            d3 = np.exp(np.clip(t_raw[2], -8.0, 4.0))
            d4 = np.exp(np.clip(t_raw[3], -8.0, 4.0))
            grad_t = np.array(
                [
                    np.sum(grad_alpha),
                    d2 * np.sum(grad_alpha[1:]),
                    d3 * np.sum(grad_alpha[2:]),
                    d4 * grad_alpha[3],
                ],
                dtype=np.float64,
            )

            grad = np.empty_like(theta)
            grad[:p_thresh] = grad_t
            grad[p_thresh:p_main] = A_lin.T @ d_nll_d_eta + prec[p_thresh:p_main] * th_lin
            grad_c = np.bincount(county_idx, weights=d_nll_d_eta, minlength=n_counties)
            grad[p_main:] = grad_c + prec[p_main:] * u_c
            return nll + pen, grad

        res = optimize.minimize(
            _obj_grad,
            params,
            jac=True,
            method="L-BFGS-B",
            options={"maxiter": 300, "ftol": 1e-9},
        )
        params = res.x

        H_pp, H_cp, d_cc = compute_ordered_logit_expected_fisher_blocks(
            params, A_lin, county_idx, weights, prec, n_counties
        )
        inv_d_cc = 1.0 / np.maximum(d_cc, 1e-8)

        schur = H_pp - (H_cp.T * inv_d_cc) @ H_cp
        schur = 0.5 * (schur + schur.T) + np.eye(p_main) * 1e-8
        cov_p = np.linalg.inv(schur)
        cov_p = 0.5 * (cov_p + cov_p.T)

        h_cov_h = np.sum((H_cp @ cov_p) * H_cp, axis=1)
        var_c = np.maximum(inv_d_cc + (inv_d_cc**2) * h_cov_h, 1e-8)

        u_st = params[p_thresh + p_beta : p_main]
        var_st = np.maximum(np.diag(cov_p)[p_thresh + p_beta : p_main], 0.0)
        gamma_st = float(np.sum(np.clip(1.0 - var_st / max(tau_state_sq, 1e-6), 0.0, 1.0)))
        if gamma_st > 1.0:
            new_tau_st_sq = float(np.clip(np.sum(u_st**2) / gamma_st, 0.01**2, 2.5**2))
        else:
            new_tau_st_sq = float(np.clip(np.mean(u_st**2 + var_st), 0.01**2, 2.5**2))

        u_ct = params[p_main:]
        gamma_ct = float(np.sum(np.clip(1.0 - var_c / max(tau_county_sq, 1e-6), 0.0, 1.0)))
        if gamma_ct > 1.0:
            new_tau_ct_sq = float(np.clip(np.sum(u_ct**2) / gamma_ct, 0.02**2, 2.0**2))
        else:
            new_tau_ct_sq = float(np.clip(np.mean(u_ct**2 + var_c), 0.02**2, 2.0**2))

        rel_change = max(
            abs(new_tau_st_sq - tau_state_sq) / max(tau_state_sq, 1e-6),
            abs(new_tau_ct_sq - tau_county_sq) / max(tau_county_sq, 1e-6),
        )
        tau_state_sq = new_tau_st_sq
        tau_county_sq = new_tau_ct_sq
        if rel_change < 1e-2:
            break

    return HierarchicalOrderedFit(
        thresholds=_unpack_ordered_thresholds(params[:p_thresh]),
        beta=params[p_thresh : p_thresh + p_beta].copy(),
        u_state=params[p_thresh + p_beta : p_main].copy(),
        u_county=params[p_main:].copy(),
        cov_p=cov_p,
        var_county=var_c,
        tau_state=float(np.sqrt(tau_state_sq)),
        tau_county=float(np.sqrt(tau_county_sq)),
        state_to_idx=state_to_idx,
        county_to_idx=county_to_idx,
    )


def _poststratify_county_binary_point(
    fit: HierarchicalBinaryFit,
    X_county: np.ndarray,
    demo_cell_X: np.ndarray,
    cell_weights_4d: np.ndarray,
    income_weights: np.ndarray,
    early_share: np.ndarray,
    state_indices: np.ndarray,
    county_indices: np.ndarray,
    *,
    p_indiv_demo: int,
    p_income: int,
) -> np.ndarray:
    """Compute exact nonlinear poststratified county probability E_demo[expit(eta)]."""
    beta_early = fit.beta[0]
    beta_demo = fit.beta[1 : 1 + p_indiv_demo]
    beta_inc = fit.beta[1 + p_indiv_demo : 1 + p_indiv_demo + p_income]
    beta_cty = fit.beta[1 + p_indiv_demo + p_income :]

    u_st = np.where(state_indices >= 0, fit.u_state[np.maximum(state_indices, 0)], 0.0)
    u_ct = np.where(county_indices >= 0, fit.u_county[np.maximum(county_indices, 0)], 0.0)
    eta_county = fit.intercept + X_county @ beta_cty + u_st + u_ct

    eta_demo = demo_cell_X @ beta_demo
    inc_shifts = np.array([beta_inc[0], 0.0, beta_inc[1], beta_inc[2], beta_inc[3]], dtype=float)

    out = np.zeros(len(eta_county), dtype=np.float64)
    for mode_val, mode_w in ((0.0, 1.0 - early_share), (beta_early, early_share)):
        for k_inc in range(5):
            w_mk = mode_w * income_weights[:, k_inc]
            eta_mat = (eta_county + mode_val + inc_shifts[k_inc])[:, None] + eta_demo[None, :]
            p_mat = _expit(eta_mat)
            out += w_mk * np.sum(cell_weights_4d * p_mat, axis=1)
    return np.clip(out, 0.0, 1.0)


def _poststratify_county_ordered_point(
    fit: HierarchicalOrderedFit,
    X_county: np.ndarray,
    demo_cell_X: np.ndarray,
    cell_weights_4d: np.ndarray,
    income_weights: np.ndarray,
    early_share: np.ndarray,
    state_indices: np.ndarray,
    county_indices: np.ndarray,
    *,
    p_indiv_demo: int,
    p_income: int,
) -> tuple[np.ndarray, np.ndarray]:
    """Compute exact poststratified 5-bin ordinal midpoint expectation & within-county variance."""
    beta_early = fit.beta[0]
    beta_demo = fit.beta[1 : 1 + p_indiv_demo]
    beta_inc = fit.beta[1 + p_indiv_demo : 1 + p_indiv_demo + p_income]
    beta_cty = fit.beta[1 + p_indiv_demo + p_income :]

    u_st = np.where(state_indices >= 0, fit.u_state[np.maximum(state_indices, 0)], 0.0)
    u_ct = np.where(county_indices >= 0, fit.u_county[np.maximum(county_indices, 0)], 0.0)
    eta_county = X_county @ beta_cty + u_st + u_ct
    eta_demo = demo_cell_X @ beta_demo
    inc_shifts = np.array([beta_inc[0], 0.0, beta_inc[1], beta_inc[2], beta_inc[3]], dtype=float)

    mean_mid = np.zeros(len(eta_county), dtype=np.float64)
    mean_sq = np.zeros(len(eta_county), dtype=np.float64)
    m_sq_vals = SPAE_WAIT_MIDPOINTS**2

    for mode_val, mode_w in ((0.0, 1.0 - early_share), (beta_early, early_share)):
        for k_inc in range(5):
            w_mk = mode_w * income_weights[:, k_inc]
            eta_mat = (eta_county + mode_val + inc_shifts[k_inc])[:, None] + eta_demo[None, :]
            probs = _ordered_probs_from_eta(fit.thresholds, eta_mat)
            cell_mean = probs @ SPAE_WAIT_MIDPOINTS
            cell_sq = probs @ m_sq_vals
            mean_mid += w_mk * np.sum(cell_weights_4d * cell_mean, axis=1)
            mean_sq += w_mk * np.sum(cell_weights_4d * cell_sq, axis=1)

    within_var = np.maximum(mean_sq - mean_mid**2, 1.0)
    return mean_mid, within_var


def _county_demo_moment_design(
    beta: np.ndarray,
    X_county: np.ndarray,
    demo_cell_X: np.ndarray,
    cell_weights_4d: np.ndarray,
    income_weights: np.ndarray,
    early_share: np.ndarray,
    *,
    p_indiv_demo: int,
    p_income: int,
) -> tuple[np.ndarray, np.ndarray]:
    """Compute county expected feature vector X_bar and within-county demographic eta SD."""
    beta_demo_map = beta[1 : 1 + p_indiv_demo]
    beta_inc_map = beta[1 + p_indiv_demo : 1 + p_indiv_demo + p_income]
    inc_shifts_map = np.array(
        [beta_inc_map[0], 0.0, beta_inc_map[1], beta_inc_map[2], beta_inc_map[3]], dtype=float
    )
    eta_demo_map = demo_cell_X @ beta_demo_map
    var_demo_4d = np.sum(
        cell_weights_4d * (eta_demo_map[None, :] - (cell_weights_4d @ eta_demo_map)[:, None]) ** 2,
        axis=1,
    )
    mean_inc_map = income_weights @ inc_shifts_map
    var_inc = np.sum(
        income_weights * (inc_shifts_map[None, :] - mean_inc_map[:, None]) ** 2, axis=1
    )
    var_mode = early_share * (1.0 - early_share) * (beta[0] ** 2)
    sd_within_eta = np.sqrt(np.maximum(var_demo_4d + var_inc + var_mode, 1e-8))

    mean_demo_x = cell_weights_4d @ demo_cell_X
    mean_inc_x = np.column_stack(
        [
            income_weights[:, 0],
            income_weights[:, 2],
            income_weights[:, 3],
            income_weights[:, 4],
        ]
    )
    X_bar = np.column_stack([early_share, mean_demo_x, mean_inc_x, X_county])
    return X_bar, sd_within_eta


def _draw_posterior_predictive_binary(
    fit: HierarchicalBinaryFit,
    X_county: np.ndarray,
    demo_cell_X: np.ndarray,
    cell_weights_4d: np.ndarray,
    income_weights: np.ndarray,
    early_share: np.ndarray,
    state_indices: np.ndarray,
    county_indices: np.ndarray,
    *,
    p_indiv_demo: int,
    p_income: int,
    n_draws: int,
    rng: np.random.Generator,
    wait_eff_n: np.ndarray | None = None,
    hud_split_var_factor: np.ndarray | None = None,
    between_county_prob_var: float = 0.004,
    shared_unseen_state_draw: bool = False,
) -> np.ndarray:
    """Draw M posterior predictive county probabilities (shape M x N_c)."""
    n_c = len(X_county)
    p_beta = len(fit.beta)
    n_st = len(fit.u_state)
    mean_p = np.concatenate([[fit.intercept], fit.beta, fit.u_state])
    L = np.linalg.cholesky(fit.cov_p + np.eye(len(mean_p)) * 1e-9)
    draws_p = mean_p[None, :] + (rng.standard_normal((n_draws, len(mean_p))) @ L.T)

    obs_c_mask = county_indices >= 0
    u_c_mean = np.where(obs_c_mask, fit.u_county[np.maximum(county_indices, 0)], 0.0)
    u_c_sd = np.where(
        obs_c_mask,
        np.sqrt(fit.var_county[np.maximum(county_indices, 0)]),
        fit.tau_county,
    )
    u_c_draws = u_c_mean[None, :] + rng.standard_normal((n_draws, n_c)) * u_c_sd[None, :]

    unseen_st = state_indices < 0
    if shared_unseen_state_draw:
        # MAJOR-3: ONE shared u_state ~ N(0, tau_state^2) broadcast across all counties in state!
        prior_st_draws = np.broadcast_to(
            rng.standard_normal((n_draws, 1)) * fit.tau_state, (n_draws, n_c)
        )
    else:
        prior_st_draws = rng.standard_normal((n_draws, n_c)) * fit.tau_state

    X_bar, sd_within_eta = _county_demo_moment_design(
        fit.beta,
        X_county,
        demo_cell_X,
        cell_weights_4d,
        income_weights,
        early_share,
        p_indiv_demo=p_indiv_demo,
        p_income=p_income,
    )

    gh_nodes = np.array([-np.sqrt(3.0), 0.0, np.sqrt(3.0)], dtype=np.float64)
    gh_weights = np.array([1.0 / 6.0, 2.0 / 3.0, 1.0 / 6.0], dtype=np.float64)

    a_draws = draws_p[:, 0:1]
    b_draws = draws_p[:, 1 : 1 + p_beta]
    st_draws = draws_p[:, 1 + p_beta : 1 + p_beta + n_st]

    st_term = np.where(
        unseen_st[None, :],
        prior_st_draws,
        st_draws[:, np.maximum(state_indices, 0)],
    )
    eta_bar = a_draws + (b_draws @ X_bar.T) + st_term + u_c_draws

    p_latent = np.zeros((n_draws, n_c), dtype=np.float64)
    for node, gw in zip(gh_nodes, gh_weights, strict=True):
        p_latent += gw * _expit(eta_bar + node * sd_within_eta[None, :])

    out_draws = np.clip(p_latent, 0.0, 1.0)
    if wait_eff_n is not None:
        neff = np.maximum(wait_eff_n, 1.0)[None, :]
        hud_var = (
            np.maximum(hud_split_var_factor, 0.0)[None, :] * between_county_prob_var
            if hud_split_var_factor is not None
            else 0.0
        )
        surv_sd = np.sqrt(np.maximum(out_draws * (1.0 - out_draws) / neff + hud_var, 1e-10))
        out_draws = np.clip(out_draws + rng.standard_normal((n_draws, n_c)) * surv_sd, 0.0, 1.0)
    return out_draws


def _draw_posterior_predictive_ordered(
    fit: HierarchicalOrderedFit,
    X_county: np.ndarray,
    demo_cell_X: np.ndarray,
    cell_weights_4d: np.ndarray,
    income_weights: np.ndarray,
    early_share: np.ndarray,
    state_indices: np.ndarray,
    county_indices: np.ndarray,
    *,
    p_indiv_demo: int,
    p_income: int,
    n_draws: int,
    rng: np.random.Generator,
    wait_eff_n: np.ndarray | None = None,
    hud_split_var_factor: np.ndarray | None = None,
    between_county_mid_var: float = 20.0,
    shared_unseen_state_draw: bool = False,
    return_within_var: bool = False,
) -> np.ndarray | tuple[np.ndarray, np.ndarray]:
    """Draw M posterior predictive county SPAE 5-bin ordinal midpoint means (shape M x N_c)."""
    n_c = len(X_county)
    p_beta = len(fit.beta)
    n_st = len(fit.u_state)
    t_raw_map = np.array(
        [
            fit.thresholds[0],
            np.log(max(fit.thresholds[1] - fit.thresholds[0], 1e-6)),
            np.log(max(fit.thresholds[2] - fit.thresholds[1], 1e-6)),
            np.log(max(fit.thresholds[3] - fit.thresholds[2], 1e-6)),
        ],
        dtype=np.float64,
    )
    mean_p = np.concatenate([t_raw_map, fit.beta, fit.u_state])
    L = np.linalg.cholesky(fit.cov_p + np.eye(len(mean_p)) * 1e-9)
    draws_p = mean_p[None, :] + (rng.standard_normal((n_draws, len(mean_p))) @ L.T)

    obs_c_mask = county_indices >= 0
    u_c_mean = np.where(obs_c_mask, fit.u_county[np.maximum(county_indices, 0)], 0.0)
    u_c_sd = np.where(
        obs_c_mask,
        np.sqrt(fit.var_county[np.maximum(county_indices, 0)]),
        fit.tau_county,
    )
    u_c_draws = u_c_mean[None, :] + rng.standard_normal((n_draws, n_c)) * u_c_sd[None, :]

    unseen_st = state_indices < 0
    if shared_unseen_state_draw:
        # MAJOR-3: ONE shared u_state ~ N(0, tau_state^2) broadcast across all counties in state!
        prior_st_draws = np.broadcast_to(
            rng.standard_normal((n_draws, 1)) * fit.tau_state, (n_draws, n_c)
        )
    else:
        prior_st_draws = rng.standard_normal((n_draws, n_c)) * fit.tau_state

    X_bar, sd_within_eta = _county_demo_moment_design(
        fit.beta,
        X_county,
        demo_cell_X,
        cell_weights_4d,
        income_weights,
        early_share,
        p_indiv_demo=p_indiv_demo,
        p_income=p_income,
    )

    b_draws = draws_p[:, 4 : 4 + p_beta]
    st_draws = draws_p[:, 4 + p_beta : 4 + p_beta + n_st]
    st_term = np.where(
        unseen_st[None, :],
        prior_st_draws,
        st_draws[:, np.maximum(state_indices, 0)],
    )
    eta_bar = (b_draws @ X_bar.T) + st_term + u_c_draws

    a1 = draws_p[:, 0]
    d2 = np.exp(np.clip(draws_p[:, 1], -8.0, 4.0))
    d3 = np.exp(np.clip(draws_p[:, 2], -8.0, 4.0))
    d4 = np.exp(np.clip(draws_p[:, 3], -8.0, 4.0))
    alpha_draws = np.column_stack([a1, a1 + d2, a1 + d2 + d3, a1 + d2 + d3 + d4])

    gh_nodes = np.array([-np.sqrt(3.0), 0.0, np.sqrt(3.0)], dtype=np.float64)
    gh_weights = np.array([1.0 / 6.0, 2.0 / 3.0, 1.0 / 6.0], dtype=np.float64)
    m_sq_vals = SPAE_WAIT_MIDPOINTS**2

    mid_latent = np.zeros((n_draws, n_c), dtype=np.float64)
    sq_latent = np.zeros((n_draws, n_c), dtype=np.float64)
    for node, gw in zip(gh_nodes, gh_weights, strict=True):
        eta_n = eta_bar + node * sd_within_eta[None, :]
        c1 = _expit(alpha_draws[:, 0:1] - eta_n)
        c2 = _expit(alpha_draws[:, 1:2] - eta_n)
        c3 = _expit(alpha_draws[:, 2:3] - eta_n)
        c4 = _expit(alpha_draws[:, 3:4] - eta_n)
        p1 = c1
        p2 = np.maximum(c2 - c1, 1e-12)
        p3 = np.maximum(c3 - c2, 1e-12)
        p4 = np.maximum(c4 - c3, 1e-12)
        p5 = np.maximum(1.0 - c4, 1e-12)
        psum = p1 + p2 + p3 + p4 + p5
        p1, p2, p3, p4, p5 = p1 / psum, p2 / psum, p3 / psum, p4 / psum, p5 / psum
        mid_n = (
            SPAE_WAIT_MIDPOINTS[0] * p1
            + SPAE_WAIT_MIDPOINTS[1] * p2
            + SPAE_WAIT_MIDPOINTS[2] * p3
            + SPAE_WAIT_MIDPOINTS[3] * p4
            + SPAE_WAIT_MIDPOINTS[4] * p5
        )
        sq_n = (
            m_sq_vals[0] * p1
            + m_sq_vals[1] * p2
            + m_sq_vals[2] * p3
            + m_sq_vals[3] * p4
            + m_sq_vals[4] * p5
        )
        mid_latent += gw * mid_n
        sq_latent += gw * sq_n

    within_var = np.maximum(sq_latent - mid_latent**2, 1.0)
    out_draws = np.clip(mid_latent, 0.0, 75.0)
    if wait_eff_n is not None:
        neff = np.maximum(wait_eff_n, 1.0)[None, :]
        hud_var = (
            np.maximum(hud_split_var_factor, 0.0)[None, :] * between_county_mid_var
            if hud_split_var_factor is not None
            else 0.0
        )
        surv_sd = np.sqrt(np.maximum(within_var / neff + hud_var, 1e-6))
        out_draws = np.clip(out_draws + rng.standard_normal((n_draws, n_c)) * surv_sd, 0.0, 75.0)
    if return_within_var:
        return out_draws, within_var
    return out_draws


def draw_loso_state_posterior_predictive_ordered(
    fit: HierarchicalOrderedFit,
    X_county: np.ndarray,
    demo_cell_X: np.ndarray,
    cell_weights_4d: np.ndarray,
    income_weights: np.ndarray,
    early_share: np.ndarray,
    w_cty_rollup: np.ndarray,
    state_wait_eff_n: float,
    *,
    p_indiv_demo: int,
    p_income: int,
    n_draws: int,
    rng: np.random.Generator,
) -> np.ndarray:
    """Draw exact LOSO state-level PPI using ONE shared u_state + independent county u_c.

    Aggregating independent per-county u_c via ``w_cty_rollup`` naturally yields true
    ``sum(w_c^2) * tau_county^2`` heterogeneity pooling rather than inflating to a full
    single-county ``tau_county^2``, then adds exact state-level finite-sample SPAE survey noise.
    """
    n_c = len(X_county)
    st_te = np.full(n_c, -1, dtype=np.int64)
    ct_te = np.full(n_c, -1, dtype=np.int64)
    w = np.asarray(w_cty_rollup, dtype=np.float64)
    w = w / max(float(np.sum(w)), 1e-12)

    c_draws, c_within_var = _draw_posterior_predictive_ordered(
        fit,
        X_county,
        demo_cell_X,
        cell_weights_4d,
        income_weights,
        early_share,
        st_te,
        ct_te,
        p_indiv_demo=p_indiv_demo,
        p_income=p_income,
        n_draws=n_draws,
        rng=rng,
        wait_eff_n=None,
        shared_unseen_state_draw=True,
        return_within_var=True,
    )
    # State latent expectation per draw: sum_c w_c * mu_{m,c}
    st_latent = c_draws @ w
    # Law of total variance for individual respondent wait variance within the state:
    # Var(Y | state, m) = E_c[Var(Y | c, m)] + Var_c(E[Y | c, m])
    st_indiv_var = (c_within_var @ w) + np.sum(w[None, :] * (c_draws - st_latent[:, None]) ** 2, 1)
    surv_sd = np.sqrt(np.maximum(st_indiv_var / max(float(state_wait_eff_n), 1.0), 1e-6))
    return np.clip(st_latent + rng.standard_normal(n_draws) * surv_sd, 0.0, 75.0)


def draw_loso_state_posterior_predictive_binary(
    fit: HierarchicalBinaryFit,
    X_county: np.ndarray,
    demo_cell_X: np.ndarray,
    cell_weights_4d: np.ndarray,
    income_weights: np.ndarray,
    early_share: np.ndarray,
    w_cty_rollup: np.ndarray,
    state_wait_eff_n: float,
    *,
    p_indiv_demo: int,
    p_income: int,
    n_draws: int,
    rng: np.random.Generator,
) -> np.ndarray:
    """Draw exact LOSO state-level binary probability PPI with shared u_state + independent u_c."""
    n_c = len(X_county)
    st_te = np.full(n_c, -1, dtype=np.int64)
    ct_te = np.full(n_c, -1, dtype=np.int64)
    w = np.asarray(w_cty_rollup, dtype=np.float64)
    w = w / max(float(np.sum(w)), 1e-12)

    c_draws = _draw_posterior_predictive_binary(
        fit,
        X_county,
        demo_cell_X,
        cell_weights_4d,
        income_weights,
        early_share,
        st_te,
        ct_te,
        p_indiv_demo=p_indiv_demo,
        p_income=p_income,
        n_draws=n_draws,
        rng=rng,
        wait_eff_n=None,
        shared_unseen_state_draw=True,
    )
    st_p = np.clip(c_draws @ w, 0.0, 1.0)
    surv_sd = np.sqrt(np.maximum(st_p * (1.0 - st_p) / max(float(state_wait_eff_n), 1.0), 1e-10))
    return np.clip(st_p + rng.standard_normal(n_draws) * surv_sd, 0.0, 1.0)


def summarize_cycle_scoped_telemetry(
    telemetry_df: pd.DataFrame | None,
    *,
    target_year: int,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Summarize live telemetry strictly scoped to ``target_year`` with reporting counts.

    - Corrects Burlington NJ VMS (``34005`` / ``burlington_nj_vms:*``) ``wait_staus`` rows to
      ``categorical_text`` so they match the AGOL discovery catalog.
    - Separates ``telemetry_sites_reporting`` (non-null wait observations) from
      ``telemetry_sites_observed`` (total sites returned).
    - Excludes off-cycle telemetry years (``polled_year != target_year``) from the target-year
      county join table and reports them cleanly in the audit dict instead.
    """
    empty = pd.DataFrame(
        columns=[
            "county_fips_2022",
            "telemetry_election_year",
            "telemetry_sites_observed",
            "telemetry_sites_reporting",
            "telemetry_wait_measurement_type",
            "telemetry_wait_median_minutes",
            "telemetry_wait_p90_minutes",
        ]
    )
    audit: dict[str, Any] = {
        "target_year": int(target_year),
        "raw_telemetry_rows": 0,
        "in_cycle_rows": 0,
        "off_cycle_rows_excluded": 0,
        "off_cycle_years_seen": [],
        "in_cycle_counties_matched": 0,
    }
    if telemetry_df is None or telemetry_df.empty:
        return empty, audit

    work = telemetry_df.copy()
    audit["raw_telemetry_rows"] = int(len(work))
    work["county_fips_2022"] = normalize_county_fips(work["county_fips_2022"])
    # Reclassify Burlington NJ VMS literal `wait_staus` feed to categorical_text for catalog parity.
    vms_mask = (work["county_fips_2022"] == "34005") & (
        work["site_id"].astype(str).str.startswith("burlington_nj_vms:")
    )
    if vms_mask.any():
        work.loc[vms_mask, "wait_measurement_type"] = "categorical_text"

    polled_dt = pd.to_datetime(work["polled_utc"], utc=True, errors="coerce")
    work["_polled_year"] = polled_dt.dt.year.astype("Int64")

    in_cycle = work.loc[work["_polled_year"] == int(target_year)].copy()
    off_cycle = work.loc[work["_polled_year"] != int(target_year)]
    audit["in_cycle_rows"] = int(len(in_cycle))
    audit["off_cycle_rows_excluded"] = int(len(off_cycle))
    audit["off_cycle_years_seen"] = sorted(
        int(y) for y in off_cycle["_polled_year"].dropna().unique().tolist()
    )

    if in_cycle.empty:
        return empty, audit

    rows: list[dict[str, Any]] = []
    for (fips, mtype), grp in in_cycle.groupby(
        ["county_fips_2022", "wait_measurement_type"], sort=True
    ):
        mtype_s = str(mtype)
        is_cont = mtype_s == "continuous"
        obs_sites = int(grp["site_id"].nunique())
        has_wait = grp["wait_minutes"].notna() | grp["wait_category"].notna()
        rep_sites = int(grp.loc[has_wait, "site_id"].nunique())
        waits = (
            pd.to_numeric(grp["wait_minutes"], errors="coerce").dropna().to_numpy(dtype=float)
            if is_cont
            else np.array([], dtype=float)
        )
        rows.append(
            {
                "county_fips_2022": str(fips),
                "telemetry_election_year": int(target_year),
                "telemetry_sites_observed": obs_sites,
                "telemetry_sites_reporting": rep_sites,
                "telemetry_wait_measurement_type": mtype_s,
                "telemetry_wait_median_minutes": float(np.median(waits)) if waits.size else np.nan,
                "telemetry_wait_p90_minutes": (
                    float(np.percentile(waits, 90)) if waits.size else np.nan
                ),
                "_prio": 0 if is_cont else (1 if mtype_s == "coded_interval_right_censored" else 2),
            }
        )
    out = (
        pd.DataFrame(rows)
        .sort_values(["county_fips_2022", "_prio"], kind="mergesort")
        .drop_duplicates("county_fips_2022", keep="first")
        .drop(columns=["_prio"])
        .reset_index(drop=True)
    )
    audit["in_cycle_counties_matched"] = int(len(out))
    return out, audit


def apply_telemetry_and_kill_gate_sources(
    out: pd.DataFrame,
    *,
    target_year: int,
    kill_gate_passed: bool,
) -> pd.DataFrame:
    """Apply BLOCKER-3 cycle-scoped active-coverage telemetry rules and KILL-gate masking."""
    frame = out.copy()
    rep = pd.to_numeric(frame["telemetry_sites_reporting"], errors="coerce")
    obs = pd.to_numeric(frame["telemetry_sites_observed"], errors="coerce")
    tel_yr = pd.to_numeric(frame["telemetry_election_year"], errors="coerce")
    mtype = frame["telemetry_wait_measurement_type"]

    in_cycle_active = (
        (tel_yr == float(target_year))
        & rep.notna()
        & obs.notna()
        & (rep >= float(MIN_TELEMETRY_REPORTING_SITES))
        & (obs > 0.0)
        & ((rep / obs.clip(lower=1.0)) >= float(MIN_TELEMETRY_REPORTING_SHARE))
    )
    has_cont_live = (
        in_cycle_active & (mtype == "continuous") & frame["telemetry_wait_median_minutes"].notna()
    )
    has_coded_live = in_cycle_active & (mtype == "coded_interval_right_censored")

    if kill_gate_passed:
        frame["polling_wait_minutes"] = np.where(
            has_cont_live,
            frame["telemetry_wait_median_minutes"],
            np.where(has_coded_live, np.nan, frame["mrp_wait_mean_minutes"]),
        )
        frame["polling_wait_source"] = np.where(
            has_cont_live,
            "live_telemetry_observed",
            np.where(has_coded_live, "live_telemetry_coded_interval", "mrp_spae_2024_calibrated"),
        )
        frame["mrp_scale_basis"] = np.where(
            has_cont_live,
            "live_telemetry_continuous",
            np.where(
                has_coded_live,
                "live_telemetry_coded_right_censored",
                "spae_5bin_ordinal_probability",
            ),
        )
    else:
        for col in MRP_SYNTHETIC_COUNTY_COLUMNS:
            frame[col] = np.nan
        frame["polling_wait_minutes"] = np.where(
            has_cont_live, frame["telemetry_wait_median_minutes"], np.nan
        )
        frame["polling_wait_source"] = np.where(
            has_cont_live,
            "live_telemetry_observed",
            np.where(has_coded_live, "live_telemetry_coded_interval", "suppressed_kill_gate"),
        )
        frame["mrp_scale_basis"] = np.where(
            has_cont_live,
            "live_telemetry_continuous",
            np.where(
                has_coded_live,
                "live_telemetry_coded_right_censored",
                "suppressed_kill_gate",
            ),
        )
    return frame


def _prepare_training_matrices(
    train_df: pd.DataFrame,
    county_df: pd.DataFrame,
) -> tuple[
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    dict[str, int],
    dict[str, int],
    dict[str, tuple[float, float, float]],
    int,
    int,
]:
    """Assemble training matrices and mappings strictly inside a training split."""
    cov_cols = [
        "county_fips_2022",
        "eavs_turnout_ed_2024",
        "eavs_turnout_ev_2024",
        "eavs_pworker_tot_2024",
        "inperson_ed_voters_per_site",
        "pop_density_sqmi",
        "lodes_commute_inflow_share",
        "lodes_jobs_to_res_ratio",
        "eavs_early_ev_share_2024",
        "eavs_mail_share_2024",
        "noaa_ed_prcp_mean_mm",
        "bpc_equipment_age_years",
        "pct_rural_pop_cen_2020",
        "cdc_svi_rpl_themes",
        "ces_vv_turnout_rate",
        "consolidation_load_spike_gt100pct",
        "distance_jump_gt025mi",
        "vote_center_indicator",
        "noaa_ed_freeze_flag",
        "has_paperless_dre_2024",
    ]
    merged = train_df.merge(county_df[cov_cols], on="county_fips_2022", how="left")
    X_indiv, _ = _build_individual_design_matrix(merged)
    X_cty, _, ref_stats = _standardize_county_covariates(merged, ref_stats=None)
    X_full = np.column_stack([X_indiv, X_cty])

    states = sorted(merged["State_Abbr"].dropna().unique().tolist())
    counties = sorted(merged["county_fips_2022"].dropna().unique().tolist())
    st_map = {s: i for i, s in enumerate(states)}
    ct_map = {c: i for i, c in enumerate(counties)}

    st_idx = merged["State_Abbr"].map(st_map).to_numpy(dtype=np.int64)
    ct_idx = merged["county_fips_2022"].map(ct_map).to_numpy(dtype=np.int64)
    w_scaled = _kish_scaled_weights(
        merged["mrp_weight_stacked"].to_numpy(dtype=np.float64),
        merged["survey_obs_idx"].to_numpy(dtype=np.int64),
    )
    y_code = merged["spae_wait_bin_code"].to_numpy(dtype=np.int64)
    y30 = merged["spae_wait_over_30m_flag"].astype(int).to_numpy(dtype=np.float64)
    y60 = merged["spae_wait_over_60m_flag"].astype(int).to_numpy(dtype=np.float64)

    p_indiv_demo = len(_AGE_DUMMIES) + 1 + len(_RACE_DUMMIES) + len(_EDUC_DUMMIES)
    p_income = len(_INCOME_DUMMIES)
    return (
        X_full,
        y_code,
        y30,
        y60,
        w_scaled,
        st_idx,
        ct_idx,
        st_map,
        ct_map,
        ref_stats,
        p_indiv_demo,
        p_income,
    )


def fit_and_evaluate_wait_mrp(
    spae_design_df: pd.DataFrame,
    county_df: pd.DataFrame,
    marginals: dict[str, np.ndarray],
    spae_county_hud_df: pd.DataFrame,
    spae_state_df: pd.DataFrame,
    *,
    telemetry_df: pd.DataFrame | None = None,
    n_county_folds: int = 5,
    min_eval_wait_n: int = 10,
    n_posterior_draws: int = 1000,
    random_seed: int = 20260401,
    spearman_floor: float = 0.60,
    ppi90_coverage_floor: float = 0.85,
) -> tuple[WaitMrpKillGateResult, pd.DataFrame, dict[str, Any]]:
    """Run honest blind holdout CV (5-fold county + 51-state LOSO), KILL gate, and final MRP."""
    rng = np.random.default_rng(random_seed)

    wv = spae_design_df.loc[spae_design_df["spae_wait_bin_valid"] == True].copy()  # noqa: E712
    wv["county_fips_2022"] = normalize_county_fips(wv["county_fips_2022"])
    wv["State_Abbr"] = normalize_state_abbr(wv["State_Abbr"])
    wv = wv.loc[wv["county_fips_2022"].notna() & wv["State_Abbr"].notna()].reset_index(drop=True)

    def _county_wait_stats(grp: pd.DataFrame) -> pd.Series:
        w = grp["mrp_weight_stacked"].to_numpy(dtype=np.float64)
        r = grp["hud_res_ratio"].to_numpy(dtype=np.float64)
        w_sum = float(np.sum(w))
        w_sq = float(np.sum(w**2))
        eff_n = (w_sum**2) / w_sq if w_sq > 0.0 else 1.0
        hud_split = float(np.sum((w**2) * r * np.clip(1.0 - r, 0.0, 1.0))) / max(w_sum**2, 1e-12)
        return pd.Series({"wait_eff_n": eff_n, "hud_split_var_factor": hud_split})

    c_wait_meta = (
        wv.groupby("county_fips_2022", sort=False)
        .apply(_county_wait_stats, include_groups=False)
        .reset_index()
    )

    hud_eval = spae_county_hud_df.copy()
    hud_eval["county_fips_2022"] = normalize_county_fips(hud_eval["county_fips_2022"])
    hud_eval["State_Abbr"] = normalize_state_abbr(hud_eval["State_Abbr"])
    eval_counties_df = (
        hud_eval.loc[hud_eval["wait_valid_n"] >= min_eval_wait_n]
        .merge(c_wait_meta, on="county_fips_2022", how="left")
        .sort_values(["State_Abbr", "county_fips_2022"], kind="mergesort")
        .reset_index(drop=True)
    )
    eval_counties_df["wait_eff_n"] = eval_counties_df["wait_eff_n"].fillna(
        eval_counties_df["wait_valid_n"].astype(float)
    )
    eval_counties_df["hud_split_var_factor"] = eval_counties_df["hud_split_var_factor"].fillna(0.0)

    def _state_wait_stats(grp: pd.DataFrame) -> pd.Series:
        resp_w = grp.groupby("survey_obs_idx", sort=False)["mrp_weight_stacked"].sum().to_numpy()
        w_sum = float(np.sum(resp_w))
        w_sq = float(np.sum(resp_w**2))
        return pd.Series({"state_wait_eff_n": (w_sum**2) / w_sq if w_sq > 0.0 else 1.0})

    st_wait_meta = (
        wv.groupby("State_Abbr", sort=False)
        .apply(_state_wait_stats, include_groups=False)
        .reset_index()
    )
    state_eval = (
        spae_state_df.copy()
        .assign(State_Abbr=lambda d: normalize_state_abbr(d["State_Abbr"]))
        .merge(st_wait_meta, on="State_Abbr", how="left")
        .sort_values("State_Abbr", kind="mergesort")
        .reset_index(drop=True)
    )

    demo_cell_X, _ = _build_demo_cell_matrix()
    county_pos = {c: i for i, c in enumerate(county_df["county_fips_2022"].tolist())}

    # =========================================================================
    # 1. STRICT 5-FOLD COUNTY-GROUPED CV (N=213 EVAL COUNTIES, ZERO LEAKAGE)
    # =========================================================================
    eval_fips_ordered = eval_counties_df["county_fips_2022"].tolist()
    fold_of_county: dict[str, int] = {
        fips: idx % n_county_folds for idx, fips in enumerate(eval_fips_ordered)
    }
    other_fips = sorted(set(wv["county_fips_2022"].unique()) - set(fold_of_county))
    for idx, fips in enumerate(other_fips):
        fold_of_county[fips] = idx % n_county_folds

    oof_records: list[dict[str, Any]] = []
    fold_summaries: list[dict[str, Any]] = []

    logger.info(
        f"Running strict {n_county_folds}-fold county-grouped CV across "
        f"N={len(eval_counties_df)} counties (wait_valid_n >= {min_eval_wait_n})..."
    )
    for fold in range(n_county_folds):
        test_all_counties = {c for c, f in fold_of_county.items() if f == fold}
        leak_obs = set(
            wv.loc[wv["county_fips_2022"].isin(test_all_counties), "survey_obs_idx"].unique()
        )
        train_fold = wv.loc[~wv["survey_obs_idx"].isin(leak_obs)].reset_index(drop=True)

        (
            X_tr,
            y_code_tr,
            y30_tr,
            _y60_tr,
            w_tr,
            st_idx_tr,
            ct_idx_tr,
            st_map_tr,
            ct_map_tr,
            ref_stats_tr,
            p_indiv_demo,
            p_income,
        ) = _prepare_training_matrices(train_fold, county_df)

        ord_fit = _fit_hierarchical_ordered_logit(
            X_tr,
            y_code_tr,
            w_tr,
            st_idx_tr,
            ct_idx_tr,
            len(st_map_tr),
            len(ct_map_tr),
            st_map_tr,
            ct_map_tr,
        )
        bin30_fit = _fit_hierarchical_binary_logit(
            X_tr,
            y30_tr,
            w_tr,
            st_idx_tr,
            ct_idx_tr,
            len(st_map_tr),
            len(ct_map_tr),
            st_map_tr,
            ct_map_tr,
        )

        seed_4d_tr, pns_tr = _estimate_4d_seed_and_pns(train_fold)

        fold_eval = eval_counties_df.loc[
            eval_counties_df["county_fips_2022"].isin(test_all_counties)
        ].reset_index(drop=True)
        eval_pos = np.array([county_pos[c] for c in fold_eval["county_fips_2022"]], dtype=np.int64)
        sub_cf = county_df.iloc[eval_pos].reset_index(drop=True)
        X_te_cty, _, _ = _standardize_county_covariates(sub_cf, ref_stats=ref_stats_tr)

        cell_w_te = _rake_4d_marginals(
            seed_4d_tr,
            marginals["m_age"][eval_pos],
            marginals["m_gender"][eval_pos],
            marginals["m_race"][eval_pos],
            marginals["m_educ"][eval_pos],
        )
        inc_w_te = _compute_county_income_marginals(marginals["med_hhd_inc"][eval_pos], pns_tr)
        early_te = marginals["early_inperson_share"][eval_pos]
        st_te = np.array(
            [st_map_tr.get(s, -1) for s in sub_cf["State_Abbr"].tolist()], dtype=np.int64
        )
        ct_te = np.full(len(sub_cf), -1, dtype=np.int64)

        pred_mid, _ = _poststratify_county_ordered_point(
            ord_fit,
            X_te_cty,
            demo_cell_X,
            cell_w_te,
            inc_w_te,
            early_te,
            st_te,
            ct_te,
            p_indiv_demo=p_indiv_demo,
            p_income=p_income,
        )
        pred_p30 = _poststratify_county_binary_point(
            bin30_fit,
            X_te_cty,
            demo_cell_X,
            cell_w_te,
            inc_w_te,
            early_te,
            st_te,
            ct_te,
            p_indiv_demo=p_indiv_demo,
            p_income=p_income,
        )

        weff_te = fold_eval["wait_eff_n"].to_numpy(dtype=np.float64)
        hud_split_te = fold_eval["hud_split_var_factor"].to_numpy(dtype=np.float64)

        mid_draws = _draw_posterior_predictive_ordered(
            ord_fit,
            X_te_cty,
            demo_cell_X,
            cell_w_te,
            inc_w_te,
            early_te,
            st_te,
            ct_te,
            p_indiv_demo=p_indiv_demo,
            p_income=p_income,
            n_draws=n_posterior_draws,
            rng=rng,
            wait_eff_n=weff_te,
            hud_split_var_factor=hud_split_te,
            between_county_mid_var=max(float(ord_fit.tau_county**2) * 18.0, 5.0),
        )
        p30_draws = _draw_posterior_predictive_binary(
            bin30_fit,
            X_te_cty,
            demo_cell_X,
            cell_w_te,
            inc_w_te,
            early_te,
            st_te,
            ct_te,
            p_indiv_demo=p_indiv_demo,
            p_income=p_income,
            n_draws=n_posterior_draws,
            rng=rng,
            wait_eff_n=weff_te,
            hud_split_var_factor=hud_split_te,
            between_county_prob_var=max(float(bin30_fit.tau_county**2) * 0.015, 0.001),
        )

        mid_lo = np.quantile(mid_draws, 0.05, axis=0)
        mid_hi = np.quantile(mid_draws, 0.95, axis=0)
        p30_lo = np.quantile(p30_draws, 0.05, axis=0)
        p30_hi = np.quantile(p30_draws, 0.95, axis=0)

        obs_mid = fold_eval["wait_mean_minutes"].to_numpy(dtype=np.float64)
        obs_p30 = fold_eval["wait_over_30m_share"].to_numpy(dtype=np.float64)
        cov_mid_fold = (obs_mid >= mid_lo) & (obs_mid <= mid_hi)
        cov_p30_fold = (obs_p30 >= p30_lo) & (obs_p30 <= p30_hi)

        fold_summaries.append(
            {
                "fold": fold,
                "n_eval_counties": int(len(fold_eval)),
                "train_rows": int(len(train_fold)),
                "train_unique_respondents": int(train_fold["survey_obs_idx"].nunique()),
                "excluded_respondents_zero_leak": int(len(leak_obs)),
                "tau_state_ordered": round(float(ord_fit.tau_state), 4),
                "tau_county_ordered": round(float(ord_fit.tau_county), 4),
                "tau_state_over30": round(float(bin30_fit.tau_state), 4),
                "tau_county_over30": round(float(bin30_fit.tau_county), 4),
                "weighted_spearman_mid": round(
                    weighted_spearman(
                        pred_mid, obs_mid, fold_eval["effective_n"].to_numpy(dtype=float)
                    ),
                    4,
                ),
                "ppi90_coverage_mid": round(float(np.mean(cov_mid_fold)), 4),
                "weighted_spearman_over30": round(
                    weighted_spearman(
                        pred_p30, obs_p30, fold_eval["effective_n"].to_numpy(dtype=float)
                    ),
                    4,
                ),
                "ppi90_coverage_over30": round(float(np.mean(cov_p30_fold)), 4),
            }
        )

        for i in range(len(fold_eval)):
            oof_records.append(
                {
                    "county_fips_2022": str(fold_eval.loc[i, "county_fips_2022"]),
                    "State_Abbr": str(fold_eval.loc[i, "State_Abbr"]),
                    "fold": fold,
                    "wait_valid_n": int(fold_eval.loc[i, "wait_valid_n"]),
                    "effective_n": float(fold_eval.loc[i, "effective_n"]),
                    "wait_eff_n": float(fold_eval.loc[i, "wait_eff_n"]),
                    "obs_mid": float(obs_mid[i]),
                    "pred_mid": float(pred_mid[i]),
                    "mid_ppi90_lo": float(mid_lo[i]),
                    "mid_ppi90_hi": float(mid_hi[i]),
                    "mid_covered": bool(cov_mid_fold[i]),
                    "obs_p30": float(obs_p30[i]),
                    "pred_p30": float(pred_p30[i]),
                    "p30_ppi90_lo": float(p30_lo[i]),
                    "p30_ppi90_hi": float(p30_hi[i]),
                    "p30_covered": bool(cov_p30_fold[i]),
                }
            )

    oof_df = pd.DataFrame(oof_records)
    county_cv_w_spearman = weighted_spearman(
        oof_df["pred_mid"].to_numpy(),
        oof_df["obs_mid"].to_numpy(),
        oof_df["effective_n"].to_numpy(),
    )
    county_cv_weff_spearman = weighted_spearman(
        oof_df["pred_mid"].to_numpy(),
        oof_df["obs_mid"].to_numpy(),
        oof_df["wait_eff_n"].to_numpy(),
    )
    county_cv_unw_spearman = _spearman_unweighted(
        oof_df["pred_mid"].to_numpy(), oof_df["obs_mid"].to_numpy()
    )
    county_cv_ppi90_cov = float(oof_df["mid_covered"].mean())
    county_cv_p30_w_spearman = weighted_spearman(
        oof_df["pred_p30"].to_numpy(),
        oof_df["obs_p30"].to_numpy(),
        oof_df["effective_n"].to_numpy(),
    )
    county_cv_p30_ppi90_cov = float(oof_df["p30_covered"].mean())
    county_cv_rmse = float(np.sqrt(np.mean((oof_df["pred_mid"] - oof_df["obs_mid"]) ** 2)))
    county_cv_mae = float(np.mean(np.abs(oof_df["pred_mid"] - oof_df["obs_mid"])))

    logger.info(
        f"5-fold county CV (N={len(oof_df)}): weighted_spearman={county_cv_w_spearman:.4f}, "
        f"ppi90_cov={county_cv_ppi90_cov:.4f}, over30_spearman={county_cv_p30_w_spearman:.4f}, "
        f"over30_ppi90_cov={county_cv_p30_ppi90_cov:.4f}"
    )

    # =========================================================================
    # 2. 51-STATE LEAVE-ONE-STATE-OUT (LOSO) CV (EXACT SHARED u_state + sum w_c^2 tau_c^2)
    # =========================================================================
    logger.info("Running 51-state Leave-One-State-Out (LOSO) CV...")
    loso_records: list[dict[str, Any]] = []
    all_states_eval = state_eval["State_Abbr"].tolist()

    for held_state in all_states_eval:
        leak_st_obs = set(wv.loc[wv["State_Abbr"] == held_state, "survey_obs_idx"].unique())
        train_st = wv.loc[~wv["survey_obs_idx"].isin(leak_st_obs)].reset_index(drop=True)

        (
            X_tr,
            y_code_tr,
            y30_tr,
            _y60_tr,
            w_tr,
            st_idx_tr,
            ct_idx_tr,
            st_map_tr,
            ct_map_tr,
            ref_stats_tr,
            p_indiv_demo,
            p_income,
        ) = _prepare_training_matrices(train_st, county_df)

        ord_fit = _fit_hierarchical_ordered_logit(
            X_tr,
            y_code_tr,
            w_tr,
            st_idx_tr,
            ct_idx_tr,
            len(st_map_tr),
            len(ct_map_tr),
            st_map_tr,
            ct_map_tr,
            n_em_iters=3,
        )
        bin30_fit = _fit_hierarchical_binary_logit(
            X_tr,
            y30_tr,
            w_tr,
            st_idx_tr,
            ct_idx_tr,
            len(st_map_tr),
            len(ct_map_tr),
            st_map_tr,
            ct_map_tr,
            n_em_iters=3,
        )
        seed_4d_tr, pns_tr = _estimate_4d_seed_and_pns(train_st)

        st_pos = np.where((county_df["State_Abbr"] == held_state).to_numpy())[0]
        sub_cf = county_df.iloc[st_pos].reset_index(drop=True)
        X_te_cty, _, _ = _standardize_county_covariates(sub_cf, ref_stats=ref_stats_tr)
        cell_w_te = _rake_4d_marginals(
            seed_4d_tr,
            marginals["m_age"][st_pos],
            marginals["m_gender"][st_pos],
            marginals["m_race"][st_pos],
            marginals["m_educ"][st_pos],
        )
        inc_w_te = _compute_county_income_marginals(marginals["med_hhd_inc"][st_pos], pns_tr)
        early_te = marginals["early_inperson_share"][st_pos]
        st_te = np.full(len(sub_cf), -1, dtype=np.int64)
        ct_te = np.full(len(sub_cf), -1, dtype=np.int64)

        w_cty_rollup = sub_cf["inperson_rollup_weight"].to_numpy(dtype=np.float64)
        w_cty_rollup = w_cty_rollup / max(float(np.sum(w_cty_rollup)), 1.0)

        c_mid_pt, _ = _poststratify_county_ordered_point(
            ord_fit,
            X_te_cty,
            demo_cell_X,
            cell_w_te,
            inc_w_te,
            early_te,
            st_te,
            ct_te,
            p_indiv_demo=p_indiv_demo,
            p_income=p_income,
        )
        c_p30_pt = _poststratify_county_binary_point(
            bin30_fit,
            X_te_cty,
            demo_cell_X,
            cell_w_te,
            inc_w_te,
            early_te,
            st_te,
            ct_te,
            p_indiv_demo=p_indiv_demo,
            p_income=p_income,
        )
        st_pred_mid = float(np.sum(w_cty_rollup * c_mid_pt))
        st_pred_p30 = float(np.sum(w_cty_rollup * c_p30_pt))

        st_row_eval = state_eval.loc[state_eval["State_Abbr"] == held_state].iloc[0]
        st_weff = float(max(st_row_eval["state_wait_eff_n"], 1.0))

        # MAJOR-3 FIX: Exact shared u_state + independent county u_c aggregated via w_cty_rollup!
        st_mid_draws = draw_loso_state_posterior_predictive_ordered(
            ord_fit,
            X_te_cty,
            demo_cell_X,
            cell_w_te,
            inc_w_te,
            early_te,
            w_cty_rollup,
            st_weff,
            p_indiv_demo=p_indiv_demo,
            p_income=p_income,
            n_draws=n_posterior_draws,
            rng=rng,
        )
        st_p30_draws = draw_loso_state_posterior_predictive_binary(
            bin30_fit,
            X_te_cty,
            demo_cell_X,
            cell_w_te,
            inc_w_te,
            early_te,
            w_cty_rollup,
            st_weff,
            p_indiv_demo=p_indiv_demo,
            p_income=p_income,
            n_draws=n_posterior_draws,
            rng=rng,
        )

        st_mid_lo, st_mid_hi = (
            float(np.quantile(st_mid_draws, 0.05)),
            float(np.quantile(st_mid_draws, 0.95)),
        )
        st_p30_lo, st_p30_hi = (
            float(np.quantile(st_p30_draws, 0.05)),
            float(np.quantile(st_p30_draws, 0.95)),
        )
        obs_st_mid = float(st_row_eval["wait_mean_minutes"])
        obs_st_p30 = float(st_row_eval["wait_over_30m_share"])
        loso_records.append(
            {
                "State_Abbr": held_state,
                "state_wait_eff_n": round(st_weff, 2),
                "obs_mid": round(obs_st_mid, 4),
                "pred_mid": round(st_pred_mid, 4),
                "mid_ppi90_lo": round(st_mid_lo, 4),
                "mid_ppi90_hi": round(st_mid_hi, 4),
                "mid_covered": bool(st_mid_lo <= obs_st_mid <= st_mid_hi),
                "obs_p30": round(obs_st_p30, 4),
                "pred_p30": round(st_pred_p30, 4),
                "p30_ppi90_lo": round(st_p30_lo, 4),
                "p30_ppi90_hi": round(st_p30_hi, 4),
                "p30_covered": bool(st_p30_lo <= obs_st_p30 <= st_p30_hi),
            }
        )

    loso_df = pd.DataFrame(loso_records)
    loso_state_spearman = _spearman_unweighted(
        loso_df["pred_mid"].to_numpy(), loso_df["obs_mid"].to_numpy()
    )
    loso_state_ppi90_cov = float(loso_df["mid_covered"].mean())
    loso_state_p30_spearman = _spearman_unweighted(
        loso_df["pred_p30"].to_numpy(), loso_df["obs_p30"].to_numpy()
    )
    loso_state_p30_ppi90_cov = float(loso_df["p30_covered"].mean())

    logger.info(
        f"51-state LOSO CV: state_spearman={loso_state_spearman:.4f}, "
        f"state_ppi90_cov={loso_state_ppi90_cov:.4f}, "
        f"state_over30_spearman={loso_state_p30_spearman:.4f}"
    )

    # =========================================================================
    # 3. HARD KILL GATE EVALUATION
    # =========================================================================
    kill_reasons: list[str] = []
    if not np.isfinite(county_cv_w_spearman) or county_cv_w_spearman < spearman_floor:
        kill_reasons.append(
            f"county_cv_weighted_spearman ({county_cv_w_spearman:.4f}) < {spearman_floor:.2f}"
        )
    if not np.isfinite(county_cv_ppi90_cov) or county_cv_ppi90_cov < ppi90_coverage_floor:
        kill_reasons.append(
            f"county_cv_ppi90_coverage ({county_cv_ppi90_cov:.4f}) < {ppi90_coverage_floor:.2f}"
        )
    kill_gate_passed = len(kill_reasons) == 0
    mrp_killed = not kill_gate_passed

    result = WaitMrpKillGateResult(
        county_cv_weighted_spearman=round(float(county_cv_w_spearman), 4),
        county_cv_ppi90_coverage=round(float(county_cv_ppi90_cov), 4),
        county_cv_over30_weighted_spearman=round(float(county_cv_p30_w_spearman), 4),
        county_cv_over30_ppi90_coverage=round(float(county_cv_p30_ppi90_cov), 4),
        county_cv_wait_eff_n_spearman=round(float(county_cv_weff_spearman), 4),
        county_cv_unweighted_spearman=round(float(county_cv_unw_spearman), 4),
        county_cv_rmse_minutes=round(float(county_cv_rmse), 4),
        county_cv_mae_minutes=round(float(county_cv_mae), 4),
        loso_state_spearman=round(float(loso_state_spearman), 4),
        loso_state_ppi90_coverage=round(float(loso_state_ppi90_cov), 4),
        loso_state_over30_spearman=round(float(loso_state_p30_spearman), 4),
        loso_state_over30_ppi90_coverage=round(float(loso_state_p30_ppi90_cov), 4),
        n_eval_counties=int(len(oof_df)),
        n_eval_states=int(len(loso_df)),
        sum_effective_n=round(float(oof_df["effective_n"].sum()), 2),
        sum_wait_effective_n=round(float(oof_df["wait_eff_n"].sum()), 2),
        spearman_floor=float(spearman_floor),
        ppi90_coverage_floor=float(ppi90_coverage_floor),
        kill_gate_passed=bool(kill_gate_passed),
        mrp_point_estimates_killed=bool(mrp_killed),
        kill_reasons=tuple(kill_reasons),
    )

    # =========================================================================
    # 4. FULL-SAMPLE PRODUCTION FIT (ALL 6,416 RESPONDENTS -> 3,144 COUNTIES)
    # =========================================================================
    logger.info("Fitting full-sample hierarchical MRP models across all 6,416 wait respondents...")
    (
        X_all,
        y_code_all,
        y30_all,
        y60_all,
        w_all,
        st_idx_all,
        ct_idx_all,
        st_map_all,
        ct_map_all,
        ref_stats_all,
        p_indiv_demo,
        p_income,
    ) = _prepare_training_matrices(wv, county_df)

    ord_full = _fit_hierarchical_ordered_logit(
        X_all,
        y_code_all,
        w_all,
        st_idx_all,
        ct_idx_all,
        len(st_map_all),
        len(ct_map_all),
        st_map_all,
        ct_map_all,
    )
    bin30_full = _fit_hierarchical_binary_logit(
        X_all,
        y30_all,
        w_all,
        st_idx_all,
        ct_idx_all,
        len(st_map_all),
        len(ct_map_all),
        st_map_all,
        ct_map_all,
    )
    bin60_full = _fit_hierarchical_binary_logit(
        X_all,
        y60_all,
        w_all,
        st_idx_all,
        ct_idx_all,
        len(st_map_all),
        len(ct_map_all),
        st_map_all,
        ct_map_all,
    )

    seed_4d_all, pns_all = _estimate_4d_seed_and_pns(wv)
    X_all_cty, _, _ = _standardize_county_covariates(county_df, ref_stats=ref_stats_all)
    cell_w_all = _rake_4d_marginals(
        seed_4d_all,
        marginals["m_age"],
        marginals["m_gender"],
        marginals["m_race"],
        marginals["m_educ"],
    )
    inc_w_all = _compute_county_income_marginals(marginals["med_hhd_inc"], pns_all)
    early_all = marginals["early_inperson_share"]
    st_idx_pred = np.array(
        [st_map_all.get(s, -1) for s in county_df["State_Abbr"].tolist()], dtype=np.int64
    )
    ct_idx_pred = np.array(
        [ct_map_all.get(c, -1) for c in county_df["county_fips_2022"].tolist()], dtype=np.int64
    )

    c_mid_full, _ = _poststratify_county_ordered_point(
        ord_full,
        X_all_cty,
        demo_cell_X,
        cell_w_all,
        inc_w_all,
        early_all,
        st_idx_pred,
        ct_idx_pred,
        p_indiv_demo=p_indiv_demo,
        p_income=p_income,
    )
    c_p30_full = _poststratify_county_binary_point(
        bin30_full,
        X_all_cty,
        demo_cell_X,
        cell_w_all,
        inc_w_all,
        early_all,
        st_idx_pred,
        ct_idx_pred,
        p_indiv_demo=p_indiv_demo,
        p_income=p_income,
    )
    c_p60_full = _poststratify_county_binary_point(
        bin60_full,
        X_all_cty,
        demo_cell_X,
        cell_w_all,
        inc_w_all,
        early_all,
        st_idx_pred,
        ct_idx_pred,
        p_indiv_demo=p_indiv_demo,
        p_income=p_income,
    )

    st_bench_df = pd.DataFrame(
        {
            "State_Abbr": county_df["State_Abbr"],
            "w": county_df["inperson_rollup_weight"].to_numpy(dtype=np.float64),
            "mid": c_mid_full,
            "p30": c_p30_full,
            "p60": c_p60_full,
        }
    )
    st_bench = (
        st_bench_df.groupby("State_Abbr", sort=True)
        .apply(
            lambda d: pd.Series(
                {
                    "state_mrp_wait_mean_minutes": float(np.average(d["mid"], weights=d["w"])),
                    "state_mrp_wait_over_30m_prob": float(np.average(d["p30"], weights=d["w"])),
                    "state_mrp_wait_over_60m_prob": float(np.average(d["p60"], weights=d["w"])),
                }
            ),
            include_groups=False,
        )
        .reset_index()
    )

    hud_audit = spae_county_hud_df[
        [
            "county_fips_2022",
            "wait_valid_n",
            "effective_n",
            "wait_mean_minutes",
            "wait_over_30m_share",
        ]
    ].copy()
    hud_audit["county_fips_2022"] = normalize_county_fips(hud_audit["county_fips_2022"])
    hud_audit = hud_audit.rename(
        columns={
            "wait_valid_n": "spae_direct_wait_valid_n",
            "effective_n": "spae_direct_effective_n",
            "wait_mean_minutes": "spae_direct_wait_mean_minutes",
            "wait_over_30m_share": "spae_direct_wait_over_30m_share",
        }
    )

    # BLOCKER-3: Cycle-scoped telemetry (excludes off-cycle 2026 canary from Year=2024!).
    tel_county, tel_audit = summarize_cycle_scoped_telemetry(telemetry_df, target_year=TARGET_YEAR)

    out = pd.DataFrame(
        {
            "Year": TARGET_YEAR,
            "State_Abbr": county_df["State_Abbr"],
            "county_fips_2022": county_df["county_fips_2022"],
            "county_fips_2020": county_df["county_fips_2020"],
            "voting_model": county_df["voting_model"],
        }
    )
    out = out.merge(st_bench, on="State_Abbr", how="left")
    out = out.merge(hud_audit, on="county_fips_2022", how="left")
    out = out.merge(tel_county, on="county_fips_2022", how="left")

    out["density_calibrated_site_load"] = county_df["density_calibrated_site_load"]
    out["prior_cycle_site_count"] = (
        pd.to_numeric(county_df["eavs_pollplace_ed_2020"], errors="coerce").round().astype("Int64")
    )
    out["current_cycle_site_count"] = (
        pd.to_numeric(county_df["eavs_pollplace_ed_2024"], errors="coerce").round().astype("Int64")
    )
    out["site_load_change_pct"] = county_df["site_load_spike_pct"]
    out["consolidation_load_spike_gt100pct"] = county_df["consolidation_load_spike_gt100pct"]
    out["consolidation_shock_source"] = county_df["consolidation_shock_source"]
    out["median_site_shift_miles"] = county_df["catchment_radius_jump_miles"]
    out["distance_jump_gt025mi_flag"] = county_df["distance_jump_gt025mi"]

    out["mrp_point_estimates_killed"] = bool(mrp_killed)
    out["mrp_kill_gate_passed"] = bool(kill_gate_passed)
    out["mrp_cv_spearman_weighted"] = float(result.county_cv_weighted_spearman)
    out["mrp_cv_ppi90_coverage"] = float(result.county_cv_ppi90_coverage)

    if kill_gate_passed:
        c_meta_all = county_df[["county_fips_2022"]].merge(
            c_wait_meta, on="county_fips_2022", how="left"
        )
        hud_sp_all = c_meta_all["hud_split_var_factor"].fillna(0.0).to_numpy(dtype=np.float64)
        weff_all = c_meta_all["wait_eff_n"].to_numpy(dtype=np.float64)
        has_spae = np.isfinite(weff_all) & (weff_all > 0.0)
        eff_for_ppi = np.where(has_spae, weff_all, 1e9)

        mid_draws_all = _draw_posterior_predictive_ordered(
            ord_full,
            X_all_cty,
            demo_cell_X,
            cell_w_all,
            inc_w_all,
            early_all,
            st_idx_pred,
            ct_idx_pred,
            p_indiv_demo=p_indiv_demo,
            p_income=p_income,
            n_draws=n_posterior_draws,
            rng=rng,
            wait_eff_n=eff_for_ppi,
            hud_split_var_factor=hud_sp_all,
        )
        p30_draws_all = _draw_posterior_predictive_binary(
            bin30_full,
            X_all_cty,
            demo_cell_X,
            cell_w_all,
            inc_w_all,
            early_all,
            st_idx_pred,
            ct_idx_pred,
            p_indiv_demo=p_indiv_demo,
            p_income=p_income,
            n_draws=n_posterior_draws,
            rng=rng,
            wait_eff_n=eff_for_ppi,
            hud_split_var_factor=hud_sp_all,
        )
        p60_draws_all = _draw_posterior_predictive_binary(
            bin60_full,
            X_all_cty,
            demo_cell_X,
            cell_w_all,
            inc_w_all,
            early_all,
            st_idx_pred,
            ct_idx_pred,
            p_indiv_demo=p_indiv_demo,
            p_income=p_income,
            n_draws=n_posterior_draws,
            rng=rng,
            wait_eff_n=eff_for_ppi,
            hud_split_var_factor=hud_sp_all,
        )
        out["mrp_wait_mean_minutes"] = c_mid_full
        out["mrp_wait_ppi90_lo"] = np.minimum(np.quantile(mid_draws_all, 0.05, axis=0), c_mid_full)
        out["mrp_wait_ppi90_hi"] = np.maximum(np.quantile(mid_draws_all, 0.95, axis=0), c_mid_full)
        out["mrp_wait_over_30m_prob"] = c_p30_full
        out["mrp_wait_over_30m_ppi90_lo"] = np.minimum(
            np.quantile(p30_draws_all, 0.05, axis=0), c_p30_full
        )
        out["mrp_wait_over_30m_ppi90_hi"] = np.maximum(
            np.quantile(p30_draws_all, 0.95, axis=0), c_p30_full
        )
        out["mrp_wait_over_60m_prob"] = c_p60_full
        out["mrp_wait_over_60m_ppi90_lo"] = np.minimum(
            np.quantile(p60_draws_all, 0.05, axis=0), c_p60_full
        )
        out["mrp_wait_over_60m_ppi90_hi"] = np.maximum(
            np.quantile(p60_draws_all, 0.95, axis=0), c_p60_full
        )

    out = apply_telemetry_and_kill_gate_sources(
        out, target_year=TARGET_YEAR, kill_gate_passed=kill_gate_passed
    )
    normalized_out = normalize_polling_wait_times_mrp_county(out)

    st_audit = st_bench.merge(
        state_eval[
            ["State_Abbr", "wait_mean_minutes", "wait_over_30m_share", "wait_over_60m_share"]
        ],
        on="State_Abbr",
        how="inner",
    )
    state_in_sample_spearman_mid = _spearman_unweighted(
        st_audit["state_mrp_wait_mean_minutes"].to_numpy(),
        st_audit["wait_mean_minutes"].to_numpy(),
    )
    state_in_sample_spearman_p30 = _spearman_unweighted(
        st_audit["state_mrp_wait_over_30m_prob"].to_numpy(),
        st_audit["wait_over_30m_share"].to_numpy(),
    )

    oracle_payload: dict[str, Any] = {
        "oracle_version": "w2_d5_spae_mrp_oracle_v2",
        "target_year": TARGET_YEAR,
        "random_seed": random_seed,
        "n_posterior_draws": n_posterior_draws,
        "spae_wait_scale_note": (
            "SPAE q12 is a 5-bin ordinal survey scale (midpoints {0, 5, 20, 45, 75} min) "
            "and tail probabilities P(wait > 30m), P(wait > 60m); strictly separated from "
            "continuous live wait-time telemetry."
        ),
        "sample_summary": {
            "spae_wait_valid_fractional_rows": int(len(wv)),
            "spae_wait_valid_unique_respondents": int(wv["survey_obs_idx"].nunique()),
            "spae_wait_valid_counties": int(wv["county_fips_2022"].nunique()),
            "spae_wait_valid_states": int(wv["State_Abbr"].nunique()),
            "poststratified_counties_total": int(len(normalized_out)),
            "ct_planning_regions_present": int((normalized_out["State_Abbr"] == "CT").sum()),
            "ct_planning_regions_county_fips_2020_null": int(
                (
                    (normalized_out["State_Abbr"] == "CT")
                    & normalized_out["county_fips_2020"].isna()
                ).sum()
            ),
            "consolidation_shock_counties_preserved": int(
                normalized_out["consolidation_load_spike_gt100pct"].fillna(False).sum()
            ),
            "distance_jump_counties_preserved": int(
                normalized_out["distance_jump_gt025mi_flag"].fillna(False).sum()
            ),
            "live_telemetry_continuous_counties": int(
                (normalized_out["polling_wait_source"] == "live_telemetry_observed").sum()
            ),
            "live_telemetry_coded_interval_counties": int(
                (normalized_out["polling_wait_source"] == "live_telemetry_coded_interval").sum()
            ),
        },
        "telemetry_cycle_scope_audit": tel_audit,
        "kill_gate_verdict": asdict(result),
        "full_sample_variance_components": {
            "ordered_logit_tau_state": round(float(ord_full.tau_state), 4),
            "ordered_logit_tau_county": round(float(ord_full.tau_county), 4),
            "over_30m_logit_tau_state": round(float(bin30_full.tau_state), 4),
            "over_30m_logit_tau_county": round(float(bin30_full.tau_county), 4),
            "over_60m_logit_tau_state": round(float(bin60_full.tau_state), 4),
            "over_60m_logit_tau_county": round(float(bin60_full.tau_county), 4),
            "state_benchmark_in_sample_spearman_mid": round(state_in_sample_spearman_mid, 4),
            "state_benchmark_in_sample_spearman_over30": round(state_in_sample_spearman_p30, 4),
        },
        "county_5fold_cv_folds": fold_summaries,
        "loso_51state_summary": {
            "n_states": int(len(loso_df)),
            "spearman_mid": round(float(loso_state_spearman), 4),
            "ppi90_coverage_mid": round(float(loso_state_ppi90_cov), 4),
            "spearman_over30": round(float(loso_state_p30_spearman), 4),
            "ppi90_coverage_over30": round(float(loso_state_p30_ppi90_cov), 4),
            "rmse_mid": round(
                float(np.sqrt(np.mean((loso_df["pred_mid"] - loso_df["obs_mid"]) ** 2))), 4
            ),
            "mae_mid": round(float(np.mean(np.abs(loso_df["pred_mid"] - loso_df["obs_mid"]))), 4),
        },
    }
    return result, normalized_out, oracle_payload


def run_mrp_pipeline(
    *,
    output_dir: Path,
    spae_design_matrix_path: Path,
    county_shock_features_path: Path,
    spae_county_hud_path: Path,
    spae_state_path: Path,
    cvap_county_path: Path,
    healthy_elections_acs_path: Path,
    pdb_county_path: Path,
    cdc_svi_path: Path,
    bpc_equip_age_path: Path,
    county_bridge_path: Path,
    telemetry_canary_path: Path | None = None,
    n_posterior_draws: int = 1000,
    random_seed: int = 20260401,
) -> dict[str, Any]:
    """Execute Dream #5 MRP calibration, blind holdout oracle, and receipt/ODCS write."""
    out_dir = Path(output_dir).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    assert_disk_headroom(out_dir, min_free_gib=MIN_FREE_DISK_GIB)

    verify_parquet_receipt(spae_design_matrix_path)
    verify_parquet_receipt(county_shock_features_path)
    verify_parquet_receipt(spae_county_hud_path)
    verify_parquet_receipt(spae_state_path)

    spae_design_df = pd.read_parquet(spae_design_matrix_path)
    shock_df = pd.read_parquet(county_shock_features_path)
    spae_county_hud_df = pd.read_parquet(spae_county_hud_path)
    spae_state_df = pd.read_parquet(spae_state_path)

    tel_df: pd.DataFrame | None = None
    if telemetry_canary_path is not None and Path(telemetry_canary_path).is_file():
        tel_df = load_wait_times_telemetry(Path(telemetry_canary_path), verify_receipt=True)

    county_df, marginals = build_county_enriched_features_and_marginals(
        shock_features_df=shock_df,
        cvap_county_path=cvap_county_path,
        healthy_elections_acs_path=healthy_elections_acs_path,
        pdb_county_path=pdb_county_path,
        cdc_svi_path=cdc_svi_path,
        bpc_equip_age_path=bpc_equip_age_path,
        county_bridge_path=county_bridge_path,
    )

    result, mrp_df, oracle_payload = fit_and_evaluate_wait_mrp(
        spae_design_df=spae_design_df,
        county_df=county_df,
        marginals=marginals,
        spae_county_hud_df=spae_county_hud_df,
        spae_state_df=spae_state_df,
        telemetry_df=tel_df,
        n_posterior_draws=n_posterior_draws,
        random_seed=random_seed,
    )

    input_hashes = {
        "spae_design_matrix_sha256": file_sha256(spae_design_matrix_path),
        "county_shock_features_sha256": file_sha256(county_shock_features_path),
        "spae_county_hud_sha256": file_sha256(spae_county_hud_path),
        "spae_state_sha256": file_sha256(spae_state_path),
        "cvap_county_sha256": file_sha256(cvap_county_path),
        "healthy_elections_acs_sha256": file_sha256(healthy_elections_acs_path),
    }

    out_pq = out_dir / WAIT_TIMES_MRP_COUNTY_PARQUET_NAME
    written_pq, written_rec = write_parquet_with_receipt(
        mrp_df,
        out_pq,
        source_urls=[
            SPAE_2024_URL,
            "https://www.huduser.gov/hudapi/public/usps",
            "https://lehd.ces.census.gov/data/lodes/LODES8/",
            "https://www.census.gov/programs-surveys/decennial-census/about/voting-rights/cvap.html",
        ],
        entity_grain="voter_aggregate",
        tier="C",
        raw_sha256=input_hashes,
        extra_meta={
            "mrp_point_estimates_killed": result.mrp_point_estimates_killed,
            "mrp_kill_gate_passed": result.kill_gate_passed,
            "county_cv_weighted_spearman": result.county_cv_weighted_spearman,
            "county_cv_ppi90_coverage": result.county_cv_ppi90_coverage,
            "loso_state_spearman": result.loso_state_spearman,
            "loso_state_ppi90_coverage": result.loso_state_ppi90_coverage,
            "n_eval_counties": result.n_eval_counties,
            "sum_effective_n": result.sum_effective_n,
        },
    )
    verified = verify_parquet_receipt(written_pq)

    # MAJOR-2: Emit ODCS v3.2.0 contract sidecar alongside Parquet.
    odcs_path = written_pq.with_suffix(".odcs.json")
    write_odcs_contract(
        build_odcs_contract_from_parquet(
            written_pq, DATASET_SPECS["polling_wait_times_mrp_county"]
        ),
        odcs_path,
    )

    oracle_payload["output_artifacts"] = {
        "parquet_name": written_pq.name,
        "receipt_name": written_rec.name,
        "odcs_name": odcs_path.name,
        "parquet_sha256": verified["parquet_sha256"],
        "row_count": int(verified["row_count"]),
        "col_count": int(verified["col_count"]),
        "input_sha256": input_hashes,
    }
    oracle_path = out_dir / ORACLE_JSON_NAME
    write_text_atomic(json.dumps(oracle_payload, indent=2, sort_keys=True) + "\n", oracle_path)
    logger.info(
        f"Wrote {written_pq.name} ({len(mrp_df)} rows), {odcs_path.name}, and {oracle_path.name}; "
        f"mrp_point_estimates_killed={result.mrp_point_estimates_killed}"
    )
    return oracle_payload


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Fit SPAE 2024 hierarchical wait-time MRP and run honest blind holdout oracle."
    )
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--spae-design-matrix", type=Path, required=True)
    parser.add_argument("--county-shock-features", type=Path, required=True)
    parser.add_argument("--spae-county-hud", type=Path, required=True)
    parser.add_argument("--spae-state", type=Path, required=True)
    parser.add_argument("--cvap-county", type=Path, required=True)
    parser.add_argument("--healthy-elections-acs", type=Path, required=True)
    parser.add_argument("--pdb-county", type=Path, required=True)
    parser.add_argument("--cdc-svi", type=Path, required=True)
    parser.add_argument("--bpc-equip-age", type=Path, required=True)
    parser.add_argument("--county-bridge", type=Path, required=True)
    parser.add_argument("--telemetry-canary", type=Path, default=None)
    parser.add_argument("--n-posterior-draws", type=int, default=1000)
    parser.add_argument("--random-seed", type=int, default=20260401)
    args = parser.parse_args(argv)

    payload = run_mrp_pipeline(
        output_dir=args.output_dir,
        spae_design_matrix_path=args.spae_design_matrix,
        county_shock_features_path=args.county_shock_features,
        spae_county_hud_path=args.spae_county_hud,
        spae_state_path=args.spae_state,
        cvap_county_path=args.cvap_county,
        healthy_elections_acs_path=args.healthy_elections_acs,
        pdb_county_path=args.pdb_county,
        cdc_svi_path=args.cdc_svi,
        bpc_equip_age_path=args.bpc_equip_age,
        county_bridge_path=args.county_bridge,
        telemetry_canary_path=args.telemetry_canary,
        n_posterior_draws=args.n_posterior_draws,
        random_seed=args.random_seed,
    )
    v = payload["kill_gate_verdict"]
    logger.info(
        f"Oracle verdict: killed={v['mrp_point_estimates_killed']}, "
        f"county_spearman={v['county_cv_weighted_spearman']}, "
        f"county_ppi90={v['county_cv_ppi90_coverage']}, "
        f"loso_spearman={v['loso_state_spearman']}, "
        f"loso_ppi90={v['loso_state_ppi90_coverage']}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
