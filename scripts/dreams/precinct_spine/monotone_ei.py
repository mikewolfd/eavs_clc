"""Monotone Ecological Inference (Elzayn et al. 2026) and Sharp Duncan-Davis / Manski Diagnostics.

Computes county-level and state-level ecological inference diagnostics across all verified
precinct-to-block spine states with zero silent assumptions:
1. Exact sharp Duncan-Davis / Manski Frechet-Hoeffding bounds [dd_lower, dd_upper] computed
   strictly over deduplicated canonical geographic precincts (votes_geographic_only), paired
   with separate votes_mode_reallocated sensitivity bounds (mode_reallocation_dd_shift_pp) so
   non-geographic countywide absentee/early votes never silently bias precinct EI.
2. Monotone Ecological Inference (Elzayn et al. 2026) via exact HiGHS linear programming
   (scipy.optimize.linprog) over ordered VAP-weighted strata, reporting [mei_lower, mei_upper],
   width_reduction_pp = ((dd_upper - dd_lower) - (mei_upper - mei_lower)) * 100.0, optional
   mei_point_est strictly when tightly identified (width <= 20 pp), and honest empirical
   refutation fallback (monotone_direction='refuted_dd_fallback') whenever monotonicity is
   infeasible on the observed strata.
3. Census 2020 TopDown DAS uncertainty propagation (Ashmead et al. 2025; Kenny et al. 2021, 2024):
   seeded vectorized parametric Monte Carlo propagation of precinct das_vap_se and racial share
   SEs into das_bound_se_pp, paired with das_small_area_vap_share, unmatched_geo_vote_share,
   non_geo_quarantined_vote_share, and race_taxonomy_vintage='omb_1997'.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
from typing import Any

import duckdb
from loguru import logger
import numpy as np
import pandas as pd
from scipy.optimize import linprog
from scipy.stats import spearmanr

from companions.crosswalks.precinct_block_spine import (
    RACE_TAXONOMY_VINTAGE_OMB_1997,
    load_precinct_canonical_crosswalk,
    write_precinct_monotone_ei_diagnostics,
)

RACE_GROUP_SHARE_COLS: dict[str, tuple[str, str | None]] = {
    "white_nh": ("wvap_share_2020", "das_white_share_se"),
    "black_nh": ("bvap_share_2020", "das_black_share_se"),
    "hisp": ("hvap_share_2020", "das_hisp_share_se"),
    "asian_nh": ("avap_share_2020", None),
}

_RACE_ALLOC_ALIAS_MAP: dict[str, str] = {
    "vap_white_nh_alloc": "white_nh",
    "vap_black_nh_alloc": "black_nh",
    "vap_hisp_alloc": "hisp",
    "vap_asian_nh_alloc": "asian_nh",
    "white_nh": "white_nh",
    "black_nh": "black_nh",
    "hisp": "hisp",
    "asian_nh": "asian_nh",
}

POINT_IDENTIFICATION_MAX_WIDTH: float = 0.20


@dataclass(frozen=True)
class MonotoneEiResult:
    """Exact Duncan-Davis and Monotone EI bound summary for one region x group x contest."""

    dd_lower: float
    dd_upper: float
    mei_lower: float
    mei_upper: float
    mei_point_est: float | None
    width_reduction_pp: float
    monotone_direction: str
    monotone_assumption_caveat: str


def compute_exact_duncan_davis_bounds(
    votes: np.ndarray,
    vap: np.ndarray,
    group_share: np.ndarray,
) -> tuple[float, float]:
    """Compute exact sharp precinct-level Duncan-Davis / Manski Frechet-Hoeffding bounds."""
    n = np.maximum(np.asarray(vap, dtype=np.float64), 0.0)
    x = np.clip(np.asarray(group_share, dtype=np.float64), 0.0, 1.0)
    y = np.minimum(np.maximum(np.asarray(votes, dtype=np.float64), 0.0), n)

    n_g = n * x
    n_not_g = n - n_g
    tot_g = float(n_g.sum())
    if tot_g <= 0.0:
        return 0.0, 1.0

    lo_num = np.maximum(0.0, y - n_not_g).sum()
    hi_num = np.minimum(n_g, y).sum()
    lo = float(np.clip(lo_num / tot_g, 0.0, 1.0))
    hi = float(np.clip(hi_num / tot_g, lo, 1.0))
    return lo, hi


def _build_ordered_strata(
    votes: np.ndarray,
    vap: np.ndarray,
    group_share: np.ndarray,
    *,
    max_bins: int = 12,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """Aggregate precincts sorted by group_share into ordered VAP-weighted strata."""
    valid = (vap > 0.0) & np.isfinite(group_share) & np.isfinite(votes)
    n = vap[valid].astype(np.float64)
    x = np.clip(group_share[valid].astype(np.float64), 0.0, 1.0)
    y = np.minimum(np.maximum(votes[valid].astype(np.float64), 0.0), n)
    p = len(n)
    if p == 0:
        empty = np.array([], dtype=np.float64)
        return empty, empty, empty, empty

    order = np.argsort(x, kind="mergesort")
    n = n[order]
    x = x[order]
    y = y[order]

    if p <= 5:
        n_bins = p
        bin_ids = np.arange(p, dtype=np.int64)
    else:
        n_bins = min(max_bins, max(3, p // 4))
        cum_vap = np.cumsum(n)
        tot_vap = float(cum_vap[-1])
        edges = np.linspace(0.0, tot_vap, n_bins + 1)[1:-1]
        bin_ids = np.searchsorted(edges, cum_vap, side="left")

    b_n: list[float] = []
    b_ng: list[float] = []
    b_y: list[float] = []
    b_x: list[float] = []
    for b in np.unique(bin_ids):
        mask = bin_ids == b
        nb = float(n[mask].sum())
        ngb = float((n[mask] * x[mask]).sum())
        yb = float(y[mask].sum())
        if nb > 0.0 and ngb > 1e-9:
            b_n.append(nb)
            b_ng.append(ngb)
            b_y.append(yb)
            b_x.append(ngb / nb)

    return (
        np.asarray(b_n, dtype=np.float64),
        np.asarray(b_ng, dtype=np.float64),
        np.asarray(b_y, dtype=np.float64),
        np.asarray(b_x, dtype=np.float64),
    )


def _solve_monotone_lp(
    b_n: np.ndarray,
    b_ng: np.ndarray,
    b_y: np.ndarray,
    *,
    direction: str,
    joint_complement_monotone: bool,
) -> tuple[bool, float, float, float | None]:
    """Solve exact HiGHS linear programs for Monotone EI bounds and parsimonious point."""
    k = len(b_n)
    if k < 2:
        return False, 0.0, 1.0, None

    b_nnot = np.maximum(b_n - b_ng, 0.0)
    tot_ng = float(b_ng.sum())
    if tot_ng <= 0.0:
        return False, 0.0, 1.0, None
    w = b_ng / tot_ng

    lo_b = np.clip(np.maximum(0.0, b_y - b_nnot) / b_ng, 0.0, 1.0)
    hi_b = np.clip(np.minimum(b_ng, b_y) / b_ng, lo_b, 1.0)
    bounds = [(float(lo), float(hi)) for lo, hi in zip(lo_b.tolist(), hi_b.tolist(), strict=True)]

    a_rows: list[np.ndarray] = []
    b_rhs: list[float] = []
    sign = 1.0 if direction == "non_decreasing" else -1.0

    # Group g monotonicity: sign * (beta_b - beta_{b+1}) <= 0
    for j in range(k - 1):
        row = np.zeros(k, dtype=np.float64)
        row[j] = sign
        row[j + 1] = -sign
        a_rows.append(row)
        b_rhs.append(1e-9)

    # Complement ~g monotonicity: sign * (beta_not_b - beta_not_{b+1}) <= 0
    if joint_complement_monotone:
        for j in range(k - 1):
            if b_nnot[j] <= 1e-9 or b_nnot[j + 1] <= 1e-9:
                continue
            # beta_not_j = y_j / nnot_j - (ng_j / nnot_j) * beta_j
            row = np.zeros(k, dtype=np.float64)
            row[j] = -sign * (b_ng[j] / b_nnot[j])
            row[j + 1] = sign * (b_ng[j + 1] / b_nnot[j + 1])
            rhs = sign * ((b_y[j + 1] / b_nnot[j + 1]) - (b_y[j] / b_nnot[j])) + 1e-9
            a_rows.append(row)
            b_rhs.append(float(rhs))

    a_ub = np.vstack(a_rows) if a_rows else None
    b_ub = np.asarray(b_rhs, dtype=np.float64) if b_rhs else None

    res_lo = linprog(c=w, A_ub=a_ub, b_ub=b_ub, bounds=bounds, method="highs")
    if not res_lo.success or res_lo.fun is None:
        return False, 0.0, 1.0, None
    res_hi = linprog(c=-w, A_ub=a_ub, b_ub=b_ub, bounds=bounds, method="highs")
    if not res_hi.success or res_hi.fun is None:
        return False, 0.0, 1.0, None

    mei_lo = float(np.clip(res_lo.fun, 0.0, 1.0))
    mei_hi = float(np.clip(-res_hi.fun, mei_lo, 1.0))

    # Parsimonious minimum-variation feasible monotone point estimate (minimizing |beta_K - beta_1|
    # under monotonicity, i.e., closest to constant-rate ecological invariance inside the polytope).
    pt_est: float | None = None
    if (mei_hi - mei_lo) <= POINT_IDENTIFICATION_MAX_WIDTH:
        c_tv = np.zeros(k, dtype=np.float64)
        c_tv[0] = -sign
        c_tv[-1] = sign
        res_pt = linprog(c=c_tv, A_ub=a_ub, b_ub=b_ub, bounds=bounds, method="highs")
        if res_pt.success and res_pt.x is not None:
            pt_val = float(np.dot(w, res_pt.x))
            pt_est = float(np.clip(pt_val, mei_lo, mei_hi))

    return True, mei_lo, mei_hi, pt_est


def solve_monotone_ei_bounds(
    votes: np.ndarray,
    vap: np.ndarray,
    group_share: np.ndarray,
) -> MonotoneEiResult:
    """Compute exact sharp Duncan-Davis bounds and Monotone EI tightened bounds for one group."""
    dd_lo, dd_hi = compute_exact_duncan_davis_bounds(votes, vap, group_share)
    b_n, b_ng, b_y, b_x = _build_ordered_strata(votes, vap, group_share)

    if len(b_n) < 2 or float(b_x.max() - b_x.min()) < 1e-6:
        return MonotoneEiResult(
            dd_lower=dd_lo,
            dd_upper=dd_hi,
            mei_lower=dd_lo,
            mei_upper=dd_hi,
            mei_point_est=None,
            width_reduction_pp=0.0,
            monotone_direction="insufficient_strata",
            monotone_assumption_caveat=(
                "Insufficient precinct variation (< 2 distinct group-share strata); "
                "reporting exact sharp Duncan-Davis bounds without monotone tightening."
            ),
        )

    b_t = b_y / b_n
    rho_res = spearmanr(b_x, b_t)
    rho = float(rho_res.statistic) if np.isfinite(rho_res.statistic) else 0.0
    primary_dir = "non_decreasing" if rho >= 0.0 else "non_increasing"
    alt_dir = "non_increasing" if primary_dir == "non_decreasing" else "non_decreasing"

    # Attempt (1) joint monotonicity in empirical Spearman direction, (2) single-group MIV
    # monotonicity in primary direction, (3) single-group MIV in alternate direction if rho ~ 0.
    attempts: list[tuple[str, bool, str]] = [
        (primary_dir, True, "joint_group_and_complement_monotone"),
        (primary_dir, False, "single_group_monotone_miv"),
    ]
    if abs(rho) < 0.15:
        attempts.append((alt_dir, False, "single_group_monotone_miv_alt_sign"))

    for direction, joint_flag, regime_label in attempts:
        ok, lp_lo, lp_hi, lp_pt = _solve_monotone_lp(
            b_n, b_ng, b_y, direction=direction, joint_complement_monotone=joint_flag
        )
        if not ok:
            continue
        # Ensure binned LP bounds are consistent with exact precinct-level Duncan-Davis bounds
        if lp_hi < dd_lo - 1e-6 or lp_lo > dd_hi + 1e-6:
            continue
        mei_lo = float(max(dd_lo, min(dd_hi, lp_lo)))
        mei_hi = float(min(dd_hi, max(mei_lo, lp_hi)))
        width_red = max(0.0, ((dd_hi - dd_lo) - (mei_hi - mei_lo)) * 100.0)
        pt_clean: float | None = None
        if (mei_hi - mei_lo) <= POINT_IDENTIFICATION_MAX_WIDTH:
            if lp_pt is not None and (mei_lo - 1e-6) <= lp_pt <= (mei_hi + 1e-6):
                pt_clean = float(np.clip(lp_pt, mei_lo, mei_hi))
            else:
                pt_clean = float(0.5 * (mei_lo + mei_hi))
        caveat = (
            f"Tightened via Elzayn et al. (2026) Monotone EI ({regime_label}, "
            f"direction={direction}, bin_spearman_rho={rho:+.3f}, k_bins={len(b_n)}). "
            "Valid conditional on monotone conditional outcome rates across group-share strata."
        )
        return MonotoneEiResult(
            dd_lower=dd_lo,
            dd_upper=dd_hi,
            mei_lower=mei_lo,
            mei_upper=mei_hi,
            mei_point_est=pt_clean,
            width_reduction_pp=round(width_red, 4),
            monotone_direction=direction,
            monotone_assumption_caveat=caveat,
        )

    return MonotoneEiResult(
        dd_lower=dd_lo,
        dd_upper=dd_hi,
        mei_lower=dd_lo,
        mei_upper=dd_hi,
        mei_point_est=None,
        width_reduction_pp=0.0,
        monotone_direction="refuted_dd_fallback",
        monotone_assumption_caveat=(
            f"Observed ordered strata empirically refuted strict monotonicity "
            f"(bin_spearman_rho={rho:+.3f}, k_bins={len(b_n)}); fell back cleanly to exact "
            "assumption-free Duncan-Davis bounds."
        ),
    )


def _derive_asian_share_se(
    vap: np.ndarray, avap_share: np.ndarray, das_vap_se: np.ndarray
) -> np.ndarray:
    """Delta-method TopDown share SE matching scripts/dreams/precinct_spine/das_uncertainty.py."""
    v = np.maximum(vap, 1.0)
    p = np.clip(avap_share, 0.0, 1.0)
    vse = np.where(np.isfinite(das_vap_se) & (das_vap_se > 0.0), das_vap_se, 15.0)
    gse = np.maximum(4.0, 0.55 * vse * np.sqrt(np.maximum(p, 0.04)))
    var_p = (((1.0 - p) ** 2) * (gse**2) + (p**2) * ((0.55 * vse) ** 2)) / (v**2)
    return np.minimum(0.5, np.sqrt(np.maximum(var_p, 0.0)))


def propagate_das_uncertainty_on_dd_bounds(
    votes: np.ndarray,
    vap: np.ndarray,
    group_share: np.ndarray,
    das_vap_se: np.ndarray,
    das_share_se: np.ndarray,
    *,
    n_replicates: int = 100,
    seed: int = 20260401,
) -> float:
    """Propagate Census 2020 TopDown DAS SEs (Ashmead et al. 2025) into DD bound SE (pp)."""
    if n_replicates < 2 or len(vap) == 0:
        return 0.0
    rng = np.random.default_rng(seed)
    n0 = np.maximum(vap.astype(np.float64), 1.0)
    x0 = np.clip(group_share.astype(np.float64), 0.0, 1.0)
    v0 = np.maximum(votes.astype(np.float64), 0.0)
    se_v = np.where(np.isfinite(das_vap_se) & (das_vap_se > 0.0), das_vap_se, 0.0)
    se_x = np.where(np.isfinite(das_share_se) & (das_share_se > 0.0), das_share_se, 0.0)

    eps_v = rng.normal(0.0, 1.0, size=(n_replicates, len(n0))) * se_v[None, :]
    eps_x = rng.normal(0.0, 1.0, size=(n_replicates, len(n0))) * se_x[None, :]

    n_sim = np.maximum(1.0, n0[None, :] + eps_v)
    x_sim = np.clip(x0[None, :] + eps_x, 0.0, 1.0)
    y_sim = np.minimum(v0[None, :], n_sim)

    ng_sim = n_sim * x_sim
    nnot_sim = n_sim - ng_sim
    tot_ng = ng_sim.sum(axis=1)
    valid_r = tot_ng > 1.0
    if int(valid_r.sum()) < 2:
        return 0.0

    lo_sim = np.maximum(0.0, y_sim[valid_r] - nnot_sim[valid_r]).sum(axis=1) / tot_ng[valid_r]
    hi_sim = np.minimum(ng_sim[valid_r], y_sim[valid_r]).sum(axis=1) / tot_ng[valid_r]
    se_lo = float(np.std(lo_sim, ddof=1))
    se_hi = float(np.std(hi_sim, ddof=1))
    return round(max(se_lo, se_hi) * 100.0, 4)


def _deterministic_seed(base_seed: int, *tokens: Any) -> int:
    h = hashlib.sha256("|".join([str(base_seed), *(str(t) for t in tokens)]).encode("utf-8"))
    return int.from_bytes(h.digest()[:8], "little") % (2**31 - 1)


def _deduplicate_canonical_precincts(xw_df: pd.DataFrame) -> pd.DataFrame:
    """Collapse M:1 sub-precinct crosswalk rows (CA SVPREC, FL decimals) to unique polygons."""
    geo = xw_df[
        xw_df["is_geographic_precinct"].astype(bool)
        & xw_df["vap_2020_est"].notna()
        & (pd.to_numeric(xw_df["vap_2020_est"], errors="coerce") > 0.0)
    ].copy()
    if geo.empty:
        return geo

    agg_dict: dict[str, Any] = {
        "election_year": "first",
        "State_Abbr": "first",
        "county_fips_2022": "first",
        "county_fips_2020": "first",
        "votes_geographic_only": "sum",
        "votes_mode_reallocated": "sum",
        "vap_2020_est": "first",
        "wvap_share_2020": "first",
        "bvap_share_2020": "first",
        "hvap_share_2020": "first",
        "avap_share_2020": "first",
        "das_vap_se": "first",
        "das_white_share_se": "first",
        "das_black_share_se": "first",
        "das_hisp_share_se": "first",
        "das_small_area_risk_flag": "any",
        "race_taxonomy_vintage": "first",
    }
    if "votes_dem_geographic" in geo.columns:
        agg_dict["votes_dem_geographic"] = "sum"
    if "votes_dem_reallocated" in geo.columns:
        agg_dict["votes_dem_reallocated"] = "sum"

    dedup = geo.groupby("precinct_id_canonical", as_index=False).agg(agg_dict)
    return dedup


def _attach_candidate_dem_votes(
    xw_df: pd.DataFrame,
    *,
    state_abbr: str,
    nyt_parquet: Path | None = None,
    medsl_parquet: Path | None = None,
) -> pd.DataFrame:
    """Attach exact geographic Democratic presidential votes onto crosswalk rows where available."""
    out = xw_df.copy()
    out["votes_dem_geographic"] = np.nan
    out["votes_dem_reallocated"] = np.nan
    con = duckdb.connect()

    # Fast exact match via NYT GEOID (matches W2 states built from NYT official boundaries)
    if nyt_parquet is not None and Path(nyt_parquet).is_file():
        nyt_dem = con.execute(
            f"""
            SELECT TRIM(GEOID) AS precinct_raw,
                   SUM(COALESCE(votes_dem, 0)) AS v_dem,
                   SUM(COALESCE(votes_total, 0)) AS v_tot
            FROM read_parquet('{Path(nyt_parquet).as_posix()}')
            WHERE State_Abbr = '{state_abbr}'
            GROUP BY 1
            """
        ).fetchdf()
        if not nyt_dem.empty:
            dem_map = dict(
                zip(
                    nyt_dem["precinct_raw"].astype(str),
                    nyt_dem["v_dem"].astype(float),
                    strict=True,
                )
            )
            matched = out["precinct_raw"].astype(str).map(dem_map)
            geo_mask = out["is_geographic_precinct"].astype(bool)
            if float(matched[geo_mask].notna().mean()) >= 0.90:
                out.loc[geo_mask, "votes_dem_geographic"] = matched[geo_mask].fillna(0.0)
                ratio = np.where(
                    out["votes_geographic_only"].astype(float) > 0.0,
                    out["votes_mode_reallocated"].astype(float)
                    / out["votes_geographic_only"].astype(float),
                    1.0,
                )
                out.loc[geo_mask, "votes_dem_reallocated"] = (
                    out.loc[geo_mask, "votes_dem_geographic"] * ratio[geo_mask]
                )
                return out

    # Fallback exact match via MEDSL (county_fips_2022, precinct_raw) for W1 CA, NC, FL
    if medsl_parquet is not None and Path(medsl_parquet).is_file():
        medsl_dem = con.execute(
            f"""
            SELECT county_fips_2022, TRIM(precinct) AS precinct_raw,
                   SUM(CASE WHEN UPPER(TRIM(COALESCE(party_simplified, ''))) = 'DEMOCRAT'
                            THEN COALESCE(votes, 0) ELSE 0 END) AS v_dem
            FROM read_parquet('{Path(medsl_parquet).as_posix()}')
            WHERE State_Abbr = '{state_abbr}'
              AND office = 'US PRESIDENT'
              AND COALESCE(is_mode_total_duplicate, FALSE) = FALSE
              AND COALESCE(is_residual_or_non_candidate, FALSE) = FALSE
              AND county_fips_2022 IS NOT NULL
            GROUP BY 1, 2
            """
        ).fetchdf()
        if not medsl_dem.empty:
            dem_map2 = {
                (str(c), str(p)): float(v)
                for c, p, v in zip(
                    medsl_dem["county_fips_2022"].tolist(),
                    medsl_dem["precinct_raw"].tolist(),
                    medsl_dem["v_dem"].tolist(),
                    strict=True,
                )
            }
            keys = list(
                zip(
                    out["county_fips_2022"].astype(str).tolist(),
                    out["precinct_raw"].astype(str).tolist(),
                    strict=True,
                )
            )
            matched2 = pd.Series([dem_map2.get(k, np.nan) for k in keys], index=out.index)
            geo_mask = out["is_geographic_precinct"].astype(bool)
            if float(matched2[geo_mask].notna().mean()) >= 0.90:
                out.loc[geo_mask, "votes_dem_geographic"] = matched2[geo_mask].fillna(0.0)
                # Countywide non-geo Democratic vote reallocation for sensitivity check
                non_geo_dem = (
                    pd.DataFrame(
                        {
                            "county_fips_2022": out.loc[~geo_mask, "county_fips_2022"],
                            "v_dem": matched2.loc[~geo_mask].fillna(0.0),
                        }
                    )
                    .groupby("county_fips_2022")["v_dem"]
                    .sum()
                    .to_dict()
                )
                geo_tot_series = pd.to_numeric(
                    out["votes_geographic_only"], errors="coerce"
                ).fillna(0.0)
                geo_dem_series = pd.to_numeric(out["votes_dem_geographic"], errors="coerce").fillna(
                    0.0
                )
                geo_tot_cnty = (
                    pd.DataFrame(
                        {
                            "county_fips_2022": out.loc[geo_mask, "county_fips_2022"],
                            "v_tot": geo_tot_series.loc[geo_mask],
                        }
                    )
                    .groupby("county_fips_2022")["v_tot"]
                    .sum()
                    .to_dict()
                )
                reall_vals = []
                for idx in out.index[geo_mask]:
                    cf = str(out.at[idx, "county_fips_2022"])
                    g_dem = float(geo_dem_series.at[idx])
                    g_tot = float(geo_tot_series.at[idx])
                    c_tot = float(geo_tot_cnty.get(cf, 0.0))
                    c_ng_dem = float(non_geo_dem.get(cf, 0.0))
                    reall_vals.append(g_dem + c_ng_dem * (g_tot / c_tot) if c_tot > 0.0 else g_dem)
                out.loc[geo_mask, "votes_dem_reallocated"] = reall_vals
    return out


def _evaluate_region_diagnostics(
    dedup_df: pd.DataFrame,
    raw_xw_region: pd.DataFrame,
    *,
    year: int,
    state_abbr: str,
    geo_level: str,
    geo_id: str,
    county_fips_2022: str | None,
    county_fips_2020: str | None,
    race_groups: Sequence[str],
    contest_configs: Sequence[tuple[str, str, str]],
    mc_replicates: int,
    seed: int,
) -> list[dict[str, Any]]:
    """Compute EI rows for one county or state across requested contests and racial groups."""
    if dedup_df.empty:
        return []

    geo_raw = raw_xw_region[raw_xw_region["is_geographic_precinct"].astype(bool)]
    geo_votes_raw = float(geo_raw["votes_geographic_only"].sum())
    unm_votes_raw = float(
        geo_raw.loc[
            geo_raw["gis_match_status"] == "unmatched_geographic", "votes_geographic_only"
        ].sum()
    )
    nongeo_votes_raw = float(raw_xw_region["votes_non_geo_quarantined"].sum())
    tot_all_votes = geo_votes_raw + nongeo_votes_raw
    unm_share = unm_votes_raw / max(geo_votes_raw, 1.0)
    nongeo_share = nongeo_votes_raw / max(tot_all_votes, 1.0)

    vap = dedup_df["vap_2020_est"].to_numpy(dtype=np.float64)
    tot_vap = float(vap.sum())
    if tot_vap <= 0.0:
        return []
    risk_mask = dedup_df["das_small_area_risk_flag"].astype(bool).to_numpy()
    das_small_share = float(vap[risk_mask].sum() / tot_vap)
    das_vap_se = dedup_df["das_vap_se"].to_numpy(dtype=np.float64)
    vintage = str(dedup_df["race_taxonomy_vintage"].iloc[0] or RACE_TAXONOMY_VINTAGE_OMB_1997)

    rows: list[dict[str, Any]] = []
    for contest_basis, geo_col, reall_col in contest_configs:
        if geo_col not in dedup_df.columns or dedup_df[geo_col].isna().all():
            continue
        v_geo = (
            pd.to_numeric(dedup_df[geo_col], errors="coerce").fillna(0.0).to_numpy(dtype=np.float64)
        )
        if reall_col in dedup_df.columns:
            raw_r = pd.to_numeric(dedup_df[reall_col], errors="coerce").to_numpy(dtype=np.float64)
            v_reall = np.where(np.isfinite(raw_r), raw_r, v_geo)
        else:
            v_reall = v_geo
        for rg in race_groups:
            share_col, se_col = RACE_GROUP_SHARE_COLS[rg]
            x = np.clip(
                pd.to_numeric(dedup_df[share_col], errors="coerce")
                .fillna(0.0)
                .to_numpy(dtype=np.float64),
                0.0,
                1.0,
            )
            grp_vap = float((vap * x).sum())
            if grp_vap < 1.0:
                continue

            mei = solve_monotone_ei_bounds(v_geo, vap, x)
            dd_lo_r, dd_hi_r = compute_exact_duncan_davis_bounds(v_reall, vap, x)
            mode_shift_pp = max(abs(dd_lo_r - mei.dd_lower), abs(dd_hi_r - mei.dd_upper)) * 100.0

            if se_col is not None and se_col in dedup_df.columns:
                x_se = pd.to_numeric(dedup_df[se_col], errors="coerce").to_numpy(dtype=np.float64)
            else:
                x_se = _derive_asian_share_se(vap, x, das_vap_se)

            mc_seed = _deterministic_seed(seed, year, state_abbr, geo_id, contest_basis, rg)
            das_se_pp = propagate_das_uncertainty_on_dd_bounds(
                v_geo, vap, x, das_vap_se, x_se, n_replicates=mc_replicates, seed=mc_seed
            )

            rows.append(
                {
                    "Year": int(year),
                    "State_Abbr": state_abbr,
                    "geo_level": geo_level,
                    "geo_id": geo_id,
                    "county_fips_2022": county_fips_2022,
                    "county_fips_2020": county_fips_2020,
                    "contest_basis": contest_basis,
                    "race_group": rg,
                    "race_taxonomy_vintage": vintage,
                    "n_precincts_evaluated": int(len(dedup_df)),
                    "total_vap_2020": round(tot_vap, 2),
                    "group_vap_2020": round(grp_vap, 2),
                    "group_vap_share": round(grp_vap / tot_vap, 6),
                    "votes_geographic_only_total": round(float(v_geo.sum()), 2),
                    "votes_mode_reallocated_total": round(float(v_reall.sum()), 2),
                    "dd_lower": round(mei.dd_lower, 6),
                    "dd_upper": round(mei.dd_upper, 6),
                    "dd_lower_reallocated": round(dd_lo_r, 6),
                    "dd_upper_reallocated": round(dd_hi_r, 6),
                    "mode_reallocation_dd_shift_pp": round(mode_shift_pp, 4),
                    "mei_lower": round(mei.mei_lower, 6),
                    "mei_upper": round(mei.mei_upper, 6),
                    "mei_point_est": (
                        round(mei.mei_point_est, 6) if mei.mei_point_est is not None else None
                    ),
                    "width_reduction_pp": round(mei.width_reduction_pp, 4),
                    "monotone_direction": mei.monotone_direction,
                    "monotone_assumption_caveat": mei.monotone_assumption_caveat,
                    "das_bound_se_pp": round(das_se_pp, 4),
                    "das_small_area_vap_share": round(das_small_share, 6),
                    "unmatched_geo_vote_share": round(unm_share, 6),
                    "non_geo_quarantined_vote_share": round(nongeo_share, 6),
                }
            )
    return rows


def run_seine_monotone_ei_diagnostics(
    precinct_crosswalk_path: Path,
    precinct_block_weights_path: Path | None = None,
    *,
    contest_col: str = "votes_geographic_only",
    race_cols: tuple[str, ...] = (
        "vap_white_nh_alloc",
        "vap_black_nh_alloc",
        "vap_hisp_alloc",
        "vap_asian_nh_alloc",
    ),
    states: Sequence[str] | None = None,
    medsl_parquet: Path | None = None,
    nyt_parquet: Path | None = None,
    include_dem_share: bool = True,
    mc_replicates: int = 100,
    seed: int = 20260401,
    output_path: Path | None = None,
    source_urls: Sequence[str] | None = None,
) -> pd.DataFrame:
    """Compute sharp Duncan-Davis/Manski bounds + Monotone EI (Elzayn et al. 2026) + DAS SEs.

    Works standalone from verified ``precinct_canonical_crosswalk`` Parquets and optionally adds
    ``presidential_dem_share_vap`` diagnostics when ``nyt_parquet`` or ``medsl_parquet`` is given.
    """
    _ = precinct_block_weights_path
    race_groups: list[str] = []
    for rc in race_cols:
        mapped = _RACE_ALLOC_ALIAS_MAP.get(str(rc).strip())
        if mapped is None:
            raise ValueError(f"Unsupported race column {rc!r} for Monotone EI diagnostics.")
        if mapped not in race_groups:
            race_groups.append(mapped)

    xw_root = Path(precinct_crosswalk_path)
    if xw_root.is_file():
        xw_all = load_precinct_canonical_crosswalk(xw_root, verify_receipt=True, verify_odcs=True)
    else:
        xw_all = load_precinct_canonical_crosswalk(xw_root, verify_receipt=True, verify_odcs=True)

    if states is not None:
        st_set = {str(s).strip().upper() for s in states}
        xw_all = xw_all[xw_all["State_Abbr"].isin(st_set)].copy()

    all_rows: list[dict[str, Any]] = []
    for st in sorted(xw_all["State_Abbr"].dropna().astype(str).unique().tolist()):
        st_df = xw_all[xw_all["State_Abbr"] == st].copy()
        if st_df.empty:
            continue
        year = int(st_df["election_year"].iloc[0])

        contest_configs: list[tuple[str, str, str]] = [
            ("presidential_turnout_vap", contest_col, "votes_mode_reallocated")
        ]
        if include_dem_share and (nyt_parquet is not None or medsl_parquet is not None):
            st_df = _attach_candidate_dem_votes(
                st_df,
                state_abbr=st,
                nyt_parquet=nyt_parquet,
                medsl_parquet=medsl_parquet,
            )
            if st_df["votes_dem_geographic"].notna().any():
                contest_configs.append(
                    ("presidential_dem_share_vap", "votes_dem_geographic", "votes_dem_reallocated")
                )

        dedup_st = _deduplicate_canonical_precincts(st_df)
        if dedup_st.empty:
            continue

        # State-level rollup row (county_fips_2022 = NULL, county_fips_2020 = NULL)
        all_rows.extend(
            _evaluate_region_diagnostics(
                dedup_st,
                st_df,
                year=year,
                state_abbr=st,
                geo_level="state",
                geo_id=st,
                county_fips_2022=None,
                county_fips_2020=None,
                race_groups=race_groups,
                contest_configs=contest_configs,
                mc_replicates=mc_replicates,
                seed=seed,
            )
        )

        # County-level rows
        for cfips in sorted(dedup_st["county_fips_2022"].dropna().astype(str).unique().tolist()):
            c_dedup = dedup_st[dedup_st["county_fips_2022"] == cfips]
            c_raw = st_df[st_df["county_fips_2022"] == cfips]
            f20_vals = c_dedup["county_fips_2020"].dropna().astype(str).unique().tolist()
            f20 = None if st == "CT" else (f20_vals[0] if len(f20_vals) == 1 else None)
            all_rows.extend(
                _evaluate_region_diagnostics(
                    c_dedup,
                    c_raw,
                    year=year,
                    state_abbr=st,
                    geo_level="county",
                    geo_id=cfips,
                    county_fips_2022=cfips,
                    county_fips_2020=f20,
                    race_groups=race_groups,
                    contest_configs=contest_configs,
                    mc_replicates=mc_replicates,
                    seed=seed,
                )
            )

        logger.info(
            f"Monotone EI {st}: evaluated {dedup_st['county_fips_2022'].nunique()} counties + "
            f"state rollup across {len(contest_configs)} contest(s)"
        )

    out_df = pd.DataFrame(all_rows)
    if output_path is not None:
        urls = list(
            source_urls
            or [
                "https://www2.census.gov/programs-surveys/decennial/2020/data/01-Redistricting_File--PL_94-171/",
                "https://int.nyt.com/newsgraphics/elections/map-data/2024/national/",
            ]
        )
        write_precinct_monotone_ei_diagnostics(
            out_df,
            Path(output_path),
            source_urls=urls,
            extra_meta={
                "builder": "w2_d3_monotone_ei",
                "mc_replicates": int(mc_replicates),
                "seed": int(seed),
                "states_evaluated": sorted(
                    out_df["State_Abbr"].dropna().astype(str).unique().tolist()
                )
                if not out_df.empty
                else [],
                "methods": [
                    "duncan_davis_manski_exact_sharp_bounds",
                    "elzayn_2026_monotone_ei_highs_lp",
                    "ashmead_2025_topdown_das_mc_propagation",
                ],
            },
            write_odcs=True,
        )
    return out_df


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run Monotone EI & Sharp Duncan-Davis diagnostics across verified spine states."
    )
    parser.add_argument("--spine-dir", type=Path, default=None)
    parser.add_argument("--corpora-root", type=Path, default=None)
    parser.add_argument("--output-path", type=Path, default=None)
    parser.add_argument("--mc-replicates", type=int, default=100)
    parser.add_argument("--seed", type=int, default=20260401)
    parser.add_argument("--no-dem-share", action="store_true", default=False)
    args = parser.parse_args(list(argv) if argv is not None else None)

    corp = args.corpora_root or (
        Path(os.environ["EAVS_CORPORA_ROOT"]) if "EAVS_CORPORA_ROOT" in os.environ else None
    )
    spine_dir = args.spine_dir or (
        Path(os.environ["EAVS_D3_SPINE_DIR"])
        if "EAVS_D3_SPINE_DIR" in os.environ
        else (corp / "w6_dreams/d3_precinct_spine" if corp is not None else None)
    )
    if spine_dir is None:
        raise ValueError("Pass --spine-dir or set EAVS_D3_SPINE_DIR / EAVS_CORPORA_ROOT.")

    out_path = args.output_path or (spine_dir / "precinct_monotone_ei_diagnostics.parquet")
    nyt_pq = (
        corp
        / "w5_expansion"
        / "5a_precinct_ca_fl"
        / "media_nyt_precinct_2024_cdn"
        / "nyt_2024_pres_precincts.parquet"
        if corp is not None
        else None
    )
    medsl_pq = (
        corp
        / "w5_expansion"
        / "5a_precinct_ca_fl"
        / "acad_medsl_2024_2026_official_gh"
        / "medsl_2024_official_precinct.parquet"
        if corp is not None
        else None
    )
    df = run_seine_monotone_ei_diagnostics(
        spine_dir / "precinct_canonical_crosswalk",
        spine_dir / "precinct_block_weights_2020",
        medsl_parquet=medsl_pq,
        nyt_parquet=nyt_pq,
        include_dem_share=not args.no_dem_share,
        mc_replicates=args.mc_replicates,
        seed=args.seed,
        output_path=out_path,
    )
    summary = {
        "rows": int(len(df)),
        "states": sorted(df["State_Abbr"].dropna().astype(str).unique().tolist())
        if not df.empty
        else [],
        "counties": int(df.loc[df["geo_level"] == "county", "county_fips_2022"].nunique())
        if not df.empty
        else 0,
        "mean_width_reduction_pp": round(float(df["width_reduction_pp"].mean()), 3)
        if not df.empty
        else 0.0,
        "median_das_bound_se_pp": round(float(df["das_bound_se_pp"].median()), 3)
        if not df.empty
        else 0.0,
        "output_file": out_path.name,
    }
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
