"""Finite-Sample Manski-Pepper MIV / Monotone EI and Sharp Duncan-Davis Diagnostics.

Computes county-level and state-level ecological inference diagnostics across all verified
precinct-to-block spine states with strict statistical validity:
1. Exact sharp Duncan-Davis / Manski Frechet-Hoeffding bounds [dd_lower, dd_upper] computed
   strictly over deduplicated canonical geographic precincts (votes_geographic_only), paired
   with separate votes_mode_reallocated sensitivity bounds (mode_reallocation_dd_shift_pp) so
   non-geographic countywide absentee/early votes never silently bias precinct EI.
2. Finite-sample single-group Manski-Pepper (2000) / Elzayn et al. (2026) Monotone Instrumental
   Variable (MIV) bounds with Bonferroni/CLR simultaneous within-bin SE padding, ZERO
   complement-sign assumption, and ZERO Spearman direction snooping. Evaluates BOTH
   non-decreasing ([mei_nondec_lower, mei_nondec_upper]) and non-increasing
   ([mei_noninc_lower, mei_noninc_upper]) single-group MIV hypotheses and reports their
   direction-agnostic union in [mei_lower, mei_upper] nested inside [dd_lower, dd_upper].
3. Non-degenerate interior point estimate mei_point_est = (mei_lower + mei_upper) / 2.0
   emitted strictly when interval width <= 20 pp, non_geo_quarantined_vote_share <= 20%,
   unmatched_geo_vote_share <= 5%, and votes_clipped_exceeding_vap_share <= 5%; else NULL.
4. Fail-closed cross-contest ordering invariant enforcing presidential_dem_share_vap <=
   presidential_turnout_vap across bounds and point estimates, plus partial-state withholding
   of geo_level='state' rows whenever covered counties represent < 80% of statewide CVAP.
5. Seeded vectorized parametric Monte Carlo propagation of Census 2020 TopDown DAS variance
   curves (Ashmead et al. 2025) specifically onto [dd_lower, dd_upper] (das_bound_se_pp),
   paired with das_small_area_vap_share (Kenny et al. 2021; 2024),
   votes_clipped_exceeding_vap_share, and race_taxonomy_vintage='omb_1997'.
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
from scipy.stats import norm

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
POINT_IDENTIFICATION_MAX_NONGEO_SHARE: float = 0.20
POINT_IDENTIFICATION_MAX_UNMATCHED_SHARE: float = 0.05
POINT_IDENTIFICATION_MAX_CLIPPED_SHARE: float = 0.05
STATE_ROLLUP_MIN_CVAP_COVERAGE: float = 0.80


@dataclass(frozen=True)
class MonotoneEiResult:
    """Exact Duncan-Davis and finite-sample single-group Manski-Pepper MIV bound summary."""

    dd_lower: float
    dd_upper: float
    mei_lower: float
    mei_upper: float
    mei_nondec_lower: float | None
    mei_nondec_upper: float | None
    mei_noninc_lower: float | None
    mei_noninc_upper: float | None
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


def _build_ordered_strata_with_se(
    votes: np.ndarray,
    vap: np.ndarray,
    group_share: np.ndarray,
    *,
    max_bins: int = 10,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """Aggregate precincts sorted by group_share into ordered VAP-weighted strata with bin SEs."""
    valid = (vap > 0.0) & np.isfinite(group_share) & np.isfinite(votes)
    n = vap[valid].astype(np.float64)
    x = np.clip(group_share[valid].astype(np.float64), 0.0, 1.0)
    y = np.minimum(np.maximum(votes[valid].astype(np.float64), 0.0), n)
    p = len(n)
    if p == 0:
        empty = np.array([], dtype=np.float64)
        return empty, empty, empty, empty, empty

    order = np.argsort(x, kind="mergesort")
    n = n[order]
    x = x[order]
    y = y[order]

    if p <= 5:
        bin_ids = np.arange(p, dtype=np.int64)
    else:
        n_bins = min(max_bins, max(3, p // 6))
        cum_vap = np.cumsum(n)
        tot_vap = float(cum_vap[-1])
        edges = np.linspace(0.0, tot_vap, n_bins + 1)[1:-1]
        bin_ids = np.searchsorted(edges, cum_vap, side="left")

    b_n: list[float] = []
    b_ng: list[float] = []
    b_y: list[float] = []
    b_x: list[float] = []
    b_se: list[float] = []
    for b in np.unique(bin_ids):
        mask = bin_ids == b
        nb = float(n[mask].sum())
        ngb = float((n[mask] * x[mask]).sum())
        yb = float(y[mask].sum())
        if nb <= 0.0 or ngb <= 1e-9:
            continue
        t_i = y[mask] / n[mask]
        w_i = n[mask] / nb
        t_hat = yb / nb
        sum_w2 = float(np.sum(w_i**2))
        if int(mask.sum()) >= 2 and (1.0 - sum_w2) > 1e-9:
            s2 = float(np.sum(w_i * (t_i - t_hat) ** 2) / (1.0 - sum_w2))
            se_emp = float(np.sqrt(max(s2 * sum_w2, 0.0)))
        else:
            se_emp = 0.05
        se_binom = float(np.sqrt(max(t_hat * (1.0 - t_hat) / nb, 0.0)))
        b_n.append(nb)
        b_ng.append(ngb)
        b_y.append(yb)
        b_x.append(ngb / nb)
        b_se.append(max(se_emp, se_binom))

    return (
        np.asarray(b_n, dtype=np.float64),
        np.asarray(b_ng, dtype=np.float64),
        np.asarray(b_y, dtype=np.float64),
        np.asarray(b_x, dtype=np.float64),
        np.asarray(b_se, dtype=np.float64),
    )


def compute_interior_point_estimate(
    mei_lower: float,
    mei_upper: float,
    *,
    non_geo_quarantined_vote_share: float = 0.0,
    unmatched_geo_vote_share: float = 0.0,
    votes_clipped_exceeding_vap_share: float = 0.0,
    monotone_feasible: bool = True,
) -> float | None:
    """Return unique interior midpoint strictly when all precision & coverage gates pass."""
    if not monotone_feasible:
        return None
    width = float(mei_upper - mei_lower)
    if width > POINT_IDENTIFICATION_MAX_WIDTH + 1e-9:
        return None
    if non_geo_quarantined_vote_share > POINT_IDENTIFICATION_MAX_NONGEO_SHARE + 1e-9:
        return None
    if unmatched_geo_vote_share > POINT_IDENTIFICATION_MAX_UNMATCHED_SHARE + 1e-9:
        return None
    if votes_clipped_exceeding_vap_share > POINT_IDENTIFICATION_MAX_CLIPPED_SHARE + 1e-9:
        return None
    return float(0.5 * (mei_lower + mei_upper))


def solve_monotone_ei_bounds(
    votes: np.ndarray,
    vap: np.ndarray,
    group_share: np.ndarray,
    *,
    max_bins: int = 10,
    alpha: float = 0.05,
    bin_se_override: np.ndarray | None = None,
    non_geo_quarantined_vote_share: float = 0.0,
    unmatched_geo_vote_share: float = 0.0,
    votes_clipped_exceeding_vap_share: float = 0.0,
) -> MonotoneEiResult:
    """Compute exact Duncan-Davis and finite-sample single-group Manski-Pepper MIV bounds.

    Evaluates BOTH non-decreasing and non-increasing single-group MIV hypotheses using
    simultaneous Bonferroni/CLR within-bin SE padding (zero complement-sign assumption and
    zero Spearman direction snooping), returning both directional intervals and their
    direction-agnostic union clipped strictly inside [dd_lower, dd_upper].
    """
    dd_lo, dd_hi = compute_exact_duncan_davis_bounds(votes, vap, group_share)
    b_n, b_ng, b_y, b_x, b_se = _build_ordered_strata_with_se(
        votes, vap, group_share, max_bins=max_bins
    )

    k = len(b_n)
    if k < 2 or float(b_x.max() - b_x.min()) < 1e-6:
        return MonotoneEiResult(
            dd_lower=dd_lo,
            dd_upper=dd_hi,
            mei_lower=dd_lo,
            mei_upper=dd_hi,
            mei_nondec_lower=None,
            mei_nondec_upper=None,
            mei_noninc_lower=None,
            mei_noninc_upper=None,
            mei_point_est=None,
            width_reduction_pp=0.0,
            monotone_direction="insufficient_strata",
            monotone_assumption_caveat=(
                "Insufficient precinct variation (< 2 distinct group-share strata); "
                "reporting exact sharp Duncan-Davis bounds without monotone tightening."
            ),
        )

    se_use = (
        np.maximum(b_se, np.asarray(bin_se_override, dtype=np.float64))
        if bin_se_override is not None and len(bin_se_override) == k
        else b_se
    )
    w_b = b_ng / float(b_ng.sum())
    z_k = float(norm.ppf(1.0 - alpha / (2.0 * k)))
    t_hat = b_y / b_n
    t_lo = np.clip(t_hat - z_k * se_use, 0.0, 1.0)
    t_hi = np.clip(t_hat + z_k * se_use, 0.0, 1.0)

    # Conservative finite-sample padded single-group bin DD bounds
    l_pad = np.clip((t_lo - (1.0 - b_x)) / b_x, 0.0, 1.0)
    u_pad = np.clip(t_hi / b_x, 0.0, 1.0)

    # Single-group Manski-Pepper MIV non-decreasing: L_inc[b] = max_{j<=b} l_pad[j],
    # U_inc[b] = min_{j>=b} u_pad[j] (zero assumption on complement group ~g).
    l_inc = np.maximum.accumulate(l_pad)
    u_inc = np.minimum.accumulate(u_pad[::-1])[::-1]
    inc_ok = bool(np.all(l_inc <= u_inc + 1e-9))

    # Single-group Manski-Pepper MIV non-increasing: L_dec[b] = max_{j>=b} l_pad[j],
    # U_dec[b] = min_{j<=b} u_pad[j] (zero assumption on complement group ~g).
    l_dec = np.maximum.accumulate(l_pad[::-1])[::-1]
    u_dec = np.minimum.accumulate(u_pad)
    dec_ok = bool(np.all(l_dec <= u_dec + 1e-9))

    nondec_lo: float | None = None
    nondec_hi: float | None = None
    if inc_ok:
        raw_ilo = float(np.dot(w_b, l_inc))
        raw_ihi = float(np.dot(w_b, u_inc))
        if raw_ihi >= dd_lo - 1e-6 and raw_ilo <= dd_hi + 1e-6:
            nondec_lo = float(max(dd_lo, min(dd_hi, raw_ilo)))
            nondec_hi = float(min(dd_hi, max(nondec_lo, raw_ihi)))
        else:
            inc_ok = False

    noninc_lo: float | None = None
    noninc_hi: float | None = None
    if dec_ok:
        raw_dlo = float(np.dot(w_b, l_dec))
        raw_dhi = float(np.dot(w_b, u_dec))
        if raw_dhi >= dd_lo - 1e-6 and raw_dlo <= dd_hi + 1e-6:
            noninc_lo = float(max(dd_lo, min(dd_hi, raw_dlo)))
            noninc_hi = float(min(dd_hi, max(noninc_lo, raw_dhi)))
        else:
            dec_ok = False

    if inc_ok and dec_ok and nondec_lo is not None and noninc_lo is not None:
        assert nondec_hi is not None and noninc_hi is not None
        mei_lo = float(min(nondec_lo, noninc_lo))
        mei_hi = float(max(nondec_hi, noninc_hi))
        direction = "monotone_union_both_directions"
        caveat = (
            f"Direction-agnostic union of finite-sample single-group Manski-Pepper MIV bounds "
            f"(k_bins={k}, z_clr={z_k:.2f}); both non-decreasing [{nondec_lo:.3f}, "
            f"{nondec_hi:.3f}] and non-increasing [{noninc_lo:.3f}, {noninc_hi:.3f}] hypotheses "
            "are empirically feasible with zero complement-sign restriction."
        )
        feasible = True
    elif inc_ok and nondec_lo is not None and nondec_hi is not None:
        mei_lo, mei_hi = nondec_lo, nondec_hi
        direction = "non_decreasing"
        caveat = (
            f"Finite-sample single-group Manski-Pepper MIV (k_bins={k}, z_clr={z_k:.2f}): "
            "non-increasing direction empirically refuted; reporting feasible non-decreasing MIV "
            "bounds with zero complement-sign restriction."
        )
        feasible = True
    elif dec_ok and noninc_lo is not None and noninc_hi is not None:
        mei_lo, mei_hi = noninc_lo, noninc_hi
        direction = "non_increasing"
        caveat = (
            f"Finite-sample single-group Manski-Pepper MIV (k_bins={k}, z_clr={z_k:.2f}): "
            "non-decreasing direction empirically refuted; reporting feasible non-increasing MIV "
            "bounds with zero complement-sign restriction."
        )
        feasible = True
    else:
        mei_lo, mei_hi = dd_lo, dd_hi
        direction = "refuted_dd_fallback"
        caveat = (
            f"Observed ordered strata empirically refuted both monotone directions under "
            f"finite-sample MIV (k_bins={k}, z_clr={z_k:.2f}); fell back cleanly to exact "
            "assumption-free Duncan-Davis bounds."
        )
        feasible = False

    width_red = max(0.0, ((dd_hi - dd_lo) - (mei_hi - mei_lo)) * 100.0)
    pt_est = compute_interior_point_estimate(
        mei_lo,
        mei_hi,
        non_geo_quarantined_vote_share=non_geo_quarantined_vote_share,
        unmatched_geo_vote_share=unmatched_geo_vote_share,
        votes_clipped_exceeding_vap_share=votes_clipped_exceeding_vap_share,
        monotone_feasible=feasible,
    )
    return MonotoneEiResult(
        dd_lower=dd_lo,
        dd_upper=dd_hi,
        mei_lower=mei_lo,
        mei_upper=mei_hi,
        mei_nondec_lower=nondec_lo,
        mei_nondec_upper=nondec_hi,
        mei_noninc_lower=noninc_lo,
        mei_noninc_upper=noninc_hi,
        mei_point_est=pt_est,
        width_reduction_pp=round(width_red, 4),
        monotone_direction=direction,
        monotone_assumption_caveat=caveat,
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

    return geo.groupby("precinct_id_canonical", as_index=False).agg(agg_dict)


def _reallocate_county_dem_votes_unified(
    df: pd.DataFrame,
    matched_dem: pd.Series,
) -> tuple[pd.Series, pd.Series]:
    """Unified countywide non-geo Democratic vote reallocation for both NYT and MEDSL inputs.

    Allocates county non-geographic Democratic votes strictly proportionally to geographic
    precinct total votes (c_ng_dem * (g_tot / c_tot)), clamped <= votes_mode_reallocated.
    """
    geo_mask = df["is_geographic_precinct"].astype(bool)
    geo_tot = pd.to_numeric(df["votes_geographic_only"], errors="coerce").fillna(0.0)
    reall_tot = pd.to_numeric(df["votes_mode_reallocated"], errors="coerce").fillna(geo_tot)

    dem_geo = pd.Series(np.nan, index=df.index, dtype="float64")
    dem_reall = pd.Series(np.nan, index=df.index, dtype="float64")

    g_dem_raw = pd.to_numeric(matched_dem.loc[geo_mask], errors="coerce").fillna(0.0)
    # Physical accounting identity: Democratic votes cannot exceed total votes in any precinct
    g_dem_clamped = np.minimum(np.maximum(g_dem_raw, 0.0), np.maximum(geo_tot.loc[geo_mask], 0.0))
    dem_geo.loc[geo_mask] = g_dem_clamped

    non_geo_dem_by_cnty = (
        pd.DataFrame(
            {
                "county_fips_2022": df.loc[~geo_mask, "county_fips_2022"].astype(str),
                "v_dem": pd.to_numeric(matched_dem.loc[~geo_mask], errors="coerce").fillna(0.0),
            }
        )
        .groupby("county_fips_2022")["v_dem"]
        .sum()
        .to_dict()
        if (~geo_mask).any()
        else {}
    )
    geo_tot_by_cnty = (
        pd.DataFrame(
            {
                "county_fips_2022": df.loc[geo_mask, "county_fips_2022"].astype(str),
                "v_tot": geo_tot.loc[geo_mask],
            }
        )
        .groupby("county_fips_2022")["v_tot"]
        .sum()
        .to_dict()
    )

    reall_vals: list[float] = []
    for idx in df.index[geo_mask]:
        cf = str(df.at[idx, "county_fips_2022"])
        g_d = float(dem_geo.at[idx])
        g_t = float(geo_tot.at[idx])
        r_t = float(reall_tot.at[idx])
        c_tot = float(geo_tot_by_cnty.get(cf, 0.0))
        c_ng_d = float(non_geo_dem_by_cnty.get(cf, 0.0))
        if c_tot > 0.0 and c_ng_d > 0.0:
            val = g_d + c_ng_d * (g_t / c_tot)
        else:
            val = g_d
        reall_vals.append(min(max(val, 0.0), max(r_t, 0.0)))
    dem_reall.loc[geo_mask] = reall_vals
    return dem_geo, dem_reall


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
    geo_mask = out["is_geographic_precinct"].astype(bool)

    # Fast exact match via NYT GEOID (matches W2 states built from NYT official boundaries)
    if nyt_parquet is not None and Path(nyt_parquet).is_file():
        nyt_dem = con.execute(
            f"""
            SELECT TRIM(GEOID) AS precinct_raw,
                   SUM(COALESCE(votes_dem, 0)) AS v_dem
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
            if float(matched[geo_mask].notna().mean()) >= 0.90:
                dem_geo, dem_reall = _reallocate_county_dem_votes_unified(out, matched)
                out["votes_dem_geographic"] = dem_geo
                out["votes_dem_reallocated"] = dem_reall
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
            if float(matched2[geo_mask].notna().mean()) >= 0.90:
                dem_geo, dem_reall = _reallocate_county_dem_votes_unified(out, matched2)
                out["votes_dem_geographic"] = dem_geo
                out["votes_dem_reallocated"] = dem_reall
    return out


def _load_state_cvap_by_county(cvap_parquet: Path | None) -> dict[str, dict[str, float]]:
    """Load Census 2020-2024 county CVAP totals (lnnumber == 1) keyed by state -> county FIPS."""
    if cvap_parquet is None or not Path(cvap_parquet).is_file():
        return {}
    df = pd.read_parquet(
        cvap_parquet, columns=["State_Abbr", "county_fips_2022", "lnnumber", "cvap_est"]
    )
    tot = df[df["lnnumber"] == 1].copy()
    by_state: dict[str, dict[str, float]] = {}
    for st, cf, val in zip(
        tot["State_Abbr"].astype(str).tolist(),
        tot["county_fips_2022"].astype(str).str.zfill(5).tolist(),
        pd.to_numeric(tot["cvap_est"], errors="coerce").fillna(0.0).tolist(),
        strict=True,
    ):
        by_state.setdefault(st.upper(), {})[cf] = float(val)
    return by_state


def _compute_state_coverage_share(
    state_abbr: str,
    covered_counties: set[str],
    cvap_by_state: dict[str, dict[str, float]],
    dim_county_counts: dict[str, int] | None = None,
) -> float:
    """Return share of statewide CVAP (or county count fallback) covered by built counties."""
    st = state_abbr.upper()
    st_cvap = cvap_by_state.get(st)
    if st_cvap:
        tot = sum(st_cvap.values())
        if tot > 0.0:
            cov = sum(v for k, v in st_cvap.items() if k in covered_counties)
            return float(np.clip(cov / tot, 0.0, 1.0))
    if dim_county_counts and st in dim_county_counts and dim_county_counts[st] > 0:
        return float(np.clip(len(covered_counties) / dim_county_counts[st], 0.0, 1.0))
    return 1.0


def assert_cross_contest_ei_ordering(df: pd.DataFrame) -> None:
    """Fail-closed check asserting presidential_dem_share_vap <= presidential_turnout_vap."""
    if df.empty:
        return
    turn = df[df["contest_basis"] == "presidential_turnout_vap"]
    dem = df[df["contest_basis"] == "presidential_dem_share_vap"]
    if turn.empty or dem.empty:
        return
    join_cols = ["Year", "State_Abbr", "geo_level", "geo_id", "race_group"]
    val_cols = [
        "dd_lower",
        "dd_upper",
        "mei_lower",
        "mei_upper",
        "mei_point_est",
    ]
    cmp = dem[[*join_cols, *val_cols]].merge(
        turn[[*join_cols, *val_cols]],
        on=join_cols,
        suffixes=("_dem", "_turn"),
        how="inner",
    )
    if cmp.empty:
        return
    eps = 1e-6
    for c_dem, c_turn in (
        ("dd_lower_dem", "dd_lower_turn"),
        ("dd_upper_dem", "dd_upper_turn"),
        ("mei_lower_dem", "mei_lower_turn"),
        ("mei_upper_dem", "mei_upper_turn"),
        ("mei_lower_dem", "mei_upper_turn"),
    ):
        bad = cmp[
            pd.to_numeric(cmp[c_dem], errors="coerce")
            > pd.to_numeric(cmp[c_turn], errors="coerce") + eps
        ]
        if not bad.empty:
            sample = bad[join_cols + [c_dem, c_turn]].head(3).to_dict("records")
            raise AssertionError(
                f"Cross-contest ordering violation ({c_dem} > {c_turn}) in {len(bad)} row(s): "
                f"{sample}"
            )
    both_pt = cmp["mei_point_est_dem"].notna() & cmp["mei_point_est_turn"].notna()
    if both_pt.any():
        bad_pt = cmp.loc[both_pt][
            pd.to_numeric(cmp.loc[both_pt, "mei_point_est_dem"], errors="coerce")
            > pd.to_numeric(cmp.loc[both_pt, "mei_point_est_turn"], errors="coerce") + eps
        ]
        if not bad_pt.empty:
            sample = bad_pt[join_cols + ["mei_point_est_dem", "mei_point_est_turn"]].head(3)
            raise AssertionError(
                "Cross-contest violation (mei_point_est_dem > mei_point_est_turn) in "
                f"{len(bad_pt)} row(s): {sample.to_dict('records')}"
            )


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
    state_county_coverage_share: float,
    is_partial_state_scope: bool,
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

    # Pre-extract contest vectors so paired turnout/dem contests share conservative bin SEs,
    # guaranteeing dem <= turnout across every bin by mathematical monotonicity.
    active_contests: list[tuple[str, np.ndarray, np.ndarray]] = []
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
        active_contests.append((contest_basis, v_geo, v_reall))

    rows: list[dict[str, Any]] = []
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

        if se_col is not None and se_col in dedup_df.columns:
            x_se = pd.to_numeric(dedup_df[se_col], errors="coerce").to_numpy(dtype=np.float64)
        else:
            x_se = _derive_asian_share_se(vap, x, das_vap_se)

        # Compute elementwise maximum bin SE across paired contests on the identical strata
        shared_bin_se: np.ndarray | None = None
        if len(active_contests) > 1:
            bin_ses: list[np.ndarray] = []
            for _cb, v_g, _v_r in active_contests:
                _bn, _bng, _by, _bx, bse = _build_ordered_strata_with_se(v_g, vap, x)
                if len(bse) > 0:
                    bin_ses.append(bse)
            if bin_ses and all(len(s) == len(bin_ses[0]) for s in bin_ses):
                shared_bin_se = np.maximum.reduce(bin_ses)

        per_contest_rows: dict[str, dict[str, Any]] = {}
        for contest_basis, v_geo, v_reall in active_contests:
            v_pos = np.maximum(v_geo, 0.0)
            excess = np.maximum(0.0, v_pos - vap)
            clipped_share = float(excess.sum() / max(float(v_pos.sum()), 1.0))
            n_exceed = int((v_pos > vap + 1e-6).sum())

            mei = solve_monotone_ei_bounds(
                v_geo,
                vap,
                x,
                bin_se_override=shared_bin_se,
                non_geo_quarantined_vote_share=nongeo_share,
                unmatched_geo_vote_share=unm_share,
                votes_clipped_exceeding_vap_share=clipped_share,
            )
            dd_lo_r, dd_hi_r = compute_exact_duncan_davis_bounds(v_reall, vap, x)
            mode_shift_pp = max(abs(dd_lo_r - mei.dd_lower), abs(dd_hi_r - mei.dd_upper)) * 100.0

            mc_seed = _deterministic_seed(seed, year, state_abbr, geo_id, contest_basis, rg)
            das_se_pp = propagate_das_uncertainty_on_dd_bounds(
                v_geo, vap, x, das_vap_se, x_se, n_replicates=mc_replicates, seed=mc_seed
            )

            per_contest_rows[contest_basis] = {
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
                "state_county_coverage_share": round(float(state_county_coverage_share), 6),
                "is_partial_state_scope": bool(is_partial_state_scope),
                "total_vap_2020": round(tot_vap, 2),
                "group_vap_2020": round(grp_vap, 2),
                "group_vap_share": round(grp_vap / tot_vap, 6),
                "votes_geographic_only_total": round(float(v_geo.sum()), 2),
                "votes_mode_reallocated_total": round(float(v_reall.sum()), 2),
                "votes_clipped_exceeding_vap_share": round(clipped_share, 6),
                "n_precincts_votes_exceeding_vap": n_exceed,
                "dd_lower": round(mei.dd_lower, 6),
                "dd_upper": round(mei.dd_upper, 6),
                "dd_lower_reallocated": round(dd_lo_r, 6),
                "dd_upper_reallocated": round(dd_hi_r, 6),
                "mode_reallocation_dd_shift_pp": round(mode_shift_pp, 4),
                "mei_lower": round(mei.mei_lower, 6),
                "mei_upper": round(mei.mei_upper, 6),
                "mei_nondec_lower": (
                    round(mei.mei_nondec_lower, 6) if mei.mei_nondec_lower is not None else None
                ),
                "mei_nondec_upper": (
                    round(mei.mei_nondec_upper, 6) if mei.mei_nondec_upper is not None else None
                ),
                "mei_noninc_lower": (
                    round(mei.mei_noninc_lower, 6) if mei.mei_noninc_lower is not None else None
                ),
                "mei_noninc_upper": (
                    round(mei.mei_noninc_upper, 6) if mei.mei_noninc_upper is not None else None
                ),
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

        # Apply physical subset coupling (0 <= dem/VAP <= turnout/VAP <= 1) whenever asymmetric
        # single-direction refutation occurs between the two contests on identical strata.
        if (
            "presidential_dem_share_vap" in per_contest_rows
            and "presidential_turnout_vap" in per_contest_rows
        ):
            r_dem = per_contest_rows["presidential_dem_share_vap"]
            r_trn = per_contest_rows["presidential_turnout_vap"]
            new_dem_hi = min(float(r_dem["mei_upper"]), float(r_trn["mei_upper"]))
            new_dem_lo = min(float(r_dem["mei_lower"]), float(r_trn["mei_lower"]), new_dem_hi)
            if (
                abs(new_dem_hi - float(r_dem["mei_upper"])) > 1e-9
                or abs(new_dem_lo - float(r_dem["mei_lower"])) > 1e-9
            ):
                r_dem["mei_lower"] = round(max(float(r_dem["dd_lower"]), new_dem_lo), 6)
                r_dem["mei_upper"] = round(
                    min(float(r_dem["dd_upper"]), max(float(r_dem["mei_lower"]), new_dem_hi)), 6
                )
                r_dem["width_reduction_pp"] = round(
                    max(
                        0.0,
                        (
                            (float(r_dem["dd_upper"]) - float(r_dem["dd_lower"]))
                            - (float(r_dem["mei_upper"]) - float(r_dem["mei_lower"]))
                        )
                        * 100.0,
                    ),
                    4,
                )
                pt_re = compute_interior_point_estimate(
                    float(r_dem["mei_lower"]),
                    float(r_dem["mei_upper"]),
                    non_geo_quarantined_vote_share=float(r_dem["non_geo_quarantined_vote_share"]),
                    unmatched_geo_vote_share=float(r_dem["unmatched_geo_vote_share"]),
                    votes_clipped_exceeding_vap_share=float(
                        r_dem["votes_clipped_exceeding_vap_share"]
                    ),
                    monotone_feasible=r_dem["monotone_direction"] != "refuted_dd_fallback",
                )
                r_dem["mei_point_est"] = round(pt_re, 6) if pt_re is not None else None

        rows.extend(per_contest_rows.values())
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
    cvap_parquet: Path | None = None,
    dim_county_2022_parquet: Path | None = None,
    include_dem_share: bool = True,
    mc_replicates: int = 100,
    seed: int = 20260401,
    output_path: Path | None = None,
    source_urls: Sequence[str] | None = None,
) -> pd.DataFrame:
    """Compute sharp Duncan-Davis + finite-sample Manski-Pepper MIV bounds + DAS SEs.

    Works standalone from verified ``precinct_canonical_crosswalk`` Parquets, withholds
    ``geo_level='state'`` rows whenever covered counties represent < 80% of statewide CVAP,
    and enforces fail-closed cross-contest ordering (``dem <= turnout``).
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
    xw_all = load_precinct_canonical_crosswalk(xw_root, verify_receipt=True, verify_odcs=True)

    if states is not None:
        st_set = {str(s).strip().upper() for s in states}
        xw_all = xw_all[xw_all["State_Abbr"].isin(st_set)].copy()

    cvap_by_state = _load_state_cvap_by_county(cvap_parquet)
    dim_county_counts: dict[str, int] | None = None
    if dim_county_2022_parquet is not None and Path(dim_county_2022_parquet).is_file():
        d22 = pd.read_parquet(dim_county_2022_parquet, columns=["State_Abbr", "county_fips_2022"])
        dim_county_counts = {
            str(k).upper(): int(v)
            for k, v in d22.groupby("State_Abbr")["county_fips_2022"].nunique().to_dict().items()
        }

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

        covered_counties = set(dedup_st["county_fips_2022"].dropna().astype(str).unique().tolist())
        state_cov_share = _compute_state_coverage_share(
            st, covered_counties, cvap_by_state, dim_county_counts
        )
        is_partial = bool(state_cov_share < 0.999)

        # MAJOR-1: Withhold geo_level='state' rows whenever covered counties < 80% of state CVAP
        if state_cov_share >= STATE_ROLLUP_MIN_CVAP_COVERAGE:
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
                    state_county_coverage_share=state_cov_share,
                    is_partial_state_scope=is_partial,
                    race_groups=race_groups,
                    contest_configs=contest_configs,
                    mc_replicates=mc_replicates,
                    seed=seed,
                )
            )
        else:
            logger.info(
                f"Monotone EI {st}: withholding geo_level='state' row because covered counties "
                f"represent {state_cov_share * 100.0:.2f}% < "
                f"{STATE_ROLLUP_MIN_CVAP_COVERAGE * 100.0:.0f}% statewide CVAP."
            )

        # County-level rows
        for cfips in sorted(covered_counties):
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
                    state_county_coverage_share=1.0,
                    is_partial_state_scope=is_partial,
                    race_groups=race_groups,
                    contest_configs=contest_configs,
                    mc_replicates=mc_replicates,
                    seed=seed,
                )
            )

        rollup_flag = "yes" if state_cov_share >= STATE_ROLLUP_MIN_CVAP_COVERAGE else "withheld"
        logger.info(
            f"Monotone EI {st}: evaluated {len(covered_counties)} counties "
            f"(state_cov={state_cov_share * 100.0:.1f}%, state_rollup={rollup_flag}) "
            f"across {len(contest_configs)} contest(s)"
        )

    out_df = pd.DataFrame(all_rows)
    assert_cross_contest_ei_ordering(out_df)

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
                    "manski_pepper_2000_elzayn_2026_single_group_finite_sample_miv",
                    "ashmead_2025_topdown_das_mc_propagation_on_dd",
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
    parser.add_argument("--data-dir", type=Path, default=None)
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

    data_dir = args.data_dir or (
        Path(os.environ["EAVS_DATA_DIR"]) if "EAVS_DATA_DIR" in os.environ else None
    )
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
    cvap_pq = (
        corp
        / "w2_equity_public"
        / "external"
        / "companions_local"
        / "equity_public"
        / "tribal_aiannh"
        / "cvap_2020_2024_county.parquet"
        if corp is not None
        else None
    )
    dim22_pq = (
        data_dir / "enriched" / "companions" / "dimensions" / "dim_county_2022.parquet"
        if data_dir is not None
        else None
    )
    df = run_seine_monotone_ei_diagnostics(
        spine_dir / "precinct_canonical_crosswalk",
        spine_dir / "precinct_block_weights_2020",
        medsl_parquet=medsl_pq,
        nyt_parquet=nyt_pq,
        cvap_parquet=cvap_pq,
        dim_county_2022_parquet=dim22_pq,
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
        "state_rollup_states": sorted(
            df.loc[df["geo_level"] == "state", "State_Abbr"].dropna().astype(str).unique().tolist()
        )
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
