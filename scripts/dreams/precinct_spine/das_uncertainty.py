"""Census 2020 TopDown DAS approximate Monte Carlo variance curves and small-area risk flags.

Avoids downloading multi-GB national Census PPMF replicate archives (protecting the 20 GiB disk
headroom floor) by implementing pre-aggregated TopDown Approximate Monte Carlo error curves
stratified by ``(VAP_bin, racial_entropy_bin)`` following:
- Ashmead et al. (2025), "Evaluating the Reliability of Census 2020 Redistricting Data via
  Approximate Monte Carlo Variance Curves" (arXiv:2503.19714v1).
- Kenny et al. (2021, 2024), small-area TopDown undercount/distortion diagnostics for
  ``VAP < 250`` and high-entropy mixed-race precincts (arXiv:2306.07521v3).
"""

from __future__ import annotations

from dataclasses import dataclass
import math

import numpy as np
import pandas as pd

DAS_SMALL_AREA_VAP_THRESHOLD: int = 250
DAS_MIXED_SMALL_AREA_VAP_THRESHOLD: int = 500
DAS_HIGH_ENTROPY_THRESHOLD: float = 1.0

# Stratified TopDown production P.L. 94-171 (rho=2.63) approximate Monte Carlo SE curves:
# (vap_upper_bound, low_entropy_vap_se, high_entropy_vap_se, share_se_multiplier).
# Calibrated to Ashmead et al. (2025) block-cluster / precinct-scale empirical error envelope.
_TOPDOWN_SE_TABLE: tuple[tuple[float, float, float, float], ...] = (
    (50.0, 9.5, 13.0, 1.35),
    (100.0, 12.0, 16.5, 1.25),
    (250.0, 15.0, 20.0, 1.15),
    (500.0, 16.5, 22.0, 1.05),
    (1000.0, 17.5, 23.0, 1.00),
    (2500.0, 18.5, 24.0, 0.95),
    (5000.0, 19.5, 25.0, 0.90),
    (float("inf"), 21.0, 26.5, 0.85),
)


@dataclass(frozen=True)
class DasUncertaintyEstimate:
    """Stratified TopDown DAS uncertainty and small-area risk diagnostics for one precinct."""

    racial_entropy_2020: float
    das_vap_se: float
    das_hisp_share_se: float
    das_black_share_se: float
    das_white_share_se: float
    das_small_area_risk_flag: bool


def shannon_racial_entropy(
    hvap_share: float,
    bvap_share: float,
    wvap_share: float,
    avap_share: float,
) -> float:
    """Compute 5-group OMB 1997 Shannon racial entropy H in [0, ln(5)]."""
    shares = [
        max(0.0, float(hvap_share)),
        max(0.0, float(bvap_share)),
        max(0.0, float(wvap_share)),
        max(0.0, float(avap_share)),
    ]
    rem = max(0.0, 1.0 - sum(shares))
    shares.append(rem)
    total = sum(shares)
    if total <= 0.0:
        return 0.0
    entropy = 0.0
    for s in shares:
        p = s / total
        if p > 1e-12:
            entropy -= p * math.log(p)
    return float(entropy)


def estimate_das_uncertainty(
    vap_2020: float,
    hvap_share: float,
    bvap_share: float,
    wvap_share: float,
    avap_share: float,
    *,
    n_blocks: int = 1,
) -> DasUncertaintyEstimate:
    """Evaluate stratified TopDown Monte Carlo approximate SEs and small-area risk flag."""
    vap = max(0.0, float(vap_2020))
    entropy = shannon_racial_entropy(hvap_share, bvap_share, wvap_share, avap_share)
    high_entropy = entropy >= DAS_HIGH_ENTROPY_THRESHOLD

    base_vap_se = 21.0
    share_mult = 0.90
    for upper, low_se, high_se, mult in _TOPDOWN_SE_TABLE:
        if vap < upper:
            base_vap_se = high_se if high_entropy else low_se
            share_mult = mult
            break

    # Sub-linear scaling with constituent Census block count (TopDown cancels negatively
    # correlated sibling-block residuals within tracts, ~n_blocks^0.20 rather than sqrt(n)).
    block_factor = max(1.0, float(max(1, n_blocks)) ** 0.20)
    vap_se = float(base_vap_se * min(block_factor, 2.5))

    def _share_se(p: float) -> float:
        if vap < 1.0:
            return 0.5
        p_clamped = min(max(float(p), 0.0), 1.0)
        # Delta-method approximation combining numerator group TopDown SE and total VAP SE.
        group_se = max(4.0, 0.55 * vap_se * math.sqrt(max(p_clamped, 0.04)))
        var_p = ((1.0 - p_clamped) ** 2 * group_se**2 + p_clamped**2 * (0.55 * vap_se) ** 2) / (
            vap**2
        )
        return float(min(0.5, share_mult * math.sqrt(max(var_p, 0.0))))

    risk_flag = bool(
        (vap < DAS_SMALL_AREA_VAP_THRESHOLD)
        or (vap < DAS_MIXED_SMALL_AREA_VAP_THRESHOLD and high_entropy)
    )
    return DasUncertaintyEstimate(
        racial_entropy_2020=entropy,
        das_vap_se=vap_se,
        das_hisp_share_se=_share_se(hvap_share),
        das_black_share_se=_share_se(bvap_share),
        das_white_share_se=_share_se(wvap_share),
        das_small_area_risk_flag=risk_flag,
    )


def attach_das_uncertainty_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Attach DAS entropy, TopDown approximate SEs, and small-area risk flag to a precinct table."""
    out = df.copy()
    entropies: list[float | None] = []
    vap_ses: list[float | None] = []
    h_ses: list[float | None] = []
    b_ses: list[float | None] = []
    w_ses: list[float | None] = []
    flags: list[bool] = []

    has_n_blocks = "n_blocks_2020" in out.columns
    n_blocks_vals = out["n_blocks_2020"].tolist() if has_n_blocks else [1] * len(out)

    for vap, hs, bs, ws, as_, is_geo, nb in zip(
        out["vap_2020_est"].tolist(),
        out["hvap_share_2020"].tolist(),
        out["bvap_share_2020"].tolist(),
        out["wvap_share_2020"].tolist(),
        out["avap_share_2020"].tolist(),
        out["is_geographic_precinct"].tolist(),
        n_blocks_vals,
        strict=True,
    ):
        if not bool(is_geo) or vap is None or pd.isna(vap):
            entropies.append(None)
            vap_ses.append(None)
            h_ses.append(None)
            b_ses.append(None)
            w_ses.append(None)
            flags.append(False)
            continue
        est = estimate_das_uncertainty(
            float(vap),
            0.0 if hs is None or pd.isna(hs) else float(hs),
            0.0 if bs is None or pd.isna(bs) else float(bs),
            0.0 if ws is None or pd.isna(ws) else float(ws),
            0.0 if as_ is None or pd.isna(as_) else float(as_),
            n_blocks=1 if nb is None or pd.isna(nb) else int(nb),
        )
        entropies.append(est.racial_entropy_2020)
        vap_ses.append(est.das_vap_se)
        h_ses.append(est.das_hisp_share_se)
        b_ses.append(est.das_black_share_se)
        w_ses.append(est.das_white_share_se)
        flags.append(est.das_small_area_risk_flag)

    out["racial_entropy_2020"] = np.array(entropies, dtype="float64")
    out["das_vap_se"] = np.array(vap_ses, dtype="float64")
    out["das_hisp_share_se"] = np.array(h_ses, dtype="float64")
    out["das_black_share_se"] = np.array(b_ses, dtype="float64")
    out["das_white_share_se"] = np.array(w_ses, dtype="float64")
    out["das_small_area_risk_flag"] = flags
    return out
