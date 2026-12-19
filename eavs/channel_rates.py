"""Registration-channel rejection rates (Issue #10) and decomposed mail rejection reasons.

Builds two validated, sorted Tableau-ready long tables from EAVS timeseries data:
- tableau_channel_rates: pairwise-matched registration rejection rates (`regrej_* / regtot_*`)
  across all 11 named EAC channels with true EAC active-year `-66` guards, sentinel-aware
  verified-zero denominator exemption (excluding `-88`/`-99`), dual-coverage gating, small-N/anomaly
  flags, and jurisdiction Wilson 95% score bounds.
- tableau_mail_reasons: pairwise-matched decomposed mail rejection shares (`mail_rej_* / mail_ret`
  and paired `Reason_Share_Numerator / Total_Mail_Rejected_Matched`) across all 18 EAC reason items
  grouped into 8 analytical families with true EAC active-year `-66` guards and aligned prior-cycle
  VBM share (`mail_ret / (turnout_tot + mail_rej_tot.fillna(0))`, matched on the adjacent biennial
  cycle `Year - 2`, e.g. presidential 2024 vs. midterm 2022, NOT same-election-type `Year - 4`).
"""

from __future__ import annotations

from collections.abc import Sequence

from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa

from eavs.aggregate import MIN_COVERAGE_SHARE, combine_rate_sentinels, compute_matched_coverage
from eavs.io import col_nonneg, safe_rate, to_arrow_string
from eavs.sentinels import (
    combine_multi_slot_sentinels,
    filter_sentinel_ledger_by_years,
    sentinel_series_for_column,
)

DEFAULT_YEARS: tuple[int, ...] = (2020, 2022, 2024)
ID_COLS: tuple[str, ...] = (
    "FIPSCode",
    "county_fips",
    "Jurisdiction_Name",
    "State_Full",
    "State_Abbr",
    "Year",
)
_WILSON_Z = 1.959963984540054
SMALL_DENOM_THRESHOLD = 25.0
HIGH_VARIANCE_THRESHOLD = 100.0

# (Channel_Label, stem_suffix, min_active_year) — true EAC active start years for regrej/regtot.
# Excludes `Other` (`oth1..3`) because free-text regtot/regrej slots do not align 1:1.
REGISTRATION_CHANNEL_SPECS: tuple[tuple[str, str, int], ...] = (
    ("Mail", "mail", 2008),
    ("In Person", "inpers", 2008),
    ("Online", "online", 2010),
    ("Automatic Registration", "automatic", 2024),
    ("DMV", "dmv", 2008),
    ("NVRA", "nvra", 2008),
    ("Disabilities", "stagncy", 2008),
    ("Armed Forces", "recruit", 2008),
    ("Non-NVRA", "nonnvra", 2008),
    ("Registered Drives", "drives", 2008),
    ("Polling Places", "polls", 2024),
)

_INELIGIBLE_INACTIVE_YEARS: tuple[int, ...] = (2008, 2010, 2012, 2014, 2016, 2018, 2020)

# (Reason_Label, source_col_or_tuple, Reason_Group, min_year, max_year, inactive_years)
MAIL_REASON_SPECS: tuple[
    tuple[str, str | tuple[str, ...], str, int, int | None, tuple[int, ...]], ...
] = (
    ("Late / Missed Deadline", "mail_rej_late", "timing", 2006, None, ()),
    ("Missing/Illegible Postmark", "mail_rej_postmark", "timing", 2022, None, ()),
    ("Non-Matching Signature", "mail_rej_nomatchsign", "signature_discretionary", 2006, None, ()),
    ("No Voter Signature", "mail_rej_novotersign", "signature_missing", 2006, None, ()),
    ("No Witness Signature", "mail_rej_nowitnsign", "signature_missing", 2006, None, ()),
    ("No Secrecy Envelope", "mail_rej_nosecrenvel", "envelope_mechanical", 2022, None, ()),
    ("Unofficial Envelope", "mail_rej_unofenvel", "envelope_mechanical", 2006, None, ()),
    ("Ballot Missing from Envelope", "mail_rej_missballot", "envelope_mechanical", 2006, None, ()),
    ("Multiple Ballots in Envelope", "mail_rej_multballot", "envelope_mechanical", 2006, None, ()),
    ("Envelope Not Sealed", "mail_rej_unsealenvel", "envelope_mechanical", 2006, None, ()),
    ("No Address on Envelope", "mail_rej_noaddress", "envelope_mechanical", 2006, None, ()),
    (
        "Voter Ineligible",
        "mail_rej_ineligible",
        "eligibility",
        2006,
        None,
        _INELIGIBLE_INACTIVE_YEARS,
    ),
    ("Voter Deceased", "mail_rej_death", "eligibility", 2006, None, ()),
    ("Already Voted", "mail_rej_othcounted", "eligibility", 2006, None, ()),
    ("Missing Documentation", "mail_rej_noreqdoc", "documentation", 2006, None, ()),
    ("No Ballot Application", "mail_rej_noapp", "documentation", 2006, None, ()),
    ("No Election Official Signature", "mail_rej_noeosign", "official_error", 2006, 2020, ()),
    (
        "Other",
        ("mail_rej_oth1", "mail_rej_oth2", "mail_rej_oth3", "mail_rej_oth4"),
        "other",
        2006,
        None,
        (),
    ),
)
_VBM_COLS: tuple[str, ...] = (
    "VBM_Share",
    "Prior_Cycle_VBM_Share",
    "VBM_Expansion_Delta",
    "State_VBM_Share",
    "State_Prior_Cycle_VBM_Share",
)


def wilson_ci_95(
    numer: pd.Series, denom: pd.Series, valid: pd.Series
) -> tuple[pd.Series, pd.Series]:
    """Exact 95% Wilson score bounds strictly on valid binomial rows (`0 <= k <= n, n > 0`)."""
    n_rows = len(denom)
    low = np.full(n_rows, np.nan, dtype="float64")
    high = np.full(n_rows, np.nan, dtype="float64")
    num_arr = pd.to_numeric(numer, errors="coerce").to_numpy(dtype="float64", na_value=np.nan)
    den_arr = pd.to_numeric(denom, errors="coerce").to_numpy(dtype="float64", na_value=np.nan)
    mask = (
        valid.fillna(False).to_numpy(dtype="bool")
        & np.isfinite(num_arr)
        & np.isfinite(den_arr)
        & (den_arr > 0.0)
        & (num_arr >= 0.0)
        & (num_arr <= den_arr)
    )
    if mask.any():
        k, n = num_arr[mask], den_arr[mask]
        p = k / n
        z2 = _WILSON_Z * _WILSON_Z
        denom_w = 1.0 + z2 / n
        center = (p + z2 / (2.0 * n)) / denom_w
        radicand = np.maximum(p * (1.0 - p) / n + z2 / (4.0 * n * n), 0.0)
        half = (_WILSON_Z * np.sqrt(radicand)) / denom_w
        low[mask] = np.where(k == 0.0, 0.0, np.clip(center - half, 0.0, 1.0))
        high[mask] = np.where(k == n, 1.0, np.clip(center + half, 0.0, 1.0))
    return pd.Series(low, index=denom.index, dtype="Float64"), pd.Series(
        high, index=denom.index, dtype="Float64"
    )


def extract_value(df: pd.DataFrame, source: str | tuple[str, ...]) -> pd.Series:
    """Extract a single non-negative column or sum a tuple of columns with `min_count=1`."""
    if isinstance(source, str):
        return col_nonneg(df, source)
    parts = pd.DataFrame({c: col_nonneg(df, c) for c in source}, index=df.index)
    return parts.sum(axis=1, min_count=1).astype("Float64")


def build_id_frame(sub: pd.DataFrame) -> pd.DataFrame:
    """Build Arrow-typed Tableau ID columns (`FIPSCode`, `county_fips`, ..., `Year`)."""
    ids = pd.DataFrame(index=sub.index)
    for col in ID_COLS:
        if col in sub.columns:
            ids[col] = sub[col]
        elif col == "county_fips":
            ids[col] = pd.Series(pd.NA, index=sub.index, dtype=pd.ArrowDtype(pa.string()))
        else:
            raise KeyError(f"Missing required ID column: {col}")
    for col in ("FIPSCode", "county_fips", "Jurisdiction_Name", "State_Full", "State_Abbr"):
        ids[col] = to_arrow_string(ids[col])
    ids["Year"] = pd.to_numeric(ids["Year"], errors="raise").astype(pd.ArrowDtype(pa.int64()))
    return ids


def _lookup_float(
    left: pd.DataFrame, right: pd.DataFrame, on: list[str], col: str, index: pd.Index
) -> pd.Series:
    merged = left.merge(right, on=on, how="left", sort=False, validate="many_to_one")
    return pd.Series(
        merged[col].to_numpy(dtype="float64", na_value=np.nan), index=index, dtype="Float64"
    )


def _is_not_covered(
    year_num: pd.Series,
    min_y: int,
    max_y: int | None = None,
    inactive_years: tuple[int, ...] = (),
) -> pd.Series:
    nc = year_num < min_y
    if max_y is not None:
        nc = nc | (year_num > max_y)
    if inactive_years:
        nc = nc | year_num.isin(inactive_years)
    return nc


def compute_pairwise_rate_columns(
    sub: pd.DataFrame,
    denom_raw: pd.Series,
    numer_raw: pd.Series,
    *,
    min_coverage_share: float = MIN_COVERAGE_SHARE,
    coverage_weight: pd.Series | None = None,
    not_covered: pd.Series | None = None,
    zero_denom_kind: str | None = None,
    verified_zero_denom: pd.Series | None = None,
    numer_sentinel: pd.Series | None = None,
    denom_sentinel: pd.Series | None = None,
    binomial: bool = True,
    exclude_numer_gt_denom: bool = False,
    zero_reconciled: pd.Series | None = None,
    include_not_covered_flag: bool = True,
    include_zero_reconciled: bool = False,
    include_verified_zero: bool = False,
) -> dict[str, pd.Series]:
    """Assemble pairwise-matched Numerator/Denominator, dual coverage, flags, and Wilson 95% CIs."""
    nc = (
        not_covered.fillna(False).astype("bool")
        if not_covered is not None
        else pd.Series(False, index=sub.index, dtype="bool")
    )
    denom = denom_raw.mask(nc, pd.NA)
    numer = numer_raw.mask(nc, pd.NA)
    cov_w = denom if coverage_weight is None else coverage_weight.mask(nc, pd.NA)
    combined_sent = combine_rate_sentinels(numer_sentinel, denom_sentinel)
    eff_numer_sent = combined_sent.mask(nc, np.nan) if combined_sent is not None else None
    den_f = pd.to_numeric(denom, errors="coerce").astype("float64")
    num_f = pd.to_numeric(numer, errors="coerce").astype("float64")
    vzd = (
        verified_zero_denom.fillna(False).astype("bool") & ~nc
        if verified_zero_denom is not None
        else None
    )

    mc = compute_matched_coverage(
        sub,
        numer,
        denom,
        coverage_weight=cov_w,
        zero_denom_kind=zero_denom_kind,
        verified_zero_denom=vzd,
        numer_sentinel=eff_numer_sent,
        min_coverage_share=min_coverage_share,
        exclude_numer_gt_denom=exclude_numer_gt_denom,
    )
    both = (mc.both_ok & ~nc).astype("bool")
    ci_valid = (
        both & (den_f > 0.0) & (num_f >= 0.0) & (num_f <= den_f)
        if binomial
        else pd.Series(False, index=sub.index, dtype="bool")
    )
    ci_low, ci_high = wilson_ci_95(num_f, den_f, ci_valid)

    cols: dict[str, pd.Series] = {
        "Denominator": denom.where(both).astype("Float64"),
        "Numerator": numer.where(both).astype("Float64"),
        "State_Coverage_Share": mc.row_coverage_share.mask(nc, np.nan).astype("Float64"),
        "Meets_Coverage_Threshold": (mc.row_meets_coverage_threshold & ~nc).astype("boolean"),
    }
    if include_not_covered_flag:
        cols["Item_Not_Covered_Flag"] = nc.astype("boolean")
    cols["Small_Denominator_Flag"] = (both & (den_f < SMALL_DENOM_THRESHOLD)).astype("boolean")
    cols["High_Variance_Flag"] = (
        both & (den_f >= SMALL_DENOM_THRESHOLD) & (den_f < HIGH_VARIANCE_THRESHOLD)
    ).astype("boolean")
    cols["Rate_Anomaly_Flag"] = ((mc.zero_denom_anomaly | mc.numer_gt_denom_anomaly) & ~nc).astype(
        "boolean"
    )
    if include_verified_zero:
        cols["Verified_Zero_Denom"] = (mc.verified_zero & ~nc).astype("boolean")
    if include_zero_reconciled:
        is_zero_rec = (
            both & zero_reconciled.reindex(sub.index).fillna(False).astype("bool")
            if zero_reconciled is not None
            else pd.Series(False, index=sub.index, dtype="bool")
        )
        cols["Is_Zero_Reconciled"] = is_zero_rec.astype("boolean")
    cols["Rate_CI_Low"] = ci_low
    cols["Rate_CI_High"] = ci_high
    return cols


def compute_prior_cycle_vbm_share(
    ts: pd.DataFrame, *, min_coverage_share: float = MIN_COVERAGE_SHARE
) -> pd.DataFrame:
    """Compute aligned jurisdiction/state VBM share (`C1b / (F1a + C9a)`) and `Year - 2` prior.

    Note
    ----
    ``Prior_Cycle_VBM_Share`` (and ``State_Prior_Cycle_VBM_Share`` / ``VBM_Expansion_Delta``)
    compares each election against the **adjacent biennial federal cycle (``Year - 2``)** —
    e.g., presidential 2024 vs. midterm 2022, or midterm 2022 vs. presidential 2020 — NOT
    same-election-type (``Year - 4``). Interpret cross-cycle deltas with presidential vs. midterm
    composition shifts in mind.
    """
    mail_ret_s = col_nonneg(ts, "mail_ret")
    turnout_s = col_nonneg(ts, "turnout_tot")
    mail_rej_s = col_nonneg(ts, "mail_rej_tot")
    mail_ret = mail_ret_s.to_numpy(dtype="float64", na_value=np.nan)
    turnout = turnout_s.to_numpy(dtype="float64", na_value=np.nan)
    mail_rej = mail_rej_s.to_numpy(dtype="float64", na_value=np.nan)
    # Align C1b (returned incl. rejected) with F1a (counted) + C9a (rejected mail) so all-mail
    # states (OR/WA/CO/CA/HI) stay in [0, 1] while 10x upstream data-entry anomalies mask to NA.
    vbm_denom = turnout + np.where(np.isfinite(mail_rej), mail_rej, 0.0)
    valid_j = (
        np.isfinite(mail_ret) & np.isfinite(vbm_denom) & (vbm_denom > 0.0) & (mail_ret <= vbm_denom)
    )
    vbm_denom_s = pd.Series(vbm_denom, index=ts.index, dtype="Float64")
    vbm_share = safe_rate(mail_ret_s.where(valid_j), vbm_denom_s.where(valid_j))

    year_int = pd.to_numeric(ts["Year"], errors="coerce").astype("Int64")
    if "canonical_geo_id" in ts.columns:
        key_cols = ["canonical_geo_id"]
        left_keys = pd.DataFrame(
            {
                "canonical_geo_id": ts["canonical_geo_id"].astype("string").str.strip(),
                "_y": year_int,
            },
            index=ts.index,
        )
        valid_key = left_keys["canonical_geo_id"].notna() & left_keys["canonical_geo_id"].ne("")
    else:
        key_cols = ["State_Abbr", "FIPSCode", "Jurisdiction_Name"]
        left_keys = pd.DataFrame(
            {**{c: ts[c].astype("string").str.strip() for c in key_cols}, "_y": year_int},
            index=ts.index,
        )
        valid_key = left_keys["State_Abbr"].notna() & left_keys["Jurisdiction_Name"].notna()

    keep = valid_key & vbm_share.notna() & year_int.notna()
    right_raw = left_keys.loc[keep].assign(
        _m=mail_ret_s.loc[keep].to_numpy(dtype="float64", na_value=np.nan),
        _d=vbm_denom_s.loc[keep].to_numpy(dtype="float64", na_value=np.nan),
    )
    right_j = (
        right_raw.groupby([*key_cols, "_y"], as_index=False, dropna=False)[["_m", "_d"]]
        .sum(min_count=1)
        .assign(
            _prior=lambda d: safe_rate(d["_m"], d["_d"]).to_numpy(dtype="float64", na_value=np.nan),
            _y=lambda d: d["_y"] + 2,
        )
        .drop(columns=["_m", "_d"])
    )
    n_dups = len(right_raw) - len(right_j)
    if n_dups > 0:
        logger.warning(
            f"Aggregated {n_dups} duplicate prior-cycle VBM key(s) on {key_cols} "
            f"by summing numerators and denominators."
        )
    prior_j = _lookup_float(left_keys, right_j, [*key_cols, "_y"], "_prior", ts.index)

    # Identical validity guard + turnout-weighted coverage gate for state-year VBM share in [0, 1].
    st_keys = pd.DataFrame(
        {"_st": ts["State_Abbr"].astype("string").str.strip(), "_y": year_int}, index=ts.index
    )
    st_agg = (
        st_keys.assign(
            _m=np.where(valid_j, mail_ret, np.nan),
            _d=np.where(valid_j, vbm_denom, np.nan),
            _t_tot=np.where(np.isfinite(turnout), turnout, np.nan),
            _t_cov=np.where(valid_j, turnout, np.nan),
        )
        .groupby(["_st", "_y"], as_index=False)[["_m", "_d", "_t_tot", "_t_cov"]]
        .sum(min_count=1)
    )
    st_cov = safe_rate(st_agg["_t_cov"].fillna(0.0), st_agg["_t_tot"])
    st_cov_ok = (st_cov >= min_coverage_share).fillna(False)
    st_rate = safe_rate(st_agg["_m"], st_agg["_d"]).where(st_cov_ok, pd.NA)
    st_cur = st_agg[["_st", "_y"]].assign(
        _st_vbm=st_rate.to_numpy(dtype="float64", na_value=np.nan)
    )
    st_prior = st_cur.dropna(subset=["_st_vbm", "_y"]).assign(_y=lambda d: d["_y"] + 2)

    id_cols = [
        c
        for c in ("canonical_geo_id", "FIPSCode", "Jurisdiction_Name", "State_Abbr", "Year")
        if c in ts.columns
    ]
    return ts[id_cols].assign(
        VBM_Share=vbm_share,
        Prior_Cycle_VBM_Share=prior_j,
        VBM_Expansion_Delta=(vbm_share - prior_j).astype("Float64"),
        State_VBM_Share=_lookup_float(st_keys, st_cur, ["_st", "_y"], "_st_vbm", ts.index),
        State_Prior_Cycle_VBM_Share=_lookup_float(
            st_keys, st_prior, ["_st", "_y"], "_st_vbm", ts.index
        ),
    )


def build_channel_rates_table(
    ts: pd.DataFrame,
    *,
    sentinels: pd.DataFrame | None = None,
    years: Sequence[int] = DEFAULT_YEARS,
    min_coverage_share: float = MIN_COVERAGE_SHARE,
) -> pd.DataFrame:
    """Build pairwise-matched registration-channel rejection rates across all 11 EAC channels."""
    year_mask = ts["Year"].isin(list(years)).to_numpy(dtype="bool")
    sub = ts.iloc[year_mask].copy().reset_index(drop=True)
    if sub.empty:
        raise ValueError(f"No timeseries rows found for years={list(years)}")
    sent_sub = filter_sentinel_ledger_by_years(sentinels, years)

    ids = build_id_frame(sub)
    year_num = pd.to_numeric(sub["Year"], errors="raise")
    frames: list[pd.DataFrame] = []
    for label, stem, min_y in REGISTRATION_CHANNEL_SPECS:
        denom_raw = col_nonneg(sub, f"regtot_{stem}")
        numer_raw = col_nonneg(sub, f"regrej_{stem}")
        den_f = pd.to_numeric(denom_raw, errors="coerce").astype("float64")
        num_f = pd.to_numeric(numer_raw, errors="coerce").astype("float64")
        regrej_col = f"regrej_{stem}"
        regrej_sent = sentinel_series_for_column(sub, regrej_col, sub.get(regrej_col), sent_sub)
        vzd = (den_f == 0.0) & ~(num_f > 0.0)
        frames.append(
            ids.assign(
                Channel=label,
                Channel_Stem=stem,
                **compute_pairwise_rate_columns(
                    sub,
                    denom_raw,
                    numer_raw,
                    not_covered=_is_not_covered(year_num, min_y),
                    min_coverage_share=min_coverage_share,
                    verified_zero_denom=vzd,
                    numer_sentinel=regrej_sent,
                    exclude_numer_gt_denom=True,
                    include_verified_zero=True,
                ),
            )
        )
    out = pd.concat(frames, ignore_index=True)
    for col in ("Channel", "Channel_Stem"):
        out[col] = out[col].astype(pd.ArrowDtype(pa.string()))
    return out.sort_values(
        ["Channel", "Year", "State_Abbr", "FIPSCode", "Jurisdiction_Name"],
        na_position="last",
        ignore_index=True,
    )


def build_mail_reasons_table(
    ts: pd.DataFrame,
    *,
    sentinels: pd.DataFrame | None = None,
    years: Sequence[int] = DEFAULT_YEARS,
    min_coverage_share: float = MIN_COVERAGE_SHARE,
) -> pd.DataFrame:
    """Build decomposed mail rejection reason shares (18 reasons) with prior-cycle VBM share.

    ``Prior_Cycle_VBM_Share`` uses the adjacent biennial cycle (``Year - 2``, e.g., 2024 vs.
    2022), not same-election-type (``Year - 4``).
    """
    year_mask = ts["Year"].isin(list(years)).to_numpy(dtype="bool")
    if not year_mask.any():
        raise ValueError(f"No timeseries rows found for years={list(years)}")

    vbm_sub = (
        compute_prior_cycle_vbm_share(ts, min_coverage_share=min_coverage_share)
        .iloc[year_mask][list(_VBM_COLS)]
        .reset_index(drop=True)
    )
    sub = ts.iloc[year_mask].copy().reset_index(drop=True)
    sent_sub = filter_sentinel_ledger_by_years(sentinels, years)
    ids = build_id_frame(sub)
    year_num = pd.to_numeric(sub["Year"], errors="raise")
    mail_ret, mail_rej_tot = col_nonneg(sub, "mail_ret"), col_nonneg(sub, "mail_rej_tot")
    mail_ret_f = mail_ret.astype("float64")
    turnout_mail_f = col_nonneg(sub, "turnout_mail").astype("float64")
    mail_rej_tot_sent = sentinel_series_for_column(
        sub, "mail_rej_tot", sub.get("mail_rej_tot"), sent_sub
    )
    vbm_dict = {c: vbm_sub[c] for c in _VBM_COLS}

    frames: list[pd.DataFrame] = []
    for label, src, group, min_y, max_y, inactive_years in MAIL_REASON_SPECS:
        nc = _is_not_covered(year_num, min_y, max_y, inactive_years)
        reason_vals = extract_value(sub, src)
        if isinstance(src, str):
            reason_sent = sentinel_series_for_column(sub, src, sub.get(src), sent_sub)
        else:
            reason_sent = combine_multi_slot_sentinels(
                [sentinel_series_for_column(sub, c, sub.get(c), sent_sub) for c in src],
                reason_vals,
            )
        cols = compute_pairwise_rate_columns(
            sub,
            mail_ret,
            reason_vals,
            not_covered=nc,
            min_coverage_share=min_coverage_share,
            zero_denom_kind="mail",
            numer_sentinel=reason_sent,
            exclude_numer_gt_denom=True,
        )
        # Dedicated coverage & anomaly gating for Share of Rejections
        # (Reason_Share_Numerator / Total_Mail_Rejected_Matched, denominator = mail_rej_tot).
        # Decoupled from `mail_ret` so jurisdictions reporting both `mail_rej_tot` and reason
        # counts while missing `mail_ret` (e.g., Weber UT 2024, Kanawha WV 2022) are retained.
        rs_num = reason_vals.mask(nc, pd.NA)
        rs_den = mail_rej_tot.mask(nc, pd.NA)
        rs_num_f = pd.to_numeric(rs_num, errors="coerce").astype("float64")
        rs_den_f = pd.to_numeric(rs_den, errors="coerce").astype("float64")
        zero_mail_ok = (
            (mail_ret_f == 0.0) & (turnout_mail_f == 0.0) & (rs_den_f.isna() | (rs_den_f == 0.0))
        )
        vzd_share = (
            (((mail_ret_f > 0.0) & (rs_den_f == 0.0)) | zero_mail_ok) & ~(rs_num_f > 0.0) & ~nc
        )
        mc_share = compute_matched_coverage(
            sub,
            rs_num,
            rs_den,
            verified_zero_denom=vzd_share,
            numer_sentinel=combine_rate_sentinels(reason_sent, mail_rej_tot_sent).mask(nc, np.nan),
            min_coverage_share=min_coverage_share,
            exclude_numer_gt_denom=True,
        )
        share_ok = (mc_share.both_ok & ~nc).astype("bool")
        reason_share_anom = (
            (mc_share.zero_denom_anomaly | mc_share.numer_gt_denom_anomaly) & ~nc
        ).astype("boolean")
        ordered = {
            "Reason": label,
            "Reason_Group": group,
            "Denominator": cols["Denominator"],
            "Numerator": cols["Numerator"],
            "Reason_Share_Numerator": rs_num.where(share_ok).astype("Float64"),
            "Total_Mail_Rejected_Matched": rs_den.where(share_ok).astype("Float64"),
            "Reason_Share_Coverage_Share": mc_share.row_coverage_share.mask(nc, np.nan).astype(
                "Float64"
            ),
            "Meets_Reason_Share_Coverage_Threshold": (
                mc_share.row_meets_coverage_threshold & ~nc
            ).astype("boolean"),
            "Reason_Share_Anomaly_Flag": reason_share_anom,
            **{k: v for k, v in cols.items() if k not in ("Denominator", "Numerator")},
            **vbm_dict,
        }
        frames.append(ids.assign(**ordered))

    out = pd.concat(frames, ignore_index=True)
    for col in ("Reason", "Reason_Group"):
        out[col] = out[col].astype(pd.ArrowDtype(pa.string()))
    return out.sort_values(
        ["Reason_Group", "Reason", "Year", "State_Abbr", "FIPSCode", "Jurisdiction_Name"],
        na_position="last",
        ignore_index=True,
    )


def validate_rate_table(
    df: pd.DataFrame, name: str, expected_rows: int, label_cols: tuple[str, ...]
) -> None:
    """Validate structural, pairwise-null, Wilson CI, flag, and coverage invariants."""
    if len(df) != expected_rows:
        raise ValueError(f"{name} row count {len(df)} != expected {expected_rows}")
    for col in ("Year", "State_Abbr", "State_Full", "Jurisdiction_Name", *label_cols):
        if df[col].isna().any():
            raise ValueError(f"Null {col} row detected in '{name}'")
    if (df["FIPSCode"] == "0<NA>").fillna(False).any():
        raise ValueError(f"Literal '0<NA>' FIPSCode detected in '{name}'")
    for col in (
        "Numerator",
        "Denominator",
        "Reason_Share_Numerator",
        "Total_Mail_Rejected_Matched",
    ):
        if col in df.columns and (df[col] < 0).fillna(False).any():
            raise ValueError(f"Negative value detected in {name}.{col}")
    if not (df["Numerator"].isna() == df["Denominator"].isna()).all():
        raise ValueError(f"Unmatched Numerator/Denominator row detected in '{name}'")
    if (df["Denominator"] == 0).fillna(False).any():
        raise ValueError(f"Zero Denominator row detected in '{name}'")
    if not (df["Rate_CI_Low"].isna() == df["Rate_CI_High"].isna()).all():
        raise ValueError(f"Unpaired Rate_CI_Low/Rate_CI_High detected in '{name}'")
    has_ci = df["Rate_CI_Low"].notna()
    if (df["Denominator"].isna() & has_ci).any():
        raise ValueError(f"Non-null Wilson CI on null Denominator row in '{name}'")
    if has_ci.any():
        lo, hi = df.loc[has_ci, "Rate_CI_Low"], df.loc[has_ci, "Rate_CI_High"]
        if ((lo < 0) | (lo > hi) | (hi > 1)).fillna(True).any():
            raise ValueError(f"Out-of-bounds or inverted Wilson CI detected in '{name}'")
    gt_den = (
        df["Numerator"].notna() & df["Denominator"].notna() & (df["Numerator"] > df["Denominator"])
    ).fillna(False)
    if (gt_den & has_ci).any():
        raise ValueError(f"Non-null Wilson CI on Numerator > Denominator row in '{name}'")
    small_f = df["Small_Denominator_Flag"].fillna(False)
    high_f = df["High_Variance_Flag"].fillna(False)
    if (small_f & high_f).any() or (df["Denominator"].isna() & (small_f | high_f)).any():
        raise ValueError(f"Invalid Small_Denominator_Flag/High_Variance_Flag in '{name}'")
    if "Item_Not_Covered_Flag" in df.columns:
        nc = df["Item_Not_Covered_Flag"].fillna(False)
        if nc.any():
            null_cols = [
                c
                for c in (
                    "Denominator",
                    "Numerator",
                    "Reason_Share_Numerator",
                    "Total_Mail_Rejected_Matched",
                    "Reason_Share_Coverage_Share",
                    "Rate_CI_Low",
                    "Rate_CI_High",
                    "State_Coverage_Share",
                )
                if c in df.columns
            ]
            false_cols = [
                c
                for c in (
                    "Meets_Coverage_Threshold",
                    "Meets_Reason_Share_Coverage_Threshold",
                    "Reason_Share_Anomaly_Flag",
                    "Small_Denominator_Flag",
                    "High_Variance_Flag",
                    "Rate_Anomaly_Flag",
                    "Verified_Zero_Denom",
                )
                if c in df.columns
            ]
            if (
                df.loc[nc, null_cols].notna().any().any()
                or df.loc[nc, false_cols].fillna(False).any().any()
            ):
                raise ValueError(
                    f"Non-null metric or True flag on Item_Not_Covered_Flag row in '{name}'"
                )
    cov = df["State_Coverage_Share"]
    if (cov.notna() & ((cov < 0) | (cov > 1))).fillna(False).any():
        raise ValueError(f"State_Coverage_Share outside [0, 1] detected in '{name}'")


def validate_channel_and_mail_tables(
    channel_rates: pd.DataFrame, mail_reasons: pd.DataFrame, n_rows: int
) -> None:
    """Validate structural, pairwise-null, `-66`, Wilson CI, reason-share, and VBM invariants."""
    validate_rate_table(
        channel_rates,
        "channel_rates",
        n_rows * len(REGISTRATION_CHANNEL_SPECS),
        ("Channel", "Channel_Stem"),
    )
    validate_rate_table(
        mail_reasons, "mail_reasons", n_rows * len(MAIL_REASON_SPECS), ("Reason", "Reason_Group")
    )
    if not (
        mail_reasons["Reason_Share_Numerator"].isna()
        == mail_reasons["Total_Mail_Rejected_Matched"].isna()
    ).all():
        raise ValueError("Unmatched Reason_Share_Numerator/Total_Mail_Rejected_Matched row")
    if (mail_reasons["Total_Mail_Rejected_Matched"] == 0).fillna(False).any():
        raise ValueError("Zero Total_Mail_Rejected_Matched row detected in 'mail_reasons'")
    if (
        channel_rates["Numerator"].notna()
        & channel_rates["Denominator"].notna()
        & (channel_rates["Numerator"] > channel_rates["Denominator"])
    ).any():
        raise ValueError("Populated Numerator > Denominator row detected in 'channel_rates'")
    if (
        mail_reasons["Numerator"].notna()
        & mail_reasons["Denominator"].notna()
        & (mail_reasons["Numerator"] > mail_reasons["Denominator"])
    ).any():
        raise ValueError("Populated Numerator > Denominator row detected in 'mail_reasons'")
    if (
        mail_reasons["Reason_Share_Numerator"].notna()
        & mail_reasons["Total_Mail_Rejected_Matched"].notna()
        & (mail_reasons["Reason_Share_Numerator"] > mail_reasons["Total_Mail_Rejected_Matched"])
    ).any():
        raise ValueError(
            "Populated Reason_Share_Numerator > Total_Mail_Rejected_Matched row in 'mail_reasons'"
        )
    for col in (
        "Reason_Share_Coverage_Share",
        "VBM_Share",
        "Prior_Cycle_VBM_Share",
        "State_VBM_Share",
        "State_Prior_Cycle_VBM_Share",
    ):
        s = mail_reasons[col]
        if (s.notna() & ((s < 0) | (s > 1))).fillna(False).any():
            raise ValueError(f"{col} outside [0, 1] detected in 'mail_reasons'")
    delta = mail_reasons["VBM_Expansion_Delta"]
    if (delta.notna() & ((delta < -1) | (delta > 1))).fillna(False).any():
        raise ValueError("VBM_Expansion_Delta outside [-1, 1] detected in 'mail_reasons'")
