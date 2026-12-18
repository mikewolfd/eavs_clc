"""Domain-module state and jurisdiction metrics for untapped EAVS sections.

Covers:
- Section B: UOCAVA transmittal, return, count, rejection, FPCA/FWAB, structural AL 2024
  quarantine, dedicated statewide UOCAVA unit coverage (Maine UOCAVA-ME), strict verified-zero
  -77 exemption, and cross-item jurisdiction anomaly auditing.
- Section C: Mail ballot curing (2022/2024 cycle-guarded) and ballot drop boxes (2022+).
- Section A: Confirmation notices (neutral list-maintenance framing citing Huber et al. 2021)
  and Same-Day Registration (SDR).
- Sections D & F: Poll workers, recruitment difficulty, paperless DREs, and electronic poll books.
- State & Jurisdiction Data Transparency Scorecards (closed 1.0 partitions, -99 vs -88).
- Reproducible build_manifest.json with SHA-256 checksums, git SHA, Parquet metadata counts,
  and validated upstream EAC errata registry metadata (`eavs/assets/upstream_errata.csv`).
- Non-destructive `> 1.0` QA flags (`uocava_rate_exceeds_one_flag`, `sdr_rate_exceeds_one_flag`)
  preserving raw EAC rates while surfacing upstream numerator-exceeds-denominator anomalies.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
import hashlib
import json
from pathlib import Path
import re
import subprocess

from loguru import logger
import numpy as np
import pandas as pd
import pyarrow.parquet as pq

from eavs.aggregate import (
    MIN_COVERAGE_SHARE,
    _nonneg_float,
    _safe_rate,
    compute_matched_coverage,
    sentinel_series_for_column,
)
from eavs.config import PROCESSED_DATA_DIR, PROJ_ROOT
from eavs.sentinels import CORE_RATE_COLUMNS, PURE_STRING_SENTINEL_RE

UOCAVA_QUARANTINE_THRESHOLD: float = 0.50
UOCAVA_QUARANTINE_REASON: str = "trans_tot_equals_mail_trans_tot_with_missing_retrn"
UPSTREAM_ERRATA_PATH: Path = Path(__file__).parent / "assets" / "upstream_errata.csv"
UPSTREAM_ERRATA_COLUMNS: tuple[str, ...] = (
    "erratum_id",
    "state_abbr",
    "years",
    "scope",
    "affected_columns",
    "severity",
    "pipeline_handling",
    "evidence_summary",
    "source_reference",
)
UPSTREAM_ERRATA_SCOPES: frozenset[str] = frozenset(
    {"statewide", "jurisdiction", "multi_jurisdiction"}
)
UPSTREAM_ERRATA_SEVERITIES: frozenset[str] = frozenset({"critical", "high", "moderate", "low"})
_ERRATA_STATE_RE = re.compile(r"^[A-Z]{2}$")
_ERRATA_YEAR_RE = re.compile(r"^\d{4}$")
_UOCAVA_UNIT_INTERVAL_RATES: tuple[str, ...] = (
    "uocava_return_rate",
    "uocava_count_rate",
    "uocava_rejection_rate",
    "uocava_late_rejection_share",
    "uocava_signature_rejection_share",
    "fpca_rejection_rate",
)
_SDR_UNIT_INTERVAL_RATES: tuple[str, ...] = (
    "sdr_share_of_turnout",
    "sdr_election_day_share",
    "sdr_non_election_day_share",
)

LIST_MAINTENANCE_METHODOLOGY_NOTE: str = (
    "Neutral list-maintenance interpretation required: per Huber, Meredith, Morse & Steele "
    "(2021, Science Advances, doi:10.1126/sciadv.abe4498; >=4% false-positive mover rate on "
    "non-responding confirmation-notice recipients and 2x racial disparity) and Stewart "
    "(2018/2019), confirmation-notice and removal counts reflect statutory list-maintenance "
    "processes and mail-delivery/response friction and must NEVER be interpreted as a "
    "standalone 'list cleanliness' score without confnotc_nochange, confnotc_update, "
    "regist_actv / regist_tot, and Policy Survey / ERIC context."
)

_UOCAVA_REJ_SUBITEMS: tuple[tuple[str, str], ...] = (
    ("rej_late_tot", "rej_late_gt_rej_tot"),
    ("rej_sign_tot", "rej_sign_gt_rej_tot"),
    ("rej_postmark_tot", "rej_postmark_gt_rej_tot"),
    ("rej_oth_tot", "rej_oth_gt_rej_tot"),
)
_UOCAVA_RAW_SUM_COLS: tuple[str, ...] = tuple(
    "trans_tot retrn_tot count_tot rej_tot rej_late_tot rej_sign_tot rej_postmark_tot "
    "rej_oth_tot fpca_tot fpca_rej_tot fwab_rec_tot fwab_count_tot fwab_rej_tot".split()
)
_ID_COLS: tuple[str, ...] = tuple(
    "eavs_row_id Year State_Full State_Abbr FIPSCode county_fips Jurisdiction_Name".split()
)
_CONFRSN_COLS: tuple[str, ...] = tuple(
    "confrsn_undeliv confrsn_moved confrsn_novote confrsn_convic confrsn_voterreq "
    "confrsn_incomp confrsn_death confrsn_license confrsn_nocontct confrsn_routine "
    "confrsn_duplicate".split()
)
_CONFRSN_OTHER_COLS: tuple[str, ...] = ("confrsn_oth1", "confrsn_oth2", "confrsn_oth3")
_PWORKER_DIFFICULT_LABELS: frozenset[str] = frozenset({"Somewhat difficult", "Very difficult"})
_PWORKER_LIKERT_LABELS: frozenset[str] = frozenset(
    {
        "Very difficult",
        "Somewhat difficult",
        "Neither difficult nor easy",
        "Somewhat easy",
        "Very easy",
    }
)
_PWORKER_NO_INFO_LABEL: str = "Not enough information to answer"
_SCORECARD_SHARE_COLS: tuple[str, ...] = tuple(
    "reported_share not_available_share not_applicable_share valid_skip_share "
    "blank_and_anomaly_share reported_of_applicable_share not_available_of_applicable_share "
    "blank_and_anomaly_of_applicable_share completeness_tier".split()
)
_HIGH_COMPLETENESS_THRESHOLD: float = 0.85
_MODERATE_COMPLETENESS_THRESHOLD: float = 0.70


@dataclass(frozen=True)
class _RateSpec:
    name: str
    numer: pd.Series
    denom: pd.Series
    w: pd.Series | None = None
    zd_kind: str | None = None
    vzd: pd.Series | None = None
    zd0: bool = False
    sent: pd.Series | None = None
    fb: pd.Series | None = None
    scale: float = 1.0


def _group_cols_for(df: pd.DataFrame) -> list[str]:
    return (
        ["State_Full", "State_Abbr", "Year"]
        if "State_Full" in df.columns
        else ["State_Abbr", "Year"]
    )


def _filter_years(ts: pd.DataFrame, years: Sequence[int]) -> pd.DataFrame:
    return ts.copy() if ts.empty else ts[ts["Year"].isin(list(years))].copy()


def _to_np_float(series: pd.Series) -> pd.Series:
    arr = pd.to_numeric(series, errors="coerce").to_numpy(dtype="float64", na_value=np.nan)
    return pd.Series(arr, index=series.index, dtype="float64")


def _any_rate_exceeds_one(df: pd.DataFrame, rate_cols: Sequence[str]) -> pd.Series:
    """Return a non-null boolean mask True where any listed unit-interval rate exceeds 1.0."""
    flagged = pd.Series(False, index=df.index, dtype="bool")
    for col in rate_cols:
        if col in df.columns:
            vals = _to_np_float(df[col])
            flagged |= (vals > 1.0 + 1e-12).fillna(False).to_numpy(dtype=bool)
    return flagged


def load_upstream_errata(path: Path | None = None) -> pd.DataFrame:
    """Load and strictly validate the curated upstream EAC EAVS errata registry CSV."""
    target = UPSTREAM_ERRATA_PATH if path is None else Path(path)
    if not target.is_file():
        raise FileNotFoundError(f"Upstream errata CSV not found: {target}")

    df = pd.read_csv(target, dtype=str, keep_default_na=True)
    missing = [col for col in UPSTREAM_ERRATA_COLUMNS if col not in df.columns]
    if missing:
        raise ValueError(f"upstream_errata CSV missing column(s): {missing}")
    extra = [col for col in df.columns if col not in UPSTREAM_ERRATA_COLUMNS]
    if extra:
        raise ValueError(f"upstream_errata CSV has unexpected column(s): {extra}")
    if df.empty:
        raise ValueError(f"upstream_errata CSV is empty: {target}")

    out = df.loc[:, list(UPSTREAM_ERRATA_COLUMNS)].copy()
    for col in UPSTREAM_ERRATA_COLUMNS:
        out[col] = out[col].astype("string").str.strip()
        if out[col].isna().any() or (out[col] == "").any():
            raise ValueError(f"upstream_errata column '{col}' contains empty or null values.")

    out["state_abbr"] = out["state_abbr"].str.upper()
    out["scope"] = out["scope"].str.lower()
    out["severity"] = out["severity"].str.lower()

    dup_ids = sorted(out.loc[out["erratum_id"].duplicated(), "erratum_id"].unique().tolist())
    if dup_ids:
        raise ValueError(f"upstream_errata contains duplicate erratum_id(s): {dup_ids}")

    bad_states = sorted(
        {v for v in out["state_abbr"].tolist() if not _ERRATA_STATE_RE.match(str(v))}
    )
    if bad_states:
        raise ValueError(f"upstream_errata contains invalid state_abbr value(s): {bad_states}")

    for err_id, raw_years in zip(out["erratum_id"].tolist(), out["years"].tolist(), strict=True):
        tokens = [t.strip() for t in str(raw_years).split(";")]
        if not tokens or any(not _ERRATA_YEAR_RE.match(t) for t in tokens):
            raise ValueError(f"upstream_errata '{err_id}' has malformed years value: {raw_years!r}")
        parsed = [int(t) for t in tokens]
        if any(y < 2004 or y > 2030 for y in parsed) or parsed != sorted(set(parsed)):
            raise ValueError(
                f"upstream_errata '{err_id}' years must be sorted unique years in 2004-2030: "
                f"{raw_years!r}"
            )

    bad_scopes = sorted(set(out["scope"].tolist()) - UPSTREAM_ERRATA_SCOPES)
    if bad_scopes:
        raise ValueError(f"upstream_errata contains invalid scope value(s): {bad_scopes}")

    for err_id, raw_cols in zip(
        out["erratum_id"].tolist(), out["affected_columns"].tolist(), strict=True
    ):
        col_tokens = [t.strip() for t in str(raw_cols).split(";")]
        if not col_tokens or any(not t for t in col_tokens):
            raise ValueError(
                f"upstream_errata '{err_id}' has empty token in affected_columns: {raw_cols!r}"
            )

    bad_sev = sorted(set(out["severity"].tolist()) - UPSTREAM_ERRATA_SEVERITIES)
    if bad_sev:
        raise ValueError(f"upstream_errata contains invalid severity value(s): {bad_sev}")

    return out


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


def _col_nonneg(
    sub: pd.DataFrame,
    col: str,
    *,
    min_year: int | None = None,
    max_year: int | None = None,
    exclude_years: Sequence[int] = (),
) -> pd.Series:
    s = _nonneg_float(sub, col)
    if min_year is not None or max_year is not None or exclude_years:
        return _mask_cycle(
            s, sub["Year"], min_year=min_year, max_year=max_year, exclude_years=exclude_years
        )
    return s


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
    sent = sentinel_series_for_column(sub, col, sub[col] if col in sub.columns else None, sentinels)
    if min_year is not None or max_year is not None or exclude_years:
        return _mask_cycle(
            sent, sub["Year"], min_year=min_year, max_year=max_year, exclude_years=exclude_years
        )
    return sent


def _propagate_parent_not_applicable(child: pd.Series, parent: pd.Series) -> pd.Series:
    """Map child valid-skip (-77) to -88 when parent is -88, Arrow-safe via fillna(False)."""
    c, p = _to_np_float(child), _to_np_float(parent)
    return c.mask(((c == -77.0) & (p == -88.0)).fillna(False).to_numpy(dtype=bool), -88.0)


def _fallback_weight(
    df: pd.DataFrame, group_cols: list[str], preferred_cols: Sequence[str]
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
    df: pd.DataFrame, group_cols: list[str], sentinel: pd.Series, weight: pd.Series
) -> pd.DataFrame:
    """Compute state-year weighted shares of -99 (not available) and -88 (not applicable)."""
    sent_num, w = _to_np_float(sentinel), _to_np_float(weight)
    w_ok = w.notna() & (w >= 0)
    agg = _sum_by_group(
        df,
        group_cols,
        {
            "_w_tot": w.where(w_ok),
            "_w_99": w.where(w_ok & (sent_num == -99.0)),
            "_w_88": w.where(w_ok & (sent_num == -88.0)),
        },
    )
    return agg[group_cols].assign(
        _fb_99=_safe_rate(agg["_w_99"].fillna(0.0), agg["_w_tot"]),
        _fb_88=_safe_rate(agg["_w_88"].fillna(0.0), agg["_w_tot"]),
    )


def _sum_by_group(
    sub: pd.DataFrame, group_cols: list[str], cols_map: Mapping[str, pd.Series]
) -> pd.DataFrame:
    return (
        sub[group_cols]
        .assign(**cols_map)
        .groupby(group_cols, as_index=False)[list(cols_map.keys())]
        .sum(min_count=1)
    )


def _merge_rate_specs(
    state_df: pd.DataFrame,
    sub: pd.DataFrame,
    group_cols: list[str],
    specs: Sequence[_RateSpec],
    min_coverage_share: float,
    *,
    default_fb: pd.Series | None = None,
) -> pd.DataFrame:
    """Compute and merge dual-coverage-gated matched state-year rates with sentinel shares."""
    out = state_df
    for sp in specs:
        vzd: pd.Series | None = None
        if sp.vzd is not None:
            vzd = (((sp.denom == 0) | sp.vzd) if sp.zd0 else sp.vzd) & ~(sp.numer > 0)
        elif sp.zd0:
            vzd = (sp.denom == 0) & ~(sp.numer > 0)
        agg = compute_matched_coverage(
            sub,
            sp.numer,
            sp.denom,
            group_cols=group_cols,
            coverage_weight=sp.w,
            zero_denom_kind=sp.zd_kind,
            verified_zero_denom=vzd,
            numer_sentinel=sp.sent,
            min_coverage_share=min_coverage_share,
        ).group
        part = agg[group_cols].copy()
        rate = _safe_rate(agg["mat_n"], agg["mat_d"]) * sp.scale
        part[sp.name] = rate.where(agg["meets_coverage_threshold"], np.nan)
        part[f"{sp.name}_coverage_share"] = agg["coverage_share"]
        part[f"{sp.name}_metric_coverage_share"] = agg["metric_coverage_share"]
        part[f"{sp.name}_voter_base_coverage_share"] = agg["voter_base_coverage_share"]
        part[f"{sp.name}_reporting_jurisdictions"] = agg["n_ok"]
        if sp.sent is not None:
            s99 = _safe_rate(agg["w_99"].fillna(0.0), agg["tot_w"])
            s88 = _safe_rate(agg["w_88"].fillna(0.0), agg["tot_w"])
            fb_w = sp.fb if sp.fb is not None else default_fb
            if fb_w is not None:
                fb = part[group_cols].merge(
                    _weighted_sentinel_shares(sub, group_cols, sp.sent, fb_w),
                    on=group_cols,
                    how="left",
                )
                s99 = s99.where(s99.notna(), fb["_fb_99"].to_numpy(dtype="float64"))
                s88 = s88.where(s88.notna(), fb["_fb_88"].to_numpy(dtype="float64"))
            part[f"{sp.name}_not_available_share"] = s99
            part[f"{sp.name}_not_applicable_share"] = s88
        out = out.merge(part, on=group_cols, how="left")
    return out


def _uocava_statewide_unit_exempt_mask(
    sub: pd.DataFrame, group_cols: list[str], trans: pd.Series, regist_tot: pd.Series
) -> pd.Series:
    """Exempt municipal rows in state-years with a dedicated statewide UOCAVA unit (e.g. ME)."""
    if "Jurisdiction_Name" not in sub.columns:
        return pd.Series(False, index=sub.index, dtype="bool")
    is_name = (
        sub["Jurisdiction_Name"]
        .astype("string")
        .str.strip()
        .str.upper()
        .str.startswith("UOCAVA")
        .fillna(False)
    )
    if "FIPSCode" in sub.columns:
        norm = sub["FIPSCode"].astype("string").str.strip()
        length = norm.str.len().fillna(0)
        sw = (
            (length == 2)
            | ((length == 5) & (norm.str.startswith("000") | (norm.str.slice(2, 5) == "000")))
            | ((length == 10) & (norm.str.slice(2, 5) == "000"))
        )
        is_fips = (norm.str.isdigit().fillna(False) & sw).fillna(False)
    else:
        is_fips = pd.Series(True, index=sub.index, dtype="bool")
    is_ded = (is_name & is_fips & (trans > 0) & regist_tot.isna()).astype("bool")
    gkeys = [sub[c] for c in group_cols]
    has_ded = is_ded.groupby(gkeys, dropna=False).transform("any").fillna(False)
    other_pos = (
        ((~is_ded) & (trans > 0)).groupby(gkeys, dropna=False).transform("any").fillna(False)
    )
    return (has_ded & (~other_pos) & (~is_ded)).astype("bool")


def detect_uocava_structural_quarantine(
    ts: pd.DataFrame, *, threshold: float = UOCAVA_QUARANTINE_THRESHOLD
) -> pd.DataFrame:
    """Detect state-years where UOCAVA trans_tot duplicates domestic mail_trans_tot (AL 2024)."""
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
    trans, retrn = _nonneg_float(ts, "trans_tot"), _nonneg_float(ts, "retrn_tot")
    pos_trans = trans.notna() & (trans > 0)
    if "mail_trans_tot" in ts.columns:
        mail_trans = _nonneg_float(ts, "mail_trans_tot")
        suspect = pos_trans & mail_trans.notna() & np.isclose(trans, mail_trans) & retrn.isna()
    else:
        suspect = pd.Series(False, index=ts.index, dtype="bool")

    agg = _sum_by_group(
        ts,
        gcols,
        {
            "uocava_pos_trans_jurisdictions": pos_trans.astype(np.int64),
            "uocava_eq_mail_missing_retrn_count": suspect.astype(np.int64),
        },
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
    """Flag jurisdiction-years where UOCAVA sub-items exceed totals (e.g. Harris TX 2024)."""
    id_cols = [c for c in _ID_COLS if c in ts.columns]
    out_cols = [*id_cols, "anomaly_type", "subitem_value", "total_value"]
    if ts.empty:
        return pd.DataFrame(columns=out_cols)

    trans, retrn = _nonneg_float(ts, "trans_tot"), _nonneg_float(ts, "retrn_tot")
    count, rej = _nonneg_float(ts, "count_tot"), _nonneg_float(ts, "rej_tot")
    sub_df = pd.DataFrame(
        {c: _nonneg_float(ts, c) for c, _ in _UOCAVA_REJ_SUBITEMS}, index=ts.index
    )
    sub_sum = sub_df.fillna(0.0).sum(axis=1).where(sub_df.notna().any(axis=1))
    checks = [
        *[(name, sub_df[c], rej) for c, name in _UOCAVA_REJ_SUBITEMS],
        ("rej_subitems_sum_gt_rej_tot", sub_sum, rej),
        ("count_gt_retrn_tot", count, retrn),
        ("rej_gt_retrn_tot", rej, retrn),
        ("retrn_gt_trans_tot", retrn, trans),
    ]
    frames: list[pd.DataFrame] = []
    for anom_name, sub_vals, tot_vals in checks:
        m = (sub_vals.notna() & tot_vals.notna() & (sub_vals > tot_vals + 1e-9)).fillna(False)
        if m.any():
            chunk = ts.loc[m, id_cols].copy()
            chunk["anomaly_type"] = anom_name
            chunk["subitem_value"] = sub_vals.loc[m].astype("float64").to_numpy()
            chunk["total_value"] = tot_vals.loc[m].astype("float64").to_numpy()
            frames.append(chunk)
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

    Applies AL 2024 structural quarantine, dedicated statewide UOCAVA unit coverage (Maine
    `UOCAVA-ME`), strict verified-zero -77 exemption (never failing open on NaN), and cross-item
    anomaly auditing. Jurisdiction cross-item anomalies (e.g. Harris TX `rej_late_tot > rej_tot`)
    are retained in raw EAVS state sums and rates to preserve published EAC totals while surfaced
    in `anomalies_df` and `uocava_cross_item_anomaly_count`.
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
    sent = {c: _col_sentinel(sub, c, sentinels) for c in sent_cols}
    trans, retrn = _nonneg_float(sub, "trans_tot"), _nonneg_float(sub, "retrn_tot")
    count, rej = _nonneg_float(sub, "count_tot"), _nonneg_float(sub, "rej_tot")
    rej_late, rej_sign = _nonneg_float(sub, "rej_late_tot"), _nonneg_float(sub, "rej_sign_tot")
    fpca_tot, fpca_rej = _nonneg_float(sub, "fpca_tot"), _nonneg_float(sub, "fpca_rej_tot")
    exempt = _uocava_statewide_unit_exempt_mask(sub, gcols, trans, _nonneg_float(sub, "regist_tot"))

    quarantine_df = detect_uocava_structural_quarantine(sub)
    anomalies_df = detect_uocava_cross_item_anomalies(sub)
    raw_sums = {
        f"{c}_raw": (
            _col_nonneg(sub, c, min_year=2008, max_year=2022, exclude_years=(2018,))
            if c == "fwab_rej_tot"
            else _nonneg_float(sub, c)
        )
        for c in _UOCAVA_RAW_SUM_COLS
    }
    state_df = _sum_by_group(sub, gcols, raw_sums).merge(quarantine_df, on=gcols, how="left")

    z_tr, z_fpca = (trans == 0) | exempt, (fpca_tot == 0) | exempt
    z_ret = z_tr | (retrn == 0)
    z_rej = z_ret | (rej == 0)
    specs = (
        _RateSpec("uocava_return_rate", retrn, trans, vzd=z_tr, sent=sent["retrn_tot"]),
        _RateSpec("uocava_count_rate", count, retrn, vzd=z_ret, sent=sent["count_tot"]),
        _RateSpec("uocava_rejection_rate", rej, retrn, vzd=z_ret, sent=sent["rej_tot"]),
        _RateSpec(
            "uocava_late_rejection_share", rej_late, rej, vzd=z_rej, sent=sent["rej_late_tot"]
        ),
        _RateSpec(
            "uocava_signature_rejection_share", rej_sign, rej, vzd=z_rej, sent=sent["rej_sign_tot"]
        ),
        _RateSpec("fpca_rejection_rate", fpca_rej, fpca_tot, vzd=z_fpca, sent=sent["fpca_rej_tot"]),
    )
    state_df = _merge_rate_specs(state_df, sub, gcols, specs, min_coverage_share)

    q_mask = state_df["uocava_structural_quarantine_flag"].fillna(False).astype("bool")
    for base_col in ("trans_tot", "retrn_tot", "count_tot", "rej_tot"):
        state_df[f"{base_col}_clean"] = state_df[f"{base_col}_raw"].mask(q_mask, np.nan)
    if q_mask.any():
        labels = [
            f"{st} {int(yr)}"
            for st, yr in zip(
                state_df.loc[q_mask, "State_Abbr"], state_df.loc[q_mask, "Year"], strict=True
            )
        ]
        logger.warning(
            f"Quarantined {int(q_mask.sum())} UOCAVA state-year(s) ({', '.join(labels)}): "
            f"{UOCAVA_QUARANTINE_REASON}"
        )
        for sp in specs:
            state_df[sp.name] = state_df[sp.name].mask(q_mask, np.nan)

    # Non-destructive QA flag: preserve raw UOCAVA rates while flagging any unit-interval
    # rate exceeding 1.0 (e.g., NY 2020 & WV 2022 return rate, VT 2024 count rate).
    state_df["uocava_rate_exceeds_one_flag"] = _any_rate_exceeds_one(
        state_df, _UOCAVA_UNIT_INTERVAL_RATES
    )

    anom_cols = ("uocava_cross_item_anomaly_count", "uocava_cross_item_anomaly_jurisdictions")
    if anomalies_df.empty:
        for col in anom_cols:
            state_df[col] = np.int64(0)
    else:
        akeys = [c for c in gcols if c in anomalies_df.columns]
        j_key = next(
            (c for c in ("eavs_row_id", "FIPSCode", "Jurisdiction_Name") if c in anomalies_df), None
        )
        grp = anomalies_df.groupby(akeys, as_index=False)
        acnt = grp.size().rename(columns={"size": anom_cols[0]})
        acnt[anom_cols[1]] = grp[j_key].nunique()[j_key] if j_key else acnt[anom_cols[0]]
        state_df = state_df.merge(acnt, on=akeys, how="left")
        for col in anom_cols:
            state_df[col] = state_df[col].fillna(0).astype(np.int64)
    return state_df, anomalies_df


def compute_mail_curing_metrics(
    ts: pd.DataFrame,
    *,
    sentinels: pd.DataFrame | None = None,
    years: Sequence[int] = (2022, 2024),
    min_coverage_share: float = MIN_COVERAGE_SHARE,
) -> pd.DataFrame:
    """Compute cycle-guarded state-year mail ballot curing metrics (2022/2024)."""
    sub = _filter_years(ts, years)
    if sub.empty:
        return pd.DataFrame()

    gcols = _group_cols_for(sub)
    s_tot = _col_sentinel(sub, "mail_cure_tot", sentinels, min_year=2024)
    s_cnt = _col_sentinel(sub, "mail_cure_count", sentinels, min_year=2022)
    eff_cnt = _propagate_parent_not_applicable(s_cnt, s_tot)
    eff_rej = _propagate_parent_not_applicable(
        _col_sentinel(sub, "mail_cure_rej", sentinels, min_year=2024), s_tot
    )
    cure_tot = _col_nonneg(sub, "mail_cure_tot", min_year=2024)
    cure_cnt = _col_nonneg(sub, "mail_cure_count", min_year=2022)
    cure_rej = _col_nonneg(sub, "mail_cure_rej", min_year=2024)
    mail_ret = _nonneg_float(sub, "mail_ret")
    fb_w = _fallback_weight(sub, gcols, ("mail_ret", "regist_tot", "turnout_tot"))

    state_df = _sum_by_group(
        sub,
        gcols,
        {"mail_cure_tot": cure_tot, "mail_cure_count": cure_cnt, "mail_cure_rej": cure_rej},
    )
    specs = (
        _RateSpec("mail_cure_success_rate", cure_cnt, cure_tot, zd0=True, sent=eff_cnt),
        _RateSpec("mail_cure_rejection_rate", cure_rej, cure_tot, zd0=True, sent=eff_rej),
        _RateSpec("cured_share_of_returned_mail", cure_cnt, mail_ret, zd_kind="mail", sent=eff_cnt),
    )
    state_df = _merge_rate_specs(state_df, sub, gcols, specs, min_coverage_share, default_fb=fb_w)
    primary = s_tot.where(pd.to_numeric(sub["Year"], errors="coerce") >= 2024, s_cnt)
    cure_sent = _weighted_sentinel_shares(sub, gcols, primary, fb_w).rename(
        columns={
            "_fb_99": "mail_cure_not_available_share",
            "_fb_88": "mail_cure_not_applicable_share",
        }
    )
    return state_df.merge(cure_sent, on=gcols, how="left")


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
    s_ret = _col_sentinel(sub, "mail_ret_dropbox_tot", sentinels, min_year=2022)
    s_tot = _col_sentinel(sub, "dropbox_tot", sentinels, min_year=2022)
    db_tot = _col_nonneg(sub, "dropbox_tot", min_year=2022)
    db_ret = _col_nonneg(sub, "mail_ret_dropbox_tot", min_year=2022)
    mail_ret, regist_tot = _nonneg_float(sub, "mail_ret"), _nonneg_float(sub, "regist_tot")
    fb_mail = _fallback_weight(sub, gcols, ("mail_ret", "regist_tot", "turnout_tot"))
    fb_reg = _fallback_weight(sub, gcols, ("regist_tot", "turnout_tot"))

    state_df = _sum_by_group(
        sub,
        gcols,
        {
            "dropbox_tot": db_tot,
            "dropbox_ed_tot": _col_nonneg(sub, "dropbox_ed_tot", min_year=2022),
            "dropbox_ev_tot": _col_nonneg(sub, "dropbox_ev_tot", min_year=2022),
            "mail_ret_dropbox_tot": db_ret,
        },
    )
    specs = (
        _RateSpec(
            "dropbox_mail_return_share",
            db_ret,
            mail_ret,
            w=mail_ret,
            zd_kind="mail",
            sent=s_ret,
            fb=fb_mail,
        ),
        _RateSpec(
            "dropboxes_per_100k_registered",
            db_tot,
            regist_tot,
            sent=s_tot,
            fb=fb_reg,
            scale=100_000.0,
        ),
    )
    return _merge_rate_specs(state_df, sub, gcols, specs, min_coverage_share)


def compute_confirmation_notice_metrics(
    ts: pd.DataFrame,
    *,
    sentinels: pd.DataFrame | None = None,
    years: Sequence[int] = (2020, 2022, 2024),
    min_coverage_share: float = MIN_COVERAGE_SHARE,
) -> pd.DataFrame:
    """Compute neutral state-year NVRA confirmation-notice and list-maintenance metrics.

    Always attach `LIST_MAINTENANCE_METHODOLOGY_NOTE` (Huber et al. 2021; Stewart 2018/2019).
    """
    sub = _filter_years(ts, years)
    if sub.empty:
        out = pd.DataFrame()
        out.attrs["methodology_note"] = LIST_MAINTENANCE_METHODOLOGY_NOTE
        return out

    gcols = _group_cols_for(sub)
    reg_tot, reg_actv = _nonneg_float(sub, "regist_tot"), _nonneg_float(sub, "regist_actv")
    c_tot, c_udel = _nonneg_float(sub, "confnotc_tot"), _nonneg_float(sub, "confnotc_udeliv")
    c_unret, c_nochg = _nonneg_float(sub, "confnotc_unret"), _nonneg_float(sub, "confnotc_nochange")
    c_upd = _col_nonneg(sub, "confnotc_update", min_year=2024)
    reasons = {
        c: _col_nonneg(sub, c, min_year=2024) for c in (*_CONFRSN_COLS, *_CONFRSN_OTHER_COLS)
    }

    state_df = _sum_by_group(
        sub,
        gcols,
        {
            "confnotc_tot": c_tot,
            "confnotc_udeliv": c_udel,
            "confnotc_unret": c_unret,
            "confnotc_nochange": c_nochg,
            "confnotc_update": c_upd,
            "confnotc_invalid": _nonneg_float(sub, "confnotc_invalid"),
            **reasons,
        },
    )
    s_tot = _col_sentinel(sub, "confnotc_tot", sentinels)
    s_unret = _propagate_parent_not_applicable(
        _col_sentinel(sub, "confnotc_unret", sentinels), s_tot
    )
    s_udel = _propagate_parent_not_applicable(
        _col_sentinel(sub, "confnotc_udeliv", sentinels), s_tot
    )
    s_upd = _propagate_parent_not_applicable(
        _col_sentinel(sub, "confnotc_update", sentinels, min_year=2024), s_tot
    )
    s_nochg = _propagate_parent_not_applicable(
        _col_sentinel(sub, "confnotc_nochange", sentinels), s_tot
    )
    s_actv = _col_sentinel(sub, "regist_actv", sentinels)
    fb_w = _fallback_weight(sub, gcols, ("regist_tot", "turnout_tot"))

    oth_df = pd.DataFrame({c: reasons[c] for c in _CONFRSN_OTHER_COLS}, index=sub.index)
    oth_sum = oth_df.fillna(0.0).sum(axis=1).where(oth_df.notna().any(axis=1))
    specs: list[_RateSpec] = [
        _RateSpec("confnotc_rate_of_registered", c_tot, reg_tot, sent=s_tot),
        _RateSpec("confnotc_unreturned_share", c_unret, c_tot, zd0=True, sent=s_unret),
        _RateSpec("confnotc_undeliverable_share", c_udel, c_tot, zd0=True, sent=s_udel),
        _RateSpec("confnotc_update_share", c_upd, c_tot, zd0=True, sent=s_upd),
        _RateSpec("confnotc_nochange_share", c_nochg, c_tot, zd0=True, sent=s_nochg),
        _RateSpec("active_share_of_registered", reg_actv, reg_tot, sent=s_actv),
        *[_RateSpec(f"{c}_share", reasons[c], c_tot, zd0=True) for c in _CONFRSN_COLS],
        _RateSpec("confrsn_other_share", oth_sum, c_tot, zd0=True),
    ]
    out = _merge_rate_specs(state_df, sub, gcols, specs, min_coverage_share, default_fb=fb_w)
    out.attrs["methodology_note"] = LIST_MAINTENANCE_METHODOLOGY_NOTE
    return out


def compute_sdr_metrics(
    ts: pd.DataFrame,
    *,
    sentinels: pd.DataFrame | None = None,
    years: Sequence[int] = (2020, 2022, 2024),
    min_coverage_share: float = MIN_COVERAGE_SHARE,
) -> pd.DataFrame:
    """Compute state-year Same-Day Registration (SDR) metrics preserving -99 vs -88."""
    sub = _filter_years(ts, years)
    if sub.empty:
        return pd.DataFrame()

    gcols = _group_cols_for(sub)
    s_tot = _col_sentinel(sub, "sdr_tot", sentinels)
    eff_ed = _propagate_parent_not_applicable(_col_sentinel(sub, "sdr_ed", sentinels), s_tot)
    eff_noed = _propagate_parent_not_applicable(
        _col_sentinel(sub, "sdr_noed", sentinels, min_year=2020), s_tot
    )
    sdr_tot, sdr_ed = _nonneg_float(sub, "sdr_tot"), _nonneg_float(sub, "sdr_ed")
    sdr_noed = _col_nonneg(sub, "sdr_noed", min_year=2020)
    turnout_tot = _nonneg_float(sub, "turnout_tot")
    fb_w = _fallback_weight(sub, gcols, ("turnout_tot", "regist_tot"))

    state_df = _sum_by_group(
        sub, gcols, {"sdr_tot": sdr_tot, "sdr_ed": sdr_ed, "sdr_noed": sdr_noed}
    )
    specs = (
        _RateSpec("sdr_share_of_turnout", sdr_tot, turnout_tot, sent=s_tot),
        _RateSpec("sdr_election_day_share", sdr_ed, sdr_tot, zd0=True, sent=eff_ed),
        _RateSpec("sdr_non_election_day_share", sdr_noed, sdr_tot, zd0=True, sent=eff_noed),
    )
    state_df = _merge_rate_specs(state_df, sub, gcols, specs, min_coverage_share, default_fb=fb_w)
    sdr_sent = _weighted_sentinel_shares(sub, gcols, s_tot, fb_w).rename(
        columns={"_fb_99": "sdr_not_available_share", "_fb_88": "sdr_not_applicable_share"}
    )
    out = state_df.merge(sdr_sent, on=gcols, how="left")
    # Non-destructive QA flag: preserve raw SDR shares while flagging any unit-interval
    # share exceeding 1.0 (e.g., VT 2024 sdr_election_day_share=1.0002 from Grafton town).
    out["sdr_rate_exceeds_one_flag"] = _any_rate_exceeds_one(out, _SDR_UNIT_INTERVAL_RATES)
    return out


def _classify_pworker_recruit(series: pd.Series) -> tuple[pd.Series, pd.Series, pd.Series]:
    """Vectorized pworker_recruit classification: (is_difficult, is_informative, is_ambiguous)."""
    s = series.astype("string").str.strip()
    non_empty = s.notna() & (s != "")
    sent_vals = {v for v in s[non_empty].unique().tolist() if PURE_STRING_SENTINEL_RE.match(str(v))}
    valid = non_empty & ~s.isin(sent_vals).fillna(False) & (s != _PWORKER_NO_INFO_LABEL)
    in_likert = s.isin(_PWORKER_LIKERT_LABELS).fillna(False)

    def _b(mask: pd.Series) -> pd.Series:
        return pd.Series(mask.fillna(False).to_numpy(dtype=bool), index=series.index, dtype="bool")

    return (
        _b(valid & s.isin(_PWORKER_DIFFICULT_LABELS)),
        _b(valid & in_likert),
        _b(valid & ~in_likert),
    )


def compute_equipment_and_pollworker_metrics(
    ts: pd.DataFrame,
    *,
    sentinels: pd.DataFrame | None = None,
    years: Sequence[int] = (2020, 2022, 2024),
    min_coverage_share: float = MIN_COVERAGE_SHARE,
) -> pd.DataFrame:
    """Compute state-year poll worker, paperless DRE, and electronic poll book metrics."""
    sub = _filter_years(ts, years)
    if sub.empty:
        return pd.DataFrame()

    gcols = _group_cols_for(sub)
    s_pw = _col_sentinel(sub, "pworker_tot", sentinels)
    s_new = _col_sentinel(sub, "pworker_new", sentinels, min_year=2022)
    s_dre = _col_sentinel(sub, "drenovvpat_use", sentinels)
    s_epb = _col_sentinel(sub, "epb_use", sentinels, min_year=2024)

    turn_tot, reg_tot = _nonneg_float(sub, "turnout_tot"), _nonneg_float(sub, "regist_tot")
    pw_tot, pw_new = (
        _nonneg_float(sub, "pworker_tot"),
        _col_nonneg(sub, "pworker_new", min_year=2022),
    )
    dre_use = _nonneg_float(sub, "drenovvpat_use").where(lambda s: s.isin([0.0, 1.0]), np.nan)
    epb_use = _col_nonneg(sub, "epb_use", min_year=2024).where(lambda s: s.isin([0.0, 1.0]), np.nan)
    dre_v = reg_tot.where(dre_use == 1.0, 0.0).where(dre_use.notna() & reg_tot.notna())
    epb_v = reg_tot.where(epb_use == 1.0, 0.0).where(epb_use.notna() & reg_tot.notna())
    fb_turn = _fallback_weight(sub, gcols, ("turnout_tot", "regist_tot"))
    fb_reg = _fallback_weight(sub, gcols, ("regist_tot", "turnout_tot"))

    state_df = _sum_by_group(
        sub,
        gcols,
        {
            "pworker_tot": pw_tot,
            "pworker_ed": _nonneg_float(sub, "pworker_ed"),
            "pworker_ev": _nonneg_float(sub, "pworker_ev"),
            "pworker_new": pw_new,
            "paperless_dre_jurisdictions": dre_use,
            "paperless_dre_registered_voters": dre_v,
            "epb_jurisdictions": epb_use,
            "epb_registered_voters": epb_v,
        },
    )
    for int_col in ("paperless_dre_jurisdictions", "epb_jurisdictions"):
        state_df[int_col] = pd.to_numeric(state_df[int_col], errors="coerce").astype("Int64")

    if "pworker_recruit" in sub.columns:
        is_diff, is_info, is_ambig = _classify_pworker_recruit(sub["pworker_recruit"])
    else:
        is_diff = is_info = is_ambig = pd.Series(False, index=sub.index, dtype="bool")
    rec_agg = _sum_by_group(
        sub,
        gcols,
        {
            "_diff": is_diff.astype(np.int64),
            "pworker_recruit_responding_jurisdictions": is_info.astype(np.int64),
            "pworker_recruit_ambiguous_count": is_ambig.astype(np.int64),
        },
    )
    rec_agg["pworker_recruit_difficult_share"] = _safe_rate(
        rec_agg["_diff"], rec_agg["pworker_recruit_responding_jurisdictions"]
    )
    state_df = state_df.merge(rec_agg.drop(columns=["_diff"]), on=gcols, how="left")
    specs = (
        _RateSpec("voters_per_pollworker", turn_tot, pw_tot, w=turn_tot, sent=s_pw, fb=fb_turn),
        _RateSpec("new_pollworker_share", pw_new, pw_tot, zd0=True, sent=s_new, fb=fb_turn),
        _RateSpec("paperless_dre_voter_share", dre_v, reg_tot, sent=s_dre, fb=fb_reg),
        _RateSpec("epb_voter_share", epb_v, reg_tot, sent=s_epb, fb=fb_reg),
    )
    return _merge_rate_specs(state_df, sub, gcols, specs, min_coverage_share)


def _attach_scorecard_shares(
    df: pd.DataFrame,
    *,
    asked: pd.Series,
    applicable: pd.Series,
    reported: pd.Series,
    not_available: pd.Series,
    not_applicable: pd.Series,
    valid_skip: pd.Series,
    blank_and_anomaly: pd.Series,
) -> pd.DataFrame:
    """Attach exact closed 1.0 share partitions over asked and applicable cells + tier."""
    df["reported_share"] = _safe_rate(reported, asked)
    df["not_available_share"] = _safe_rate(not_available, asked)
    df["not_applicable_share"] = _safe_rate(not_applicable, asked)
    df["valid_skip_share"] = _safe_rate(valid_skip, asked)
    df["blank_and_anomaly_share"] = _safe_rate(blank_and_anomaly, asked)
    rep_appl = _safe_rate(reported, applicable)
    df["reported_of_applicable_share"] = rep_appl
    df["not_available_of_applicable_share"] = _safe_rate(not_available, applicable)
    df["blank_and_anomaly_of_applicable_share"] = _safe_rate(blank_and_anomaly, applicable)
    tier = pd.Series(pd.NA, index=df.index, dtype="string")
    tier = tier.mask(rep_appl.notna() & (rep_appl < _MODERATE_COMPLETENESS_THRESHOLD), "low")
    tier = tier.mask(
        rep_appl.notna()
        & (rep_appl >= _MODERATE_COMPLETENESS_THRESHOLD)
        & (rep_appl < _HIGH_COMPLETENESS_THRESHOLD),
        "moderate",
    )
    df["completeness_tier"] = tier.mask(
        rep_appl.notna() & (rep_appl >= _HIGH_COMPLETENESS_THRESHOLD), "high"
    )
    return df


def build_state_transparency_scorecard(
    missingness_df: pd.DataFrame,
    *,
    core_variables: Sequence[str] = CORE_RATE_COLUMNS,
    years: Sequence[int] = (2020, 2022, 2024),
) -> pd.DataFrame:
    """Build state-year Data Transparency Scorecard with closed 1.0 share partitions."""
    count_cols = (
        "total_jurisdictions reported not_available not_applicable valid_skip "
        "not_asked negative_anomaly blank"
    ).split()
    out_cols = [
        *"State_Abbr Year variables_evaluated jurisdictions total_cells reported "
        "not_available not_applicable valid_skip not_asked negative_anomaly blank "
        "asked_cells applicable_cells".split(),
        *_SCORECARD_SHARE_COLS,
    ]
    if missingness_df.empty:
        return pd.DataFrame(columns=out_cols)
    sub = missingness_df[
        missingness_df["variable"].isin(set(core_variables))
        & missingness_df["Year"].isin(set(years))
    ].copy()
    if sub.empty:
        return pd.DataFrame(columns=out_cols)
    for col in count_cols:
        sub[col] = (
            pd.to_numeric(sub[col], errors="coerce").fillna(0).astype(np.int64)
            if col in sub.columns
            else np.int64(0)
        )

    agg = sub.groupby(["State_Abbr", "Year"], as_index=False)[count_cols].sum()
    agg = agg.rename(columns={"total_jurisdictions": "total_cells"})
    meta = sub.groupby(["State_Abbr", "Year"], as_index=False).agg(
        variables_evaluated=("variable", "nunique"), jurisdictions=("total_jurisdictions", "max")
    )
    agg = agg.merge(meta, on=["State_Abbr", "Year"], how="left")
    agg["asked_cells"] = (agg["total_cells"] - agg["not_asked"]).clip(lower=0)
    agg["applicable_cells"] = (
        agg["total_cells"] - agg["not_asked"] - agg["not_applicable"] - agg["valid_skip"]
    ).clip(lower=0)
    _attach_scorecard_shares(
        agg,
        asked=agg["asked_cells"],
        applicable=agg["applicable_cells"],
        reported=agg["reported"],
        not_available=agg["not_available"],
        not_applicable=agg["not_applicable"],
        valid_skip=agg["valid_skip"],
        blank_and_anomaly=agg["blank"] + agg["negative_anomaly"],
    )
    return agg[out_cols].sort_values(["Year", "State_Abbr"]).reset_index(drop=True)


def build_jurisdiction_transparency_scorecard(
    ts: pd.DataFrame,
    sentinels: pd.DataFrame | None = None,
    *,
    core_variables: Sequence[str] = CORE_RATE_COLUMNS,
    years: Sequence[int] = (2020, 2022, 2024),
) -> pd.DataFrame:
    """Build jurisdiction-year Data Transparency Scorecard with closed 1.0 share partitions."""
    id_cols = [c for c in _ID_COLS if c in ts.columns]
    count_cols = (
        "n_asked n_applicable n_reported n_not_available n_not_applicable "
        "n_valid_skip n_not_asked n_blank"
    ).split()
    out_cols = [*id_cols, *count_cols, *_SCORECARD_SHARE_COLS]
    sub = _filter_years(ts, years)
    vars_present = list(dict.fromkeys(v for v in core_variables if v in sub.columns))
    if sub.empty or not vars_present:
        return pd.DataFrame(columns=out_cols)

    sent_by_var: dict[str, pd.DataFrame] = {}
    if sentinels is not None and not sentinels.empty and "variable" in sentinels.columns:
        sent_sub = sentinels[sentinels["variable"].isin(vars_present)]
        if "Year" in sent_sub.columns:
            sent_sub = sent_sub[sent_sub["Year"].isin(list(years))]
        sent_by_var = {str(v): grp for v, grp in sent_sub.groupby("variable", sort=False)}

    n_66, n_77, n_88, n_99, n_rep, n_blk = (np.zeros(len(sub), dtype=np.int64) for _ in range(6))
    for var in vars_present:
        s_arr = sentinel_series_for_column(
            sub, var, raw_series=sub[var], sentinels=sent_by_var.get(var)
        ).to_numpy(dtype="float64", na_value=np.nan)
        val_ok = _nonneg_float(sub, var).notna().to_numpy(dtype=bool)
        is_66, is_77, is_88, is_99 = s_arr == -66.0, s_arr == -77.0, s_arr == -88.0, s_arr == -99.0
        has_sent = is_66 | is_77 | is_88 | is_99
        n_66 += is_66
        n_77 += is_77
        n_88 += is_88
        n_99 += is_99
        n_rep += (~has_sent) & val_ok
        n_blk += (~has_sent) & (~val_ok)

    n_total = np.int64(len(vars_present))
    out = sub[id_cols].reset_index(drop=True).copy()
    out["n_asked"], out["n_applicable"] = n_total - n_66, n_total - n_66 - n_88 - n_77
    out["n_reported"], out["n_not_available"], out["n_not_applicable"] = n_rep, n_99, n_88
    out["n_valid_skip"], out["n_not_asked"], out["n_blank"] = n_77, n_66, n_blk
    _attach_scorecard_shares(
        out,
        asked=out["n_asked"],
        applicable=out["n_applicable"],
        reported=out["n_reported"],
        not_available=out["n_not_available"],
        not_applicable=out["n_not_applicable"],
        valid_skip=out["n_valid_skip"],
        blank_and_anomaly=out["n_blank"],
    )
    return out[out_cols]


def _resolve_git_sha(root: Path) -> str:
    """Resolve HEAD SHA only when `root` itself is a Git checkout/worktree."""
    if not (root / ".git").exists():
        return "unknown"
    try:
        res = subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=root, check=True, capture_output=True, text=True
        )
        return res.stdout.strip() or "unknown"
    except (OSError, subprocess.SubprocessError):
        return "unknown"


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(1 << 20):
            h.update(chunk)
    return h.hexdigest()


def _portable_rel_path(path: Path, root: Path) -> str:
    try:
        return path.resolve().relative_to(root).as_posix()
    except ValueError:
        return str(path)


def write_build_manifest(
    *,
    inputs: Mapping[str, Path],
    outputs: Mapping[str, Path],
    out_path: Path = PROCESSED_DATA_DIR / "build_manifest.json",
    repo_root: Path | None = None,
    generated_at: str | None = None,
    upstream_errata_path: Path | None = None,
) -> dict[str, object]:
    """Write deterministic reproducible build_manifest.json with SHA-256 and Parquet metadata."""
    root = Path(repo_root).resolve() if repo_root is not None else PROJ_ROOT.resolve()

    def _entry(name: str, raw_path: Path, *, include_shape: bool) -> dict[str, object]:
        path = Path(raw_path)
        if not path.is_file():
            raise FileNotFoundError(
                f"Manifest {'output' if include_shape else 'input'} '{name}' not found: {path}"
            )
        rec: dict[str, object] = {
            "name": name,
            "path": _portable_rel_path(path, root),
            "sha256": _sha256_file(path),
            "size_bytes": path.stat().st_size,
        }
        if include_shape:
            meta = pq.read_metadata(path) if path.suffix.lower() == ".parquet" else None
            rec["row_count"] = int(meta.num_rows) if meta is not None else None
            rec["col_count"] = int(meta.num_columns) if meta is not None else None
        return rec

    errata_path = (
        UPSTREAM_ERRATA_PATH if upstream_errata_path is None else Path(upstream_errata_path)
    )
    errata_df = load_upstream_errata(errata_path)
    upstream_errata_summary: dict[str, object] = {
        "entry_count": int(len(errata_df)),
        "path": _portable_rel_path(errata_path, root),
        "sha256": _sha256_file(errata_path),
        "states": sorted(errata_df["state_abbr"].astype(str).unique().tolist()),
    }

    manifest: dict[str, object] = {
        "generated_at_utc": (
            generated_at if generated_at is not None else datetime.now(UTC).isoformat()
        ),
        "git_sha": _resolve_git_sha(root),
        "inputs": [_entry(n, inputs[n], include_shape=False) for n in sorted(inputs)],
        "methodology_notes": {
            "list_maintenance": LIST_MAINTENANCE_METHODOLOGY_NOTE,
            "uocava_structural_quarantine": (
                f"State-years where >= {UOCAVA_QUARANTINE_THRESHOLD:.0%} of trans_tot > 0 "
                f"jurisdictions satisfy {UOCAVA_QUARANTINE_REASON} are quarantined "
                "(rates and *_clean totals nulled; *_raw totals retained)."
            ),
        },
        "outputs": [_entry(n, outputs[n], include_shape=True) for n in sorted(outputs)],
        "schema_version": "1.0",
        "upstream_errata": upstream_errata_summary,
    }
    target = Path(out_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return manifest
