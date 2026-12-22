"""Reusable coverage-gated EAVS state-cycle topic ratios for analytical marts.

Extracts all domain-specific EAVS state-cycle ratio formulas previously emitted as standalone
``processed/modules/*_state.parquet`` files so downstream analytical marts (``mart_1..mart_5``)
can import exact, coverage-gated, sentinel-aware state ratios directly in memory without
materializing redundant state-topic tables:

- **Drop boxes** (``compute_dropbox_state_ratios`` -> Mart 2, Mart 4):
  2022+ strict-binomial ``dropbox_mail_return_share`` and ``dropboxes_per_100k_registered``.
- **Mail ballot curing** (``compute_mail_curing_state_ratios`` -> Mart 2):
  2022/2024 cycle-guarded active-sibling ``mail_cure_success_rate``,
  ``mail_cure_rejection_rate``, ``cured_share_of_returned_mail``, and QA partition flag.
- **Same-Day Registration (SDR)** (``compute_sdr_state_ratios`` -> Mart 1):
  ``sdr_share_of_turnout``, active-sibling ``sdr_election_day_share``,
  ``sdr_non_election_day_share``, sentinel shares, and non-destructive ``> 1.0`` QA flag.
- **Confirmation notices** (``compute_confirmation_notice_state_ratios`` &
  ``compute_confirmation_notice_reason_shares`` -> Mart 3):
  neutral list-maintenance ratios citing Huber et al. (2021) and Stewart (2018/2019),
  active-sibling outcome shares, active registration share, and 2024+ 12-reason breakdowns
  (optional ERIC policy-survey join remains available on ``compute_confirmation_notice_metrics``).
- **UOCAVA** (``compute_uocava_state_ratios`` -> Mart 2):
  return, count, rejection, late/signature rejection shares, FPCA rejection rate, structural
  AL 2024 quarantine, Maine ``UOCAVA-ME`` dedicated unit exemption, and cross-item anomaly counts.
- **Equipment & poll workers** (``compute_equipment_pollworker_state_ratios`` -> Mart 4, Mart 5):
  fail-closed ``in_person_voters_per_pollworker``, strict-binomial ``new_pollworker_share``,
  dual-coverage-gated ``pworker_recruit_*`` difficulty shares, voter-weighted
  ``paperless_dre_voter_share``, and 2024+ ``epb_voter_share``.

All ``compute_*_state_ratios`` functions return DataFrames indexed by a canonical sorted unique
``MultiIndex`` named ``("Year", "State_Abbr")`` (or ``("Year", "State_Abbr", "reason_key")`` for
``compute_confirmation_notice_reason_shares``). Lower-level ``compute_*_metrics`` builders retain
raw state counts alongside full metric/voter-base/reporting-jurisdiction coverage diagnostics.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from loguru import logger
import numpy as np
import pandas as pd

from eavs.aggregate import (
    MIN_COVERAGE_SHARE,
    build_matched_state_rate,
    combine_dual_voter_base_coverage,
    compute_matched_coverage,
    fallback_weight,
    weighted_sentinel_shares,
)
from eavs.fips import classify_geo_resolution
from eavs.io import col_nonneg, extract_value, normalize_year_state_keys, safe_rate
from eavs.policy_survey import ERIC_DERIVED_COLUMNS, derive_eric_cycle_membership
from eavs.provenance import (
    LIST_MAINTENANCE_METHODOLOGY_NOTE,
    UOCAVA_QUARANTINE_REASON,
    UOCAVA_QUARANTINE_THRESHOLD,
)
from eavs.sentinels import (
    PURE_STRING_SENTINEL_RE,
    combine_multi_slot_sentinels,
    filter_sentinel_ledger_by_years,
    sentinel_series_for_column,
)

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
_CONFNOTC_OUTCOME_SHARES: tuple[str, ...] = (
    "confnotc_unreturned_share",
    "confnotc_undeliverable_share",
    "confnotc_nochange_share",
    "confnotc_update_share",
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
_CONFRSN_OTHER_COLS: tuple[str, ...] = ("confrsn_oth1", "confrsn_oth2", "confrsn_oth3")
CONFRSN_SPECS: tuple[tuple[str, str, str | tuple[str, ...]], ...] = (
    ("confrsn_undeliv", "Undeliverable mail", "confrsn_undeliv"),
    ("confrsn_moved", "Moved / change of address", "confrsn_moved"),
    ("confrsn_novote", "Non-voting / inactivity", "confrsn_novote"),
    ("confrsn_convic", "Felony conviction", "confrsn_convic"),
    ("confrsn_voterreq", "Voter request", "confrsn_voterreq"),
    ("confrsn_incomp", "Mental incompetence", "confrsn_incomp"),
    ("confrsn_death", "Deceased", "confrsn_death"),
    ("confrsn_license", "Driver's license / agency change", "confrsn_license"),
    ("confrsn_nocontct", "No contact", "confrsn_nocontct"),
    ("confrsn_routine", "Routine list maintenance", "confrsn_routine"),
    ("confrsn_duplicate", "Duplicate registration", "confrsn_duplicate"),
    ("confrsn_other", "Other", _CONFRSN_OTHER_COLS),
)
_POLICY_SURVEY_ERIC_COLS: tuple[str, ...] = ERIC_DERIVED_COLUMNS
_NOTICE_REASONS_METRIC_COLS: tuple[str, ...] = (
    "reason_key",
    "reason_label",
    "count",
    "share_of_notices",
    "coverage_share",
    "metric_coverage_share",
    "voter_base_coverage_share",
    "reporting_jurisdictions",
    "meets_coverage_threshold",
    "not_available_share",
    "not_applicable_share",
    "confrsn_sum_gt_one_flag",
)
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

# Canonical column tuples for the (Year, State_Abbr)-indexed mart-ready state-ratio functions.
DROPBOX_STATE_RATIO_COLUMNS: tuple[str, ...] = (
    "dropbox_mail_return_share",
    "dropbox_mail_return_share_coverage_share",
    "dropbox_mail_return_share_not_available_share",
    "dropbox_mail_return_share_not_applicable_share",
    "dropboxes_per_100k_registered",
    "dropboxes_per_100k_registered_coverage_share",
    "dropboxes_per_100k_registered_not_available_share",
    "dropboxes_per_100k_registered_not_applicable_share",
)
MAIL_CURING_STATE_RATIO_COLUMNS: tuple[str, ...] = (
    "mail_cure_success_rate",
    "mail_cure_success_rate_coverage_share",
    "mail_cure_success_rate_not_available_share",
    "mail_cure_success_rate_not_applicable_share",
    "mail_cure_rejection_rate",
    "mail_cure_rejection_rate_coverage_share",
    "mail_cure_rejection_rate_not_available_share",
    "mail_cure_rejection_rate_not_applicable_share",
    "cured_share_of_returned_mail",
    "cured_share_of_returned_mail_coverage_share",
    "cured_share_of_returned_mail_not_available_share",
    "cured_share_of_returned_mail_not_applicable_share",
    "mail_cure_not_available_share",
    "mail_cure_not_applicable_share",
    "mail_cure_share_sum_exceeds_one_flag",
)
SDR_STATE_RATIO_COLUMNS: tuple[str, ...] = (
    "sdr_share_of_turnout",
    "sdr_share_of_turnout_coverage_share",
    "sdr_share_of_turnout_not_available_share",
    "sdr_share_of_turnout_not_applicable_share",
    "sdr_election_day_share",
    "sdr_election_day_share_coverage_share",
    "sdr_election_day_share_not_available_share",
    "sdr_election_day_share_not_applicable_share",
    "sdr_non_election_day_share",
    "sdr_non_election_day_share_coverage_share",
    "sdr_non_election_day_share_not_available_share",
    "sdr_non_election_day_share_not_applicable_share",
    "sdr_not_available_share",
    "sdr_not_applicable_share",
    "sdr_rate_exceeds_one_flag",
)
CONFIRMATION_NOTICE_STATE_RATIO_COLUMNS: tuple[str, ...] = (
    "confnotc_rate_of_registered",
    "confnotc_rate_of_registered_coverage_share",
    "confnotc_rate_of_registered_not_available_share",
    "confnotc_rate_of_registered_not_applicable_share",
    "confnotc_unreturned_share",
    "confnotc_unreturned_share_coverage_share",
    "confnotc_unreturned_share_not_available_share",
    "confnotc_unreturned_share_not_applicable_share",
    "confnotc_undeliverable_share",
    "confnotc_undeliverable_share_coverage_share",
    "confnotc_undeliverable_share_not_available_share",
    "confnotc_undeliverable_share_not_applicable_share",
    "confnotc_update_share",
    "confnotc_update_share_coverage_share",
    "confnotc_update_share_not_available_share",
    "confnotc_update_share_not_applicable_share",
    "confnotc_nochange_share",
    "confnotc_nochange_share_coverage_share",
    "confnotc_nochange_share_not_available_share",
    "confnotc_nochange_share_not_applicable_share",
    "active_share_of_registered",
    "active_share_of_registered_coverage_share",
    "active_share_of_registered_not_available_share",
    "active_share_of_registered_not_applicable_share",
    "confnotc_share_sum_exceeds_one_flag",
)
CONFIRMATION_NOTICE_REASON_COLUMNS: tuple[str, ...] = (
    "reason_label",
    "count",
    "share_of_notices",
    "coverage_share",
    "meets_coverage_threshold",
    "not_available_share",
    "not_applicable_share",
    "confrsn_sum_gt_one_flag",
)
UOCAVA_STATE_RATIO_COLUMNS: tuple[str, ...] = (
    "uocava_return_rate",
    "uocava_return_rate_coverage_share",
    "uocava_return_rate_not_available_share",
    "uocava_return_rate_not_applicable_share",
    "uocava_count_rate",
    "uocava_count_rate_coverage_share",
    "uocava_count_rate_not_available_share",
    "uocava_count_rate_not_applicable_share",
    "uocava_rejection_rate",
    "uocava_rejection_rate_coverage_share",
    "uocava_rejection_rate_not_available_share",
    "uocava_rejection_rate_not_applicable_share",
    "uocava_late_rejection_share",
    "uocava_late_rejection_share_coverage_share",
    "uocava_late_rejection_share_not_available_share",
    "uocava_late_rejection_share_not_applicable_share",
    "uocava_signature_rejection_share",
    "uocava_signature_rejection_share_coverage_share",
    "uocava_signature_rejection_share_not_available_share",
    "uocava_signature_rejection_share_not_applicable_share",
    "fpca_rejection_rate",
    "fpca_rejection_rate_coverage_share",
    "fpca_rejection_rate_not_available_share",
    "fpca_rejection_rate_not_applicable_share",
    "uocava_structural_quarantine_flag",
    "uocava_quarantine_reason",
    "uocava_rate_exceeds_one_flag",
    "uocava_cross_item_anomaly_count",
    "uocava_cross_item_anomaly_jurisdictions",
)
EQUIPMENT_POLLWORKER_STATE_RATIO_COLUMNS: tuple[str, ...] = (
    "in_person_voters_per_pollworker",
    "in_person_voters_per_pollworker_coverage_share",
    "in_person_voters_per_pollworker_not_available_share",
    "in_person_voters_per_pollworker_not_applicable_share",
    "new_pollworker_share",
    "new_pollworker_share_coverage_share",
    "new_pollworker_share_not_available_share",
    "new_pollworker_share_not_applicable_share",
    "pworker_recruit_response_share",
    "pworker_recruit_voter_response_share",
    "pworker_recruit_difficult_jurisdiction_share",
    "pworker_recruit_difficult_voter_share",
    "pworker_recruit_ambiguous_count",
    "paperless_dre_voter_share",
    "paperless_dre_voter_share_coverage_share",
    "paperless_dre_voter_share_not_available_share",
    "paperless_dre_voter_share_not_applicable_share",
    "epb_voter_share",
    "epb_voter_share_coverage_share",
    "epb_voter_share_not_available_share",
    "epb_voter_share_not_applicable_share",
)


@dataclass(frozen=True)
class _RateSpec:
    name: str
    numer: pd.Series
    denom: pd.Series
    w: pd.Series | None = None
    zd_kind: str | None = None
    vzd: pd.Series | None = None
    exempt: pd.Series | None = None
    sent: pd.Series | None = None
    denom_sent: pd.Series | None = None
    fb: pd.Series | None = None
    scale: float = 1.0
    min_year: int | None = None
    max_year: int | None = None
    exclude_numer_gt_denom: bool = False


def _group_cols_for(df: pd.DataFrame) -> list[str]:
    return (
        ["State_Full", "State_Abbr", "Year"]
        if "State_Full" in df.columns
        else ["State_Abbr", "Year"]
    )


def _filter_years(ts: pd.DataFrame, years: Sequence[int] | None) -> pd.DataFrame:
    if ts.empty or years is None:
        return ts.copy()
    return ts[ts["Year"].isin(list(years))].copy()


def _filter_ts_and_sentinels(
    ts: pd.DataFrame,
    sentinels: pd.DataFrame | None,
    years: Sequence[int] | None,
) -> tuple[pd.DataFrame, pd.DataFrame | None]:
    sub = _filter_years(ts, years)
    if years is None:
        return sub, sentinels
    return sub, filter_sentinel_ledger_by_years(sentinels, years)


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


def _partition_sum_exceeds_one(
    df: pd.DataFrame,
    cols: Sequence[str],
    *,
    tol: float = 1e-9,
) -> pd.Series:
    """Return True where the sum of non-null partition shares exceeds `1 + tol`."""
    present = [c for c in cols if c in df.columns]
    if not present:
        return pd.Series(False, index=df.index, dtype="bool")
    parts = pd.DataFrame({c: _to_np_float(df[c]) for c in present}, index=df.index)
    has_any = parts.notna().any(axis=1)
    total = parts.fillna(0.0).sum(axis=1).where(has_any, np.nan)
    return pd.Series(
        (total > 1.0 + tol).fillna(False).to_numpy(dtype=bool),
        index=df.index,
        dtype="bool",
    )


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
    active = pd.Series(yr.notna().to_numpy(dtype=bool), index=series.index, dtype="bool")
    if min_year is not None:
        active &= (yr >= min_year).fillna(False).to_numpy(dtype=bool)
    if max_year is not None:
        active &= (yr <= max_year).fillna(False).to_numpy(dtype=bool)
    if exclude_years:
        active &= (~yr.isin(list(exclude_years))).fillna(False).to_numpy(dtype=bool)
    return series.where(active, np.nan)


def _col_nonneg(
    sub: pd.DataFrame,
    col: str,
    *,
    min_year: int | None = None,
    max_year: int | None = None,
    exclude_years: Sequence[int] = (),
) -> pd.Series:
    s = col_nonneg(sub, col).astype("float64")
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


def _sum_by_group(
    sub: pd.DataFrame, group_cols: list[str], cols_map: Mapping[str, pd.Series]
) -> pd.DataFrame:
    return (
        sub[group_cols]
        .assign(**cols_map)
        .groupby(group_cols, as_index=False)[list(cols_map.keys())]
        .sum(min_count=1)
    )


def _index_by_year_state(
    df: pd.DataFrame,
    columns: Sequence[str],
    *,
    context: str,
) -> pd.DataFrame:
    """Project `columns` onto a canonical sorted unique ``(Year, State_Abbr)`` MultiIndex."""
    attrs = dict(df.attrs)
    if df.empty:
        empty_idx = pd.MultiIndex.from_arrays(
            [pd.Series([], dtype="int64"), pd.Series([], dtype="string")],
            names=["Year", "State_Abbr"],
        )
        out = pd.DataFrame(columns=list(columns), index=empty_idx)
        out.attrs.update(attrs)
        return out

    norm = normalize_year_state_keys(df, context=context, require_unique=True)
    norm["Year"] = norm["Year"].astype("int64")
    norm["State_Abbr"] = norm["State_Abbr"].astype("string")
    missing = [c for c in columns if c not in norm.columns]
    if missing:
        raise KeyError(f"{context} missing expected ratio column(s): {missing}")
    out = (
        norm.loc[:, ["Year", "State_Abbr", *columns]]
        .sort_values(["Year", "State_Abbr"], kind="mergesort")
        .set_index(["Year", "State_Abbr"])
    )
    out.attrs.update(attrs)
    return out


def _apply_active_sibling_joint_subset(
    sub: pd.DataFrame,
    gcols: list[str],
    denom: pd.Series,
    items: Sequence[tuple[str, pd.Series, pd.Series]],
    *,
    base_vzd: pd.Series | None = None,
    exempt_rows: pd.Series | None = None,
    min_coverage_share: float = MIN_COVERAGE_SHARE,
    active_year_masks: Mapping[str, pd.Series] | None = None,
    exclude_numer_gt_denom: bool = False,
) -> dict[str, tuple[pd.Series, pd.Series, pd.Series | None]]:
    """Intersect mutually exclusive partition siblings ONLY across independently publishable items.

    1. Evaluates each sibling independently via `compute_matched_coverage` (respecting any
       `active_year_masks`, `exempt_rows`, and explicit `-88`/`-99` numerator exclusions on
       non-exempt `base_vzd` rows) to determine publishable siblings per `(Year, State_Abbr)`.
    2. Treats a row as satisfied for an independently publishable sibling `i` ONLY when
       `numer[i].notna()`, so dual-publishable siblings share exact matched county denominators
       even when one sibling marks isolated counties `-88` (while non-publishable statutory `-88`
       siblings like NH/CT/NE/NC are already skipped via `(~pub) | sat`).
    3. Intersects rows (`denom > 0`) ONLY in groups where >= 2 siblings are independently
       publishable, keeping single-publishable-sibling state-years completely intact.
    4. On rows excluded from sibling `i` by cross-sibling intersection where `sent[i]` is `NaN`,
       propagates `-99` or `-88` (with precedence `-99 > -88`) from any active publishable sibling
       so `*_not_available_share` / `*_not_applicable_share` accurately report exclusion reasons.
    """
    d_f = _to_np_float(denom)
    ex = (
        exempt_rows.reindex(sub.index).fillna(False).astype("bool")
        if exempt_rows is not None
        else pd.Series(False, index=sub.index, dtype="bool")
    )
    active_masks: list[pd.Series] = []
    numers: list[pd.Series] = []
    sents: list[pd.Series] = []
    row_pubs: list[pd.Series] = []
    sats: list[pd.Series] = []

    for key, numer, sent in items:
        am = (
            active_year_masks[key].reindex(sub.index).fillna(False).astype("bool")
            if active_year_masks is not None and key in active_year_masks
            else pd.Series(True, index=sub.index, dtype="bool")
        )
        n_eff = _to_np_float(numer).where(am, np.nan)
        d_eff = d_f.where(am, np.nan)
        s_eff = _to_np_float(sent).where(am, np.nan)
        ex_eff = (ex & am).astype("bool")
        sent_excl = (n_eff.isna() & s_eff.isin([-88.0, -99.0]).fillna(False) & ~ex_eff).astype(
            "bool"
        )
        vzd_i = (
            (base_vzd & ~(n_eff > 0).fillna(False) & ~sent_excl & am)
            if base_vzd is not None
            else None
        )
        mc = compute_matched_coverage(
            sub,
            n_eff,
            d_eff,
            group_cols=gcols,
            verified_zero_denom=vzd_i,
            exempt_rows=ex_eff,
            numer_sentinel=s_eff,
            min_coverage_share=min_coverage_share,
            exclude_numer_gt_denom=exclude_numer_gt_denom,
        )
        active_masks.append(am)
        numers.append(n_eff)
        sents.append(s_eff)
        row_pubs.append((mc.row_meets_coverage_threshold & am).astype("bool"))
        sat_i = n_eff.notna() & ~(exclude_numer_gt_denom & mc.numer_gt_denom_anomaly)
        sats.append(sat_i.astype("bool"))

    n_pub = pd.Series(0, index=sub.index, dtype="int64")
    for pub in row_pubs:
        n_pub += pub.astype(np.int64)

    joint_ok = pd.Series(True, index=sub.index, dtype="bool")
    any_pub_sibling_99 = pd.Series(False, index=sub.index, dtype="bool")
    any_pub_sibling_88 = pd.Series(False, index=sub.index, dtype="bool")
    any_pub_pos_numer = pd.Series(False, index=sub.index, dtype="bool")
    for pub, sat, num, s_eff in zip(row_pubs, sats, numers, sents, strict=True):
        joint_ok &= (~pub) | sat
        any_pub_sibling_99 |= pub & (~sat) & (s_eff == -99.0)
        any_pub_sibling_88 |= pub & (~sat) & (s_eff == -88.0)
        any_pub_pos_numer |= pub & (num > 0).fillna(False)

    apply_joint = (n_pub >= 2) & (d_f > 0).fillna(False)

    out: dict[str, tuple[pd.Series, pd.Series, pd.Series | None]] = {}
    for (key, _, _), am, num, s_eff, pub in zip(
        items, active_masks, numers, sents, row_pubs, strict=True
    ):
        excluded = apply_joint & pub & (~joint_ok)
        n_out = num.where(~excluded, np.nan)
        s_out = s_eff.mask(excluded & s_eff.isna() & any_pub_sibling_88, -88.0)
        s_out = s_out.mask(excluded & s_eff.isna() & any_pub_sibling_99, -99.0)
        if base_vzd is None:
            vzd_out = None
        else:
            in_joint_grp = (n_pub >= 2) & pub
            other_anom = any_pub_pos_numer & in_joint_grp
            ex_eff = (ex & am).astype("bool")
            sent_excl = (num.isna() & s_eff.isin([-88.0, -99.0]).fillna(False) & ~ex_eff).astype(
                "bool"
            )
            vzd_out = (base_vzd & ~(num > 0).fillna(False) & ~other_anom & ~sent_excl & am).astype(
                "bool"
            )
        out[key] = (n_out, s_out, vzd_out)
    return out


def _merge_rate_specs(
    state_df: pd.DataFrame,
    sub: pd.DataFrame,
    group_cols: list[str],
    specs: Sequence[_RateSpec],
    min_coverage_share: float,
    *,
    default_fb: pd.Series | None = None,
) -> pd.DataFrame:
    """Compute and merge dual-coverage-gated matched state-year rates via shared builder."""
    out = state_df
    for sp in specs:
        vzd = (sp.vzd & ~(sp.numer > 0).fillna(False)) if sp.vzd is not None else None
        part = build_matched_state_rate(
            sub,
            group_cols,
            sp.name,
            sp.numer,
            sp.denom,
            coverage_weight=sp.w,
            zero_denom_kind=sp.zd_kind,
            verified_zero_denom=vzd,
            exempt_rows=sp.exempt,
            numer_sentinel=sp.sent,
            denom_sentinel=sp.denom_sent,
            fallback_sentinel_weight=sp.fb if sp.fb is not None else default_fb,
            min_coverage_share=min_coverage_share,
            scale=sp.scale,
            min_year=sp.min_year,
            max_year=sp.max_year,
            exclude_numer_gt_denom=sp.exclude_numer_gt_denom,
        )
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
        states = sub["State_Abbr"].tolist() if "State_Abbr" in sub.columns else [None] * len(sub)
        res = [
            classify_geo_resolution(code, st, jn)
            for code, st, jn in zip(
                sub["FIPSCode"].tolist(),
                states,
                sub["Jurisdiction_Name"].tolist(),
                strict=True,
            )
        ]
        is_fips = pd.Series(
            [r in {"statewide", "territory_statewide"} for r in res],
            index=sub.index,
            dtype="bool",
        )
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
    trans = col_nonneg(ts, "trans_tot").astype("float64")
    retrn = col_nonneg(ts, "retrn_tot").astype("float64")
    pos_trans = trans.notna() & (trans > 0)
    if "mail_trans_tot" in ts.columns:
        mail_trans = col_nonneg(ts, "mail_trans_tot").astype("float64")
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
    share = (
        safe_rate(agg["uocava_eq_mail_missing_retrn_count"], agg["uocava_pos_trans_jurisdictions"])
        .astype("float64")
        .fillna(0.0)
    )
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

    trans = col_nonneg(ts, "trans_tot").astype("float64")
    retrn = col_nonneg(ts, "retrn_tot").astype("float64")
    count = col_nonneg(ts, "count_tot").astype("float64")
    rej = col_nonneg(ts, "rej_tot").astype("float64")
    count_plus_rej = (count + rej).where(count.notna() & rej.notna())
    fpca_tot = col_nonneg(ts, "fpca_tot").astype("float64")
    fpca_rej = col_nonneg(ts, "fpca_rej_tot").astype("float64")
    fwab_rec = col_nonneg(ts, "fwab_rec_tot").astype("float64")
    fwab_count = col_nonneg(ts, "fwab_count_tot").astype("float64")
    fwab_rej = (
        _col_nonneg(ts, "fwab_rej_tot", min_year=2008, max_year=2022, exclude_years=(2018,))
        if "Year" in ts.columns
        else col_nonneg(ts, "fwab_rej_tot").astype("float64")
    )
    fwab_count_plus_rej = (fwab_count + fwab_rej).where(fwab_count.notna() & fwab_rej.notna())
    sub_df = pd.DataFrame(
        {c: col_nonneg(ts, c).astype("float64") for c, _ in _UOCAVA_REJ_SUBITEMS},
        index=ts.index,
    )
    sub_sum = sub_df.fillna(0.0).sum(axis=1).where(sub_df.notna().any(axis=1))
    checks = [
        *[(name, sub_df[c], rej) for c, name in _UOCAVA_REJ_SUBITEMS],
        ("rej_subitems_sum_gt_rej_tot", sub_sum, rej),
        ("count_gt_retrn_tot", count, retrn),
        ("rej_gt_retrn_tot", rej, retrn),
        ("count_plus_rej_gt_retrn_tot", count_plus_rej, retrn),
        ("retrn_gt_trans_tot", retrn, trans),
        ("fpca_rej_gt_fpca_tot", fpca_rej, fpca_tot),
        ("fwab_count_gt_fwab_rec", fwab_count, fwab_rec),
        ("fwab_rej_gt_fwab_rec", fwab_rej, fwab_rec),
        ("fwab_count_plus_rej_gt_fwab_rec", fwab_count_plus_rej, fwab_rec),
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
    years: Sequence[int] | None = (2020, 2022, 2024),
    min_coverage_share: float = MIN_COVERAGE_SHARE,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Compute state-year UOCAVA metrics and jurisdiction-level cross-item anomalies.

    Applies AL 2024 structural quarantine, dedicated statewide UOCAVA unit coverage (Maine
    `UOCAVA-ME`), strict verified-zero -77 exemption (never failing open on NaN), and cross-item
    anomaly auditing. Jurisdiction cross-item anomalies (e.g. Harris TX `rej_late_tot > rej_tot`)
    are retained in raw EAVS state sums and rates to preserve published EAC totals while surfaced
    in `anomalies_df` and `uocava_cross_item_anomaly_count`.
    """
    sub, sentinels = _filter_ts_and_sentinels(ts, sentinels, years)
    if sub.empty:
        return pd.DataFrame(), detect_uocava_cross_item_anomalies(sub)

    gcols = _group_cols_for(sub)
    sent_cols = (
        "trans_tot",
        "retrn_tot",
        "count_tot",
        "rej_tot",
        "rej_late_tot",
        "rej_sign_tot",
        "fpca_tot",
        "fpca_rej_tot",
    )
    sent = {c: _col_sentinel(sub, c, sentinels) for c in sent_cols}
    trans = col_nonneg(sub, "trans_tot").astype("float64")
    retrn = col_nonneg(sub, "retrn_tot").astype("float64")
    count = col_nonneg(sub, "count_tot").astype("float64")
    rej = col_nonneg(sub, "rej_tot").astype("float64")
    rej_late = col_nonneg(sub, "rej_late_tot").astype("float64")
    rej_sign = col_nonneg(sub, "rej_sign_tot").astype("float64")
    fpca_tot = col_nonneg(sub, "fpca_tot").astype("float64")
    fpca_rej = col_nonneg(sub, "fpca_rej_tot").astype("float64")
    exempt = _uocava_statewide_unit_exempt_mask(
        sub, gcols, trans, col_nonneg(sub, "regist_tot").astype("float64")
    )
    has_exempt = (
        exempt.groupby([sub[c] for c in gcols], dropna=False)
        .transform("any")
        .fillna(False)
        .astype("bool")
    )

    quarantine_df = detect_uocava_structural_quarantine(sub)
    anomalies_df = detect_uocava_cross_item_anomalies(sub)
    raw_sums = {
        f"{c}_raw": (
            _col_nonneg(sub, c, min_year=2008, max_year=2022, exclude_years=(2018,))
            if c == "fwab_rej_tot"
            else col_nonneg(sub, c).astype("float64")
        )
        for c in _UOCAVA_RAW_SUM_COLS
    }
    state_df = _sum_by_group(sub, gcols, raw_sums).merge(quarantine_df, on=gcols, how="left")

    z_tr, z_fpca = (trans == 0), (fpca_tot == 0)
    z_ret = z_tr | (retrn == 0)
    z_rej = z_ret | (rej == 0)

    # Intersect mutually exclusive returned-ballot dispositions (counted + rejected) ONLY in
    # state-years where both siblings are independently publishable (e.g. CA 2020), preserving
    # single-publishable-sibling states (e.g. ID 2022, MP/PR/VI 2020) and propagating -99.
    uoc_joint = _apply_active_sibling_joint_subset(
        sub,
        gcols,
        retrn,
        [("count", count, sent["count_tot"]), ("rej", rej, sent["rej_tot"])],
        base_vzd=z_ret,
        exempt_rows=exempt,
        min_coverage_share=min_coverage_share,
    )
    count_joint, s_count_joint, z_count_joint = uoc_joint["count"]
    rej_joint, s_rej_joint, z_rej_joint = uoc_joint["rej"]

    # Intersect mutually exclusive rejection-reason shares (late + signature) ONLY when both
    # siblings are independently publishable, eliminating mismatched county denominators across
    # partial-reporting state-years while propagating -99 sentinels.
    uoc_rej_joint = _apply_active_sibling_joint_subset(
        sub,
        gcols,
        rej,
        [
            ("rej_late", rej_late, sent["rej_late_tot"]),
            ("rej_sign", rej_sign, sent["rej_sign_tot"]),
        ],
        base_vzd=z_rej,
        exempt_rows=exempt,
        min_coverage_share=min_coverage_share,
    )
    rej_late_joint, s_rej_late_joint, z_rej_late_joint = uoc_rej_joint["rej_late"]
    rej_sign_joint, s_rej_sign_joint, z_rej_sign_joint = uoc_rej_joint["rej_sign"]

    specs = (
        _RateSpec(
            "uocava_return_rate",
            retrn,
            trans,
            vzd=z_tr,
            exempt=exempt,
            sent=sent["retrn_tot"],
            denom_sent=sent["trans_tot"],
        ),
        _RateSpec(
            "uocava_count_rate",
            count_joint,
            retrn,
            vzd=z_count_joint,
            exempt=exempt,
            sent=s_count_joint,
            denom_sent=sent["retrn_tot"],
        ),
        _RateSpec(
            "uocava_rejection_rate",
            rej_joint,
            retrn,
            vzd=z_rej_joint,
            exempt=exempt,
            sent=s_rej_joint,
            denom_sent=sent["retrn_tot"],
        ),
        _RateSpec(
            "uocava_late_rejection_share",
            rej_late_joint,
            rej,
            vzd=z_rej_late_joint,
            exempt=exempt,
            sent=s_rej_late_joint,
            denom_sent=sent["rej_tot"],
        ),
        _RateSpec(
            "uocava_signature_rejection_share",
            rej_sign_joint,
            rej,
            vzd=z_rej_sign_joint,
            exempt=exempt,
            sent=s_rej_sign_joint,
            denom_sent=sent["rej_tot"],
        ),
        _RateSpec(
            "fpca_rejection_rate",
            fpca_rej,
            fpca_tot,
            vzd=z_fpca,
            exempt=exempt,
            sent=sent["fpca_rej_tot"],
            denom_sent=sent["fpca_tot"],
        ),
    )
    state_df = _merge_rate_specs(
        state_df,
        sub,
        gcols,
        specs,
        min_coverage_share,
        default_fb=trans.where(has_exempt, np.nan),
    )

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

    # Non-destructive QA flag: preserve raw UOCAVA rates while flagging any individual
    # unit-interval rate > 1.0 OR partition sum > 1.0 (e.g., AR 2020, UT 2022, AZ 2022).
    # Keep pd.NA when ALL UOCAVA rates are NULL (e.g., structurally quarantined AL 2024).
    uocava_raw_flag = (
        _any_rate_exceeds_one(state_df, _UOCAVA_UNIT_INTERVAL_RATES)
        | _partition_sum_exceeds_one(state_df, ("uocava_count_rate", "uocava_rejection_rate"))
        | _partition_sum_exceeds_one(
            state_df, ("uocava_late_rejection_share", "uocava_signature_rejection_share")
        )
    )
    uocava_present = [c for c in _UOCAVA_UNIT_INTERVAL_RATES if c in state_df.columns]
    uocava_any_obs = (
        state_df[uocava_present].notna().any(axis=1)
        if uocava_present
        else pd.Series(False, index=state_df.index, dtype="bool")
    )
    state_df["uocava_rate_exceeds_one_flag"] = uocava_raw_flag.astype("boolean").where(
        uocava_any_obs, pd.NA
    )

    anom_cols = ("uocava_cross_item_anomaly_count", "uocava_cross_item_anomaly_jurisdictions")
    if anomalies_df.empty:
        for col in anom_cols:
            state_df[col] = np.int64(0)
    else:
        akeys = [c for c in gcols if c in anomalies_df.columns]
        j_id = pd.Series(pd.NA, index=anomalies_df.index, dtype="string")
        for cand in ("eavs_row_id", "FIPSCode", "Jurisdiction_Name"):
            if cand in anomalies_df.columns:
                vals = anomalies_df[cand].astype("string").str.strip()
                j_id = j_id.fillna(vals.mask(vals == "", pd.NA))
        row_fallback = pd.Series(
            [f"__row_{i}" for i in range(len(anomalies_df))],
            index=anomalies_df.index,
            dtype="string",
        )
        anom_with_j = anomalies_df[akeys].assign(_j_id=j_id.fillna(row_fallback))
        grp = anom_with_j.groupby(akeys, as_index=False)
        acnt = grp.size().rename(columns={"size": anom_cols[0]})
        acnt[anom_cols[1]] = grp["_j_id"].nunique()["_j_id"]
        state_df = state_df.merge(acnt, on=akeys, how="left")
        for col in anom_cols:
            state_df[col] = state_df[col].fillna(0).astype(np.int64)
    return state_df, anomalies_df


def compute_mail_curing_metrics(
    ts: pd.DataFrame,
    *,
    sentinels: pd.DataFrame | None = None,
    years: Sequence[int] | None = (2022, 2024),
    min_coverage_share: float = MIN_COVERAGE_SHARE,
) -> pd.DataFrame:
    """Compute cycle-guarded state-year mail ballot curing metrics (2022/2024)."""
    sub, sentinels = _filter_ts_and_sentinels(ts, sentinels, years)
    if sub.empty:
        return pd.DataFrame()

    gcols = _group_cols_for(sub)
    s_tot = _col_sentinel(sub, "mail_cure_tot", sentinels, min_year=2024)
    s_cnt = _col_sentinel(sub, "mail_cure_count", sentinels, min_year=2022)
    s_mail_ret = _col_sentinel(sub, "mail_ret", sentinels)
    eff_cnt = _propagate_parent_not_applicable(s_cnt, s_tot)
    eff_rej = _propagate_parent_not_applicable(
        _col_sentinel(sub, "mail_cure_rej", sentinels, min_year=2024), s_tot
    )
    cure_tot = _col_nonneg(sub, "mail_cure_tot", min_year=2024)
    cure_cnt = _col_nonneg(sub, "mail_cure_count", min_year=2022)
    cure_rej = _col_nonneg(sub, "mail_cure_rej", min_year=2024)
    mail_ret = col_nonneg(sub, "mail_ret").astype("float64")
    fb_w = fallback_weight(sub, gcols, ("mail_ret", "regist_tot", "turnout_tot"))

    # Intersect mutually exclusive cure disposition shares (success + rejection) ONLY when both
    # siblings are independently publishable in 2024+ (e.g. HI 2024), preserving single-sibling
    # publishable states (e.g. IN 2024 mail_cure_rejection_rate) and propagating -99 sentinels.
    yr_num = pd.to_numeric(sub["Year"], errors="coerce")
    is_2024_plus = (yr_num >= 2024).fillna(False).astype("bool")
    cure_joint = _apply_active_sibling_joint_subset(
        sub,
        gcols,
        cure_tot,
        [("cure_cnt", cure_cnt, eff_cnt), ("cure_rej", cure_rej, eff_rej)],
        base_vzd=(cure_tot == 0),
        min_coverage_share=min_coverage_share,
        active_year_masks={"cure_cnt": is_2024_plus, "cure_rej": is_2024_plus},
        exclude_numer_gt_denom=True,
    )
    cure_cnt_joint, eff_cnt_joint, cure_cnt_vzd = cure_joint["cure_cnt"]
    cure_rej_joint, eff_rej_joint, cure_rej_vzd = cure_joint["cure_rej"]

    state_df = _sum_by_group(
        sub,
        gcols,
        {"mail_cure_tot": cure_tot, "mail_cure_count": cure_cnt, "mail_cure_rej": cure_rej},
    )
    specs = (
        _RateSpec(
            "mail_cure_success_rate",
            cure_cnt_joint,
            cure_tot,
            vzd=cure_cnt_vzd,
            sent=eff_cnt_joint,
            denom_sent=s_tot,
            min_year=2024,
            exclude_numer_gt_denom=True,
        ),
        _RateSpec(
            "mail_cure_rejection_rate",
            cure_rej_joint,
            cure_tot,
            vzd=cure_rej_vzd,
            sent=eff_rej_joint,
            denom_sent=s_tot,
            min_year=2024,
            exclude_numer_gt_denom=True,
        ),
        _RateSpec(
            "cured_share_of_returned_mail",
            cure_cnt,
            mail_ret,
            zd_kind="mail",
            sent=eff_cnt,
            denom_sent=s_mail_ret,
            min_year=2022,
            exclude_numer_gt_denom=True,
        ),
    )
    state_df = _merge_rate_specs(state_df, sub, gcols, specs, min_coverage_share, default_fb=fb_w)
    primary = s_tot.where(pd.to_numeric(sub["Year"], errors="coerce") >= 2024, s_cnt)
    cure_sent = weighted_sentinel_shares(sub, gcols, primary, fb_w).rename(
        columns={
            "not_available_share": "mail_cure_not_available_share",
            "not_applicable_share": "mail_cure_not_applicable_share",
        }
    )
    inactive_2022 = pd.to_numeric(cure_sent["Year"], errors="coerce") < 2022
    for col in ("mail_cure_not_available_share", "mail_cure_not_applicable_share"):
        cure_sent[col] = cure_sent[col].mask(inactive_2022, np.nan)
    out = state_df.merge(cure_sent, on=gcols, how="left")
    out["mail_cure_share_sum_exceeds_one_flag"] = _partition_sum_exceeds_one(
        out, ("mail_cure_success_rate", "mail_cure_rejection_rate")
    )
    return out


def compute_dropbox_metrics(
    ts: pd.DataFrame,
    *,
    sentinels: pd.DataFrame | None = None,
    years: Sequence[int] | None = (2022, 2024),
    min_coverage_share: float = MIN_COVERAGE_SHARE,
) -> pd.DataFrame:
    """Compute cycle-guarded state-year ballot drop box metrics (active 2022+; -66 in 2020)."""
    sub, sentinels = _filter_ts_and_sentinels(ts, sentinels, years)
    if sub.empty:
        return pd.DataFrame()

    gcols = _group_cols_for(sub)
    s_ret = _col_sentinel(sub, "mail_ret_dropbox_tot", sentinels, min_year=2022)
    s_tot = _col_sentinel(sub, "dropbox_tot", sentinels, min_year=2022)
    s_mail_ret = _col_sentinel(sub, "mail_ret", sentinels)
    s_reg = _col_sentinel(sub, "regist_tot", sentinels)
    db_tot = _col_nonneg(sub, "dropbox_tot", min_year=2022)
    db_ret = _col_nonneg(sub, "mail_ret_dropbox_tot", min_year=2022)
    mail_ret = col_nonneg(sub, "mail_ret").astype("float64")
    regist_tot = col_nonneg(sub, "regist_tot").astype("float64")
    fb_mail = fallback_weight(sub, gcols, ("mail_ret", "regist_tot", "turnout_tot"))
    fb_reg = fallback_weight(sub, gcols, ("regist_tot", "turnout_tot"))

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
            denom_sent=s_mail_ret,
            fb=fb_mail,
            min_year=2022,
            exclude_numer_gt_denom=True,
        ),
        _RateSpec(
            "dropboxes_per_100k_registered",
            db_tot,
            regist_tot,
            sent=s_tot,
            denom_sent=s_reg,
            fb=fb_reg,
            scale=100_000.0,
            min_year=2022,
        ),
    )
    return _merge_rate_specs(state_df, sub, gcols, specs, min_coverage_share)


def _join_policy_survey_eric(notices_df: pd.DataFrame, policy_survey: pd.DataFrame) -> pd.DataFrame:
    """Left-join audited ERIC context columns from `policy_survey` onto `(Year, State_Abbr)`."""
    if not {"Year", "State_Abbr"}.issubset(policy_survey.columns):
        normalize_year_state_keys(policy_survey, context="policy_survey", require_unique=True)
    eric_cols = [c for c in _POLICY_SURVEY_ERIC_COLS if c in policy_survey.columns]
    if not eric_cols:
        raise ValueError(
            "policy_survey must include at least one ERIC column from "
            f"{list(_POLICY_SURVEY_ERIC_COLS)}."
        )

    right = normalize_year_state_keys(
        policy_survey.loc[:, ["Year", "State_Abbr", *eric_cols]],
        context="policy_survey",
        require_unique=True,
    ).rename(columns={"Year": "_eric_y", "State_Abbr": "_eric_st"})
    left_keys = normalize_year_state_keys(
        notices_df.loc[:, ["Year", "State_Abbr"]],
        context="confirmation_notices",
        require_unique=False,
    )
    merged = (
        notices_df.assign(_eric_y=left_keys["Year"], _eric_st=left_keys["State_Abbr"])
        .merge(
            right[["_eric_y", "_eric_st", *eric_cols]],
            on=["_eric_y", "_eric_st"],
            how="left",
            validate="many_to_one",
        )
        .drop(columns=["_eric_y", "_eric_st"])
    )
    if len(merged) != len(notices_df):
        raise RuntimeError(
            f"Policy Survey ERIC join changed row count: {len(notices_df)} -> {len(merged)}"
        )
    return merged


def _build_confirmation_notice_reasons(
    sub: pd.DataFrame,
    gcols: list[str],
    min_coverage_share: float,
    *,
    sentinels: pd.DataFrame | None = None,
    denom_sent: pd.Series | None = None,
    fallback_sentinel_weight: pd.Series | None = None,
) -> pd.DataFrame:
    """Emit the 12 2024+ confirmation-notice reason breakdowns in long format."""
    out_cols = [*gcols, *_NOTICE_REASONS_METRIC_COLS]
    yr_num = pd.to_numeric(sub["Year"], errors="coerce")
    sub_2024 = sub[yr_num >= 2024].copy()
    if sub_2024.empty:
        empty = pd.DataFrame(columns=out_cols)
        empty.attrs["methodology_note"] = LIST_MAINTENANCE_METHODOLOGY_NOTE
        return empty
    years_2024 = sorted(
        pd.to_numeric(sub_2024["Year"], errors="coerce").dropna().astype(int).unique().tolist()
    )
    sentinels_2024 = filter_sentinel_ledger_by_years(sentinels, years_2024)

    c_tot = col_nonneg(sub_2024, "confnotc_tot").astype("float64")
    d_sent = (
        denom_sent.reindex(sub_2024.index)
        if denom_sent is not None
        else _col_sentinel(sub_2024, "confnotc_tot", sentinels_2024)
    )
    fb_w = (
        fallback_sentinel_weight.reindex(sub_2024.index)
        if fallback_sentinel_weight is not None
        else fallback_weight(sub_2024, gcols, ("regist_tot", "turnout_tot"))
    )
    frames: list[pd.DataFrame] = []
    for reason_key, reason_label, src in CONFRSN_SPECS:
        r_vals = extract_value(sub_2024, src).astype("float64")
        if isinstance(src, str):
            raw_n_sent = _col_sentinel(sub_2024, src, sentinels_2024)
        else:
            raw_n_sent = combine_multi_slot_sentinels(
                [_col_sentinel(sub_2024, c, sentinels_2024) for c in src],
                r_vals,
            )
        n_sent = _propagate_parent_not_applicable(raw_n_sent, d_sent)

        counts = _sum_by_group(sub_2024, gcols, {"count": r_vals})
        vzd = (c_tot == 0) & ~(r_vals > 0)
        rate_df = build_matched_state_rate(
            sub_2024,
            gcols,
            "share_of_notices",
            r_vals,
            c_tot,
            verified_zero_denom=vzd,
            numer_sentinel=n_sent,
            denom_sentinel=d_sent,
            fallback_sentinel_weight=fb_w,
            min_coverage_share=min_coverage_share,
            min_year=2024,
        ).rename(
            columns={
                "share_of_notices_coverage_share": "coverage_share",
                "share_of_notices_metric_coverage_share": "metric_coverage_share",
                "share_of_notices_voter_base_coverage_share": "voter_base_coverage_share",
                "share_of_notices_reporting_jurisdictions": "reporting_jurisdictions",
                "share_of_notices_not_available_share": "not_available_share",
                "share_of_notices_not_applicable_share": "not_applicable_share",
            }
        )
        part = rate_df.merge(counts, on=gcols, how="left")
        part["reason_key"] = reason_key
        part["reason_label"] = reason_label
        part["meets_coverage_threshold"] = (
            part["coverage_share"].notna() & (part["coverage_share"] >= min_coverage_share)
        ).astype("bool")
        frames.append(part)

    reasons_df = (
        pd.concat(frames, ignore_index=True)
        .sort_values(["Year", "State_Abbr", "reason_key"], kind="mergesort")
        .reset_index(drop=True)
    )
    gkeys = [reasons_df[c] for c in gcols]
    has_any = reasons_df["share_of_notices"].notna().groupby(gkeys, dropna=False).transform("any")
    sum_shares = (
        reasons_df["share_of_notices"].fillna(0.0).groupby(gkeys, dropna=False).transform("sum")
    )
    reasons_df["confrsn_sum_gt_one_flag"] = (
        (has_any & (sum_shares > 1.0 + 1e-9)).fillna(False).astype("bool")
    )
    reasons_df["reason_key"] = reasons_df["reason_key"].astype("string")
    reasons_df["reason_label"] = reasons_df["reason_label"].astype("string")
    reasons_df = reasons_df[out_cols]
    reasons_df.attrs["methodology_note"] = LIST_MAINTENANCE_METHODOLOGY_NOTE
    return reasons_df


def _build_confirmation_notice_state_df(
    sub: pd.DataFrame,
    gcols: list[str],
    min_coverage_share: float,
    *,
    sentinels: pd.DataFrame | None = None,
    policy_survey: pd.DataFrame | None = None,
    include_eric: bool = True,
) -> tuple[pd.DataFrame, pd.Series, pd.Series]:
    """Build state-year confirmation-notice ratios plus shared denominator sentinel & fallback."""
    reg_tot = col_nonneg(sub, "regist_tot").astype("float64")
    reg_actv = col_nonneg(sub, "regist_actv").astype("float64")
    c_tot = col_nonneg(sub, "confnotc_tot").astype("float64")
    c_udel = col_nonneg(sub, "confnotc_udeliv").astype("float64")
    c_unret = col_nonneg(sub, "confnotc_unret").astype("float64")
    c_nochg = col_nonneg(sub, "confnotc_nochange").astype("float64")
    c_upd = _col_nonneg(sub, "confnotc_update", min_year=2024)

    state_df = _sum_by_group(
        sub,
        gcols,
        {
            "confnotc_tot": c_tot,
            "confnotc_udeliv": c_udel,
            "confnotc_unret": c_unret,
            "confnotc_nochange": c_nochg,
            "confnotc_update": c_upd,
            "confnotc_invalid": col_nonneg(sub, "confnotc_invalid").astype("float64"),
        },
    )
    s_tot = _col_sentinel(sub, "confnotc_tot", sentinels)
    s_reg = _col_sentinel(sub, "regist_tot", sentinels)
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
    fb_w = fallback_weight(sub, gcols, ("regist_tot", "turnout_tot"))

    # Intersect mutually exclusive confirmation-notice disposition shares ONLY across active
    # independently publishable siblings in each (Year, State_Abbr) (e.g. OH 2024 across all 4
    # outcomes), preserving states that report a valid subset of outcomes and propagating -99.
    yr_num = pd.to_numeric(sub["Year"], errors="coerce")
    conf_joint = _apply_active_sibling_joint_subset(
        sub,
        gcols,
        c_tot,
        [
            ("c_unret", c_unret, s_unret),
            ("c_udel", c_udel, s_udel),
            ("c_nochg", c_nochg, s_nochg),
            ("c_upd", c_upd, s_upd),
        ],
        base_vzd=(c_tot == 0),
        min_coverage_share=min_coverage_share,
        active_year_masks={"c_upd": (yr_num >= 2024).fillna(False).astype("bool")},
    )
    c_unret_joint, s_unret_joint, vzd_unret = conf_joint["c_unret"]
    c_udel_joint, s_udel_joint, vzd_udel = conf_joint["c_udel"]
    c_nochg_joint, s_nochg_joint, vzd_nochg = conf_joint["c_nochg"]
    c_upd_joint, s_upd_joint, vzd_upd = conf_joint["c_upd"]

    specs: list[_RateSpec] = [
        _RateSpec("confnotc_rate_of_registered", c_tot, reg_tot, sent=s_tot, denom_sent=s_reg),
        _RateSpec(
            "confnotc_unreturned_share",
            c_unret_joint,
            c_tot,
            vzd=vzd_unret,
            sent=s_unret_joint,
            denom_sent=s_tot,
        ),
        _RateSpec(
            "confnotc_undeliverable_share",
            c_udel_joint,
            c_tot,
            vzd=vzd_udel,
            sent=s_udel_joint,
            denom_sent=s_tot,
        ),
        _RateSpec(
            "confnotc_update_share",
            c_upd_joint,
            c_tot,
            vzd=vzd_upd,
            sent=s_upd_joint,
            denom_sent=s_tot,
            min_year=2024,
        ),
        _RateSpec(
            "confnotc_nochange_share",
            c_nochg_joint,
            c_tot,
            vzd=vzd_nochg,
            sent=s_nochg_joint,
            denom_sent=s_tot,
        ),
        _RateSpec("active_share_of_registered", reg_actv, reg_tot, sent=s_actv, denom_sent=s_reg),
    ]
    notices_state = _merge_rate_specs(
        state_df, sub, gcols, specs, min_coverage_share, default_fb=fb_w
    )
    notices_state["confnotc_share_sum_exceeds_one_flag"] = _any_rate_exceeds_one(
        notices_state, _CONFNOTC_OUTCOME_SHARES
    ) | _partition_sum_exceeds_one(notices_state, _CONFNOTC_OUTCOME_SHARES)
    if include_eric:
        if policy_survey is not None and not policy_survey.empty:
            notices_state = _join_policy_survey_eric(notices_state, policy_survey)
        else:
            eric_years = (
                pd.to_numeric(notices_state["Year"], errors="coerce")
                .dropna()
                .astype(int)
                .unique()
                .tolist()
            )
            eric_states = (
                notices_state["State_Abbr"]
                .astype("string")
                .str.strip()
                .str.upper()
                .dropna()
                .unique()
                .tolist()
            )
            eric_df = derive_eric_cycle_membership(years=eric_years, states=eric_states)
            notices_state = _join_policy_survey_eric(notices_state, eric_df)
    notices_state.attrs["methodology_note"] = LIST_MAINTENANCE_METHODOLOGY_NOTE
    return notices_state, s_tot, fb_w


def compute_confirmation_notice_metrics(
    ts: pd.DataFrame,
    *,
    sentinels: pd.DataFrame | None = None,
    policy_survey: pd.DataFrame | None = None,
    years: Sequence[int] | None = (2020, 2022, 2024),
    min_coverage_share: float = MIN_COVERAGE_SHARE,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Compute neutral state-year NVRA confirmation-notice metrics and long 2024+ reason breakdowns.

    Returns ``(notices_state, notice_reasons_state)`` where:
    - ``notices_state`` holds core confirmation-notice counts, shares, coverage, sentinel shares,
      and optional audited ERIC membership context joined from ``policy_survey`` on
      ``(Year, State_Abbr)`` (without the 60+ sparse 2024-only ``confrsn_*`` wide columns).
    - ``notice_reasons_state`` holds the 12 2024+ confirmation-notice reason breakdowns in long
      format (``reason_key``, ``reason_label``, ``count``, ``share_of_notices``, coverage, and
      ``meets_coverage_threshold``).

    Always attaches ``LIST_MAINTENANCE_METHODOLOGY_NOTE`` (Huber et al. 2021; Stewart 2018/2019).
    """
    sub, sentinels = _filter_ts_and_sentinels(ts, sentinels, years)
    gcols = _group_cols_for(sub) if not sub.empty else ["State_Full", "State_Abbr", "Year"]
    if sub.empty:
        out = pd.DataFrame()
        out.attrs["methodology_note"] = LIST_MAINTENANCE_METHODOLOGY_NOTE
        reasons_empty = pd.DataFrame(columns=[*gcols, *_NOTICE_REASONS_METRIC_COLS])
        reasons_empty.attrs["methodology_note"] = LIST_MAINTENANCE_METHODOLOGY_NOTE
        return out, reasons_empty

    notices_state, s_tot, fb_w = _build_confirmation_notice_state_df(
        sub,
        gcols,
        min_coverage_share,
        sentinels=sentinels,
        policy_survey=policy_survey,
        include_eric=True,
    )
    notice_reasons_state = _build_confirmation_notice_reasons(
        sub,
        gcols,
        min_coverage_share,
        sentinels=sentinels,
        denom_sent=s_tot,
        fallback_sentinel_weight=fb_w,
    )
    return notices_state, notice_reasons_state


def compute_sdr_metrics(
    ts: pd.DataFrame,
    *,
    sentinels: pd.DataFrame | None = None,
    years: Sequence[int] | None = (2020, 2022, 2024),
    min_coverage_share: float = MIN_COVERAGE_SHARE,
) -> pd.DataFrame:
    """Compute state-year Same-Day Registration (SDR) metrics preserving -99 vs -88."""
    sub, sentinels = _filter_ts_and_sentinels(ts, sentinels, years)
    if sub.empty:
        return pd.DataFrame()

    gcols = _group_cols_for(sub)
    s_tot = _col_sentinel(sub, "sdr_tot", sentinels)
    s_turn = _col_sentinel(sub, "turnout_tot", sentinels)
    eff_ed = _propagate_parent_not_applicable(_col_sentinel(sub, "sdr_ed", sentinels), s_tot)
    eff_noed = _propagate_parent_not_applicable(
        _col_sentinel(sub, "sdr_noed", sentinels, min_year=2020), s_tot
    )
    sdr_tot = col_nonneg(sub, "sdr_tot").astype("float64")
    sdr_ed = col_nonneg(sub, "sdr_ed").astype("float64")
    sdr_noed = _col_nonneg(sub, "sdr_noed", min_year=2020)
    turnout_tot = col_nonneg(sub, "turnout_tot").astype("float64")
    fb_w = fallback_weight(sub, gcols, ("turnout_tot", "regist_tot"))

    # Intersect Election Day / non-Election Day SDR shares ONLY when both siblings are
    # independently publishable (e.g. WY 2020, CA 2020/2022, IL 2022), keeping Election-Day-only
    # (NH/CT) and early-voting-only (NE/NC) statutory -88 states completely intact.
    yr_num = pd.to_numeric(sub["Year"], errors="coerce")
    sdr_joint = _apply_active_sibling_joint_subset(
        sub,
        gcols,
        sdr_tot,
        [("sdr_ed", sdr_ed, eff_ed), ("sdr_noed", sdr_noed, eff_noed)],
        base_vzd=(sdr_tot == 0),
        min_coverage_share=min_coverage_share,
        active_year_masks={"sdr_noed": (yr_num >= 2020).fillna(False).astype("bool")},
    )
    sdr_ed_joint, eff_ed_joint, sdr_ed_vzd = sdr_joint["sdr_ed"]
    sdr_noed_joint, eff_noed_joint, sdr_noed_vzd = sdr_joint["sdr_noed"]

    state_df = _sum_by_group(
        sub, gcols, {"sdr_tot": sdr_tot, "sdr_ed": sdr_ed, "sdr_noed": sdr_noed}
    )
    specs = (
        _RateSpec("sdr_share_of_turnout", sdr_tot, turnout_tot, sent=s_tot, denom_sent=s_turn),
        _RateSpec(
            "sdr_election_day_share",
            sdr_ed_joint,
            sdr_tot,
            vzd=sdr_ed_vzd,
            sent=eff_ed_joint,
            denom_sent=s_tot,
        ),
        _RateSpec(
            "sdr_non_election_day_share",
            sdr_noed_joint,
            sdr_tot,
            vzd=sdr_noed_vzd,
            sent=eff_noed_joint,
            denom_sent=s_tot,
            min_year=2020,
        ),
    )
    state_df = _merge_rate_specs(state_df, sub, gcols, specs, min_coverage_share, default_fb=fb_w)
    sdr_sent = weighted_sentinel_shares(sub, gcols, s_tot, fb_w).rename(
        columns={
            "not_available_share": "sdr_not_available_share",
            "not_applicable_share": "sdr_not_applicable_share",
        }
    )
    out = state_df.merge(sdr_sent, on=gcols, how="left")
    # Non-destructive QA flag: preserve raw SDR shares while flagging either any individual
    # share > 1.0 (e.g., VT 2024 sdr_election_day_share=1.0002) OR partition sum
    # (sdr_election_day_share + sdr_non_election_day_share) > 1.0 (e.g., IL 2024 1.0609).
    # Keep pd.NA when ALL SDR rates are NULL.
    sdr_raw_flag = _any_rate_exceeds_one(
        out, _SDR_UNIT_INTERVAL_RATES
    ) | _partition_sum_exceeds_one(out, ("sdr_election_day_share", "sdr_non_election_day_share"))
    sdr_present = [c for c in _SDR_UNIT_INTERVAL_RATES if c in out.columns]
    sdr_any_obs = (
        out[sdr_present].notna().any(axis=1)
        if sdr_present
        else pd.Series(False, index=out.index, dtype="bool")
    )
    out["sdr_rate_exceeds_one_flag"] = sdr_raw_flag.astype("boolean").where(sdr_any_obs, pd.NA)
    return out


def _compute_in_person_turnout(
    sub: pd.DataFrame, *, sentinels: pd.DataFrame | None = None
) -> tuple[pd.Series, pd.Series]:
    """Compute in-person turnout (`turnout_ed + turnout_ev`) and its combined EAC sentinel.

    - Both `turnout_ed` and `turnout_ev` non-null -> `turnout_ed + turnout_ev`.
    - `turnout_ed` non-null and `turnout_ev` null -> `turnout_ed` ONLY when `turnout_ev`'s
      sentinel (raw or from sentinel ledger) is explicitly `-88` (Does not apply) or `-77`
      (Valid skip); NEVER when `-99` (Data not available) or blank/unreported.
    - `turnout_ed` null and `turnout_ev` non-null -> `turnout_ev` ONLY when `turnout_ed`'s
      sentinel (raw or from sentinel ledger) is explicitly `-88` or `-77` (e.g., all-mail
      jurisdictions); otherwise `NaN` so missing Election Day turnout fails closed.
    - Combined sentinel (evaluated on rows where in-person turnout is `NaN`): `-99` if either
      `turnout_ed` or `turnout_ev` is `-99`, else `-88` when both are inapplicable/skipped with
      at least one `-88`.
    """
    ed = col_nonneg(sub, "turnout_ed").astype("float64")
    ev = col_nonneg(sub, "turnout_ev").astype("float64")
    sent_ed = _col_sentinel(sub, "turnout_ed", sentinels)
    sent_ev = _col_sentinel(sub, "turnout_ev", sentinels)
    ed_is_na_sent = sent_ed.isin([-88.0, -77.0])
    ev_is_na_sent = sent_ev.isin([-88.0, -77.0])

    both = ed.notna() & ev.notna()
    ed_only_ok = ed.notna() & ev.isna() & ev_is_na_sent
    ev_only_ok = ed.isna() & ev.notna() & ed_is_na_sent

    out = pd.Series(np.nan, index=sub.index, dtype="float64")
    out = out.mask(both, ed + ev)
    out = out.mask(ed_only_ok, ed)
    out = out.mask(ev_only_ok, ev)

    comb_sent = pd.Series(np.nan, index=sub.index, dtype="float64")
    both_inappl = (
        ((sent_ed == -88.0) & ev_is_na_sent) | ((sent_ev == -88.0) & ed_is_na_sent)
    ).fillna(False)
    any_dna = ((sent_ed == -99.0) | (sent_ev == -99.0)).fillna(False)
    comb_sent = comb_sent.mask(both_inappl, -88.0)
    comb_sent = comb_sent.mask(any_dna, -99.0)
    comb_sent = comb_sent.where(out.isna(), np.nan)
    return out, comb_sent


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
    years: Sequence[int] | None = (2020, 2022, 2024),
    min_coverage_share: float = MIN_COVERAGE_SHARE,
) -> pd.DataFrame:
    """Compute state-year poll worker, paperless DRE, and electronic poll book metrics."""
    sub, sentinels = _filter_ts_and_sentinels(ts, sentinels, years)
    if sub.empty:
        return pd.DataFrame()

    gcols = _group_cols_for(sub)
    s_pw = _col_sentinel(sub, "pworker_tot", sentinels)
    s_new = _col_sentinel(sub, "pworker_new", sentinels, min_year=2022)
    s_dre = _col_sentinel(sub, "drenovvpat_use", sentinels)
    s_epb = _col_sentinel(sub, "epb_use", sentinels, min_year=2024)
    s_reg = _col_sentinel(sub, "regist_tot", sentinels)
    s_turn = _col_sentinel(sub, "turnout_tot", sentinels)

    reg_tot = col_nonneg(sub, "regist_tot").astype("float64")
    turnout_tot = col_nonneg(sub, "turnout_tot").astype("float64")
    in_person, s_in_person = _compute_in_person_turnout(sub, sentinels=sentinels)
    pw_tot = col_nonneg(sub, "pworker_tot").astype("float64")
    pw_new = _col_nonneg(sub, "pworker_new", min_year=2022)
    dre_use = (
        col_nonneg(sub, "drenovvpat_use")
        .astype("float64")
        .where(lambda s: s.isin([0.0, 1.0]), np.nan)
    )
    epb_use = _col_nonneg(sub, "epb_use", min_year=2024).where(lambda s: s.isin([0.0, 1.0]), np.nan)
    fb_turn = fallback_weight(sub, gcols, ("turnout_tot", "regist_tot"))
    fb_reg = fallback_weight(sub, gcols, ("regist_tot", "turnout_tot"))
    gkeys = [sub[c] for c in gcols]
    reg_grp_pos = (
        reg_tot.groupby(gkeys, dropna=False).transform("sum", min_count=1).gt(0).fillna(False)
    )
    turn_grp_pos = (
        turnout_tot.groupby(gkeys, dropna=False).transform("sum", min_count=1).gt(0).fillna(False)
    )
    s_fb_reg = pd.Series(np.nan, index=sub.index, dtype="float64")
    s_fb_reg = s_fb_reg.where(~reg_grp_pos, s_reg)
    s_fb_reg = s_fb_reg.where(~((~reg_grp_pos) & turn_grp_pos), s_turn)
    dre_v = reg_tot.where(dre_use == 1.0, 0.0).where(dre_use.notna() & reg_tot.notna())
    epb_v = reg_tot.where(epb_use == 1.0, 0.0).where(epb_use.notna() & reg_tot.notna())
    dre_w_num = fb_reg.where(dre_use == 1.0, 0.0).where(dre_use.notna() & fb_reg.notna())
    epb_w_num = fb_reg.where(epb_use == 1.0, 0.0).where(epb_use.notna() & fb_reg.notna())

    state_df = _sum_by_group(
        sub,
        gcols,
        {
            "in_person_turnout": in_person,
            "pworker_tot": pw_tot,
            "pworker_ed": col_nonneg(sub, "pworker_ed").astype("float64"),
            "pworker_ev": col_nonneg(sub, "pworker_ev").astype("float64"),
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
    w_ok = fb_reg.notna() & (fb_reg >= 0)
    rec_agg = _sum_by_group(
        sub,
        gcols,
        {
            "_n_jur": pd.Series(1, index=sub.index, dtype=np.int64),
            "_diff": is_diff.astype(np.int64),
            "pworker_recruit_responding_jurisdictions": is_info.astype(np.int64),
            "pworker_recruit_ambiguous_count": is_ambig.astype(np.int64),
            "_rt_tot": reg_tot,
            "_rt_info": reg_tot.where(is_info),
            "_tt_tot": turnout_tot,
            "_tt_info": turnout_tot.where(is_info),
            "_w_info": fb_reg.where(w_ok & is_info),
            "_w_diff": fb_reg.where(w_ok & is_diff),
        },
    )
    resp_share = safe_rate(
        rec_agg["pworker_recruit_responding_jurisdictions"], rec_agg["_n_jur"]
    ).astype("float64")
    voter_resp_share, eff_resp = combine_dual_voter_base_coverage(
        resp_share,
        rec_agg["_rt_info"],
        rec_agg["_rt_tot"],
        rec_agg["_tt_info"],
        rec_agg["_tt_tot"],
    )
    rec_ok = eff_resp.notna() & (eff_resp >= min_coverage_share)
    raw_diff_jur_share = safe_rate(
        rec_agg["_diff"], rec_agg["pworker_recruit_responding_jurisdictions"]
    ).astype("float64")
    raw_diff_voter_share = safe_rate(rec_agg["_w_diff"].fillna(0.0), rec_agg["_w_info"]).astype(
        "float64"
    )
    rec_agg["pworker_recruit_response_share"] = resp_share
    rec_agg["pworker_recruit_voter_response_share"] = voter_resp_share
    rec_agg["pworker_recruit_difficult_jurisdiction_share"] = raw_diff_jur_share.where(
        rec_ok, np.nan
    )
    rec_agg["pworker_recruit_difficult_voter_share"] = raw_diff_voter_share.where(rec_ok, np.nan)
    state_df = state_df.merge(
        rec_agg.drop(
            columns=[
                "_diff",
                "_n_jur",
                "_rt_tot",
                "_rt_info",
                "_tt_tot",
                "_tt_info",
                "_w_info",
                "_w_diff",
            ]
        ),
        on=gcols,
        how="left",
    )
    specs = (
        _RateSpec(
            "in_person_voters_per_pollworker",
            in_person,
            pw_tot,
            w=fb_turn,
            sent=s_in_person,
            denom_sent=s_pw,
            fb=fb_turn,
        ),
        _RateSpec(
            "new_pollworker_share",
            pw_new,
            pw_tot,
            vzd=(pw_tot == 0),
            sent=s_new,
            denom_sent=s_pw,
            fb=fb_turn,
            min_year=2022,
            exclude_numer_gt_denom=True,
        ),
        _RateSpec(
            "paperless_dre_voter_share",
            dre_w_num,
            fb_reg,
            sent=s_dre,
            denom_sent=s_fb_reg,
            fb=fb_reg,
        ),
        _RateSpec(
            "epb_voter_share",
            epb_w_num,
            fb_reg,
            sent=s_epb,
            denom_sent=s_fb_reg,
            fb=fb_reg,
            min_year=2024,
        ),
    )
    return _merge_rate_specs(state_df, sub, gcols, specs, min_coverage_share)


# ---------------------------------------------------------------------------
# Mart-ready (Year, State_Abbr)-indexed coverage-gated state-cycle ratio API
# ---------------------------------------------------------------------------


def compute_dropbox_state_ratios(
    ts: pd.DataFrame,
    *,
    sentinels: pd.DataFrame | None = None,
    years: Sequence[int] | None = (2022, 2024),
    min_coverage_share: float = MIN_COVERAGE_SHARE,
) -> pd.DataFrame:
    """Return coverage-gated state-cycle drop-box ratios indexed by ``(Year, State_Abbr)``.

    Target marts: **Mart 2** (Mail Rejection & Lost Votes) and **Mart 4** (Polling Access).

    Columns (see ``DROPBOX_STATE_RATIO_COLUMNS``):
    - ``dropbox_mail_return_share``: strict-binomial ``mail_ret_dropbox_tot / mail_ret`` (2022+;
      excludes ``Numerator > Denominator`` anomalies such as UT 2022/2024).
    - ``dropbox_mail_return_share_coverage_share``: dual-coverage share (metric & voter-base min).
    - ``dropbox_mail_return_share_not_available_share``: weighted ``-99`` share.
    - ``dropbox_mail_return_share_not_applicable_share``: weighted ``-88`` share.
    - ``dropboxes_per_100k_registered``: ``100_000 * dropbox_tot / regist_tot`` (2022+).
    - ``dropboxes_per_100k_registered_coverage_share``: dual-coverage share.
    - ``dropboxes_per_100k_registered_not_available_share``: weighted ``-99`` share.
    - ``dropboxes_per_100k_registered_not_applicable_share``: weighted ``-88`` share.
    """
    raw = compute_dropbox_metrics(
        ts, sentinels=sentinels, years=years, min_coverage_share=min_coverage_share
    )
    return _index_by_year_state(raw, DROPBOX_STATE_RATIO_COLUMNS, context="dropbox_state_ratios")


def compute_mail_curing_state_ratios(
    ts: pd.DataFrame,
    *,
    sentinels: pd.DataFrame | None = None,
    years: Sequence[int] | None = (2022, 2024),
    min_coverage_share: float = MIN_COVERAGE_SHARE,
) -> pd.DataFrame:
    """Return coverage-gated state-cycle mail-curing ratios indexed by ``(Year, State_Abbr)``.

    Target mart: **Mart 2** (Mail Rejection & Lost Votes).

    Columns (see ``MAIL_CURING_STATE_RATIO_COLUMNS``):
    - ``mail_cure_success_rate``: strict-binomial ``mail_cure_count / mail_cure_tot`` (2024+;
      active-sibling joint subset with ``mail_cure_rejection_rate`` when both are publishable).
    - ``mail_cure_success_rate_{coverage,not_available,not_applicable}_share``: coverage/sentinels.
    - ``mail_cure_rejection_rate``: strict-binomial ``mail_cure_rej / mail_cure_tot`` (2024+;
      active-sibling joint subset with ``mail_cure_success_rate`` when both are publishable).
    - ``mail_cure_rejection_rate_{coverage,not_available,not_applicable}_share``: coverage/sent.
    - ``cured_share_of_returned_mail``: strict-binomial ``mail_cure_count / mail_ret`` (2022+).
    - ``cured_share_of_returned_mail_{coverage,not_available,not_applicable}_share``: coverage/sent.
    - ``mail_cure_not_available_share`` / ``mail_cure_not_applicable_share``: primary sentinels.
    - ``mail_cure_share_sum_exceeds_one_flag``: non-destructive QA flag if success + rejection > 1.
    """
    raw = compute_mail_curing_metrics(
        ts, sentinels=sentinels, years=years, min_coverage_share=min_coverage_share
    )
    return _index_by_year_state(
        raw, MAIL_CURING_STATE_RATIO_COLUMNS, context="mail_curing_state_ratios"
    )


def compute_sdr_state_ratios(
    ts: pd.DataFrame,
    *,
    sentinels: pd.DataFrame | None = None,
    years: Sequence[int] | None = (2020, 2022, 2024),
    min_coverage_share: float = MIN_COVERAGE_SHARE,
) -> pd.DataFrame:
    """Return coverage-gated state-cycle SDR ratios indexed by ``(Year, State_Abbr)``.

    Target mart: **Mart 1** (Turnout & Residual Votes).

    Columns (see ``SDR_STATE_RATIO_COLUMNS``):
    - ``sdr_share_of_turnout``: ``sdr_tot / turnout_tot``.
    - ``sdr_share_of_turnout_{coverage,not_available,not_applicable}_share``: coverage & sentinels.
    - ``sdr_election_day_share``: ``sdr_ed / sdr_tot`` (active-sibling joint subset when both ED
      and non-ED siblings are independently publishable).
    - ``sdr_election_day_share_{coverage,not_available,not_applicable}_share``: coverage & sent.
    - ``sdr_non_election_day_share``: ``sdr_noed / sdr_tot`` (2020+; active-sibling joint subset).
    - ``sdr_non_election_day_share_{coverage,not_available,not_applicable}_share``: coverage/sent.
    - ``sdr_not_available_share`` / ``sdr_not_applicable_share``: ``sdr_tot`` sentinel shares.
    - ``sdr_rate_exceeds_one_flag``: non-destructive QA flag if any SDR rate or sum exceeds 1.0.
    """
    raw = compute_sdr_metrics(
        ts, sentinels=sentinels, years=years, min_coverage_share=min_coverage_share
    )
    return _index_by_year_state(raw, SDR_STATE_RATIO_COLUMNS, context="sdr_state_ratios")


def compute_confirmation_notice_state_ratios(
    ts: pd.DataFrame,
    *,
    sentinels: pd.DataFrame | None = None,
    years: Sequence[int] | None = (2020, 2022, 2024),
    min_coverage_share: float = MIN_COVERAGE_SHARE,
) -> pd.DataFrame:
    """Return coverage-gated confirmation-notice ratios indexed by ``(Year, State_Abbr)``.

    Target mart: **Mart 3** (List Maintenance & Policy). Attaches
    ``LIST_MAINTENANCE_METHODOLOGY_NOTE`` in ``df.attrs["methodology_note"]``.

    Columns (see ``CONFIRMATION_NOTICE_STATE_RATIO_COLUMNS``):
    - ``confnotc_rate_of_registered``: ``confnotc_tot / regist_tot`` + coverage/sentinel shares.
    - ``confnotc_unreturned_share``: ``confnotc_unret / confnotc_tot`` (active-sibling joint).
    - ``confnotc_undeliverable_share``: ``confnotc_udeliv / confnotc_tot`` (active-sibling joint).
    - ``confnotc_update_share``: ``confnotc_update / confnotc_tot`` (2024+, active-sibling joint).
    - ``confnotc_nochange_share``: ``confnotc_nochange / confnotc_tot`` (active-sibling joint).
    - ``active_share_of_registered``: ``regist_actv / regist_tot`` + coverage/sentinel shares.
    - ``confnotc_share_sum_exceeds_one_flag``: non-destructive QA flag if outcome shares sum > 1.
    """
    sub, sent_sub = _filter_ts_and_sentinels(ts, sentinels, years)
    if sub.empty:
        empty_notices = pd.DataFrame()
        empty_notices.attrs["methodology_note"] = LIST_MAINTENANCE_METHODOLOGY_NOTE
        return _index_by_year_state(
            empty_notices,
            CONFIRMATION_NOTICE_STATE_RATIO_COLUMNS,
            context="confirmation_notice_state_ratios",
        )
    gcols = _group_cols_for(sub)
    notices, _, _ = _build_confirmation_notice_state_df(
        sub,
        gcols,
        min_coverage_share,
        sentinels=sent_sub,
        include_eric=False,
    )
    return _index_by_year_state(
        notices,
        CONFIRMATION_NOTICE_STATE_RATIO_COLUMNS,
        context="confirmation_notice_state_ratios",
    )


def compute_confirmation_notice_reason_shares(
    ts: pd.DataFrame,
    *,
    sentinels: pd.DataFrame | None = None,
    years: Sequence[int] | None = (2024,),
    min_coverage_share: float = MIN_COVERAGE_SHARE,
) -> pd.DataFrame:
    """Return 2024+ 12-reason notice shares indexed by ``(Year, State_Abbr, reason_key)``.

    Target mart: **Mart 3** (List Maintenance & Policy). Attaches
    ``LIST_MAINTENANCE_METHODOLOGY_NOTE`` in ``df.attrs["methodology_note"]``.

    Columns (see ``CONFIRMATION_NOTICE_REASON_COLUMNS``):
    - ``reason_label``, ``count``, ``share_of_notices``, ``coverage_share``,
      ``meets_coverage_threshold``, ``not_available_share``, ``not_applicable_share``,
      ``confrsn_sum_gt_one_flag``.
    """
    sub, sent_sub = _filter_ts_and_sentinels(ts, sentinels, years)
    if sub.empty:
        reasons = pd.DataFrame()
        reasons.attrs["methodology_note"] = LIST_MAINTENANCE_METHODOLOGY_NOTE
    else:
        gcols = _group_cols_for(sub)
        reasons = _build_confirmation_notice_reasons(
            sub,
            gcols,
            min_coverage_share,
            sentinels=sent_sub,
        )
    attrs = dict(reasons.attrs)
    if reasons.empty:
        empty_idx = pd.MultiIndex.from_arrays(
            [
                pd.Series([], dtype="int64"),
                pd.Series([], dtype="string"),
                pd.Series([], dtype="string"),
            ],
            names=["Year", "State_Abbr", "reason_key"],
        )
        out = pd.DataFrame(columns=list(CONFIRMATION_NOTICE_REASON_COLUMNS), index=empty_idx)
        out.attrs.update(attrs)
        return out

    norm = normalize_year_state_keys(
        reasons, context="confirmation_notice_reason_shares", require_unique=False
    )
    norm["Year"] = norm["Year"].astype("int64")
    norm["State_Abbr"] = norm["State_Abbr"].astype("string")
    norm["reason_key"] = norm["reason_key"].astype("string")
    dup_mask = norm.duplicated(subset=["Year", "State_Abbr", "reason_key"], keep=False)
    if dup_mask.any():
        dups = (
            norm.loc[dup_mask, ["Year", "State_Abbr", "reason_key"]]
            .drop_duplicates()
            .head(5)
            .to_dict(orient="records")
        )
        raise ValueError(
            "confirmation_notice_reason_shares has duplicate "
            f"(Year, State_Abbr, reason_key) keys: {dups}"
        )
    out = (
        norm.loc[:, ["Year", "State_Abbr", "reason_key", *CONFIRMATION_NOTICE_REASON_COLUMNS]]
        .sort_values(["Year", "State_Abbr", "reason_key"], kind="mergesort")
        .set_index(["Year", "State_Abbr", "reason_key"])
    )
    out.attrs.update(attrs)
    return out


def compute_uocava_state_ratios(
    ts: pd.DataFrame,
    *,
    sentinels: pd.DataFrame | None = None,
    years: Sequence[int] | None = (2020, 2022, 2024),
    min_coverage_share: float = MIN_COVERAGE_SHARE,
) -> pd.DataFrame:
    """Return coverage-gated state-cycle UOCAVA ratios indexed by ``(Year, State_Abbr)``.

    Target mart: **Mart 2** (Mail Rejection & Lost Votes).

    Applies AL 2024 structural quarantine (rates nulled, ``uocava_structural_quarantine_flag``
    and ``uocava_quarantine_reason`` populated), Maine ``UOCAVA-ME`` dedicated statewide unit
    exemption, active-sibling joint subsets on ``(count, rejection)`` and ``(late, signature)``,
    and jurisdiction cross-item anomaly counts.

    Columns (see ``UOCAVA_STATE_RATIO_COLUMNS``):
    - ``uocava_return_rate`` (+ ``_coverage_share``, ``_not_available_share``,
      ``_not_applicable_share``).
    - ``uocava_count_rate`` (+ coverage/sentinel shares).
    - ``uocava_rejection_rate`` (+ coverage/sentinel shares).
    - ``uocava_late_rejection_share`` (+ coverage/sentinel shares).
    - ``uocava_signature_rejection_share`` (+ coverage/sentinel shares).
    - ``fpca_rejection_rate`` (+ coverage/sentinel shares).
    - ``uocava_structural_quarantine_flag``, ``uocava_quarantine_reason``,
      ``uocava_rate_exceeds_one_flag``, ``uocava_cross_item_anomaly_count``,
      ``uocava_cross_item_anomaly_jurisdictions``.
    """
    uocava, _ = compute_uocava_metrics(
        ts, sentinels=sentinels, years=years, min_coverage_share=min_coverage_share
    )
    return _index_by_year_state(uocava, UOCAVA_STATE_RATIO_COLUMNS, context="uocava_state_ratios")


def compute_equipment_pollworker_state_ratios(
    ts: pd.DataFrame,
    *,
    sentinels: pd.DataFrame | None = None,
    years: Sequence[int] | None = (2020, 2022, 2024),
    min_coverage_share: float = MIN_COVERAGE_SHARE,
) -> pd.DataFrame:
    """Return coverage-gated equipment & pollworker ratios indexed by ``(Year, State_Abbr)``.

    Target marts: **Mart 4** (Polling Access & Voter Experience) and **Mart 5** (Voting Tech).

    Columns (see ``EQUIPMENT_POLLWORKER_STATE_RATIO_COLUMNS``):
    - ``in_person_voters_per_pollworker``: fail-closed ``(turnout_ed + turnout_ev) / pworker_tot``
      (+ coverage/sentinel shares).
    - ``new_pollworker_share``: strict-binomial ``pworker_new / pworker_tot`` (2022+; + coverage/
      sentinel shares).
    - ``pworker_recruit_response_share``, ``pworker_recruit_voter_response_share``,
      ``pworker_recruit_difficult_jurisdiction_share``, ``pworker_recruit_difficult_voter_share``,
      ``pworker_recruit_ambiguous_count``: dual-coverage-gated Likert recruitment difficulty.
    - ``paperless_dre_voter_share``: voter-weighted share of registered voters in ``drenovvpat_use
      == 1`` jurisdictions (+ coverage/sentinel shares).
    - ``epb_voter_share``: voter-weighted share of registered voters in ``epb_use == 1``
      jurisdictions (2024+; + coverage/sentinel shares).
    """
    raw = compute_equipment_and_pollworker_metrics(
        ts, sentinels=sentinels, years=years, min_coverage_share=min_coverage_share
    )
    return _index_by_year_state(
        raw,
        EQUIPMENT_POLLWORKER_STATE_RATIO_COLUMNS,
        context="equipment_pollworker_state_ratios",
    )


def compute_all_state_topic_ratios(
    ts: pd.DataFrame,
    *,
    sentinels: pd.DataFrame | None = None,
    years: Sequence[int] | None = (2020, 2022, 2024),
    min_coverage_share: float = MIN_COVERAGE_SHARE,
) -> dict[str, pd.DataFrame]:
    """Compute all 6 ``(Year, State_Abbr)``-indexed state-cycle ratio tables in one call.

    Returns a dictionary keyed by ``"dropbox"``, ``"mail_curing"``, ``"sdr"``,
    ``"confirmation_notices"``, ``"uocava"``, and ``"equipment_pollworkers"``.
    ``"dropbox"`` and ``"mail_curing"`` are automatically restricted to ``>= 2022`` cycles
    (including when ``years=None``) so inactive pre-2022 rows are never emitted.
    """
    ts_sub, sent_sub = _filter_ts_and_sentinels(ts, sentinels, years)
    if years is None:
        if "Year" in ts_sub.columns and not ts_sub.empty:
            years_2022_plus: Sequence[int] = tuple(
                sorted(
                    {
                        int(y)
                        for y in pd.to_numeric(ts_sub["Year"], errors="coerce").dropna().unique()
                        if int(y) >= 2022
                    }
                )
            )
        else:
            years_2022_plus = ()
    else:
        years_2022_plus = tuple(y for y in years if int(y) >= 2022)
    ts_22, sent_22 = _filter_ts_and_sentinels(ts_sub, sent_sub, years_2022_plus)
    return {
        "dropbox": compute_dropbox_state_ratios(
            ts_22,
            sentinels=sent_22,
            years=years_2022_plus,
            min_coverage_share=min_coverage_share,
        ),
        "mail_curing": compute_mail_curing_state_ratios(
            ts_22,
            sentinels=sent_22,
            years=years_2022_plus,
            min_coverage_share=min_coverage_share,
        ),
        "sdr": compute_sdr_state_ratios(
            ts_sub,
            sentinels=sent_sub,
            years=years,
            min_coverage_share=min_coverage_share,
        ),
        "confirmation_notices": compute_confirmation_notice_state_ratios(
            ts_sub,
            sentinels=sent_sub,
            years=years,
            min_coverage_share=min_coverage_share,
        ),
        "uocava": compute_uocava_state_ratios(
            ts_sub,
            sentinels=sent_sub,
            years=years,
            min_coverage_share=min_coverage_share,
        ),
        "equipment_pollworkers": compute_equipment_pollworker_state_ratios(
            ts_sub,
            sentinels=sent_sub,
            years=years,
            min_coverage_share=min_coverage_share,
        ),
    }


__all__ = [
    "CONFRSN_SPECS",
    "CONFIRMATION_NOTICE_REASON_COLUMNS",
    "CONFIRMATION_NOTICE_STATE_RATIO_COLUMNS",
    "DROPBOX_STATE_RATIO_COLUMNS",
    "EQUIPMENT_POLLWORKER_STATE_RATIO_COLUMNS",
    "MAIL_CURING_STATE_RATIO_COLUMNS",
    "SDR_STATE_RATIO_COLUMNS",
    "UOCAVA_STATE_RATIO_COLUMNS",
    "compute_all_state_topic_ratios",
    "compute_confirmation_notice_metrics",
    "compute_confirmation_notice_reason_shares",
    "compute_confirmation_notice_state_ratios",
    "compute_dropbox_metrics",
    "compute_dropbox_state_ratios",
    "compute_equipment_and_pollworker_metrics",
    "compute_equipment_pollworker_state_ratios",
    "compute_mail_curing_metrics",
    "compute_mail_curing_state_ratios",
    "compute_sdr_metrics",
    "compute_sdr_state_ratios",
    "compute_uocava_metrics",
    "compute_uocava_state_ratios",
    "detect_uocava_cross_item_anomalies",
    "detect_uocava_structural_quarantine",
]
