from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
import re

from loguru import logger
import numpy as np
import pandas as pd

from eavs.config import CLEANED_DATA_DIR, EXTERNAL_DATA_DIR, PROCESSED_DATA_DIR
from eavs.cvap import STATE_CVAP_PARQUET_PATH, load_state_cvap

# Primary state CVAP source: year-matched prior-year 1-year ACS Table B29001 built by
# `uv run -m eavs.cvap` into `data/external/state_cvap_1yr.parquet`.
# Legacy fallback: static 2020-2024 ACS 5-year CVAP Special Tabulation (`State.csv`,
# only `lntitle == "Total"` used); kept strictly for backwards compatibility.
CVAP_PATH = EXTERNAL_DATA_DIR / "CVAP_2020-2024_ACS_csv_files" / "State.csv"
TIMESERIES_PATH = CLEANED_DATA_DIR / "timeseries.parquet"
SENTINELS_PATH = CLEANED_DATA_DIR / "timeseries_sentinels.parquet"
OUTPUT_PATH = PROCESSED_DATA_DIR / "state_rates.parquet"

YEARS = [2020, 2022, 2024]
MIN_COVERAGE_SHARE = 0.80
MIN_CVAP_COVERAGE_SHARE = 0.95
_GROUP_COLS = ["State_Full", "State_Abbr", "Year"]
_A3_NON_REJ_PARTS = (
    "reg_valid",
    "reg_prereg",
    "reg_dup",
    "reg_updt",
    "reg_injurischng",
    "reg_outjurischng",
    "reg_oth1",
    "reg_oth2",
    "reg_oth3",
)

# Columns summed to state level (raw reporting sums; rates below use matched jurisdictions).
# Column names are EAC stem names (User Guide v2.1); EAVS item codes in comments.
SUM_COLS = [
    "turnout_tot",  # F1a  — total ballots cast & counted, all modes
    "regist_tot",  # A1a  — total registered (active + inactive)
    "regist_actv",  # A1b  — EAC-preferred registration denominator
    "reg_tot",  # A3a  — registration transaction denominator (includes updates)
    "reg_valid",  # A3b  — new valid registrations (for time-consistent Issue #30 rate)
    "reg_updt",  # A3e  — 2024 registration updates (Issue #30; -66 before 2024)
    "reg_rej",  # A3f  — registration rejection numerator
    "remov_tot",  # A12a — purge numerator (all years)
    "remov_moved",  # A12b — removed: moved out of jurisdiction
    "remov_death",  # A12c — removed: death
    "remov_convic",  # A12d — removed: disqualifying felony conviction
    "remov_novote",  # A12e — removed: failure to respond / vote
    "remov_incomp",  # A12f — removed: declared mentally incompetent
    "remov_voterreq",  # A12g — removed: voter request
    "remov_duplicate",  # A12h — removed: duplicate registration (new in 2024; -66 earlier)
    "remov_oth1",  # A12i — removed: other reason 1
    "remov_oth2",  # A12j — removed: other reason 2
    "remov_oth3",  # A12k — removed: other reason 3
    "mail_trans_tot",  # C1a
    "mail_ret",  # C1b  — mail rejection denominator
    "mail_rej_tot",  # C9a  — mail rejection numerator
    "prov_tot",  # E1a  — total provisional cast
    "prov_rej",  # E1d  — use E1d not E3 sum (stable across years)
    "prov_countfull",  # E1b  — fully counted provisionals
    "prov_countpart",  # E1c  — partially counted provisionals
    "prov_oth",  # E1e  — other disposition (neither counted nor rejected)
]


def _title_fix(s: str) -> str:
    return re.sub(r"\b(Of|And)\b", lambda m: m.group().lower(), s.title())


def _safe_rate(numer: pd.Series, denom: pd.Series) -> pd.Series:
    n = pd.to_numeric(numer, errors="coerce").astype("float64")
    d = pd.to_numeric(denom, errors="coerce").astype("float64")
    mask = n.notna() & d.notna() & (d > 0)
    return pd.Series(
        np.where(mask, n / d.where(d > 0, 1.0), np.nan),
        index=numer.index,
        dtype="float64",
    )


def _to_nonneg_float(series: pd.Series) -> pd.Series:
    s = pd.to_numeric(series, errors="coerce").astype("float64")
    return s.where(s >= 0)


def _nonneg_float(df: pd.DataFrame, col: str) -> pd.Series:
    if col not in df.columns:
        return pd.Series(np.nan, index=df.index, dtype="float64")
    return _to_nonneg_float(df[col])


@dataclass(frozen=True)
class MatchedCoverage:
    """Shared dual-coverage and 3-way zero-denominator accounting for matched rates."""

    group: pd.DataFrame
    both_ok: pd.Series
    zero_denom_anomaly: pd.Series
    verified_zero: pd.Series
    row_coverage_share: pd.Series
    row_meets_coverage_threshold: pd.Series


def load_timeseries() -> pd.DataFrame:
    if not TIMESERIES_PATH.exists():
        logger.error(f"Timeseries parquet not found: {TIMESERIES_PATH}")
        return pd.DataFrame()
    logger.info(f"Loading timeseries: {TIMESERIES_PATH}")
    return pd.read_parquet(TIMESERIES_PATH)


def load_sentinel_ledger(path: Path = SENTINELS_PATH) -> pd.DataFrame:
    if not path.exists():
        return pd.DataFrame()
    return pd.read_parquet(path)


def _load_legacy_cvap_csv(path: Path) -> pd.DataFrame:
    cvap = pd.read_csv(path, encoding="latin1")
    cvap = cvap[cvap["lntitle"] == "Total"][["geoname", "cvap_est"]].copy()
    return cvap.rename(columns={"geoname": "state_join"})


def load_cvap(path: Path | None = None) -> pd.DataFrame:
    """Load year-matched 1-year ACS state CVAP Parquet, with legacy static CSV fallback."""
    if path is not None:
        target = Path(path)
        if target.suffix.lower() == ".parquet":
            logger.info(f"Loading year-matched state CVAP: {target}")
            return load_state_cvap(target)
        logger.info(f"Loading legacy CVAP CSV: {target}")
        return _load_legacy_cvap_csv(target)

    if STATE_CVAP_PARQUET_PATH.exists():
        logger.info(f"Loading year-matched state CVAP: {STATE_CVAP_PARQUET_PATH}")
        return load_state_cvap(STATE_CVAP_PARQUET_PATH)

    if CVAP_PATH.exists():
        logger.warning(
            f"Loading deprecated static 5-year CVAP CSV ({CVAP_PATH}); "
            f"run `uv run -m eavs.cvap` to build year-matched 1-year ACS CVAP at "
            f"{STATE_CVAP_PARQUET_PATH}."
        )
        return _load_legacy_cvap_csv(CVAP_PATH)

    logger.warning(
        f"CVAP file not found ({STATE_CVAP_PARQUET_PATH} or {CVAP_PATH}) — skipping CVAP rates"
    )
    return pd.DataFrame()


def compute_provisional_denominator(ts: pd.DataFrame) -> pd.Series:
    """EAC Appendix D provisional denominator (E1b+E1c+E1d+E1e) with incomplete-disposition guard.

    Nulls jurisdictions where:
    1. prov_rej > 0, all non-rejected parts (E1b/E1c/E1e) are NA, and prov_tot is NA or exceeds
       prov_rej (preventing bogus 100% rates such as San Bernardino CA 2022 while preserving
       NJ 2020 / OR 2022–2024 where non-rejected ballots are in E1e).
    2. Computed sum is 0.0 solely from prov_countpart/prov_oth == 0 while prov_tot, prov_rej,
       and prov_countfull are all NA (TX 2022 Bell County pattern).
    """
    parts = ["prov_countfull", "prov_countpart", "prov_rej", "prov_oth"]
    clean = pd.DataFrame(
        {c: _to_nonneg_float(ts[c]) for c in parts},
        index=ts.index,
    )
    denom = clean.fillna(0.0).sum(axis=1).where(clean.notna().any(axis=1))
    other_all_na = clean[["prov_countfull", "prov_countpart", "prov_oth"]].isna().all(axis=1)
    prov_rej = clean["prov_rej"]
    prov_tot = _nonneg_float(ts, "prov_tot")
    tot_exceeds_or_na = prov_tot.isna() | (prov_tot > prov_rej)
    incomplete = prov_rej.notna() & (prov_rej > 0) & other_all_na & tot_exceeds_or_na
    unverified_zero = (denom == 0) & ~(
        prov_tot.notna() | prov_rej.notna() | clean["prov_countfull"].notna()
    )
    return denom.mask(incomplete | unverified_zero, np.nan)


def _valid_row_ids(series: pd.Series, *, require_unique: bool = False) -> bool:
    """Return True iff every eavs_row_id is non-null, non-empty (and unique if required)."""
    if series.empty or series.isna().any():
        return False
    stripped = series.astype("string").str.strip()
    if (stripped == "").any():
        return False
    return not require_unique or bool(stripped.is_unique)


def sentinel_series_for_column(
    ts: pd.DataFrame,
    col: str,
    raw_series: pd.Series | None = None,
    sentinels: pd.DataFrame | None = None,
) -> pd.Series:
    """Return jurisdiction-level EAC sentinel codes (-66/-77/-88/-99) aligned to `ts`."""
    codes = pd.Series(np.nan, index=ts.index, dtype="float64")
    if raw_series is not None:
        raw_arr = pd.to_numeric(raw_series, errors="coerce").to_numpy(
            dtype="float64", na_value=np.nan
        )
        raw_num = pd.Series(raw_arr, index=ts.index, dtype="float64")
        is_sent = raw_num.isin([-66.0, -77.0, -88.0, -99.0, -99999.0])
        if is_sent.any():
            codes = codes.mask(is_sent, raw_num.replace(-99999.0, -99.0))
    if sentinels is not None and not sentinels.empty and "variable" in sentinels.columns:
        sub = sentinels[sentinels["variable"] == col]
        use_row_id = (
            not sub.empty
            and "eavs_row_id" in ts.columns
            and "eavs_row_id" in sub.columns
            and _valid_row_ids(ts["eavs_row_id"], require_unique=True)
            and _valid_row_ids(sub["eavs_row_id"], require_unique=False)
        )
        if use_row_id:
            join_cols = ["eavs_row_id"]
        else:
            join_cols = [
                c
                for c in ("Year", "State_Abbr", "FIPSCode", "Jurisdiction_Name")
                if c in ts.columns and c in sub.columns
            ]
        if not sub.empty and join_cols:
            right = sub[[*join_cols, "sentinel_code"]].copy()
            left = ts[join_cols].copy()
            for c in join_cols:
                if c == "Year":
                    left[c] = pd.to_numeric(left[c], errors="coerce").astype("Int64")
                    right[c] = pd.to_numeric(right[c], errors="coerce").astype("Int64")
                elif c == "eavs_row_id":
                    left[c] = left[c].astype("string").str.strip()
                    right[c] = right[c].astype("string").str.strip()
                else:
                    left[c] = left[c].astype("string")
                    right[c] = right[c].astype("string")
            right = right.drop_duplicates(subset=join_cols)
            matched = left.merge(right, on=join_cols, how="left")["sentinel_code"]
            matched_num = pd.to_numeric(matched, errors="coerce").to_numpy(
                dtype="float64", na_value=np.nan
            )
            codes = codes.fillna(pd.Series(matched_num, index=ts.index, dtype="float64")).astype(
                "float64"
            )
    return codes


def reconciled_reg_rej_mask(
    ts: pd.DataFrame,
    reg_rej_clean: pd.Series,
    reg_rej_sentinels: pd.Series,
) -> pd.Series:
    """Boolean mask of -88 ('Does not apply') reg_rej rows reconciled to 0 in mixed states.

    Requires ALL of:
    1. Exact Section A3 accounting reconciliation: reg_tot == sum(non-rejected A3 sub-items).
    2. reg_valid is non-null (guards prereg-only partial rows such as UT 2022 Washington County).
    3. At least one jurisdiction in the same state-year reported a valid numeric reg_rej
       (so statewide -88 non-tracking states like OR/MT/ME/SC/WI remain NA rather than 0.0%).
    """
    false_mask = pd.Series(False, index=ts.index, dtype="bool")
    if "reg_tot" not in ts.columns or "reg_valid" not in ts.columns:
        return false_mask
    parts_present = [c for c in _A3_NON_REJ_PARTS if c in ts.columns]
    if not parts_present:
        return false_mask

    reg_tot = _nonneg_float(ts, "reg_tot")
    reg_rej_num = _to_nonneg_float(reg_rej_clean)
    sent_num = pd.to_numeric(reg_rej_sentinels, errors="coerce").astype("float64")
    parts_df = pd.DataFrame({c: _nonneg_float(ts, c) for c in parts_present}, index=ts.index)
    has_valid_in_sy = (
        reg_rej_num.notna()
        .groupby([ts["State_Abbr"], ts["Year"]])
        .transform("any")
        .eq(True)
        .astype("bool")
    )
    reconciles = (
        reg_rej_num.isna()
        & (sent_num == -88)
        & has_valid_in_sy
        & reg_tot.notna()
        & parts_df["reg_valid"].notna()
        & np.isclose(reg_tot, parts_df.fillna(0.0).sum(axis=1))
    )
    return reconciles.fillna(False).astype("bool")


def reconcile_not_applicable_reg_rej(
    ts: pd.DataFrame,
    reg_rej_clean: pd.Series,
    reg_rej_sentinels: pd.Series,
) -> pd.Series:
    """Reconcile -88 ('Does not apply') reg_rej to 0 only when verified zero in mixed states."""
    reconciles = reconciled_reg_rej_mask(ts, reg_rej_clean, reg_rej_sentinels)
    if reconciles.any():
        logger.info(f"Reconciled {int(reconciles.sum())} zero-verified -88 reg_rej row(s) to 0.")
    return reg_rej_clean.mask(reconciles, 0.0)


def verified_zero_denom_mask(
    ts: pd.DataFrame,
    zero_denom_kind: str | None,
    denom: pd.Series,
    numer: pd.Series,
) -> pd.Series:
    """Identify verified zero-activity jurisdictions counted as covered in voter-base share."""
    d = _to_nonneg_float(denom)
    n = _to_nonneg_float(numer)
    if zero_denom_kind == "mail":
        turnout_mail = _nonneg_float(ts, "turnout_mail")
        return ((d == 0) & (turnout_mail == 0) & ~(n > 0)).astype("bool")
    if zero_denom_kind == "prov":
        prov_tot = _nonneg_float(ts, "prov_tot")
        return ((d.isna() | (d == 0)) & (prov_tot == 0) & ~(n > 0)).astype("bool")
    if zero_denom_kind == "reg":
        reg_tot = _nonneg_float(ts, "reg_tot")
        return ((d.isna() | (d == 0)) & (reg_tot == 0) & ~(n > 0)).astype("bool")
    return pd.Series(False, index=ts.index, dtype="bool")


def compute_matched_coverage(
    ts: pd.DataFrame,
    numer: pd.Series,
    denom: pd.Series,
    *,
    group_cols: Sequence[str] = _GROUP_COLS,
    coverage_weight: pd.Series | None = None,
    zero_denom_kind: str | None = None,
    verified_zero_denom: pd.Series | None = None,
    numer_sentinel: pd.Series | None = None,
    min_coverage_share: float = MIN_COVERAGE_SHARE,
) -> MatchedCoverage:
    """Compute dual-coverage (metric weight + voter-base weight) with 3-way denom==0 partition.

    3-way denominator partition (shared verbatim by aggregate.py and export_tableau.py):
    1. denom == 0 & numer > 0: excluded anomaly (not in sums, not counted as covered).
    2. denom == 0 & (numer == 0 | numer.isna()): excluded from matched rate sums (no 0/0 rows);
       counted as covered in voter_base_coverage_share iff verified_zero_denom holds.
    3. denom > 0 & numer.notna(): normal matched valid row (both_ok = True).
    """
    gcols = list(group_cols)
    n = _to_nonneg_float(numer)
    d = _to_nonneg_float(denom)
    w = d if coverage_weight is None else _to_nonneg_float(coverage_weight)

    both_ok = (d.notna() & (d > 0) & n.notna() & (n >= 0)).astype("bool")
    zero_denom_anomaly = ((d == 0) & (n > 0)).astype("bool")
    if verified_zero_denom is not None:
        vzd_raw = verified_zero_denom.reindex(ts.index).fillna(False).astype("bool")
    else:
        vzd_raw = verified_zero_denom_mask(ts, zero_denom_kind, d, n)
    verified_zero = ((~both_ok) & (~zero_denom_anomaly) & vzd_raw).astype("bool")
    vb_covered = both_ok | verified_zero

    w_ok = w.notna() & (w >= 0)
    rt = _nonneg_float(ts, "regist_tot")
    tt = _nonneg_float(ts, "turnout_tot")

    tmp = ts[gcols].assign(
        tot_w=w.where(w_ok),
        mat_w=w.where(both_ok & w_ok),
        mat_d=d.where(both_ok),
        mat_n=n.where(both_ok),
        n_ok=both_ok.astype(np.int64),
        rt_tot=rt,
        rt_cov=rt.where(vb_covered),
        tt_tot=tt,
        tt_cov=tt.where(vb_covered),
    )
    sum_cols = ["tot_w", "mat_w", "mat_d", "mat_n", "n_ok", "rt_tot", "rt_cov", "tt_tot", "tt_cov"]
    if numer_sentinel is not None:
        sent_num = pd.to_numeric(numer_sentinel, errors="coerce").astype("float64")
        missing_numer = w_ok & ~both_ok
        tmp = tmp.assign(
            w_99=w.where(missing_numer & (sent_num == -99)),
            w_88=w.where(missing_numer & (sent_num == -88)),
        )
        sum_cols.extend(["w_99", "w_88"])

    agg = tmp.groupby(gcols, as_index=False)[sum_cols].sum(min_count=1)
    metric_cov = _safe_rate(agg["mat_w"].fillna(0.0), agg["tot_w"])
    cov_rt = _safe_rate(agg["rt_cov"].fillna(0.0), agg["rt_tot"])
    cov_tt = _safe_rate(agg["tt_cov"].fillna(0.0), agg["tt_tot"])
    # min across whichever voter-base columns have state-year sum > 0; fall back to metric_cov
    # ONLY when neither regist_tot nor turnout_tot sums > 0 (minimal synthetic fixtures).
    vb_raw = pd.Series(np.fmin(cov_rt, cov_tt), index=agg.index, dtype="float64")
    vb_cov = vb_raw.where(vb_raw.notna(), metric_cov)
    eff_cov = pd.Series(np.minimum(metric_cov, vb_cov), index=agg.index, dtype="float64")
    meets = (eff_cov.notna() & (eff_cov >= min_coverage_share)).astype("bool")
    agg["metric_coverage_share"] = metric_cov
    agg["voter_base_coverage_share"] = vb_cov
    agg["coverage_share"] = eff_cov
    agg["meets_coverage_threshold"] = meets

    row_cov_df = (
        ts[gcols]
        .reset_index(drop=True)
        .merge(agg[[*gcols, "coverage_share", "meets_coverage_threshold"]], on=gcols, how="left")
    )
    return MatchedCoverage(
        group=agg,
        both_ok=both_ok,
        zero_denom_anomaly=zero_denom_anomaly,
        verified_zero=verified_zero,
        row_coverage_share=pd.Series(
            row_cov_df["coverage_share"].to_numpy(dtype="float64"), index=ts.index, dtype="float64"
        ),
        row_meets_coverage_threshold=pd.Series(
            row_cov_df["meets_coverage_threshold"].fillna(False).to_numpy(dtype="bool"),
            index=ts.index,
            dtype="bool",
        ),
    )


def _matched_state_rate(
    ts: pd.DataFrame,
    numer: pd.Series,
    denom: pd.Series,
    rate_name: str,
    min_coverage_share: float,
    *,
    coverage_weight: pd.Series | None = None,
    zero_denom_kind: str | None = None,
    numer_sentinel: pd.Series | None = None,
) -> pd.DataFrame:
    """Compute a state rate strictly over matched jurisdictions under dual-coverage gating."""
    mc = compute_matched_coverage(
        ts,
        numer,
        denom,
        group_cols=_GROUP_COLS,
        coverage_weight=coverage_weight,
        zero_denom_kind=zero_denom_kind,
        numer_sentinel=numer_sentinel,
        min_coverage_share=min_coverage_share,
    )
    agg = mc.group
    rate = _safe_rate(agg["mat_n"], agg["mat_d"])
    suppressed = ~agg["meets_coverage_threshold"]
    if (rate.notna() & suppressed).any():
        logger.warning(
            f"Suppressed {int((rate.notna() & suppressed).sum())} row(s) for "
            f"'{rate_name}' (coverage < {min_coverage_share:.0%})"
        )
    out = pd.DataFrame(
        {
            "State_Full": agg["State_Full"],
            "State_Abbr": agg["State_Abbr"],
            "Year": agg["Year"],
            rate_name: rate.where(~suppressed, np.nan),
            f"{rate_name}_coverage_share": agg["coverage_share"],
            f"{rate_name}_metric_coverage_share": agg["metric_coverage_share"],
            f"{rate_name}_voter_base_coverage_share": agg["voter_base_coverage_share"],
            f"{rate_name}_reporting_jurisdictions": agg["n_ok"],
        }
    )
    if numer_sentinel is not None:
        out[f"{rate_name}_not_available_share"] = _safe_rate(agg["w_99"].fillna(0.0), agg["tot_w"])
        out[f"{rate_name}_not_applicable_share"] = _safe_rate(agg["w_88"].fillna(0.0), agg["tot_w"])
    return out


def _cvap_coverage_shares(ts: pd.DataFrame) -> pd.DataFrame:
    """Compute state-year voter-base reporting coverage for CVAP registration and turnout rates."""
    rt = _nonneg_float(ts, "regist_tot")
    tt = _nonneg_float(ts, "turnout_tot")
    actv = _nonneg_float(ts, "regist_actv")
    agg = (
        ts[_GROUP_COLS]
        .assign(
            rt_sum=rt,
            tt_sum=tt,
            actv_sum=actv,
            tt_with_rt=tt.where(rt.notna()),
            rt_with_tt=rt.where(tt.notna()),
            tt_with_actv=tt.where(actv.notna()),
            rt_with_actv=rt.where(actv.notna()),
        )
        .groupby(_GROUP_COLS, as_index=False)[
            [
                "rt_sum",
                "tt_sum",
                "actv_sum",
                "tt_with_rt",
                "rt_with_tt",
                "tt_with_actv",
                "rt_with_actv",
            ]
        ]
        .sum(min_count=1)
    )
    reg_by_tt = _safe_rate(agg["tt_with_rt"].fillna(0.0), agg["tt_sum"])
    turn_by_rt = _safe_rate(agg["rt_with_tt"].fillna(0.0), agg["rt_sum"])
    actv_by_tt = _safe_rate(agg["tt_with_actv"].fillna(0.0), agg["tt_sum"])
    actv_by_rt = _safe_rate(agg["rt_with_actv"].fillna(0.0), agg["rt_sum"])
    actv_vb = pd.Series(np.fmin(actv_by_rt, actv_by_tt), index=agg.index, dtype="float64")
    return agg[_GROUP_COLS].assign(
        registration_rate_coverage_share=reg_by_tt.where(
            reg_by_tt.notna(), _safe_rate(agg["rt_sum"].fillna(0.0), agg["rt_sum"])
        ),
        active_registration_rate_coverage_share=actv_vb.where(
            actv_vb.notna(), _safe_rate(agg["actv_sum"].fillna(0.0), agg["actv_sum"])
        ),
        turnout_rate_cvap_coverage_share=turn_by_rt.where(
            turn_by_rt.notna(), _safe_rate(agg["tt_sum"].fillna(0.0), agg["tt_sum"])
        ),
    )


def _backfill_cvap_columns(df: pd.DataFrame) -> pd.DataFrame:
    if "cvap_est" in df.columns:
        df["cvap_est"] = pd.to_numeric(df["cvap_est"], errors="coerce").astype("float64")
    else:
        df["cvap_est"] = np.nan
    if "cvap_moe" in df.columns:
        df["cvap_moe"] = pd.to_numeric(df["cvap_moe"], errors="coerce").astype("float64")
    else:
        df["cvap_moe"] = np.nan
    if "cvap_vintage" in df.columns:
        df["cvap_vintage"] = pd.to_numeric(df["cvap_vintage"], errors="coerce").astype("Int64")
    else:
        df["cvap_vintage"] = pd.Series(pd.NA, index=df.index, dtype="Int64")
    if "race_schema_vintage" in df.columns:
        df["race_schema_vintage"] = df["race_schema_vintage"].astype("string")
    else:
        df["race_schema_vintage"] = pd.Series(pd.NA, index=df.index, dtype="string")
    return df


def _merge_cvap(state_df: pd.DataFrame, cvap_df: pd.DataFrame) -> pd.DataFrame:
    """Left-merge year-matched or legacy static CVAP onto state-year aggregates."""
    if cvap_df.empty:
        return _backfill_cvap_columns(state_df.copy())

    left = state_df.copy()
    right = cvap_df.copy()
    is_year_matched = "Year" in right.columns or "cvap_vintage" in right.columns

    if is_year_matched:
        if "Year" not in right.columns:
            right["Year"] = (
                pd.to_numeric(right["cvap_vintage"], errors="coerce").astype("Int64") + 1
            )
        right["_cvap_year"] = pd.to_numeric(right["Year"], errors="coerce").astype("Int64")
        left["_cvap_year"] = pd.to_numeric(left["Year"], errors="coerce").astype("Int64")

        if "State_Abbr" in right.columns:
            right["_cvap_abbr"] = right["State_Abbr"].astype("string").str.strip().str.upper()
            left["_cvap_abbr"] = left["State_Abbr"].astype("string").str.strip().str.upper()
            key_cols = ["_cvap_year", "_cvap_abbr"]
            if right[key_cols].isna().any().any():
                raise ValueError("Null (Year, State_Abbr) join key in year-matched CVAP table.")
            if right.duplicated(subset=key_cols).any():
                raise ValueError("Duplicate (Year, State_Abbr) keys in year-matched CVAP table.")
            value_cols = [
                c
                for c in right.columns
                if c not in {"Year", "State_Abbr", "State_Full", "state_join", *key_cols}
            ]
            merged = left.merge(right[[*key_cols, *value_cols]], on=key_cols, how="left").drop(
                columns=key_cols
            )
        elif "state_join" in right.columns:
            right["_cvap_join"] = right["state_join"].astype("string").str.strip()
            left["_cvap_join"] = left["State_Full"].apply(_title_fix).astype("string").str.strip()
            key_cols = ["_cvap_year", "_cvap_join"]
            if right[key_cols].isna().any().any():
                raise ValueError("Null (Year, state_join) join key in year-matched CVAP table.")
            if right.duplicated(subset=key_cols).any():
                raise ValueError("Duplicate (Year, state_join) keys in year-matched CVAP table.")
            value_cols = [
                c
                for c in right.columns
                if c not in {"Year", "State_Abbr", "State_Full", "state_join", *key_cols}
            ]
            merged = left.merge(right[[*key_cols, *value_cols]], on=key_cols, how="left").drop(
                columns=key_cols
            )
        else:
            raise ValueError(
                "Year-matched CVAP DataFrame must include 'State_Abbr' or 'state_join'."
            )
    else:
        if "state_join" in right.columns:
            right["_cvap_join"] = right["state_join"].astype("string").str.strip()
            left["_cvap_join"] = left["State_Full"].apply(_title_fix).astype("string").str.strip()
            if right["_cvap_join"].isna().any():
                raise ValueError("Null state_join key in legacy CVAP table.")
            if right.duplicated(subset=["_cvap_join"]).any():
                raise ValueError("Duplicate state_join keys in legacy CVAP table.")
            value_cols = [
                c
                for c in right.columns
                if c not in {"Year", "State_Abbr", "State_Full", "state_join", "_cvap_join"}
            ]
            merged = left.merge(
                right[["_cvap_join", *value_cols]], on="_cvap_join", how="left"
            ).drop(columns=["_cvap_join"])
        elif "State_Abbr" in right.columns:
            right["_cvap_abbr"] = right["State_Abbr"].astype("string").str.strip().str.upper()
            left["_cvap_abbr"] = left["State_Abbr"].astype("string").str.strip().str.upper()
            if right["_cvap_abbr"].isna().any():
                raise ValueError("Null State_Abbr key in legacy CVAP table.")
            if right.duplicated(subset=["_cvap_abbr"]).any():
                raise ValueError("Duplicate State_Abbr keys in legacy CVAP table.")
            value_cols = [
                c
                for c in right.columns
                if c not in {"Year", "State_Abbr", "State_Full", "state_join", "_cvap_abbr"}
            ]
            merged = left.merge(
                right[["_cvap_abbr", *value_cols]], on="_cvap_abbr", how="left"
            ).drop(columns=["_cvap_abbr"])
        else:
            raise ValueError("Legacy CVAP DataFrame must include 'state_join' or 'State_Abbr'.")

    assert len(merged) == len(state_df), (
        f"CVAP merge changed row count: {len(state_df)} -> {len(merged)}"
    )
    return _backfill_cvap_columns(merged)


def aggregate_state_rates(
    ts: pd.DataFrame | None = None,
    cvap: pd.DataFrame | None = None,
    *,
    sentinels: pd.DataFrame | None = None,
    years: Sequence[int] = YEARS,
    min_coverage_share: float = MIN_COVERAGE_SHARE,
    min_cvap_coverage_share: float = MIN_CVAP_COVERAGE_SHARE,
) -> pd.DataFrame:
    """Aggregate EAVS jurisdiction records to coverage-guarded state-year rates.

    Parameters
    ----------
    min_coverage_share:
        Minimum dual-coverage share (default 0.80) required for matched-jurisdiction
        EAVS/EAVS rates where numerator and denominator share the same reporting units.
    min_cvap_coverage_share:
        Minimum numerator coverage share (default 0.95) required for full-state CVAP
        denominator rates (``registration_rate``, ``active_registration_rate``, and
        ``turnout_rate_cvap``) to prevent >5% downward bias when jurisdictions omit
        numerator counts against a full-state ACS CVAP denominator. Suppressed rates
        are set to ``NA`` while raw count and ``*_coverage_share`` columns remain intact.

    Hard Monotonic Algebraic Invariant
    ----------------------------------
    Active registered voters are a subset of total registered voters, so
    ``registration_rate`` (``regist_tot / cvap_est``) must never be strictly less than
    ``active_registration_rate`` (``regist_actv / cvap_est``). Whenever both rates are
    non-null and ``registration_rate < active_registration_rate`` (e.g., UT 2022 where
    Davis and Morgan Counties report ``regist_actv`` but ``-99`` for ``regist_tot``),
    ``registration_rate`` is unconditionally suppressed to ``NA`` at every
    ``min_cvap_coverage_share`` threshold while preserving raw counts and coverage shares.
    """
    if ts is None:
        ts = load_timeseries()
        if sentinels is None:
            sentinels = load_sentinel_ledger()
        if cvap is None:
            cvap = load_cvap()
    else:
        ts = ts.copy()
    if ts.empty:
        return pd.DataFrame()

    cvap_df = pd.DataFrame() if cvap is None else cvap.copy()

    year_list = list(years)
    ts = ts[ts["Year"].isin(year_list)].copy()
    if ts.empty:
        return pd.DataFrame()

    # Preserve any raw sentinel codes on uncleaned inputs before defensive masking.
    raw_cols = {
        c: ts[c].copy()
        for c in ("turnout_tot", "reg_rej", "remov_tot", "mail_rej_tot", "prov_rej")
        if c in ts.columns
    }
    present = [c for c in SUM_COLS if c in ts.columns]
    for col in present:
        ts[col] = pd.to_numeric(ts[col], errors="coerce")
        ts[col] = ts[col].where(ts[col] >= 0)

    state_df = ts.groupby(_GROUP_COLS)[present].sum(min_count=1).reset_index()

    merged = _merge_cvap(state_df, cvap_df)

    merged = merged.merge(_cvap_coverage_shares(ts), on=_GROUP_COLS, how="left")
    for rate_col, num_col, cov_col in (
        ("registration_rate", "regist_tot", "registration_rate_coverage_share"),
        ("active_registration_rate", "regist_actv", "active_registration_rate_coverage_share"),
        ("turnout_rate_cvap", "turnout_tot", "turnout_rate_cvap_coverage_share"),
    ):
        raw_rate = _safe_rate(_nonneg_float(merged, num_col), merged["cvap_est"])
        supp = merged[cov_col].isna() | (merged[cov_col] < min_cvap_coverage_share)
        if (raw_rate.notna() & supp).any():
            logger.warning(
                f"Suppressed {int((raw_rate.notna() & supp).sum())} row(s) for "
                f"'{rate_col}' (coverage < {min_cvap_coverage_share:.0%})"
            )
        merged[rate_col] = raw_rate.where(~supp, np.nan)

    # Hard monotonic algebraic invariant: active voters are a subset of total registered
    # voters, so registration_rate can never legitimately be below active_registration_rate.
    # Suppress registration_rate to NA whenever both are non-null and inverted, regardless of
    # min_cvap_coverage_share (e.g., UT 2022 partial regist_tot coverage vs full regist_actv).
    inv_mask = (
        merged["registration_rate"].notna()
        & merged["active_registration_rate"].notna()
        & (merged["registration_rate"] < merged["active_registration_rate"])
    )
    if inv_mask.any():
        inv_labels = [
            f"{st} {int(yr)}"
            for st, yr in zip(
                merged.loc[inv_mask, "State_Abbr"],
                merged.loc[inv_mask, "Year"],
                strict=True,
            )
        ]
        logger.warning(
            f"Suppressed {int(inv_mask.sum())} row(s) for 'registration_rate' "
            f"(monotonic invariant violation: registration_rate < active_registration_rate; "
            f"{', '.join(inv_labels)})"
        )
        merged["registration_rate"] = merged["registration_rate"].mask(inv_mask, np.nan)

    sent_by_col = {
        c: sentinel_series_for_column(ts, c, raw_cols.get(c), sentinels)
        for c in ("turnout_tot", "reg_rej", "remov_tot", "mail_rej_tot", "prov_rej")
        if c in ts.columns
    }
    reg_rej_eff = (
        reconcile_not_applicable_reg_rej(ts, ts["reg_rej"], sent_by_col["reg_rej"])
        if "reg_rej" in ts.columns
        else None
    )

    # (rate_name, numer, denom, coverage_weight, zero_denom_kind, numer_sentinel)
    rate_specs: list[
        tuple[str, pd.Series, pd.Series, pd.Series | None, str | None, pd.Series | None]
    ] = []
    if {"turnout_tot", "regist_tot"}.issubset(ts.columns):
        rate_specs.append(
            (
                "turnout_rate",
                ts["turnout_tot"],
                ts["regist_tot"],
                None,
                None,
                sent_by_col["turnout_tot"],
            )
        )
    if reg_rej_eff is not None and "reg_tot" in ts.columns:
        rate_specs.append(
            ("reg_rejection_rate", reg_rej_eff, ts["reg_tot"], None, "reg", sent_by_col["reg_rej"])
        )
    if {"remov_tot", "regist_tot"}.issubset(ts.columns):
        rate_specs.append(
            ("purge_rate", ts["remov_tot"], ts["regist_tot"], None, None, sent_by_col["remov_tot"])
        )
    if {"mail_rej_tot", "mail_ret"}.issubset(ts.columns):
        rate_specs.append(
            (
                "mail_rejection_rate",
                ts["mail_rej_tot"],
                ts["mail_ret"],
                None,
                "mail",
                sent_by_col["mail_rej_tot"],
            )
        )

    # Issue #30: time-consistent 2020–2024 rate = reg_rej / (reg_rej + reg_valid),
    # weighted by reg_tot for non-circular coverage.
    if reg_rej_eff is not None and {"reg_valid", "reg_tot"}.issubset(ts.columns):
        new_app_denom = (reg_rej_eff + ts["reg_valid"]).where(
            reg_rej_eff.notna() & ts["reg_valid"].notna()
        )
        rate_specs.append(
            (
                "reg_rejection_rate_new_applicants",
                reg_rej_eff,
                new_app_denom,
                ts["reg_tot"],
                "reg",
                sent_by_col["reg_rej"],
            )
        )

    # Issue #30 (2024-only): reg_tot - reg_updt (A3e is -66 in 2020–2022), weighted by reg_tot.
    if reg_rej_eff is not None and {"reg_tot", "reg_updt"}.issubset(ts.columns):
        excl_denom = (ts["reg_tot"] - ts["reg_updt"]).where(ts["reg_tot"] > ts["reg_updt"])
        rate_specs.append(
            (
                "reg_rejection_rate_excl_updates",
                reg_rej_eff,
                excl_denom,
                ts["reg_tot"],
                "reg",
                sent_by_col["reg_rej"],
            )
        )

    # EAC Appendix D denominator (E1b+E1c+E1d+E1e) with incomplete-disposition guard.
    prov_parts = {"prov_countfull", "prov_countpart", "prov_rej", "prov_oth"}
    if prov_parts.issubset(ts.columns):
        prov_denom = compute_provisional_denominator(ts)
        if "prov_tot" in ts.columns:
            prov_weight = np.maximum(ts["prov_tot"].fillna(0.0), prov_denom.fillna(0.0)).where(
                ts["prov_tot"].notna() | prov_denom.notna()
            )
        else:
            prov_weight = prov_denom
        rate_specs.append(
            (
                "provisional_rejection_rate",
                ts["prov_rej"],
                prov_denom,
                prov_weight,
                "prov",
                sent_by_col["prov_rej"],
            )
        )

    for name, numer, denom, cov_weight, zd_kind, n_sent in rate_specs:
        rate_df = _matched_state_rate(
            ts,
            numer,
            denom,
            name,
            min_coverage_share,
            coverage_weight=cov_weight,
            zero_denom_kind=zd_kind,
            numer_sentinel=n_sent,
        )
        merged = merged.merge(rate_df, on=_GROUP_COLS, how="left")

    if {"turnout_tot", "regist_tot", "regist_actv"}.issubset(merged.columns):
        actv_df = _matched_state_rate(
            ts,
            ts["turnout_tot"],
            ts["regist_actv"],
            "turnout_rate_regist_actv",
            min_coverage_share,
            coverage_weight=ts["regist_tot"],
            numer_sentinel=sent_by_col["turnout_tot"],
        )
        merged = merged.merge(actv_df, on=_GROUP_COLS, how="left")
        _fallback = merged["regist_actv"].isna() | (merged["regist_actv"] == merged["regist_tot"])
        merged["uses_regist_tot_fallback"] = _fallback
        for suffix in (
            "",
            "_coverage_share",
            "_metric_coverage_share",
            "_voter_base_coverage_share",
            "_reporting_jurisdictions",
            "_not_available_share",
            "_not_applicable_share",
        ):
            actv_col = f"turnout_rate_regist_actv{suffix}"
            tot_col = f"turnout_rate{suffix}"
            if actv_col in merged.columns and tot_col in merged.columns:
                merged[actv_col] = merged[actv_col].where(~_fallback, merged[tot_col])

    # Mandatory Dual Turnout Contract (Nyhan et al. 2017): always expose all three turnout
    # columns even on minimal synthetic inputs that omit regist_tot or regist_actv.
    for col in ("turnout_rate", "turnout_rate_regist_actv"):
        if col not in merged.columns:
            merged[col] = np.nan

    logger.info(
        f"Aggregated {len(merged)} state-year rows "
        f"({merged['State_Abbr'].nunique()} states, years={year_list})"
    )
    return merged


def main():
    logger.info("Starting state-level aggregation")
    df = aggregate_state_rates()
    if df.empty:
        logger.warning("Aggregation produced no output — skipping write.")
        return

    PROCESSED_DATA_DIR.mkdir(parents=True, exist_ok=True)
    df.to_parquet(
        OUTPUT_PATH,
        index=False,
        engine="pyarrow",
        compression="zstd",
        compression_level=3,
        write_statistics=True,
    )
    logger.info(f"Saved: {OUTPUT_PATH}")

    if "cvap_est" not in df.columns or df["cvap_est"].isna().all():
        logger.info(
            "CVAP data absent — registration_rate, active_registration_rate, and "
            "turnout_rate_cvap are NA (skipping registration_rate > 1.0 check)."
        )
        return

    over_one = df[df["registration_rate"] > 1.0][["State_Abbr", "Year", "registration_rate"]]
    if not over_one.empty:
        logger.warning(f"States with registration_rate > 1.0:\n{over_one.to_string(index=False)}")
    else:
        logger.info("No states with registration_rate > 1.0")


if __name__ == "__main__":
    main()
