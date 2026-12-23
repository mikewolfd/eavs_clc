"""Clean MIT MEDSL County Presidential Returns (2000-2024) and join to EAVS.

Guards empirically verified MEDSL data-quality and geography traps:
- Mode collapse per ``(year, state_po, raw_county_key)`` checks ``mode == "TOTAL"`` over
  real candidate rows only (retaining ``TOTAL`` when present, else keeping all rows for
  2020 split-mode counties and 2024 ``mode=NaN`` states ``ID, NC, RI, UT, WA, WI, WV, WY``).
- Excludes synthetic non-candidate rows (``TOTAL VOTES CAST``, ``UNDERVOTES``,
  ``OVERVOTES``, ``SPOILED``); computes ``total_pres_votes = dem + rep + other`` (falling
  back to raw ``totalvotes`` only when all candidate votes are null) to preserve true
  residual votes in IA/VT/AZ; excludes aggregate ``"OTHER"`` from named-candidate ranking.
- Aligns FIPS: AK 41 districts -> ``"02000"``, WI 72 counties / ~1,851 MCDs (incl.
  multi-county) -> ``"55000"``, and VT 14 counties / ~246-247 towns -> ``"50000"`` on
  both MEDSL and EAVS (mitigating EAC's 2014/2016/2020/2024 ``S*``-town county FIPS
  shift across ``SANDGATE``, ``SHELBURNE``, ``ST. ALBANS TOWN``, etc.); MO Kansas City
  (``2938000``/``36000`` -> ``"29380"``, EAVS ``canonical_geo_id == "2938000000"``)
  separate from Jackson County (``"29095"``); SD ``"46113"`` -> ``"46102"``; IL city
  boards & CT towns via ``county_fips_2020``; null-FIPS rows excluded with diagnostic
  logging.

Interpretive guardrails for downstream analysis:
- Large positive or negative ``residual_vote_rate`` outliers (flagged non-destructively via
  ``residual_vote_outlier_flag`` when ``abs(residual_vote_rate) > 0.05``, e.g., MO, SD, VA)
  diagnose EAVS ``F1a`` (``turnout_tot``) reporting discrepancies versus certified presidential
  canvass totals rather than true voter undervotes/overvotes.
- Non-provisional ``-88`` states (``ID, ME, MN, ND, NH``) lack provisional ballots by
  statute and intentionally emit ``NA`` for ``total_ballots_rejected`` and
  ``rejection_to_margin_ratio`` (``both_rejection_modes_reported == False``); use
  ``known_ballots_rejected`` when analyzing reported mail rejections in those states.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from pathlib import Path

from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa

from eavs.fips import TERRITORY_ABBRS, normalize_fips_scalar, normalize_fips_series
from eavs.geo_bridge import align_eavs_geo_bridge, load_or_build_geo_bridge
from eavs.io import apply_arrow_schema, nonneg_float, write_parquet_atomic
from medsl.config import (
    CLEANED_DATA_DIR,
    EAVS_MEDSL_PARQUET_PATH,
    MEDSL_CLEANED_PARQUET_PATH,
    MEDSL_RAW_DIR,
)
from medsl.download import MANIFEST_PATH, load_manifest

NON_CANDIDATE_LABELS = frozenset({"TOTAL VOTES CAST", "UNDERVOTES", "OVERVOTES", "SPOILED"})
DEFAULT_JOIN_YEARS: tuple[int, ...] = (2020, 2024)
RESIDUAL_VOTE_OUTLIER_THRESHOLD: float = 0.05
# Upstream MIT MEDSL countypres_2000-2024.tab folds 2020 blank/undervotes into OTHER/OTHER
# in MA (26,603 blanks across 14/14 counties) and ME (8,844 blanks across 11/16 counties)
# with zero raw BLANK/UNDERVOTES rows, producing spurious exact-zero residual votes.
MEDSL_BLANKS_FOLDED_STATE_YEARS: frozenset[tuple[int, str]] = frozenset(
    {(2020, "MA"), (2020, "ME")}
)

_AGGREGATE_CANDIDATE_BUCKETS = frozenset({"OTHER"})
_MO_KC_RAW_CODES = frozenset({"2938000", "36000", "29380"})
_EAVS_MO_KC_CODES = frozenset({"2938000000", "29380"})
_SD_LEGACY_TO_MODERN = {"46113": "46102"}
# Statewide rollups applied identically on MEDSL and EAVS sides:
# - AK ("02000"): EAVS reports statewide only while MEDSL reports 41 election districts.
# - VT ("50000"): EAC's 2014/2016/2020/2024 EAVS workbooks shift S*-town row values across
#   county FIPS prefixes (SANDGATE 5000362875, SHELBURNE 5000764300, ST. ALBANS TOWN
#   5001161750, etc.), corrupting county rollups while preserving statewide totals.
# - WI ("55000"): EAVS reports ~1,851 MCDs including multi-county municipalities.
_STATEWIDE_ROLLUP_FIPS = {"AK": "02000", "VT": "50000", "WI": "55000"}
_STATEWIDE_ROLLUP_NAMES = {"AK": "ALASKA", "VT": "VERMONT", "WI": "WISCONSIN"}
_EAVS_ID_COLS = ("Year", "State_Abbr", "FIPSCode", "Jurisdiction_Name")
_EAVS_SUM_COLS = ("turnout_tot", "regist_tot", "mail_ret", "mail_rej_tot", "prov_rej", "prov_tot")
_TURNOUT_ACTIVITY_COLS = ("regist_tot", "mail_ret", "mail_rej_tot", "prov_tot", "prov_rej")
_MEDSL_RAW_COLS = tuple(
    "year state_po county_name county_fips candidate party candidatevotes totalvotes mode".split()
)
_MEDSL_FLOAT_COLS = tuple(
    "dem_votes rep_votes other_votes total_pres_votes "
    "top_candidate_votes runner_up_votes margin_votes margin_pct".split()
)
_MEDSL_VALUE_COLS = ("county_name", "medsl_unit_count", *_MEDSL_FLOAT_COLS)

_CLEAN_SCHEMA: pa.Schema = pa.schema(
    [
        ("year", pa.int64()),
        ("state_po", pa.string()),
        ("medsl_join_fips", pa.string()),
        ("county_name", pa.string()),
        ("medsl_unit_count", pa.int64()),
        *((col, pa.float64()) for col in _MEDSL_FLOAT_COLS),
        ("medsl_blanks_folded_into_other_flag", pa.bool_()),
    ]
)
_JOIN_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("medsl_join_fips", pa.string()),
        ("county_name", pa.string()),
        ("eavs_jurisdiction_count", pa.int64()),
        ("medsl_unit_count", pa.int64()),
        ("medsl_matched", pa.bool_()),
        ("medsl_blanks_folded_into_other_flag", pa.bool_()),
        *((col, pa.int64()) for col in _EAVS_SUM_COLS),
        *((col, pa.float64()) for col in _MEDSL_FLOAT_COLS),
        ("residual_vote_count", pa.float64()),
        ("residual_vote_rate", pa.float64()),
        ("residual_vote_rate_clean", pa.float64()),
        ("negative_residual_flag", pa.bool_()),
        ("residual_vote_outlier_flag", pa.bool_()),
        ("total_ballots_rejected", pa.float64()),
        ("known_ballots_rejected", pa.float64()),
        ("both_rejection_modes_reported", pa.bool_()),
        ("rejection_to_margin_ratio", pa.float64()),
        ("material_rejection_flag", pa.bool_()),
    ]
)


def _is_blanks_folded_into_other(years: pd.Series, states: pd.Series) -> np.ndarray:
    """Return non-null bool mask for state-years where MEDSL folds blanks into OTHER."""
    out = np.zeros(len(years), dtype=bool)
    for i, (yr_val, st_val) in enumerate(zip(years.tolist(), states.tolist(), strict=True)):
        if yr_val is None or pd.isna(yr_val) or st_val is None or pd.isna(st_val):
            continue
        if (int(yr_val), str(st_val).strip().upper()) in MEDSL_BLANKS_FOLDED_STATE_YEARS:
            out[i] = True
    return out


def _require_cols(df: pd.DataFrame, required: Sequence[str], label: str) -> None:
    if missing := [col for col in required if col not in df.columns]:
        raise ValueError(f"{label} missing required column(s): {missing}")


def _safe_sum(s: pd.Series) -> float:
    return 0.0 if pd.isna(val := s.sum(min_count=1)) else float(val)


def normalize_medsl_join_fips(county_fips: pd.Series, state_po: pd.Series) -> pd.Series:
    """Normalize MEDSL ``county_fips`` to canonical EAVS county/board/statewide join keys."""
    if len(county_fips) != len(state_po):
        raise ValueError("county_fips and state_po must have identical lengths.")
    out: list[str | None] = []
    for raw_fips, raw_state in zip(county_fips.tolist(), state_po.tolist(), strict=True):
        token = normalize_fips_scalar(raw_fips)
        state = "" if raw_state is None or pd.isna(raw_state) else str(raw_state).strip().upper()
        if token is None:
            out.append(None)
        elif state == "MO" and token in _MO_KC_RAW_CODES:
            out.append("29380")
        elif state in _STATEWIDE_ROLLUP_FIPS:
            out.append(_STATEWIDE_ROLLUP_FIPS[state])
        else:
            out.append(_SD_LEGACY_TO_MODERN.get(token, token))
    return pd.Series(out, index=county_fips.index, dtype=pd.ArrowDtype(pa.string()))


def read_medsl_tsv(raw_path: Path) -> pd.DataFrame:
    """Read raw MIT MEDSL ``countypres_2000-2024.tab`` with safe string/NA parsing."""
    str_cols = ("county_fips", "state_po", "state", "county_name", "candidate", "party", "mode")
    df = pd.read_csv(
        raw_path, sep="\t", dtype=dict.fromkeys(str_cols, "string"), na_values=["NA", ""]
    )
    _require_cols(df, _MEDSL_RAW_COLS, f"MEDSL TSV {raw_path}")
    return df


def _clean_medsl_frame(raw_df: pd.DataFrame, *, years: Sequence[int] | None = None) -> pd.DataFrame:
    """Collapse modes, filter synthetic rows, normalize FIPS, and roll up to join grain."""
    _require_cols(raw_df, _MEDSL_RAW_COLS, "MEDSL input")
    work = raw_df.copy()
    work["year"] = pd.to_numeric(work["year"], errors="coerce").astype("Int64")
    work = work.dropna(subset=["year"])
    if years is not None:
        work = work[work["year"].isin({int(y) for y in years})]
    if work.empty:
        return apply_arrow_schema(pd.DataFrame(), _CLEAN_SCHEMA)

    work = work.copy()
    work["year"] = work["year"].astype("int64")
    for col in ("state_po", "county_name", "candidate", "party", "mode"):
        work[col] = work[col].astype("string").str.strip().str.upper()
    for col in ("candidatevotes", "totalvotes"):
        work[col] = pd.to_numeric(work[col], errors="coerce").astype("float64")
    work["_raw_key"] = [
        tok
        if (tok := normalize_fips_scalar(f)) is not None
        else f"NULL_FIPS::{('UNKNOWN' if n is None or pd.isna(n) else str(n))}"
        for f, n in zip(work["county_fips"].tolist(), work["county_name"].tolist(), strict=True)
    ]
    work["medsl_join_fips"] = normalize_medsl_join_fips(work["county_fips"], work["state_po"])

    # Mode collapse checking TOTAL strictly over real candidates so stray TOTAL VOTES CAST
    # rows never drop split-mode candidates (dropna=False guards null state_po rows).
    is_non_cand = work["candidate"].isin(NON_CANDIDATE_LABELS).fillna(False)
    is_total = work["mode"].eq("TOTAL").fillna(False)
    has_total = (
        (is_total & (~is_non_cand))
        .groupby([work["year"], work["state_po"], work["_raw_key"]], sort=False, dropna=False)
        .transform("any")
        .fillna(False)
        .astype(bool)
    )
    collapsed = work[(~has_total) | is_total]

    null_mask = collapsed["medsl_join_fips"].isna()
    if null_mask.any():
        null_units = (
            collapsed.loc[null_mask]
            .groupby(["year", "state_po", "_raw_key", "county_name"], dropna=False)["totalvotes"]
            .max()
        )
        logger.info(
            f"Excluding {int(null_mask.sum())} MEDSL row(s) across {len(null_units)} "
            f"null-FIPS unit(s) ({_safe_sum(null_units):,.0f} totalvotes) from county joins."
        )
    valid = collapsed.loc[~null_mask]
    if valid.empty:
        return apply_arrow_schema(pd.DataFrame(), _CLEAN_SCHEMA)

    keys = ["year", "state_po", "medsl_join_fips"]
    unit_rollup = (
        valid.groupby([*keys, "_raw_key"], sort=False, dropna=False)
        .agg(_tv=("totalvotes", "max"), county_name=("county_name", "first"))
        .groupby(level=[0, 1, 2], sort=False, dropna=False)
        .agg(
            _raw_tv=("_tv", lambda s: s.sum(min_count=1)),
            medsl_unit_count=("_tv", "size"),
            county_name=("county_name", "first"),
        )
        .reset_index()
    )
    for st, label in _STATEWIDE_ROLLUP_NAMES.items():
        unit_rollup.loc[unit_rollup["state_po"] == st, "county_name"] = label

    real = valid.loc[~valid["candidate"].isin(NON_CANDIDATE_LABELS).fillna(False)].copy()
    if real.empty:
        out = unit_rollup.rename(columns={"_raw_tv": "total_pres_votes"})
    else:
        is_dem = real["party"].eq("DEMOCRAT").fillna(False)
        is_rep = real["party"].eq("REPUBLICAN").fillna(False)
        cv = real["candidatevotes"]
        real = real.assign(
            _dem_v=cv.where(is_dem), _rep_v=cv.where(is_rep), _oth_v=cv.where(~(is_dem | is_rep))
        )
        party_agg = (
            real.groupby(keys, sort=False, dropna=False)
            .agg(
                dem_votes=("_dem_v", lambda s: s.sum(min_count=1)),
                rep_votes=("_rep_v", lambda s: s.sum(min_count=1)),
                other_votes=("_oth_v", lambda s: s.sum(min_count=1)),
                _has_any=("candidatevotes", lambda s: s.notna().any()),
            )
            .reset_index()
        )
        for pcol in ("dem_votes", "rep_votes", "other_votes"):
            party_agg[pcol] = np.where(party_agg["_has_any"], party_agg[pcol].fillna(0.0), np.nan)

        # Rank named candidates AFTER AK/VT/WI rollup, excluding aggregate "OTHER" catch-all rows.
        named = real.loc[~real["candidate"].isin(_AGGREGATE_CANDIDATE_BUCKETS).fillna(False)]
        ranked = (
            named.groupby([*keys, "candidate"], sort=False, dropna=False)["candidatevotes"]
            .sum(min_count=1)
            .reset_index()
            .dropna(subset=["candidatevotes"])
            .sort_values(
                [*keys, "candidatevotes", "candidate"],
                ascending=[True, True, True, False, True],
                kind="mergesort",
            )
        )
        ranked["_rank"] = ranked.groupby(keys, sort=False, dropna=False).cumcount()
        top_piv = (
            ranked.loc[ranked["_rank"] < 2]
            .pivot(index=keys, columns="_rank", values="candidatevotes")
            .reindex(columns=[0, 1])
            .rename(columns={0: "top_candidate_votes", 1: "runner_up_votes"})
            .reset_index()
        )
        out = unit_rollup.merge(party_agg.drop(columns=["_has_any"]), on=keys, how="left").merge(
            top_piv, on=keys, how="left"
        )
        out["runner_up_votes"] = np.where(
            out["top_candidate_votes"].notna(), out["runner_up_votes"].fillna(0.0), np.nan
        )
        cand_sum = out["dem_votes"] + out["rep_votes"] + out["other_votes"]
        out["total_pres_votes"] = cand_sum.fillna(out.pop("_raw_tv"))
        out["margin_votes"] = out["top_candidate_votes"] - out["runner_up_votes"]
        tot = out["total_pres_votes"].to_numpy(dtype=np.float64, na_value=np.nan)
        mv = out["margin_votes"].to_numpy(dtype=np.float64, na_value=np.nan)
        with np.errstate(divide="ignore", invalid="ignore"):
            out["margin_pct"] = np.where((~np.isnan(mv)) & (tot > 0.0), mv / tot, np.nan)

    out["medsl_blanks_folded_into_other_flag"] = _is_blanks_folded_into_other(
        out["year"], out["state_po"]
    )
    out = out.sort_values(keys, kind="mergesort", na_position="last").reset_index(drop=True)
    return apply_arrow_schema(out, _CLEAN_SCHEMA)


def clean_medsl_countypres(
    raw_path: Path | None = None,
    *,
    years: Sequence[int] | None = None,
    out_path: Path | None = None,
    raw_dir: Path = MEDSL_RAW_DIR,
    manifest_path: Path = MANIFEST_PATH,
) -> pd.DataFrame:
    """Parse and clean MIT MEDSL ``countypres_2000-2024.tab`` to county/statewide join grain."""
    if raw_path is None:
        m = load_manifest(manifest_path)
        resolved = Path(raw_dir) / str(m["version"]) / str(m["filename"])
    else:
        resolved = Path(raw_path)
    cleaned = _clean_medsl_frame(read_medsl_tsv(resolved), years=years)
    if out_path is not None:
        target = write_parquet_atomic(cleaned, out_path, single_row_group=True)
        logger.info(f"Saved cleaned MEDSL presidential returns ({len(cleaned):,} rows): {target}")
    return cleaned


def _derive_eavs_medsl_join_fips(
    ts_sub: pd.DataFrame, geo_bridge_df: pd.DataFrame | None
) -> pd.Series:
    """Attach bitemporal geo bridge and derive EAVS ``medsl_join_fips`` per row."""
    if geo_bridge_df is not None and "county_fips_2020" not in geo_bridge_df.columns:
        raise ValueError("geo_bridge_df must include 'county_fips_2020'.")

    joined = align_eavs_geo_bridge(
        ts_sub,
        geo_bridge_df,
        bridge_cols=("canonical_geo_id", "county_fips_2020"),
    )
    cids = (
        joined["canonical_geo_id"].astype("string").str.strip()
        if "canonical_geo_id" in joined.columns
        else pd.Series(pd.NA, index=joined.index, dtype="string")
    )
    st_s = joined["State_Abbr"].astype("string").str.strip().str.upper().fillna("")
    fips_s = normalize_fips_series(joined["FIPSCode"]).fillna("")
    base = pd.Series(
        [
            None if (t := normalize_fips_scalar(v)) is None else _SD_LEGACY_TO_MODERN.get(t, t)
            for v in joined["county_fips_2020"].tolist()
        ],
        index=joined.index,
        dtype="string",
    )
    for st_code, sw_fips in _STATEWIDE_ROLLUP_FIPS.items():
        base = base.mask(st_s == st_code, sw_fips)
    is_mo_kc = (st_s == "MO") & (
        cids.eq("2938000000").fillna(False) | fips_s.isin(_EAVS_MO_KC_CODES)
    )
    base = base.mask(is_mo_kc, "29380")
    return pd.Series(base.to_numpy(), index=ts_sub.index, dtype=pd.ArrowDtype(pa.string()))


def join_medsl_to_eavs(
    medsl_df: pd.DataFrame,
    ts_df: pd.DataFrame,
    geo_bridge_df: pd.DataFrame | None = None,
    *,
    years: Sequence[int] = DEFAULT_JOIN_YEARS,
    out_path: Path | None = None,
) -> pd.DataFrame:
    """Roll EAVS to MEDSL grain, join returns, and compute residual & materiality metrics.

    Active-constituent completeness gate on multi-jurisdiction rollups:
    - County-level ``turnout_tot`` (and dependent ``residual_vote_count`` /
      ``residual_vote_rate``) requires every constituent jurisdiction reporting positive voter
      or ballot activity (``regist_tot > 0``, ``mail_ret > 0``, ``mail_rej_tot > 0``,
      ``prov_tot > 0``, or ``prov_rej > 0``) to report non-null ``turnout_tot`` before emitting
      a county sum (e.g., suppresses partial Cook County IL 2008 when Chicago City omits
      ``turnout_tot`` while preserving Maine counties whose ``-88`` consolidated townships have
      all counts null because their votes are reported under sibling municipalities).
    - County-level ``mail_rej_tot`` and ``prov_rej`` require every active constituent
      jurisdiction (``turnout_tot > 0``, or ``turnout_tot`` null with positive registration,
      mail, or provisional activity) to have a non-null count before emitting a county sum
      (e.g., suppresses partial Knox County IL 2024 ``mail_rej_tot`` when Galesburg City is
      null, while preserving Maine counties whose inactive ``-88`` unorganized townships have
      all counts null and excluding explicit zero-turnout rows with ``turnout_tot == 0``).
    - Non-provisional ``-88`` states (``ID, ME, MN, ND, NH``) lack provisional ballots by
      statute; their ``prov_rej`` is ``NA``, ``both_rejection_modes_reported`` is ``False``,
      and ``total_ballots_rejected`` / ``rejection_to_margin_ratio`` are intentionally ``NA``,
      while their reported mail rejections remain available in ``known_ballots_rejected``.
    - Large positive or negative ``residual_vote_rate`` outliers (flagged non-destructively via
      ``residual_vote_outlier_flag`` when ``abs(residual_vote_rate) > 0.05``, e.g., MO, SD, VA)
      diagnose EAVS ``F1a`` (``turnout_tot``) vs. certified canvass discrepancies rather than
      true voter undervotes or overvotes.
    """
    _require_cols(ts_df, _EAVS_ID_COLS, "ts_df")
    _require_cols(medsl_df, ("year", "state_po", "medsl_join_fips"), "medsl_df")

    year_set = {int(y) for y in years}
    ts_sub = ts_df.loc[pd.to_numeric(ts_df["Year"], errors="coerce").isin(year_set)].copy()
    if ts_sub.empty:
        return apply_arrow_schema(pd.DataFrame(), _JOIN_SCHEMA)

    ts_sub["Year"] = pd.to_numeric(ts_sub["Year"], errors="coerce").astype("int64")
    ts_sub["State_Abbr"] = ts_sub["State_Abbr"].astype("string").str.strip().str.upper()
    ts_sub["medsl_join_fips"] = _derive_eavs_medsl_join_fips(ts_sub, geo_bridge_df)
    for col in _EAVS_SUM_COLS:
        ts_sub[col] = (
            nonneg_float(ts_sub[col])
            if col in ts_sub.columns
            else pd.Series(pd.NA, index=ts_sub.index, dtype="Float64")
        )

    unmapped = ts_sub["medsl_join_fips"].isna()
    if unmapped.any():
        logger.info(
            f"Unmapped EAVS rows (null medsl_join_fips): {int(unmapped.sum())} rows "
            f"({_safe_sum(ts_sub.loc[unmapped, 'turnout_tot']):,.0f} turnout_tot)."
        )
    mapped_ts = ts_sub.loc[~unmapped].copy()
    if mapped_ts.empty:
        return apply_arrow_schema(pd.DataFrame(), _JOIN_SCHEMA)

    is_active = (mapped_ts["turnout_tot"].notna() & (mapped_ts["turnout_tot"] > 0.0)).fillna(False)
    has_other_activity = pd.Series(False, index=mapped_ts.index, dtype=bool)
    for act_col in _TURNOUT_ACTIVITY_COLS:
        has_other_activity |= (mapped_ts[act_col].notna() & (mapped_ts[act_col] > 0.0)).fillna(
            False
        )
    is_active_constituent = is_active | (has_other_activity & mapped_ts["turnout_tot"].isna())
    mapped_ts["_inc_turnout"] = (has_other_activity & mapped_ts["turnout_tot"].isna()).astype(bool)
    mapped_ts["_inc_mail"] = (is_active_constituent & mapped_ts["mail_rej_tot"].isna()).astype(bool)
    mapped_ts["_inc_prov"] = (is_active_constituent & mapped_ts["prov_rej"].isna()).astype(bool)

    join_keys = ["Year", "State_Abbr", "medsl_join_fips"]
    eavs_agg = (
        mapped_ts.groupby(join_keys, sort=False, dropna=True)
        .agg(
            **{col: (col, lambda s: s.sum(min_count=1)) for col in _EAVS_SUM_COLS},
            eavs_jurisdiction_count=("Jurisdiction_Name", "size"),
            _inc_turnout=("_inc_turnout", "any"),
            _inc_mail=("_inc_mail", "any"),
            _inc_prov=("_inc_prov", "any"),
        )
        .reset_index()
    )
    eavs_agg["turnout_tot"] = eavs_agg["turnout_tot"].where(~eavs_agg.pop("_inc_turnout"))
    eavs_agg["mail_rej_tot"] = eavs_agg["mail_rej_tot"].where(~eavs_agg.pop("_inc_mail"))
    eavs_agg["prov_rej"] = eavs_agg["prov_rej"].where(~eavs_agg.pop("_inc_prov"))

    m = medsl_df.assign(
        Year=pd.to_numeric(medsl_df["year"], errors="coerce").astype("Int64"),
        State_Abbr=medsl_df["state_po"].astype("string").str.strip().str.upper(),
        medsl_join_fips=medsl_df["medsl_join_fips"].astype("string").str.strip(),
    )
    m = m.loc[
        m["Year"].isin(year_set) & m["medsl_join_fips"].notna() & (m["medsl_join_fips"] != "")
    ].copy()
    m["Year"] = m["Year"].astype("int64")
    if m.duplicated(subset=join_keys).any():
        dups = m.loc[m.duplicated(subset=join_keys), join_keys].head(5).to_dict(orient="records")
        raise ValueError(
            f"medsl_df contains duplicate (Year, State_Abbr, medsl_join_fips) keys: {dups}"
        )
    m_cols = [*join_keys, *_MEDSL_VALUE_COLS]
    if "medsl_blanks_folded_into_other_flag" in m.columns:
        m_cols.append("medsl_blanks_folded_into_other_flag")
    m_right = m.reindex(columns=m_cols)
    joined = eavs_agg.merge(
        m_right.assign(_matched=1),
        on=join_keys,
        how="left",
        validate="many_to_one",
    )
    joined["medsl_matched"] = joined.pop("_matched").notna().to_numpy(dtype=bool)
    blanks_folded = _is_blanks_folded_into_other(joined["Year"], joined["State_Abbr"])
    if "medsl_blanks_folded_into_other_flag" in joined.columns:
        upstream_flag = (
            joined["medsl_blanks_folded_into_other_flag"].fillna(False).to_numpy(dtype=bool)
        )
        blanks_folded = blanks_folded | upstream_flag
    joined["medsl_blanks_folded_into_other_flag"] = blanks_folded

    turnout, pres_tot, margin, mail_rej, prov_rej = (
        pd.to_numeric(joined[c], errors="coerce").to_numpy(dtype=np.float64, na_value=np.nan)
        for c in ("turnout_tot", "total_pres_votes", "margin_votes", "mail_rej_tot", "prov_rej")
    )
    resid_ok = (~np.isnan(turnout)) & (~np.isnan(pres_tot)) & (~blanks_folded)
    resid_cnt = np.where(resid_ok, turnout - pres_tot, np.nan)
    both_rej = (~np.isnan(mail_rej)) & (~np.isnan(prov_rej))
    any_rej = (~np.isnan(mail_rej)) | (~np.isnan(prov_rej))
    total_rej = np.where(both_rej, mail_rej + prov_rej, np.nan)
    known_rej = np.where(
        any_rej,
        np.where(np.isnan(mail_rej), 0.0, mail_rej) + np.where(np.isnan(prov_rej), 0.0, prov_rej),
        np.nan,
    )
    with np.errstate(divide="ignore", invalid="ignore"):
        resid_rate = np.where(resid_ok & (turnout > 0.0), resid_cnt / turnout, np.nan)
        rej_ratio = np.where(
            both_rej & (~np.isnan(margin)) & (margin > 0.0), total_rej / margin, np.nan
        )

    zero_turnout_outlier = resid_ok & (turnout == 0.0) & (pres_tot > 0.0)
    finite_rate = ~np.isnan(resid_rate)
    outlier_flag = pd.Series(pd.NA, index=joined.index, dtype="boolean")
    outlier_flag.loc[finite_rate] = (
        np.abs(resid_rate[finite_rate]) > RESIDUAL_VOTE_OUTLIER_THRESHOLD
    )
    outlier_flag.loc[zero_turnout_outlier] = True
    resid_rate_clean = np.where((outlier_flag == True).fillna(False), np.nan, resid_rate)  # noqa: E712

    neg_resid_flag = pd.Series(pd.NA, index=joined.index, dtype="boolean")
    neg_resid_flag.loc[resid_ok] = resid_cnt[resid_ok] < 0.0

    pos_margin = (~np.isnan(margin)) & (margin > 0.0)
    mat_true = pos_margin & ((both_rej & (total_rej >= margin)) | (any_rej & (known_rej >= margin)))
    mat_false = both_rej & pos_margin & (total_rej < margin)
    mat_rej_flag = pd.Series(pd.NA, index=joined.index, dtype="boolean")
    mat_rej_flag.loc[mat_false] = False
    mat_rej_flag.loc[mat_true] = True

    joined = (
        joined.assign(
            residual_vote_count=resid_cnt,
            residual_vote_rate=resid_rate,
            residual_vote_rate_clean=resid_rate_clean,
            negative_residual_flag=neg_resid_flag,
            residual_vote_outlier_flag=outlier_flag,
            total_ballots_rejected=total_rej,
            known_ballots_rejected=known_rej,
            both_rejection_modes_reported=both_rej,
            rejection_to_margin_ratio=rej_ratio,
            material_rejection_flag=mat_rej_flag,
        )
        .sort_values(join_keys, kind="mergesort", na_position="last")
        .reset_index(drop=True)
    )
    result = apply_arrow_schema(joined, _JOIN_SCHEMA)
    if out_path is not None:
        target = write_parquet_atomic(result, out_path, single_row_group=True)
        logger.info(f"Saved EAVS-MEDSL presidential join ({len(result):,} rows): {target}")
    return result


def summarize_eavs_medsl_coverage(
    joined_df: pd.DataFrame, ts_df: pd.DataFrame, *, years: Sequence[int] = DEFAULT_JOIN_YEARS
) -> pd.DataFrame:
    """Compute per-cycle 50-state+DC turnout-weighted EAVS-to-MEDSL match diagnostics."""
    year_set = {int(y) for y in years}
    ts_sub = ts_df.assign(
        Year=pd.to_numeric(ts_df["Year"], errors="coerce").astype("Int64"),
        State_Abbr=ts_df["State_Abbr"].astype("string").str.strip().str.upper(),
        turnout_tot=nonneg_float(ts_df["turnout_tot"]),
    )
    ts_sub = ts_sub.loc[
        ts_sub["Year"].isin(year_set) & (~ts_sub["State_Abbr"].isin(TERRITORY_ABBRS))
    ]
    j_ok = joined_df.loc[
        (~joined_df["State_Abbr"].isin(TERRITORY_ABBRS)) & joined_df["medsl_matched"].fillna(False)
    ]
    rows = []
    for yr in sorted(year_set):
        total_t = _safe_sum(ts_sub.loc[ts_sub["Year"] == yr, "turnout_tot"])
        j_yr = j_ok.loc[j_ok["Year"] == yr]
        matched_t = _safe_sum(j_yr["turnout_tot"])
        rows.append(
            {
                "Year": yr,
                "eavs_50state_dc_turnout": total_t,
                "matched_units": int(len(j_yr)),
                "matched_turnout": matched_t,
                "turnout_match_share": matched_t / total_t if total_t > 0.0 else float("nan"),
            }
        )
    return pd.DataFrame(rows)


def run_medsl_clean(
    *,
    raw_path: Path | None = None,
    ts_path: Path | None = None,
    geo_bridge_path: Path | None = None,
    medsl_out_path: Path | None = MEDSL_CLEANED_PARQUET_PATH,
    out_path: Path = EAVS_MEDSL_PARQUET_PATH,
    years: Sequence[int] = DEFAULT_JOIN_YEARS,
) -> pd.DataFrame:
    """Clean MEDSL returns, join to EAVS timeseries + geo bridge, and write enriched Parquet."""
    medsl_df = clean_medsl_countypres(raw_path=raw_path, years=years, out_path=medsl_out_path)
    resolved_ts_path = (
        Path(ts_path) if ts_path is not None else CLEANED_DATA_DIR / "timeseries.parquet"
    )
    ts_df = pd.read_parquet(resolved_ts_path)
    bridge_df = load_or_build_geo_bridge(
        ts_df,
        ts_path=resolved_ts_path,
        geo_bridge_path=geo_bridge_path,
    )
    joined = join_medsl_to_eavs(medsl_df, ts_df, bridge_df, years=years, out_path=out_path)
    coverage = summarize_eavs_medsl_coverage(joined, ts_df, years=years)
    for row in coverage.itertuples(index=False):
        share_str = (
            f"{row.turnout_match_share:.4%}" if not pd.isna(row.turnout_match_share) else "NA"
        )
        logger.info(
            f"MEDSL coverage {int(row.Year)}: {int(row.matched_units):,} matched units, "
            f"{row.matched_turnout:,.0f} / {row.eavs_50state_dc_turnout:,.0f} "
            f"50-state+DC turnout ({share_str})"
        )
    return joined


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Clean MIT MEDSL returns and join to EAVS.")
    parser.add_argument(
        "--raw-path",
        type=Path,
        default=None,
        help="Optional override for raw MEDSL countypres TSV path.",
    )
    parser.add_argument(
        "--ts-path",
        type=Path,
        default=None,
        help="Input EAVS timeseries Parquet path (defaults to data/cleaned/timeseries.parquet).",
    )
    parser.add_argument(
        "--geo-bridge-path",
        type=Path,
        default=None,
        help="Optional EAVS geo bridge Parquet path (loads sibling or auto-builds if omitted).",
    )
    parser.add_argument(
        "--medsl-out-path",
        type=Path,
        default=MEDSL_CLEANED_PARQUET_PATH,
        help="Output path for cleaned MEDSL county Parquet.",
    )
    parser.add_argument(
        "--out-path",
        type=Path,
        default=EAVS_MEDSL_PARQUET_PATH,
        help="Output path for joined EAVS-MEDSL presidential Parquet.",
    )
    parser.add_argument(
        "--years",
        type=int,
        nargs="+",
        default=list(DEFAULT_JOIN_YEARS),
        help="Presidential election years to join (default: 2020 2024).",
    )
    args = parser.parse_args(argv)
    run_medsl_clean(
        raw_path=args.raw_path,
        ts_path=args.ts_path,
        geo_bridge_path=args.geo_bridge_path,
        medsl_out_path=args.medsl_out_path,
        out_path=args.out_path,
        years=tuple(args.years),
    )


if __name__ == "__main__":
    main()
