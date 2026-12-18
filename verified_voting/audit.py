"""Paperless DRE cross-audit and vendor-stratified EAVS -99/-88 missingness audit.

Audit methodology:
- ``audit_paperless_dre`` evaluates primary agreement strictly against Verified Voting
  Verifier **standalone** paperless DREs (``verifier_has_standalone_paperless_dre``)
  versus EAVS ``drenovvpat_use == 1`` across 6 canonical classes. Hybrid-only optical
  scan/assistive DRE interfaces without VVPAT (notably Oklahoma's 77 counties deploying
  Hart InterCivic ``eScan A/T`` ``Hybrid Optical Scan/DRE``) are explicitly separated
  via jurisdiction-level ``hybrid_only_paperless_dre`` and state-level
  ``verifier_hybrid_paperless_dre_count`` rather than misgraded as standalone DRE
  discrepancies.
- ``audit_vendor_missingness`` stratifies EAC ``-99`` (Not Available) separately from
  ``-88`` (Not Applicable), ``-77`` (Valid Skip), and ``-66`` (Not Asked) by voting
  equipment vendor (Greene 2019; Gill 2019), supports ``variable_scope`` selection
  (``"core"`` vs Section F ``"equipment"``), and reports state-confounding controls
  (``dominant_state``, ``dominant_state_share``, ``within_state_comparable_states``,
  ``within_state_comparable_jurisdictions``, ``state_adjusted_99_delta``) so raw
  vendor missingness gaps are not misattributed across state election-administration
  regimes.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Sequence
from typing import Any, Literal

from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa

from eavs.fips import normalize_fips_series
from eavs.sentinels import CORE_RATE_COLUMNS, KNOWN_NEGATIVE_SENTINELS, TEXT_TO_SENTINEL_CODE

DRE_AGREEMENT_STATUSES: tuple[str, ...] = (
    "agree_paperless_dre",
    "agree_no_paperless_dre",
    "verifier_only_paperless_dre",
    "eavs_only_paperless_dre",
    "eavs_missing",
    "verifier_unmatched",
)
EQUIPMENT_AUDIT_COLUMNS: tuple[str, ...] = ("drenovvpat_use", "epb_use")
_VALID_VARIABLE_SCOPES: frozenset[str] = frozenset({"core", "equipment"})
_PLACEHOLDER_MFRS: frozenset[str] = frozenset(
    {"", "NOT APPLICABLE", "N/A", "NA", "NONE", "UNKNOWN"}
)
_TUPLE_JOIN_COLS: tuple[str, ...] = ("Year", "State_Abbr", "FIPSCode", "Jurisdiction_Name")
_TEXT_SENTINEL_STR_MAP: dict[str, str] = {k: str(v) for k, v in TEXT_TO_SENTINEL_CODE.items()}

_VENDOR_BY_VAR_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("manufacturer", pa.string()),
    ("variable", pa.string()),
    ("jurisdictions_total", pa.int64()),
    ("not_available_99_count", pa.int64()),
    ("not_available_99_rate", pa.float64()),
    ("not_applicable_88_count", pa.int64()),
    ("not_applicable_88_rate", pa.float64()),
    ("valid_skip_77_count", pa.int64()),
    ("not_asked_66_count", pa.int64()),
    ("not_available_99_of_applicable_rate", pa.float64()),
    ("dominant_state", pa.string()),
    ("dominant_state_share", pa.float64()),
    ("within_state_comparable_states", pa.int64()),
    ("within_state_comparable_jurisdictions", pa.int64()),
    ("state_adjusted_99_delta", pa.float64()),
)
_VENDOR_OVERALL_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("Year", pa.int64()),
    ("manufacturer", pa.string()),
    ("jurisdictions_total", pa.int64()),
    ("variables_audited", pa.int64()),
    ("total_variable_cells", pa.int64()),
    ("not_available_99_count", pa.int64()),
    ("not_available_99_rate", pa.float64()),
    ("not_applicable_88_count", pa.int64()),
    ("not_applicable_88_rate", pa.float64()),
    ("valid_skip_77_count", pa.int64()),
    ("not_asked_66_count", pa.int64()),
    ("jurisdictions_with_any_99", pa.int64()),
    ("jurisdictions_with_any_99_rate", pa.float64()),
    ("dominant_state", pa.string()),
    ("dominant_state_share", pa.float64()),
    ("within_state_comparable_states", pa.int64()),
    ("within_state_comparable_jurisdictions", pa.int64()),
    ("state_adjusted_99_delta", pa.float64()),
)


def _cast_arrow_schema(
    df: pd.DataFrame,
    schema: Sequence[tuple[str, pa.DataType]],
) -> pd.DataFrame:
    """Cast ``df`` (including empty frames) to exact ordered nullable PyArrow dtypes."""
    if df.empty:
        return pd.DataFrame(
            {col: pd.Series([], dtype=pd.ArrowDtype(pa_type)) for col, pa_type in schema}
        )
    out = df.copy()
    for col, pa_type in schema:
        dtype = pd.ArrowDtype(pa_type)
        if col not in out.columns:
            out[col] = pd.Series(pd.NA, index=out.index, dtype=dtype)
        elif pa.types.is_integer(pa_type) or pa.types.is_floating(pa_type):
            out[col] = pd.to_numeric(out[col], errors="coerce").astype(dtype)
        elif pa.types.is_boolean(pa_type):
            out[col] = out[col].astype("boolean").astype(dtype)
        else:
            out[col] = out[col].astype(dtype)
    return out[[col for col, _ in schema]]


def _is_valid_manufacturer(name: str | None) -> bool:
    return name is not None and name.strip().upper() not in _PLACEHOLDER_MFRS


def audit_paperless_dre(joined_df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Cross-audit Verifier **standalone** paperless DREs vs EAVS ``drenovvpat_use == 1``.

    Returns ``(jurisdiction_audit_df, state_summary_df)``. Primary agreement metrics
    (``dre_agreement_status``, ``discrepancy_count``, ``overall_agreement_rate``,
    ``eavs_positive_agreement_rate``, and ``verifier_standalone_paperless_dre_count``)
    are evaluated strictly against ``verifier_has_standalone_paperless_dre`` (raising
    ``ValueError`` fail-closed if that column is absent).

    Hybrid-only optical-scan/assistive-DRE interfaces without VVPAT (such as Oklahoma's
    77 counties using Hart InterCivic ``eScan A/T`` ``Hybrid Optical Scan/DRE``) are
    explicitly separated via jurisdiction-level ``hybrid_only_paperless_dre``
    (``verifier_has_paperless_dre & ~verifier_has_standalone_paperless_dre``, nulls
    treated as ``False``) and state-level ``verifier_hybrid_paperless_dre_count``
    (count of matched jurisdictions with ``hybrid_only_paperless_dre == True``).

    Note that ``eavs_paperless_dre_count`` and ``verifier_standalone_paperless_dre_count``
    in ``state_summary_df`` count **pairwise-comparable** jurisdictions (rows with
    non-null values on both sides), while ``verifier_hybrid_paperless_dre_count`` counts
    all matched jurisdictions with hybrid-only paperless DRE interfaces.
    """
    if "verifier_has_standalone_paperless_dre" not in joined_df.columns:
        raise ValueError(
            "joined_df missing required column 'verifier_has_standalone_paperless_dre'; "
            "pass the output of join_verifier_to_eavs() so standalone paperless DREs are "
            "audited separately from hybrid optical-scan/DRE systems."
        )

    working = joined_df.copy()
    if "drenovvpat_use" in working.columns:
        eavs_raw = pd.to_numeric(working["drenovvpat_use"], errors="coerce")
        eavs_clean = eavs_raw.where(eavs_raw.isin([0, 1]))
    else:
        eavs_clean = pd.Series(np.nan, index=working.index, dtype="float64")

    v_standalone = working["verifier_has_standalone_paperless_dre"].tolist()
    statuses: list[str] = []
    for e_val, v_val in zip(eavs_clean.tolist(), v_standalone, strict=True):
        if v_val is None or pd.isna(v_val):
            statuses.append("verifier_unmatched")
        elif e_val is None or pd.isna(e_val):
            statuses.append("eavs_missing")
        else:
            e_flag, v_flag = int(e_val) == 1, bool(v_val)
            if e_flag and v_flag:
                statuses.append("agree_paperless_dre")
            elif not e_flag and not v_flag:
                statuses.append("agree_no_paperless_dre")
            elif not e_flag and v_flag:
                statuses.append("verifier_only_paperless_dre")
            else:
                statuses.append("eavs_only_paperless_dre")

    v_standalone_bool = (
        working["verifier_has_standalone_paperless_dre"].astype("boolean").fillna(False)
    )
    if "verifier_has_paperless_dre" in working.columns:
        v_any_bool = working["verifier_has_paperless_dre"].astype("boolean").fillna(False)
        hybrid_only = v_any_bool & ~v_standalone_bool
    elif "verifier_has_hybrid_paperless_dre" in working.columns:
        v_hybrid_bool = working["verifier_has_hybrid_paperless_dre"].astype("boolean").fillna(False)
        hybrid_only = v_hybrid_bool & ~v_standalone_bool
    else:
        hybrid_only = pd.Series(False, index=working.index, dtype="boolean")

    keep_cols = [
        c
        for c in (
            "eavs_row_id",
            "Year",
            "State_Abbr",
            "FIPSCode",
            "Jurisdiction_Name",
            "fips_10_digit",
            "verifier_jurisdiction",
            "verifier_join_method",
            "drenovvpat_use",
            "verifier_has_paperless_dre",
            "verifier_has_standalone_paperless_dre",
            "verifier_has_hybrid_paperless_dre",
            "has_vvpat_gap",
            "verifier_dre_models",
            "verifier_primary_manufacturer",
        )
        if c in working.columns
    ]
    jurisdiction_audit = working[keep_cols].copy()
    jurisdiction_audit["hybrid_only_paperless_dre"] = hybrid_only.astype(pd.ArrowDtype(pa.bool_()))
    jurisdiction_audit["dre_agreement_status"] = pd.Series(
        statuses, index=jurisdiction_audit.index, dtype=pd.ArrowDtype(pa.string())
    )

    group_cols = [c for c in ("Year", "State_Abbr") if c in jurisdiction_audit.columns]
    summary_schema: list[tuple[str, pa.DataType]] = [
        *((("Year", pa.int64()),) if "Year" in group_cols else ()),
        *((("State_Abbr", pa.string()),) if "State_Abbr" in group_cols else ()),
        ("eavs_jurisdictions", pa.int64()),
        ("matched_jurisdictions", pa.int64()),
        ("comparable_jurisdictions", pa.int64()),
        ("eavs_paperless_dre_count", pa.int64()),
        ("verifier_standalone_paperless_dre_count", pa.int64()),
        ("verifier_hybrid_paperless_dre_count", pa.int64()),
        *((status, pa.int64()) for status in DRE_AGREEMENT_STATUSES),
        ("discrepancy_count", pa.int64()),
        ("overall_agreement_rate", pa.float64()),
        ("eavs_positive_agreement_rate", pa.float64()),
    ]
    if not group_cols or jurisdiction_audit.empty:
        return jurisdiction_audit, _cast_arrow_schema(pd.DataFrame(), summary_schema)

    summary_rows: list[dict[str, Any]] = []
    for key, grp in jurisdiction_audit.groupby(group_cols, dropna=False, sort=True):
        key_tuple = key if isinstance(key, tuple) else (key,)
        counts = grp["dre_agreement_status"].value_counts().to_dict()
        agree_pos = int(counts.get("agree_paperless_dre", 0))
        agree_neg = int(counts.get("agree_no_paperless_dre", 0))
        v_only = int(counts.get("verifier_only_paperless_dre", 0))
        e_only = int(counts.get("eavs_only_paperless_dre", 0))
        e_miss = int(counts.get("eavs_missing", 0))
        v_unm = int(counts.get("verifier_unmatched", 0))
        comparable = agree_pos + agree_neg + v_only + e_only
        eavs_pos = agree_pos + e_only
        matched_mask = grp["dre_agreement_status"] != "verifier_unmatched"
        hybrid_count = int((matched_mask & grp["hybrid_only_paperless_dre"].fillna(False)).sum())
        summary_rows.append(
            {
                **dict(zip(group_cols, key_tuple, strict=True)),
                "eavs_jurisdictions": len(grp),
                "matched_jurisdictions": len(grp) - v_unm,
                "comparable_jurisdictions": comparable,
                "eavs_paperless_dre_count": eavs_pos,
                "verifier_standalone_paperless_dre_count": agree_pos + v_only,
                "verifier_hybrid_paperless_dre_count": hybrid_count,
                "agree_paperless_dre": agree_pos,
                "agree_no_paperless_dre": agree_neg,
                "verifier_only_paperless_dre": v_only,
                "eavs_only_paperless_dre": e_only,
                "eavs_missing": e_miss,
                "verifier_unmatched": v_unm,
                "discrepancy_count": v_only + e_only,
                "overall_agreement_rate": (
                    (agree_pos + agree_neg) / comparable if comparable > 0 else np.nan
                ),
                "eavs_positive_agreement_rate": agree_pos / eavs_pos if eavs_pos > 0 else np.nan,
            }
        )
    return jurisdiction_audit, _cast_arrow_schema(pd.DataFrame(summary_rows), summary_schema)


def _make_4tuple_key(df: pd.DataFrame) -> pd.Series:
    yr = (
        pd.to_numeric(df["Year"], errors="coerce")
        .map(lambda v: str(int(v)) if v is not None and not pd.isna(v) else "NA")
        .tolist()
    )
    st = [
        str(v).strip().upper() if v is not None and not pd.isna(v) else "NA"
        for v in df["State_Abbr"].tolist()
    ]
    fips = [
        str(v).strip() if v is not None and not pd.isna(v) else "NA"
        for v in normalize_fips_series(df["FIPSCode"]).tolist()
    ]
    jn = [
        " ".join(str(v).upper().split()) if v is not None and not pd.isna(v) else "NA"
        for v in df["Jurisdiction_Name"].tolist()
    ]
    return pd.Series(
        [f"{y}|{s}|{f}|{j}" for y, s, f, j in zip(yr, st, fips, jn, strict=True)],
        index=df.index,
        dtype=pd.ArrowDtype(pa.string()),
    )


def _extract_inline_sentinels_by_row_idx(
    working: pd.DataFrame,
    vars_list: Sequence[str],
) -> dict[tuple[int, str], int]:
    """Read inline EAC negative/text sentinels directly by ``working`` positional index."""
    sentinels: dict[tuple[int, str], int] = {}
    known = list(KNOWN_NEGATIVE_SENTINELS)
    for var in vars_list:
        ser = working[var]
        if pd.api.types.is_numeric_dtype(ser.dtype):
            num = pd.to_numeric(ser, errors="coerce")
        else:
            mapped = ser.astype("string").str.strip().str.upper().replace(_TEXT_SENTINEL_STR_MAP)
            num = pd.to_numeric(mapped, errors="coerce")
        arr = num.to_numpy(dtype=np.float64, na_value=np.nan)
        mask = (~np.isnan(arr)) & np.isin(arr, known)
        for ridx in np.flatnonzero(mask):
            code = -99 if arr[ridx] == -99999 else int(arr[ridx])
            sentinels[(int(ridx), var)] = code
    return sentinels


def _align_sentinel_ledger(
    working: pd.DataFrame,
    sentinels_df: pd.DataFrame,
    vars_list: Sequence[str],
) -> dict[tuple[int, str], int]:
    """Validate and align an external sentinel ledger to ``working._row_idx`` fail-closed."""
    missing_core = [c for c in ("variable", "sentinel_code") if c not in sentinels_df.columns]
    if missing_core:
        raise ValueError(f"sentinels_df missing required column(s): {missing_core}.")

    ledger_has_row_id = "eavs_row_id" in sentinels_df.columns
    ledger_has_4tuple = all(c in sentinels_df.columns for c in _TUPLE_JOIN_COLS)
    if not ledger_has_row_id and not ledger_has_4tuple:
        raise ValueError(
            "sentinels_df must include either 'eavs_row_id' or the 4-tuple "
            f"{list(_TUPLE_JOIN_COLS)}."
        )

    use_row_id = (
        ledger_has_row_id
        and "eavs_row_id" in working.columns
        and bool(working["eavs_row_id"].notna().all())
        and bool(working["eavs_row_id"].is_unique)
        and (sentinels_df.empty or bool(sentinels_df["eavs_row_id"].notna().all()))
    )
    if not use_row_id:
        missing_left = [c for c in _TUPLE_JOIN_COLS if c not in working.columns]
        missing_right = [c for c in _TUPLE_JOIN_COLS if c not in sentinels_df.columns]
        if missing_left or missing_right:
            raise ValueError(
                "Cannot join sentinels_df via eavs_row_id (missing/null/non-unique) "
                f"and 4-tuple fallback is incomplete (joined_df missing {missing_left}, "
                f"sentinels_df missing {missing_right})."
            )

    if sentinels_df.empty:
        return {}

    l_sub = sentinels_df[sentinels_df["variable"].isin(vars_list)].copy()
    if l_sub.empty:
        return {}
    l_sub["_code"] = pd.to_numeric(l_sub["sentinel_code"], errors="coerce").replace(-99999, -99)
    l_sub = l_sub[l_sub["_code"].isin([-66, -77, -88, -99])].copy()
    if l_sub.empty:
        return {}

    left_keys = working[["_row_idx"]].copy()
    if use_row_id:
        left_keys["_k"] = working["eavs_row_id"].astype("string")
        l_sub["_k"] = l_sub["eavs_row_id"].astype("string")
    else:
        left_keys["_k"] = _make_4tuple_key(working)
        l_sub["_k"] = _make_4tuple_key(l_sub)

    l_dedup = l_sub.dropna(subset=["_k"]).drop_duplicates(subset=["_k", "variable"])
    aligned = left_keys.dropna(subset=["_k"]).merge(
        l_dedup[["_k", "variable", "_code"]], on="_k", how="inner"
    )
    return {
        (int(ridx), str(var_name)): int(scode)
        for ridx, var_name, scode in zip(
            aligned["_row_idx"].tolist(),
            aligned["variable"].tolist(),
            aligned["_code"].tolist(),
            strict=True,
        )
    }


def audit_vendor_missingness(
    joined_df: pd.DataFrame,
    sentinels_df: pd.DataFrame | None = None,
    *,
    variables: Sequence[str] | None = None,
    variable_scope: Literal["core", "equipment"] = "core",
    manufacturer_col: str = "verifier_manufacturers",
    explode_manufacturers: bool | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Audit EAVS ``-99`` (Not Available) vs ``-88`` (Not Applicable) rates by equipment vendor.

    Explodes ``verifier_manufacturers`` per jurisdiction by default (or groups directly on
    ``verifier_primary_manufacturer``). When ``variables`` is ``None``, ``variable_scope``
    selects either the default core EAVS variables (``"core"`` -> ``CORE_RATE_COLUMNS``) or
    Section F voting-equipment variables (``"equipment"`` -> ``EQUIPMENT_AUDIT_COLUMNS``:
    ``("drenovvpat_use", "epb_use")``). Passing explicit ``variables`` alongside a non-default
    ``variable_scope`` (or an unknown ``variable_scope``) raises ``ValueError`` fail-closed.

    **Ecological confounding & within-state demeaning:** Raw vendor ``-99`` rates are heavily
    confounded by state election-administration regimes (e.g. ``Dominion`` is ~50% WI,
    ``ES&S`` is heavily concentrated in WI+ME, ``Premier (Diebold)`` is ~96% CT+NH, and
    ``Sequoia`` is 100% LA). Both returned tables therefore report state-concentration metrics
    (``dominant_state``, ``dominant_state_share``) and within-state demeaned differences
    (``within_state_comparable_states``, ``within_state_comparable_jurisdictions``,
    ``state_adjusted_99_delta``). For each ``(Year, State_Abbr)``, the state baseline
    ``state_mean_99`` is computed once per unique vendor-attributed jurisdiction *before*
    exploding multi-vendor rows so multi-vendor jurisdictions are never double-weighted.
    Single-vendor monopoly states (and, under exploded attribution, states where a vendor
    covers 100% of attributed jurisdictions with no in-state counterfactual) are excluded from
    ``state_adjusted_99_delta`` because subtracting a state's own mean from all of its
    jurisdictions produces a mathematically tautological ``0.0`` rather than a valid vendor
    comparison; vendors appearing exclusively in such states receive ``NaN`` with
    ``within_state_comparable_states == 0``.

    When ``sentinels_df`` is provided, validates required columns fail-closed and prefers
    ``eavs_row_id`` only when non-null and unique on ``joined_df`` (otherwise falling back to
    normalized 4-tuple). When ``sentinels_df`` is ``None``, reads inline negative sentinels
    directly by positional row index and warns if nulls exist without inline sentinels
    (cleaned EAVS passed without its sentinel sidecar).
    """
    if variable_scope not in _VALID_VARIABLE_SCOPES:
        raise ValueError(
            f"Invalid variable_scope {variable_scope!r}; expected one of "
            f"{sorted(_VALID_VARIABLE_SCOPES)}."
        )
    if variables is not None and variable_scope != "core":
        raise ValueError(
            f"Cannot specify both explicit 'variables' and variable_scope={variable_scope!r}; "
            "omit 'variables' when selecting a non-default variable_scope."
        )
    if manufacturer_col not in joined_df.columns:
        raise ValueError(f"joined_df missing manufacturer column {manufacturer_col!r}.")
    if "Year" not in joined_df.columns:
        raise ValueError("joined_df must include a 'Year' column for vendor missingness audit.")

    selected_vars: Sequence[str] = (
        variables
        if variables is not None
        else (CORE_RATE_COLUMNS if variable_scope == "core" else EQUIPMENT_AUDIT_COLUMNS)
    )
    vars_list = list(dict.fromkeys(selected_vars))
    working = joined_df.reset_index(drop=True).copy()
    working["Year"] = pd.to_numeric(working["Year"], errors="coerce").astype(
        pd.ArrowDtype(pa.int64())
    )
    working["_row_idx"] = np.arange(len(working), dtype=np.int64)

    if sentinels_df is not None:
        row_sentinels = _align_sentinel_ledger(working, sentinels_df, vars_list)
    else:
        present_vars = [v for v in vars_list if v in working.columns]
        if not present_vars:
            raise ValueError(
                "sentinels_df is None and none of the requested variables "
                f"{vars_list!r} exist in joined_df."
            )
        vars_list = present_vars
        row_sentinels = _extract_inline_sentinels_by_row_idx(working, vars_list)
        if not row_sentinels and bool(working[vars_list].isna().any().any()):
            logger.warning(
                "audit_vendor_missingness received sentinels_df=None on a DataFrame with null "
                "cells and zero inline negative sentinels; pass timeseries_sentinels.parquet to "
                "avoid under-reporting -99/-88 missingness on cleaned timeseries data."
            )

    if working.empty or not vars_list:
        return (
            _cast_arrow_schema(pd.DataFrame(), _VENDOR_BY_VAR_SCHEMA),
            _cast_arrow_schema(pd.DataFrame(), _VENDOR_OVERALL_SCHEMA),
        )

    raw_states = (
        working["State_Abbr"].tolist() if "State_Abbr" in working.columns else [None] * len(working)
    )
    row_state: dict[int, str | None] = {}
    for ridx, raw_st in zip(working["_row_idx"].tolist(), raw_states, strict=True):
        if raw_st is None or pd.isna(raw_st):
            row_state[int(ridx)] = None
        else:
            st_norm = str(raw_st).strip().upper()
            row_state[int(ridx)] = st_norm if st_norm else None

    should_explode = (
        manufacturer_col == "verifier_manufacturers"
        if explode_manufacturers is None
        else bool(explode_manufacturers)
    )
    vendor_rows: dict[tuple[int, str], list[int]] = {}
    state_ridxs: dict[tuple[int, str], list[int]] = {}
    state_vendors: dict[tuple[int, str], set[str]] = {}
    for ridx, yr, raw_mfr in zip(
        working["_row_idx"].tolist(),
        working["Year"].tolist(),
        working[manufacturer_col].tolist(),
        strict=True,
    ):
        if yr is None or pd.isna(yr) or raw_mfr is None or pd.isna(raw_mfr):
            continue
        raw_str = str(raw_mfr).strip()
        if not raw_str:
            continue
        tokens = [t.strip() for t in raw_str.split(";")] if should_explode else [raw_str]
        valid_tokens: list[str] = []
        seen: set[str] = set()
        for tok in tokens:
            if not _is_valid_manufacturer(tok) or tok in seen:
                continue
            seen.add(tok)
            valid_tokens.append(tok)
        if not valid_tokens:
            continue
        yr_int = int(yr)
        ridx_int = int(ridx)
        for tok in valid_tokens:
            vendor_rows.setdefault((yr_int, tok), []).append(ridx_int)
        st = row_state[ridx_int]
        if st is not None:
            state_key = (yr_int, st)
            state_ridxs.setdefault(state_key, []).append(ridx_int)
            state_vendors.setdefault(state_key, set()).update(valid_tokens)

    if not vendor_rows:
        return (
            _cast_arrow_schema(pd.DataFrame(), _VENDOR_BY_VAR_SCHEMA),
            _cast_arrow_schema(pd.DataFrame(), _VENDOR_OVERALL_SCHEMA),
        )

    n_vars = len(vars_list)
    state_mean_overall: dict[tuple[int, str], float] = {}
    state_mean_by_var: dict[tuple[int, str, str], float] = {}
    ridx_rate_99: dict[int, float] = {}
    for state_key, s_ridxs in state_ridxs.items():
        yr_int, st = state_key
        n_st = len(s_ridxs)
        st_total_99 = 0
        for var_name in vars_list:
            var_99 = sum(1 for r in s_ridxs if row_sentinels.get((r, var_name)) == -99)
            state_mean_by_var[(yr_int, st, var_name)] = var_99 / n_st
            st_total_99 += var_99
        state_mean_overall[state_key] = st_total_99 / (n_st * n_vars)
        for r in s_ridxs:
            c99_r = sum(1 for v in vars_list if row_sentinels.get((r, v)) == -99)
            ridx_rate_99[r] = c99_r / n_vars

    by_var_records: list[dict[str, Any]] = []
    overall_records: list[dict[str, Any]] = []
    for (yr, mfr), ridxs in sorted(vendor_rows.items()):
        j_total = len(ridxs)
        state_counts: Counter[str] = Counter(st for r in ridxs if (st := row_state[r]) is not None)
        if state_counts:
            dom_state: str | None = min(state_counts, key=lambda st: (-state_counts[st], st))
            dom_share: float = state_counts[dom_state] / j_total
        else:
            dom_state = None
            dom_share = np.nan

        comparable_states: set[str] = {
            st
            for st, v_count in state_counts.items()
            if len(state_vendors[(yr, st)]) >= 2 and v_count < len(state_ridxs[(yr, st)])
        }
        comparable_pairs: list[tuple[int, str]] = [
            (r, st) for r in ridxs if (st := row_state[r]) is not None and st in comparable_states
        ]
        n_comp_states = len(comparable_states)
        n_comp_juris = len(comparable_pairs)

        ov_99 = ov_88 = ov_77 = ov_66 = 0
        rows_with_any_99: set[int] = set()
        for var_name in vars_list:
            c99 = c88 = c77 = c66 = 0
            for ridx in ridxs:
                code = row_sentinels.get((ridx, var_name))
                if code == -99:
                    c99 += 1
                    rows_with_any_99.add(ridx)
                elif code == -88:
                    c88 += 1
                elif code == -77:
                    c77 += 1
                elif code == -66:
                    c66 += 1
            applicable = j_total - c66 - c88 - c77
            var_delta = (
                sum(
                    (1.0 if row_sentinels.get((r, var_name)) == -99 else 0.0)
                    - state_mean_by_var[(yr, st, var_name)]
                    for r, st in comparable_pairs
                )
                / n_comp_juris
                if n_comp_juris > 0
                else np.nan
            )
            by_var_records.append(
                {
                    "Year": yr,
                    "manufacturer": mfr,
                    "variable": var_name,
                    "jurisdictions_total": j_total,
                    "not_available_99_count": c99,
                    "not_available_99_rate": c99 / j_total,
                    "not_applicable_88_count": c88,
                    "not_applicable_88_rate": c88 / j_total,
                    "valid_skip_77_count": c77,
                    "not_asked_66_count": c66,
                    "not_available_99_of_applicable_rate": (
                        c99 / applicable if applicable > 0 else np.nan
                    ),
                    "dominant_state": dom_state,
                    "dominant_state_share": dom_share,
                    "within_state_comparable_states": n_comp_states,
                    "within_state_comparable_jurisdictions": n_comp_juris,
                    "state_adjusted_99_delta": var_delta,
                }
            )
            ov_99 += c99
            ov_88 += c88
            ov_77 += c77
            ov_66 += c66

        total_cells = j_total * n_vars
        overall_delta = (
            sum(ridx_rate_99[r] - state_mean_overall[(yr, st)] for r, st in comparable_pairs)
            / n_comp_juris
            if n_comp_juris > 0
            else np.nan
        )
        overall_records.append(
            {
                "Year": yr,
                "manufacturer": mfr,
                "jurisdictions_total": j_total,
                "variables_audited": n_vars,
                "total_variable_cells": total_cells,
                "not_available_99_count": ov_99,
                "not_available_99_rate": ov_99 / total_cells,
                "not_applicable_88_count": ov_88,
                "not_applicable_88_rate": ov_88 / total_cells,
                "valid_skip_77_count": ov_77,
                "not_asked_66_count": ov_66,
                "jurisdictions_with_any_99": len(rows_with_any_99),
                "jurisdictions_with_any_99_rate": len(rows_with_any_99) / j_total,
                "dominant_state": dom_state,
                "dominant_state_share": dom_share,
                "within_state_comparable_states": n_comp_states,
                "within_state_comparable_jurisdictions": n_comp_juris,
                "state_adjusted_99_delta": overall_delta,
            }
        )

    return (
        _cast_arrow_schema(pd.DataFrame(by_var_records), _VENDOR_BY_VAR_SCHEMA),
        _cast_arrow_schema(pd.DataFrame(overall_records), _VENDOR_OVERALL_SCHEMA),
    )
