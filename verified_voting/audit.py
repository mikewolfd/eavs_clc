"""Paperless DRE cross-audit and vendor-stratified EAVS -99/-88 missingness audit.

Audit methodology:
- ``audit_paperless_dre`` compares Verified Voting Verifier paperless DRE flags
  (``VVPAT == 'No'``) against EAVS ``drenovvpat_use == 1`` across 6 canonical classes.
  Oklahoma's 77 counties use Hart InterCivic ``eScan A/T`` (``Hybrid Optical Scan/DRE``
  assistive interface without VVPAT), which remain explicitly distinguished from
  standalone paperless DREs via ``verifier_has_hybrid_paperless_dre`` vs
  ``verifier_has_standalone_paperless_dre``.
- ``audit_vendor_missingness`` stratifies EAC ``-99`` (Not Available) separately from
  ``-88`` (Not Applicable), ``-77`` (Valid Skip), and ``-66`` (Not Asked) by voting
  equipment vendor (Greene 2019; Gill 2019) to separate software-export capacity gaps
  from statutory non-applicability.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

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
    """Cross-audit Verifier paperless DREs (``VVPAT == 'No'``) vs EAVS ``drenovvpat_use == 1``.

    Returns ``(jurisdiction_audit_df, state_summary_df)``. Note that
    ``eavs_paperless_dre_count`` and ``verifier_paperless_dre_count`` in ``state_summary_df``
    count **pairwise-comparable** jurisdictions (rows with non-null values on both sides).
    Oklahoma's 77 counties use Hart InterCivic ``eScan A/T`` (``Hybrid Optical Scan/DRE``
    assistive interface without VVPAT), which appear as ``verifier_only_paperless_dre`` under
    ``verifier_has_paperless_dre`` while remaining separated via
    ``verifier_has_hybrid_paperless_dre`` vs ``verifier_has_standalone_paperless_dre``.
    """
    working = joined_df.copy()
    if "drenovvpat_use" in working.columns:
        eavs_raw = pd.to_numeric(working["drenovvpat_use"], errors="coerce")
        eavs_clean = eavs_raw.where(eavs_raw.isin([0, 1]))
    else:
        eavs_clean = pd.Series(np.nan, index=working.index, dtype="float64")

    v_dre = (
        working["verifier_has_paperless_dre"].tolist()
        if "verifier_has_paperless_dre" in working.columns
        else [None] * len(working)
    )
    statuses: list[str] = []
    for e_val, v_val in zip(eavs_clean.tolist(), v_dre, strict=True):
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
        ("verifier_paperless_dre_count", pa.int64()),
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
        summary_rows.append(
            {
                **dict(zip(group_cols, key_tuple, strict=True)),
                "eavs_jurisdictions": len(grp),
                "matched_jurisdictions": len(grp) - v_unm,
                "comparable_jurisdictions": comparable,
                "eavs_paperless_dre_count": eavs_pos,
                "verifier_paperless_dre_count": agree_pos + v_only,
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
    variables: Sequence[str] = CORE_RATE_COLUMNS,
    manufacturer_col: str = "verifier_manufacturers",
    explode_manufacturers: bool | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Audit EAVS ``-99`` (Not Available) vs ``-88`` (Not Applicable) rates by equipment vendor.

    Explodes ``verifier_manufacturers`` per jurisdiction by default (or groups directly on
    ``verifier_primary_manufacturer``). When ``sentinels_df`` is provided, validates required
    columns fail-closed and prefers ``eavs_row_id`` only when non-null and unique on
    ``joined_df`` (otherwise falling back to normalized 4-tuple). When ``sentinels_df`` is
    ``None``, reads inline negative sentinels directly by positional row index and warns if
    nulls exist without inline sentinels (cleaned EAVS passed without its sentinel sidecar).
    """
    if manufacturer_col not in joined_df.columns:
        raise ValueError(f"joined_df missing manufacturer column {manufacturer_col!r}.")
    if "Year" not in joined_df.columns:
        raise ValueError("joined_df must include a 'Year' column for vendor missingness audit.")

    vars_list = list(dict.fromkeys(variables))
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

    should_explode = (
        manufacturer_col == "verifier_manufacturers"
        if explode_manufacturers is None
        else bool(explode_manufacturers)
    )
    vendor_rows: dict[tuple[int, str], list[int]] = {}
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
        seen: set[str] = set()
        for tok in tokens:
            if not _is_valid_manufacturer(tok) or tok in seen:
                continue
            seen.add(tok)
            vendor_rows.setdefault((int(yr), tok), []).append(int(ridx))

    if not vendor_rows:
        return (
            _cast_arrow_schema(pd.DataFrame(), _VENDOR_BY_VAR_SCHEMA),
            _cast_arrow_schema(pd.DataFrame(), _VENDOR_OVERALL_SCHEMA),
        )

    by_var_records: list[dict[str, Any]] = []
    overall_records: list[dict[str, Any]] = []
    for (yr, mfr), ridxs in sorted(vendor_rows.items()):
        j_total = len(ridxs)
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
                }
            )
            ov_99 += c99
            ov_88 += c88
            ov_77 += c77
            ov_66 += c66

        total_cells = j_total * len(vars_list)
        overall_records.append(
            {
                "Year": yr,
                "manufacturer": mfr,
                "jurisdictions_total": j_total,
                "variables_audited": len(vars_list),
                "total_variable_cells": total_cells,
                "not_available_99_count": ov_99,
                "not_available_99_rate": ov_99 / total_cells,
                "not_applicable_88_count": ov_88,
                "not_applicable_88_rate": ov_88 / total_cells,
                "valid_skip_77_count": ov_77,
                "not_asked_66_count": ov_66,
                "jurisdictions_with_any_99": len(rows_with_any_99),
                "jurisdictions_with_any_99_rate": len(rows_with_any_99) / j_total,
            }
        )

    return (
        _cast_arrow_schema(pd.DataFrame(by_var_records), _VENDOR_BY_VAR_SCHEMA),
        _cast_arrow_schema(pd.DataFrame(overall_records), _VENDOR_OVERALL_SCHEMA),
    )
