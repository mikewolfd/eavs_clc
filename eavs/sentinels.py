"""EAC missing-value sentinel cleaning and missingness accounting (User Guide v2.1)."""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path
import re

import numpy as np
import pandas as pd
import pyarrow as pa

from eavs.config import CLEANED_DATA_DIR
from eavs.fips import align_by_eavs_row_id_or_4tuple
from eavs.io import apply_arrow_schema, is_exact_int_array, to_arrow_string

SENTINELS_PATH: Path = CLEANED_DATA_DIR / "timeseries_sentinels.parquet"

KNOWN_NEGATIVE_SENTINELS: frozenset[int] = frozenset({-66, -77, -88, -99, -99999})
TEXT_TO_SENTINEL_CODE: dict[str, int] = {
    "DATA NOT AVAILABLE": -99,
    "DNA": -99,
    "DNA (DATA NOT AVAILABLE)": -99,
    "DNA - DATA NOT AVAILABLE": -99,
    "NOT AVAILABLE": -99,
    "DOES NOT APPLY": -88,
    "N/A": -88,
    "N/A (NOT APPLICABLE)": -88,
    "NOT APPLICABLE": -88,
    "VALID SKIP": -77,
    "ITEM NOT COVERED IN EAVS YEAR": -66,
}
_FIRST_TOKEN = (
    r"(?:"
    r"-999999|-99999|-99|-888888|-88888|-88|-777777|-77|-66"
    r"|DOES NOT APPLY|DATA NOT AVAILABLE|VALID SKIP|ITEM NOT COVERED IN EAVS YEAR"
    r"|DNA\s*[\(\-]\s*DATA NOT AVAILABLE\s*\)?"
    r"|N/A\s*\(\s*NOT APPLICABLE\s*\)"
    r"|NOT APPLICABLE|NOT AVAILABLE|N/A|NA|DNA"
    r")"
)
_CONT_TOKEN = rf"(?:{_FIRST_TOKEN}|-8)"
# Matches cells made exclusively of EAC sentinel tokens (including ward-merged concatenations).
PURE_STRING_SENTINEL_RE = re.compile(
    rf"^{_FIRST_TOKEN}(?:[\s\.,;:\-/]+{_CONT_TOKEN})*[\s\.,;:\-]*$", re.IGNORECASE
)
ID_COLUMNS: frozenset[str] = frozenset(
    {
        "eavs_row_id",
        "FIPSCode",
        "county_fips",
        "Jurisdiction_Name",
        "State_Full",
        "State_Abbr",
        "Year",
    }
)
CORE_RATE_COLUMNS: tuple[str, ...] = (
    "turnout_tot",
    "regist_tot",
    "regist_actv",
    "reg_tot",
    "reg_valid",
    "reg_updt",
    "reg_rej",
    "remov_tot",
    "mail_trans_tot",
    "mail_ret",
    "mail_rej_tot",
    "prov_tot",
    "prov_countfull",
    "prov_countpart",
    "prov_rej",
    "prov_oth",
    # PR-6a: UOCAVA, Mail Curing, Drop Boxes
    "trans_tot",
    "retrn_tot",
    "count_tot",
    "rej_tot",
    "rej_late_tot",
    "rej_sign_tot",
    "fpca_rej_tot",
    "mail_cure_tot",
    "mail_cure_count",
    "mail_cure_rej",
    "dropbox_tot",
    "dropbox_ed_tot",
    "dropbox_ev_tot",
    "mail_ret_dropbox_tot",
    # PR-6b: Confirmation Notices, SDR, Poll Workers, Equipment
    "confnotc_tot",
    "confnotc_udeliv",
    "confnotc_unret",
    "confnotc_nochange",
    "confnotc_update",
    "sdr_tot",
    "sdr_ed",
    "sdr_noed",
    "pworker_tot",
    "pworker_new",
    "drenovvpat_use",
    "epb_use",
)
# All 11 named registration-channel rejection columns (`eavs.channel_rates`).
REGREJ_CHANNEL_COLUMNS: tuple[str, ...] = (
    "regrej_mail",
    "regrej_inpers",
    "regrej_online",
    "regrej_automatic",
    "regrej_dmv",
    "regrej_nvra",
    "regrej_stagncy",
    "regrej_recruit",
    "regrej_nonnvra",
    "regrej_drives",
    "regrej_polls",
)
# In-person turnout mode columns queried downstream for sentinel-aware mode decomposition.
IN_PERSON_TURNOUT_SENTINEL_COLUMNS: tuple[str, ...] = ("turnout_ed", "turnout_ev")
# UOCAVA denominator column queried downstream for sentinel-aware FPCA rejection missingness.
UOCAVA_DENOM_SENTINEL_COLUMNS: tuple[str, ...] = ("fpca_tot",)
# 2024+ confirmation-notice reason columns queried downstream for sentinel-aware shares.
CONFRSN_SENTINEL_COLUMNS: tuple[str, ...] = (
    "confrsn_undeliv",
    "confrsn_moved",
    "confrsn_novote",
    "confrsn_convic",
    "confrsn_voterreq",
    "confrsn_incomp",
    "confrsn_death",
    "confrsn_license",
    "confrsn_nocontct",
    "confrsn_routine",
    "confrsn_duplicate",
    "confrsn_oth1",
    "confrsn_oth2",
    "confrsn_oth3",
)
# Legacy compatibility tuple of highlighted rate/reason columns; production sentinel capture
# (`clean_sentinels_and_summarize` / `extract_sentinel_ledger`) is lossless across ALL columns.
SENTINEL_LEDGER_COLUMNS: tuple[str, ...] = tuple(
    dict.fromkeys(
        (
            *CORE_RATE_COLUMNS,
            *REGREJ_CHANNEL_COLUMNS,
            *IN_PERSON_TURNOUT_SENTINEL_COLUMNS,
            *UOCAVA_DENOM_SENTINEL_COLUMNS,
            *CONFRSN_SENTINEL_COLUMNS,
        )
    )
)
SENTINEL_MATRIX_KEY_COLUMNS: tuple[str, ...] = (
    "eavs_row_id",
    "Year",
    "State_Abbr",
    "FIPSCode",
    "Jurisdiction_Name",
)
_SENTINEL_KEY_SCHEMA: tuple[tuple[str, pa.DataType], ...] = (
    ("eavs_row_id", pa.string()),
    ("Year", pa.int64()),
    ("State_Abbr", pa.string()),
    ("FIPSCode", pa.string()),
    ("Jurisdiction_Name", pa.string()),
)
_TEXT_TO_SENTINEL_UPPER: dict[str, int] = {
    k.strip().upper(): v for k, v in TEXT_TO_SENTINEL_CODE.items()
}
_KNOWN_SENTINEL_FLOATS: tuple[float, ...] = tuple(float(v) for v in KNOWN_NEGATIVE_SENTINELS)
_MISS_SCHEMA: pa.Schema = pa.schema(
    [
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("variable", pa.string()),
        ("total_jurisdictions", pa.int64()),
        ("reported", pa.int64()),
        ("not_available", pa.int64()),
        ("not_applicable", pa.int64()),
        ("valid_skip", pa.int64()),
        ("not_asked", pa.int64()),
        ("negative_anomaly", pa.int64()),
        ("blank", pa.int64()),
    ]
)
_ANOM_SCHEMA: pa.Schema = pa.schema(
    [
        ("eavs_row_id", pa.string()),
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("FIPSCode", pa.string()),
        ("Jurisdiction_Name", pa.string()),
        ("column", pa.string()),
        ("raw_value", pa.float64()),
    ]
)


def _coerce_numeric_with_text_sentinels(series: pd.Series) -> pd.Series:
    """Convert numeric or mixed numeric/text-sentinel series to float64 with EAC codes intact."""
    if pd.api.types.is_numeric_dtype(series.dtype):
        return pd.to_numeric(series, errors="coerce")
    upper = series.astype("string").str.strip().str.upper()
    mapped = upper.replace({k: str(v) for k, v in _TEXT_TO_SENTINEL_UPPER.items()})
    return pd.to_numeric(mapped, errors="coerce")


def _parse_string_sentinel_code(text: str) -> int | None:
    """Map a stripped string value to normalized EAC sentinel code (-66/-77/-88/-99) or None."""
    upper = text.upper()
    if upper in _TEXT_TO_SENTINEL_UPPER:
        return _TEXT_TO_SENTINEL_UPPER[upper]
    try:
        val = float(upper)
    except ValueError:
        return None
    if val in KNOWN_NEGATIVE_SENTINELS:
        return -99 if val == -99999 else int(val)
    return None


def _build_wide_sentinel_frame(
    df: pd.DataFrame,
    sentinel_cols: dict[str, pa.Array],
) -> pd.DataFrame:
    """Assemble wide `int8[pyarrow]` sentinel matrix aligned 1:1 with `df`."""
    n_rows = len(df)
    data: dict[str, pd.Series] = {}
    for col, pa_type in _SENTINEL_KEY_SCHEMA:
        dtype = pd.ArrowDtype(pa_type)
        if col in df.columns:
            if pa.types.is_integer(pa_type):
                data[col] = pd.to_numeric(df[col], errors="coerce").astype("Int64").astype(dtype)
            else:
                data[col] = to_arrow_string(df[col])
        else:
            data[col] = pd.Series([pd.NA] * n_rows, index=df.index, dtype=dtype)
    for col in df.columns:
        if col in sentinel_cols:
            data[col] = pd.Series(
                sentinel_cols[col], index=df.index, dtype=pd.ArrowDtype(pa.int8())
            )
    return pd.DataFrame(data, index=df.index)


def _is_long_sentinel_ledger(sentinels: pd.DataFrame) -> bool:
    return {"variable", "sentinel_code"}.issubset(sentinels.columns)


def extract_sentinel_ledger(
    df: pd.DataFrame,
    columns: Sequence[str] | None = None,
) -> pd.DataFrame:
    """Extract lossless wide `int8[pyarrow]` sentinel matrix aligned 1:1 with `df`.

    When `columns` is None (default), scans EVERY non-ID non-boolean column in `df` and emits
    an `int8[pyarrow]` column for every column carrying at least one EAC sentinel code
    (`-66/-77/-88/-99`, normalizing `-99999 -> -99`, `<NA>` for non-sentinel values).
    """
    target_cols = (
        [
            c
            for c in df.columns
            if c not in ID_COLUMNS and not pd.api.types.is_bool_dtype(df[c].dtype)
        ]
        if columns is None
        else [c for c in columns if c in df.columns and c not in ID_COLUMNS]
    )
    sentinel_cols: dict[str, pa.Array] = {}
    for col in target_cols:
        arr = _coerce_numeric_with_text_sentinels(df[col]).to_numpy(
            dtype=np.float64, na_value=np.nan
        )
        is_na = np.isnan(arr)
        is_neg = (~is_na) & (arr < 0)
        if not is_neg.any():
            continue
        is_66 = is_neg & (arr == -66)
        is_77 = is_neg & (arr == -77)
        is_88 = is_neg & (arr == -88)
        is_99 = is_neg & ((arr == -99) | (arr == -99999))
        is_sent = is_66 | is_77 | is_88 | is_99
        if not is_sent.any():
            continue
        codes = np.zeros(len(arr), dtype=np.int8)
        codes[is_66] = -66
        codes[is_77] = -77
        codes[is_88] = -88
        codes[is_99] = -99
        sentinel_cols[col] = pa.array(codes, mask=~is_sent, type=pa.int8())
    return _build_wide_sentinel_frame(df, sentinel_cols)


def load_sentinel_ledger(
    path: Path | None = None,
    *,
    columns: Sequence[str] | None = None,
) -> pd.DataFrame:
    """Load a sentinel matrix/ledger Parquet, returning an empty DataFrame when absent."""
    target = SENTINELS_PATH if path is None else Path(path)
    if not target.exists():
        return pd.DataFrame()
    return pd.read_parquet(target, columns=list(columns) if columns is not None else None)


def resolve_sentinel_ledger(
    ts_path: Path,
    sentinels_path: Path | None = None,
) -> pd.DataFrame:
    """Resolve a sentinel ledger for `ts_path` without falling back to global `SENTINELS_PATH`.

    When `sentinels_path` is explicitly provided, fails closed with `FileNotFoundError` if missing.
    Otherwise checks ONLY the sibling `<ts_path.stem>_sentinels.parquet`, returning an empty
    DataFrame when absent so custom timeseries paths never leak a stale global sentinel ledger.
    """
    if sentinels_path is not None:
        target = Path(sentinels_path)
        if not target.is_file():
            raise FileNotFoundError(f"Sentinel ledger parquet not found: {target}")
        return load_sentinel_ledger(target)
    sibling = Path(ts_path).with_name(f"{Path(ts_path).stem}_sentinels.parquet")
    if sibling.is_file():
        return load_sentinel_ledger(sibling)
    return pd.DataFrame()


def sentinel_series_for_column(
    ts: pd.DataFrame,
    col: str,
    raw_series: pd.Series | None = None,
    sentinels: pd.DataFrame | None = None,
) -> pd.Series:
    """Return jurisdiction-level EAC sentinel codes (-66/-77/-88/-99) aligned to `ts`.

    Supports both wide `int8[pyarrow]` sentinel matrices (O(1) column lookup with exact
    `eavs_row_id` fast path) and legacy long-format (`variable`, `sentinel_code`) fixtures,
    plus numeric and text-sentinel raw fallbacks via `_coerce_numeric_with_text_sentinels`.
    """
    codes = pd.Series(np.nan, index=ts.index, dtype="float64")
    if raw_series is not None:
        raw_arr = _coerce_numeric_with_text_sentinels(raw_series).to_numpy(
            dtype="float64", na_value=np.nan
        )
        raw_num = pd.Series(raw_arr, index=ts.index, dtype="float64")
        is_sent = raw_num.isin(_KNOWN_SENTINEL_FLOATS)
        if is_sent.any():
            codes = codes.mask(is_sent, raw_num.replace(-99999.0, -99.0))
    if sentinels is not None and not sentinels.empty and not ts.empty:
        if _is_long_sentinel_ledger(sentinels):
            sub = sentinels[sentinels["variable"] == col]
            if not sub.empty:
                aligned = align_by_eavs_row_id_or_4tuple(
                    ts, sub, value_cols=("sentinel_code",), require_unique_right=False
                )["sentinel_code"]
                matched_num = pd.to_numeric(aligned, errors="coerce").to_numpy(
                    dtype="float64", na_value=np.nan
                )
                matched = pd.Series(matched_num, index=ts.index, dtype="float64").replace(
                    -99999.0, -99.0
                )
                codes = codes.fillna(matched).astype("float64")
        elif (
            col in sentinels.columns
            and col not in SENTINEL_MATRIX_KEY_COLUMNS
            and not sentinels[col].isna().all()
        ):
            if (
                len(sentinels) == len(ts)
                and "eavs_row_id" in ts.columns
                and "eavs_row_id" in sentinels.columns
                and ts["eavs_row_id"].notna().all()
                and sentinels["eavs_row_id"].notna().all()
                and (
                    ts["eavs_row_id"].to_numpy(dtype=object)
                    == sentinels["eavs_row_id"].to_numpy(dtype=object)
                ).all()
            ):
                aligned = sentinels[col]
            else:
                key_cols = [c for c in SENTINEL_MATRIX_KEY_COLUMNS if c in sentinels.columns]
                sub = sentinels.loc[sentinels[col].notna(), [*key_cols, col]]
                aligned = align_by_eavs_row_id_or_4tuple(
                    ts, sub, value_cols=(col,), require_unique_right=False
                )[col]
            matched_num = pd.to_numeric(aligned, errors="coerce").to_numpy(
                dtype="float64", na_value=np.nan
            )
            matched = pd.Series(matched_num, index=ts.index, dtype="float64").replace(
                -99999.0, -99.0
            )
            codes = codes.fillna(matched).astype("float64")
    return codes


def combine_multi_slot_sentinels(
    slot_sents: Sequence[pd.Series],
    combined_vals: pd.Series,
) -> pd.Series:
    """Combine EAC sentinels across multi-slot `*_oth1..k` columns where the sum is NA.

    Precedence on rows where `combined_vals` is NA:
    - `-99.0` if any slot is `-99.0`
    - `-88.0` if all slots are in `{-88.0, -77.0, -66.0}` with at least one `-88.0`
    - `-77.0` if all slots are in `{-77.0, -66.0}` with at least one `-77.0`
    - `NaN` otherwise (including any row where `combined_vals` is non-NA).
    """
    idx = combined_vals.index
    if not slot_sents:
        return pd.Series(np.nan, index=idx, dtype="float64")
    any_99 = pd.Series(False, index=idx, dtype="bool")
    any_88 = pd.Series(False, index=idx, dtype="bool")
    any_77 = pd.Series(False, index=idx, dtype="bool")
    all_88_77_66 = pd.Series(True, index=idx, dtype="bool")
    all_77_66 = pd.Series(True, index=idx, dtype="bool")
    for s in slot_sents:
        sf = pd.Series(
            pd.to_numeric(s, errors="coerce").to_numpy(dtype="float64", na_value=np.nan),
            index=idx,
            dtype="float64",
        )
        any_99 |= (sf == -99.0).fillna(False)
        any_88 |= (sf == -88.0).fillna(False)
        any_77 |= (sf == -77.0).fillna(False)
        all_88_77_66 &= sf.isin([-88.0, -77.0, -66.0]).fillna(False)
        all_77_66 &= sf.isin([-77.0, -66.0]).fillna(False)
    comb = pd.Series(np.nan, index=idx, dtype="float64")
    comb = comb.mask(all_77_66 & any_77, -77.0)
    comb = comb.mask(all_88_77_66 & any_88, -88.0)
    comb = comb.mask(any_99, -99.0)
    return comb.where(combined_vals.isna(), np.nan)


def clean_sentinels_and_summarize(
    df: pd.DataFrame,
    *,
    summary_cols: Sequence[str] | None = None,
    numeric_hint_cols: Sequence[str] | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Single-pass EAC sentinel cleaning, missingness summary, anomalies, and wide `int8` matrix."""
    cleaned = df.copy()
    hint_set = set(numeric_hint_cols or ())
    numeric_cols = [
        c
        for c in cleaned.columns
        if c not in ID_COLUMNS
        and not pd.api.types.is_bool_dtype(cleaned[c].dtype)
        and (pd.api.types.is_numeric_dtype(cleaned[c].dtype) or c in hint_set)
    ]
    numeric_set = set(numeric_cols)
    string_cols = [
        c
        for c in cleaned.columns
        if c not in ID_COLUMNS
        and c not in numeric_set
        and (pd.api.types.is_string_dtype(cleaned[c].dtype) or cleaned[c].dtype == "object")
    ]
    summary_set = (
        {c for c in summary_cols if c in numeric_set} if summary_cols is not None else numeric_set
    )

    has_groups = {"Year", "State_Abbr"}.issubset(cleaned.columns)
    if has_groups and not cleaned.empty:
        group_keys = pd.DataFrame(
            {
                "Year": pd.to_numeric(cleaned["Year"], errors="coerce").astype("Int64"),
                "State_Abbr": cleaned["State_Abbr"].astype("string"),
            },
            index=cleaned.index,
        )
        gcodes = (
            group_keys.groupby(["Year", "State_Abbr"], dropna=False, sort=True)
            .ngroup()
            .to_numpy(dtype=np.int64)
        )
        n_groups = int(gcodes.max()) + 1
        reps = group_keys.assign(_g=gcodes).drop_duplicates(subset=["_g"]).sort_values("_g")
        g_years = reps["Year"].tolist()
        g_states = reps["State_Abbr"].tolist()
        g_totals = np.bincount(gcodes, minlength=n_groups)
    else:
        gcodes, n_groups, g_years, g_states, g_totals = (
            None,
            0,
            [],
            [],
            np.array([], dtype=np.int64),
        )

    summary_frames: list[pd.DataFrame] = []
    anomalies: list[dict[str, object]] = []
    sentinel_cols: dict[str, pa.Array] = {}
    zero_groups = np.zeros(n_groups, dtype=np.int64)

    for col in numeric_cols:
        was_numeric = pd.api.types.is_numeric_dtype(cleaned[col].dtype)
        num_series = _coerce_numeric_with_text_sentinels(cleaned[col])
        arr = num_series.to_numpy(dtype=np.float64, na_value=np.nan)
        is_na = np.isnan(arr)
        is_neg = (~is_na) & (arr < 0)
        has_neg = bool(is_neg.any())

        if has_neg:
            is_66 = is_neg & (arr == -66)
            is_77 = is_neg & (arr == -77)
            is_88 = is_neg & (arr == -88)
            is_99 = is_neg & ((arr == -99) | (arr == -99999))
            is_known_sent = is_66 | is_77 | is_88 | is_99
            if is_known_sent.any():
                codes = np.zeros(len(arr), dtype=np.int8)
                codes[is_66] = -66
                codes[is_77] = -77
                codes[is_88] = -88
                codes[is_99] = -99
                sentinel_cols[col] = pa.array(codes, mask=~is_known_sent, type=pa.int8())
        else:
            is_66 = is_77 = is_88 = is_99 = is_known_sent = None

        if col in summary_set and has_groups and n_groups > 0:
            assert gcodes is not None
            summary_frames.append(
                pd.DataFrame(
                    {
                        "Year": g_years,
                        "State_Abbr": g_states,
                        "variable": col,
                        "total_jurisdictions": g_totals,
                        "reported": np.bincount(gcodes[(~is_na) & (arr >= 0)], minlength=n_groups),
                        "not_available": (
                            np.bincount(gcodes[is_99], minlength=n_groups)
                            if is_99 is not None
                            else zero_groups
                        ),
                        "not_applicable": (
                            np.bincount(gcodes[is_88], minlength=n_groups)
                            if is_88 is not None
                            else zero_groups
                        ),
                        "valid_skip": (
                            np.bincount(gcodes[is_77], minlength=n_groups)
                            if is_77 is not None
                            else zero_groups
                        ),
                        "not_asked": (
                            np.bincount(gcodes[is_66], minlength=n_groups)
                            if is_66 is not None
                            else zero_groups
                        ),
                        "negative_anomaly": (
                            np.bincount(gcodes[is_neg & ~is_known_sent], minlength=n_groups)
                            if is_known_sent is not None
                            else zero_groups
                        ),
                        "blank": np.bincount(gcodes[is_na], minlength=n_groups),
                    }
                )
            )

        if has_neg and is_known_sent is not None:
            for idx in np.flatnonzero(is_neg & ~is_known_sent):
                anomalies.append(
                    {
                        "eavs_row_id": (
                            cleaned["eavs_row_id"].iloc[idx] if "eavs_row_id" in cleaned else None
                        ),
                        "Year": cleaned["Year"].iloc[idx] if "Year" in cleaned else None,
                        "State_Abbr": cleaned["State_Abbr"].iloc[idx]
                        if "State_Abbr" in cleaned
                        else None,
                        "FIPSCode": cleaned["FIPSCode"].iloc[idx]
                        if "FIPSCode" in cleaned
                        else None,
                        "Jurisdiction_Name": (
                            cleaned["Jurisdiction_Name"].iloc[idx]
                            if "Jurisdiction_Name" in cleaned
                            else None
                        ),
                        "column": col,
                        "raw_value": float(arr[idx]),
                    }
                )
        if was_numeric:
            if has_neg:
                cleaned[col] = cleaned[col].mask(pd.Series(is_neg, index=cleaned.index))
        else:
            valid = num_series.mask(pd.Series(is_neg, index=cleaned.index))
            non_na = valid.dropna()
            if is_exact_int_array(non_na):
                cleaned[col] = (
                    valid.astype("Float64").astype("Int64").astype(pd.ArrowDtype(pa.int64()))
                )
            else:
                cleaned[col] = valid.astype("Float64").astype(pd.ArrowDtype(pa.float64()))

    for col in string_cols:
        s = to_arrow_string(cleaned[col])
        # Use Python matching on unique non-null values to avoid Arrow regex quirks and stay fast.
        non_null = s.dropna()
        if not non_null.empty:
            bad_vals: list[str] = []
            code_map: dict[str, int] = {}
            for v in non_null.unique().tolist():
                stripped = str(v).strip()
                if PURE_STRING_SENTINEL_RE.match(stripped):
                    bad_vals.append(v)
                parsed_code = _parse_string_sentinel_code(stripped)
                if parsed_code is not None:
                    code_map[v] = parsed_code
            if code_map:
                sentinel_cols[col] = pa.array(
                    [code_map.get(v) for v in s.tolist()],
                    type=pa.int8(),
                )
            if bad_vals:
                s = s.mask(s.isin(bad_vals).fillna(False))
        cleaned[col] = s

    missingness_df = apply_arrow_schema(
        pd.concat(summary_frames, ignore_index=True) if summary_frames else pd.DataFrame(),
        _MISS_SCHEMA,
    )
    anomalies_df = apply_arrow_schema(
        pd.DataFrame(anomalies) if anomalies else pd.DataFrame(),
        _ANOM_SCHEMA,
    )
    sentinels_wide_df = _build_wide_sentinel_frame(cleaned, sentinel_cols)
    return cleaned, missingness_df, anomalies_df, sentinels_wide_df
