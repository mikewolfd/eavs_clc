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
SENTINEL_LEDGER_COLUMNS: tuple[str, ...] = tuple(
    dict.fromkeys(
        (
            *CORE_RATE_COLUMNS,
            *REGREJ_CHANNEL_COLUMNS,
            *IN_PERSON_TURNOUT_SENTINEL_COLUMNS,
            *UOCAVA_DENOM_SENTINEL_COLUMNS,
        )
    )
)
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
_LEDGER_SCHEMA: pa.Schema = pa.schema(
    [
        ("eavs_row_id", pa.string()),
        ("Year", pa.int64()),
        ("State_Abbr", pa.string()),
        ("FIPSCode", pa.string()),
        ("Jurisdiction_Name", pa.string()),
        ("variable", pa.string()),
        ("sentinel_code", pa.int64()),
    ]
)


def _coerce_numeric_with_text_sentinels(series: pd.Series) -> pd.Series:
    """Convert numeric or mixed numeric/text-sentinel series to float64 with EAC codes intact."""
    if pd.api.types.is_numeric_dtype(series.dtype):
        return pd.to_numeric(series, errors="coerce")
    upper = series.astype("string").str.strip().str.upper()
    mapped = upper.replace({k.strip().upper(): str(v) for k, v in TEXT_TO_SENTINEL_CODE.items()})
    return pd.to_numeric(mapped, errors="coerce")


def extract_sentinel_ledger(
    df: pd.DataFrame,
    columns: Sequence[str] = SENTINEL_LEDGER_COLUMNS,
) -> pd.DataFrame:
    """Record sparse jurisdiction-level EAC sentinel codes (-66/-77/-88/-99) before nulling."""
    frames: list[pd.DataFrame] = []
    for col in columns:
        if col not in df.columns or col in ID_COLUMNS:
            continue
        arr = _coerce_numeric_with_text_sentinels(df[col]).to_numpy(
            dtype=np.float64, na_value=np.nan
        )
        mask = (~np.isnan(arr)) & np.isin(arr, list(KNOWN_NEGATIVE_SENTINELS))
        if not mask.any():
            continue
        idx = np.flatnonzero(mask)
        codes = np.where(arr[idx] == -99999, -99, arr[idx]).astype(np.int64)
        frames.append(
            pd.DataFrame(
                {
                    "eavs_row_id": (
                        df["eavs_row_id"].iloc[idx].to_numpy() if "eavs_row_id" in df else None
                    ),
                    "Year": df["Year"].iloc[idx].to_numpy() if "Year" in df else None,
                    "State_Abbr": df["State_Abbr"].iloc[idx].to_numpy()
                    if "State_Abbr" in df
                    else None,
                    "FIPSCode": df["FIPSCode"].iloc[idx].to_numpy() if "FIPSCode" in df else None,
                    "Jurisdiction_Name": (
                        df["Jurisdiction_Name"].iloc[idx].to_numpy()
                        if "Jurisdiction_Name" in df
                        else None
                    ),
                    "variable": col,
                    "sentinel_code": codes,
                }
            )
        )
    if not frames:
        return apply_arrow_schema(pd.DataFrame(), _LEDGER_SCHEMA)
    return apply_arrow_schema(pd.concat(frames, ignore_index=True), _LEDGER_SCHEMA)


def load_sentinel_ledger(path: Path | None = None) -> pd.DataFrame:
    """Load a sparse sentinel ledger Parquet, returning an empty DataFrame when absent."""
    target = SENTINELS_PATH if path is None else Path(path)
    if not target.exists():
        return pd.DataFrame()
    return pd.read_parquet(target)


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
    if (
        sentinels is not None
        and not sentinels.empty
        and not ts.empty
        and "variable" in sentinels.columns
    ):
        sub = sentinels[sentinels["variable"] == col]
        if not sub.empty:
            aligned = align_by_eavs_row_id_or_4tuple(
                ts, sub, value_cols=("sentinel_code",), require_unique_right=False
            )["sentinel_code"]
            matched_num = pd.to_numeric(aligned, errors="coerce").to_numpy(
                dtype="float64", na_value=np.nan
            )
            codes = codes.fillna(pd.Series(matched_num, index=ts.index, dtype="float64")).astype(
                "float64"
            )
    return codes


def clean_sentinels_and_summarize(
    df: pd.DataFrame,
    *,
    summary_cols: Sequence[str] | None = None,
    numeric_hint_cols: Sequence[str] | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Null EAC numeric/string sentinels; return (cleaned_df, missingness_df, anomalies_df)."""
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

    for col in numeric_cols:
        was_numeric = pd.api.types.is_numeric_dtype(cleaned[col].dtype)
        num_series = _coerce_numeric_with_text_sentinels(cleaned[col])
        arr = num_series.to_numpy(dtype=np.float64, na_value=np.nan)
        is_na = np.isnan(arr)
        is_neg = (~is_na) & (arr < 0)

        if col in summary_set and has_groups and n_groups > 0:
            is_66 = (~is_na) & (arr == -66)
            is_77 = (~is_na) & (arr == -77)
            is_88 = (~is_na) & (arr == -88)
            is_99 = (~is_na) & ((arr == -99) | (arr == -99999))
            summary_frames.append(
                pd.DataFrame(
                    {
                        "Year": g_years,
                        "State_Abbr": g_states,
                        "variable": col,
                        "total_jurisdictions": g_totals,
                        "reported": np.bincount(gcodes[(~is_na) & (arr >= 0)], minlength=n_groups),
                        "not_available": np.bincount(gcodes[is_99], minlength=n_groups),
                        "not_applicable": np.bincount(gcodes[is_88], minlength=n_groups),
                        "valid_skip": np.bincount(gcodes[is_77], minlength=n_groups),
                        "not_asked": np.bincount(gcodes[is_66], minlength=n_groups),
                        "negative_anomaly": np.bincount(
                            gcodes[is_neg & ~(is_66 | is_77 | is_88 | is_99)], minlength=n_groups
                        ),
                        "blank": np.bincount(gcodes[is_na], minlength=n_groups),
                    }
                )
            )

        if is_neg.any():
            for idx in np.flatnonzero(is_neg & ~np.isin(arr, list(KNOWN_NEGATIVE_SENTINELS))):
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
            if is_neg.any():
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
            bad_vals = [
                v
                for v in non_null.unique().tolist()
                if PURE_STRING_SENTINEL_RE.match(str(v).strip())
            ]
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
    return cleaned, missingness_df, anomalies_df
