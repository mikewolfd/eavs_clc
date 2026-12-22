"""Shared Parquet I/O, hashing, Arrow schema, parsing, and election-calendar primitives."""

from __future__ import annotations

from collections.abc import Callable, Sequence
import csv
from datetime import date
from hashlib import sha256
import os
from pathlib import Path
import tempfile
from typing import Any
import zipfile

import numpy as np
import pandas as pd
import pyarrow as pa

PARQUET_KWARGS: dict[str, Any] = {
    "engine": "pyarrow",
    "compression": "zstd",
    "compression_level": 3,
    "index": False,
    "write_statistics": True,
}

_OPT_STR_NULL_TOKENS: frozenset[str] = frozenset({"", "nan", "none", "<na>"})
_EXACT_INT_FLOAT64_LIMIT: float = float(1 << 53)
DEFAULT_FILE_MODE: int = 0o644


def apply_default_file_mode(path: Path) -> None:
    """Ensure atomically written files get readable `0o644` permissions instead of `0o600`."""
    if os.name == "posix":
        os.chmod(path, DEFAULT_FILE_MODE)


def _normalize_large_strings_for_parquet(df: pd.DataFrame) -> pd.DataFrame:
    """Cast `StringDtype` / Arrow `large_string` columns to canonical Arrow `string` (`Utf8`)."""
    to_cast = [
        col
        for col, dtype in df.dtypes.items()
        if isinstance(dtype, pd.StringDtype)
        or (isinstance(dtype, pd.ArrowDtype) and pa.types.is_large_string(dtype.pyarrow_dtype))
    ]
    if not to_cast:
        return df
    out = df.copy(deep=False)
    target = pd.ArrowDtype(pa.string())
    for col in to_cast:
        out[col] = out[col].astype(target)
    return out


def write_parquet_atomic(
    df: pd.DataFrame,
    path: Path,
    *,
    single_row_group: bool = True,
) -> Path:
    """Write a ZSTD-3 Parquet file atomically via a sibling temporary file.

    Normalizes pandas `StringDtype` and Arrow `large_string` columns to canonical Arrow `string`
    (`Utf8`) so join keys share one exact physical type across all emitted Parquets.
    """
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    out_df = _normalize_large_strings_for_parquet(df)
    kwargs: dict[str, Any] = dict(PARQUET_KWARGS)
    if single_row_group:
        kwargs["row_group_size"] = max(len(out_df), 1)

    with tempfile.NamedTemporaryFile(
        dir=target.parent,
        prefix=f".{target.name}.",
        suffix=".tmp",
        delete=False,
    ) as tmp_file:
        tmp_path = Path(tmp_file.name)

    try:
        out_df.to_parquet(tmp_path, **kwargs)
        apply_default_file_mode(tmp_path)
        os.replace(tmp_path, target)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise
    return target


def write_text_atomic(
    content: str,
    path: Path,
    *,
    encoding: str = "utf-8",
) -> Path:
    """Write text atomically via a sibling temporary file and `os.replace`."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding=encoding,
            dir=target.parent,
            prefix=f".{target.name}.",
            suffix=".tmp",
            delete=False,
        ) as tmp_file:
            tmp_path = Path(tmp_file.name)
            tmp_file.write(content)
        apply_default_file_mode(tmp_path)
        os.replace(tmp_path, target)
    except BaseException:
        if tmp_path is not None:
            tmp_path.unlink(missing_ok=True)
        raise
    return target


def file_sha256(path: Path) -> str:
    """Compute lowercase hexadecimal SHA-256 digest of `path` using chunked streaming reads."""
    hasher = sha256()
    with Path(path).open("rb") as handle:
        for chunk in iter(lambda: handle.read(65_536), b""):
            hasher.update(chunk)
    return hasher.hexdigest()


def find_zip_member(
    zf: zipfile.ZipFile,
    *,
    basename: str | None = None,
    suffix: str | None = None,
    predicate: Callable[[str], bool] | None = None,
    description: str = "ZIP archive",
) -> str:
    """Find exactly one deterministic sorted file member in `zf`; raise ValueError if 0 or >1."""
    if basename is None and suffix is None and predicate is None:
        raise ValueError("find_zip_member requires at least one of basename, suffix, or predicate.")
    target_base = basename.lower() if basename is not None else None
    target_suffix = suffix.lower() if suffix is not None else None

    matches: list[str] = []
    for name in sorted(zf.namelist()):
        if name.endswith("/"):
            continue
        if target_base is not None and Path(name).name.lower() != target_base:
            continue
        if target_suffix is not None and not name.lower().endswith(target_suffix):
            continue
        if predicate is not None and not predicate(name):
            continue
        matches.append(name)

    if len(matches) != 1:
        criteria = ", ".join(
            part
            for part in (
                f"basename={basename!r}" if basename is not None else "",
                f"suffix={suffix!r}" if suffix is not None else "",
                "predicate=<callable>" if predicate is not None else "",
            )
            if part
        )
        raise ValueError(
            f"Expected exactly 1 ZIP member in {description} matching ({criteria}), "
            f"found {matches!r}."
        )
    return matches[0]


def coerce_arrow_int(series: pd.Series, dtype: pd.ArrowDtype) -> pd.Series:
    """Coerce `series` to nullable Arrow integer without float64 precision loss on int strings."""
    if pd.api.types.is_integer_dtype(series.dtype):
        return series.astype(dtype)
    if pd.api.types.is_float_dtype(series.dtype):
        non_null = series.dropna()
        if not non_null.empty and not is_exact_int_array(
            non_null.to_numpy(dtype="float64", copy=False)
        ):
            raise TypeError(
                "cannot safely cast non-equivalent float Series (fractional, non-finite, or "
                "beyond float64 exact-integer precision) to integer"
            )
        return series.astype("Float64").astype("Int64").astype(dtype)

    parsed: list[int | None] = []
    for val in series.tolist():
        if val is None:
            parsed.append(None)
            continue
        if isinstance(val, (bool, np.bool_)):
            parsed.append(int(val))
            continue
        if isinstance(val, (int, np.integer)):
            parsed.append(int(val))
            continue
        if isinstance(val, (float, np.floating)):
            if np.isnan(val):
                parsed.append(None)
                continue
            if (
                not np.isfinite(val)
                or val != np.trunc(val)
                or abs(float(val)) >= _EXACT_INT_FLOAT64_LIMIT
            ):
                raise TypeError(f"cannot safely cast non-equivalent float {val!r} to integer")
            parsed.append(int(val))
            continue
        if pd.isna(val):
            parsed.append(None)
            continue
        text = str(val).strip()
        if not text:
            parsed.append(None)
            continue
        try:
            parsed.append(int(text))
            continue
        except ValueError:
            pass
        try:
            fval = float(text)
        except ValueError:
            parsed.append(None)
            continue
        if np.isnan(fval):
            parsed.append(None)
            continue
        if not np.isfinite(fval) or fval != np.trunc(fval) or abs(fval) >= _EXACT_INT_FLOAT64_LIMIT:
            raise TypeError(f"cannot safely cast non-equivalent float {text!r} to integer")
        parsed.append(int(fval))
    return pd.Series(parsed, index=series.index, dtype=dtype)


_coerce_arrow_int = coerce_arrow_int


def to_arrow_string(series: pd.Series) -> pd.Series:
    """Safely cast any Series (including mixed-type object Series) to nullable Arrow string."""
    target_dtype = pd.ArrowDtype(pa.string())
    if series.dtype == target_dtype:
        return series
    return series.astype("string").astype(target_dtype)


def normalize_year_state_keys(
    df: pd.DataFrame,
    *,
    context: str = "DataFrame",
    require_unique: bool = True,
) -> pd.DataFrame:
    """Validate non-null `(Year, State_Abbr)` keys, normalize types/case, and check uniqueness."""
    out = df.copy()
    for col in ("Year", "State_Abbr"):
        if col not in out.columns:
            raise ValueError(f"{context} missing required join key column {col!r}.")
        if out[col].isna().any():
            raise ValueError(f"{context} contains null {col} values.")
    if pd.api.types.is_bool_dtype(out["Year"].dtype) or (
        out["Year"].dtype == object
        and any(isinstance(v, (bool, np.bool_)) for v in out["Year"].tolist())
    ):
        raise ValueError(f"{context} contains boolean Year values.")
    year_num = pd.to_numeric(out["Year"], errors="raise")
    if not is_exact_int_array(year_num):
        raise ValueError(f"{context} contains non-integer Year values.")
    out["Year"] = year_num.astype("Int64").astype(pd.ArrowDtype(pa.int64()))
    out["State_Abbr"] = to_arrow_string(out["State_Abbr"]).str.strip().str.upper()
    if (out["State_Abbr"] == "").fillna(True).any():
        raise ValueError(f"{context} contains blank State_Abbr values.")
    if require_unique:
        dup_mask = out.duplicated(subset=["Year", "State_Abbr"], keep=False)
        if dup_mask.any():
            dups = out.loc[dup_mask, ["Year", "State_Abbr"]].drop_duplicates().to_dict("records")
            raise ValueError(f"{context} contains duplicate (Year, State_Abbr) key(s): {dups}")
    return out


def apply_arrow_schema(
    df: pd.DataFrame,
    schema: pa.Schema | Sequence[tuple[str, pa.DataType]],
) -> pd.DataFrame:
    """Enforce exact column order and nullable Arrow dtypes on empty or populated DataFrames."""
    fields: list[tuple[str, pa.DataType]] = (
        [(field.name, field.type) for field in schema]
        if isinstance(schema, pa.Schema)
        else list(schema)
    )
    if df.empty:
        return pd.DataFrame(
            {col: pd.Series([], dtype=pd.ArrowDtype(pa_type)) for col, pa_type in fields}
        )

    out = df.copy()
    for col, pa_type in fields:
        dtype = pd.ArrowDtype(pa_type)
        if col not in out.columns:
            out[col] = pd.Series([pd.NA] * len(out), index=out.index, dtype=dtype)
        elif out[col].dtype == dtype:
            continue
        elif isinstance(out[col].dtype, pd.ArrowDtype) and pa.types.is_null(
            out[col].dtype.pyarrow_dtype
        ):
            out[col] = out[col].astype(dtype)
        elif pa.types.is_integer(pa_type):
            out[col] = _coerce_arrow_int(out[col], dtype)
        elif pa.types.is_floating(pa_type):
            out[col] = pd.to_numeric(out[col], errors="coerce").astype("Float64").astype(dtype)
        elif pa.types.is_boolean(pa_type):
            out[col] = out[col].astype("boolean").astype(dtype)
        elif pa.types.is_string(pa_type):
            out[col] = to_arrow_string(out[col])
        elif pa.types.is_large_string(pa_type):
            out[col] = out[col].astype("string").astype(dtype)
        else:
            out[col] = out[col].astype(dtype)
    return out.loc[:, [col for col, _ in fields]]


def clean_opt_str_scalar(value: object) -> str | None:
    """Return stripped non-empty string, or None for null/blank/'nan'/'none'/'<na>'."""
    if value is None:
        return None
    if isinstance(value, str):
        text = value.strip()
        return None if text.lower() in _OPT_STR_NULL_TOKENS else text
    if pd.isna(value):
        return None
    text = str(value).strip()
    return None if text.lower() in _OPT_STR_NULL_TOKENS else text


def clean_opt_str(series: pd.Series) -> pd.Series:
    """Return nullable Arrow string Series with stripped whitespace and null tokens as `<NA>`."""
    cleaned = [clean_opt_str_scalar(val) for val in series.tolist()]
    return pd.Series(cleaned, index=series.index, dtype=pd.ArrowDtype(pa.string()))


def nonneg_float(series: pd.Series) -> pd.Series:
    """Coerce `series` to nullable `Float64`, masking negative or non-finite values to `pd.NA`."""
    vals = pd.to_numeric(series, errors="coerce").astype("Float64")
    arr = vals.to_numpy(dtype="float64", na_value=np.nan)
    bad = (~np.isfinite(arr)) | (arr < 0)
    return vals.mask(pd.Series(bad, index=vals.index, dtype="bool"), pd.NA)


def col_nonneg(df: pd.DataFrame, col: str) -> pd.Series:
    """Return `nonneg_float(df[col])` if present, else an all-`pd.NA` nullable `Float64` Series."""
    if col not in df.columns:
        return pd.Series(pd.NA, index=df.index, dtype="Float64")
    return nonneg_float(df[col])


def extract_value(df: pd.DataFrame, source: str | tuple[str, ...]) -> pd.Series:
    """Extract a single non-negative column or sum a tuple of columns with `min_count=1`."""
    if isinstance(source, str):
        return col_nonneg(df, source)
    parts = pd.DataFrame({c: col_nonneg(df, c) for c in source}, index=df.index)
    return parts.sum(axis=1, min_count=1).astype("Float64")


def safe_rate(numer: pd.Series, denom: pd.Series) -> pd.Series:
    """Compute nullable `Float64` ratio `numer / denom`, returning `pd.NA` if `denom <= 0` or NA."""
    num = pd.to_numeric(numer, errors="coerce").astype("Float64")
    den = pd.to_numeric(denom, errors="coerce").astype("Float64")
    if not num.index.equals(den.index):
        den = den.reindex(num.index)
    valid = num.notna() & den.notna() & (den > 0)
    return (num.where(valid, pd.NA) / den.where(valid, pd.NA)).astype("Float64")


def parse_nonneg_int(
    value: object,
    *,
    field_name: str | None = None,
    context: str = "",
) -> int | None:
    """Parse an exact non-negative integer; return None on invalid input unless `field_name` is set.

    When `field_name` is provided, fails closed with descriptive `ValueError` on missing,
    non-integer, or negative values.
    """
    strict = field_name is not None
    ctx = f" in {context}" if context else ""
    if value is None or isinstance(value, (bool, np.bool_)):
        if strict:
            raise ValueError(f"Missing integer for {field_name}{ctx}.")
        return None
    if isinstance(value, (int, np.integer)):
        ival = int(value)
        if ival < 0:
            if strict:
                raise ValueError(f"Negative value {ival} for {field_name}{ctx}.")
            return None
        return ival
    if isinstance(value, (float, np.floating)):
        if (
            not np.isfinite(value)
            or value != np.trunc(value)
            or abs(float(value)) >= _EXACT_INT_FLOAT64_LIMIT
        ):
            if strict:
                raise ValueError(f"Non-integer value {value!r} for {field_name}{ctx}.")
            return None
        ival = int(value)
        if ival < 0:
            if strict:
                raise ValueError(f"Negative value {ival} for {field_name}{ctx}.")
            return None
        return ival
    if pd.isna(value):
        if strict:
            raise ValueError(f"Missing integer for {field_name}{ctx}.")
        return None
    text = str(value).strip()
    if not text:
        if strict:
            raise ValueError(f"Missing integer for {field_name}{ctx}.")
        return None
    try:
        ival = int(text)
    except ValueError as exc:
        if strict:
            raise ValueError(f"Non-integer value {value!r} for {field_name}{ctx}.") from exc
        return None
    if ival < 0:
        if strict:
            raise ValueError(f"Negative value {ival} for {field_name}{ctx}.")
        return None
    return ival


def is_exact_int_array(values: pd.Series | np.ndarray) -> bool:
    """Return True iff all values are finite exact integers (strict < 2^53 for float/object)."""
    if isinstance(values, pd.Series):
        if pd.api.types.is_integer_dtype(values.dtype):
            return not bool(values.isna().any())
        arr = values.to_numpy(dtype=np.float64, na_value=np.nan)
    else:
        raw = np.asarray(values)
        if np.issubdtype(raw.dtype, np.integer):
            return True
        arr = np.asarray(raw, dtype=np.float64)
    return arr.size == 0 or bool(
        np.all(np.isfinite(arr) & (arr == np.trunc(arr)) & (np.abs(arr) < _EXACT_INT_FLOAT64_LIMIT))
    )


def parse_acs_b29001_dat(
    dat_path: Path,
    *,
    sumlevel: str,
    geoid_len: int,
    header_label: str = "ACS",
) -> pd.DataFrame:
    """Parse pipe-delimited ACS Table-Based Summary File `B29001` `.dat` for one summary level.

    Filters rows matching ``f"{sumlevel}0000US"`` (e.g. ``sumlevel="040", geoid_len=2`` for
    states or ``sumlevel="050", geoid_len=5`` for counties), enforces exact non-negative integer
    estimates/MOEs and unique FIPS codes, and returns an Arrow-typed DataFrame with columns
    ``["geo_fips", "cvap_est", "cvap_moe"]``.
    """
    source_path = Path(dat_path)
    prefix = f"{sumlevel}0000US"
    geo_label = {"040": "state", "050": "county"}.get(sumlevel, f"sumlevel {sumlevel}")
    records: list[dict[str, object]] = []
    seen_fips: set[str] = set()

    with source_path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.reader(handle, delimiter="|")
        header = next(reader, None)
        if header is None or len(header) < 3:
            raise ValueError(f"Empty or truncated header in {source_path}.")
        if (header[0], header[1], header[2]) != ("GEO_ID", "B29001_E001", "B29001_M001"):
            raise ValueError(
                f"Unexpected {header_label} B29001 header in {source_path}: "
                f"got {header[:3]!r}, expected ['GEO_ID', 'B29001_E001', 'B29001_M001']."
            )

        for line_no, row in enumerate(reader, start=2):
            if not row:
                continue
            geo_id = row[0].strip()
            if not geo_id.startswith(prefix):
                continue
            if len(row) < 3:
                raise ValueError(f"Truncated {geo_label} row at line {line_no} of {source_path}.")
            geo_fips = geo_id[len(prefix) :]
            if len(geo_fips) != geoid_len or not geo_fips.isdigit():
                raise ValueError(
                    f"Malformed {geo_label} GEO_ID {geo_id!r} at line {line_no} of {source_path}."
                )
            if geo_fips in seen_fips:
                raise ValueError(
                    f"Duplicate {geo_label} FIPS {geo_fips!r} (GEO_ID={geo_id!r}) in {source_path}."
                )
            seen_fips.add(geo_fips)

            ctx = f"{source_path}:{line_no} ({geo_fips})"
            est = parse_nonneg_int(row[1], field_name="B29001_E001", context=ctx)
            moe = parse_nonneg_int(row[2], field_name="B29001_M001", context=ctx)
            records.append(
                {
                    "geo_fips": geo_fips,
                    "cvap_est": est,
                    "cvap_moe": moe,
                }
            )

    schema = pa.schema(
        [
            ("geo_fips", pa.string()),
            ("cvap_est", pa.int64()),
            ("cvap_moe", pa.int64()),
        ]
    )
    return apply_arrow_schema(pd.DataFrame(records), schema)


def federal_general_election_day(year: int) -> date:
    """Return Tuesday after the first Monday in November for even `year` (e.g. 2024-11-05)."""
    if not isinstance(year, int) or isinstance(year, bool) or year % 2 != 0:
        raise ValueError(f"Federal general election year must be an even integer, got {year!r}.")
    return date(year, 11, 2 + (7 - date(year, 11, 1).weekday()) % 7)
