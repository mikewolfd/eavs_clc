"""Shared encoding, calamine Excel, redaction, PII-scrub, shred, k11, and geo-bridge helpers."""

from __future__ import annotations

import codecs
from collections.abc import Mapping, Sequence
import os
from pathlib import Path
import re
from typing import Any

import numpy as np
import pandas as pd
import pyarrow as pa

from companions.common import ConnectorTier, EntityGrain
from companions.odcs import ContractOrigin, DatasetSpec, RelationshipSpec

# Canonical Utah MN2 / protected privacy-tier substrings banned from public churn & mail tables.
FORBIDDEN_PROTECTED_TOKENS: tuple[str, ...] = (
    "voters_removed_at_risk",
    "voters_removed_private",
    "voters_removed_withheld",
    "at_risk",
    "at-risk",
    "safe_at_home",
    "safe at home",
    "address_confidentiality",
    "address confidentiality",
    "confidential_voter",
    "protected_voter",
    "domestic_violence",
)

MIN_K11_CELL_THRESHOLD: int = 11

_INDEPENDENT_CITY_STATES: frozenset[str] = frozenset({"MD", "MO", "NV", "VA"})
_REDACTED_TOKENS: frozenset[str] = frozenset(
    {"REDACTED", "SUPPRESSED", "*", "<5", "<10", "N/A", "NA", "--", "-", "CONFIDENTIAL", "MASKED"}
)
_STAFF_PII_COL_RE = re.compile(
    r"(^|_)(email|e_?mail|phone|telephone|fax|contact|creator|editor|staff_?name|"
    r"clerk_?email|address1|address2|street_?addr|home_?addr|dob|date_?of_?birth|"
    r"voter_?id|sos_?voter|ncid|ssn)($|_)",
    re.IGNORECASE,
)
_EMAIL_RE = re.compile(r"(?i)\b(?:mailto:)?[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}\b")
_PHONE_RE = re.compile(
    r"(?<!\d)(?:tel:)?(?:\+?1[-.\s]?)?(?:\(\d{3}\)|\d{3})[-.\s]\d{3}[-.\s]\d{4}(?!\d)"
)
_COUNTY_SUFFIX_RE = re.compile(
    r"\s+(?:COUNTY|PARISH|BOROUGH|CENSUS\s+AREA|MUNICIPALITY|MUNICIPIO)\s*$",
    re.IGNORECASE,
)


def detect_text_encoding(path: Path, *, chunk_size: int = 1_048_576) -> str:
    """Detect UTF-16 BOM, UTF-8 BOM, strict UTF-8 (incremental), or Latin-1 fallback."""
    target = Path(path)
    with target.open("rb") as fh:
        head = fh.read(4)
        if head.startswith((b"\xff\xfe", b"\xfe\xff")):
            return "utf-16"
        has_utf8_bom = head.startswith(b"\xef\xbb\xbf")
        fh.seek(0)
        dec = codecs.getincrementaldecoder("utf-8")()
        try:
            while True:
                buf = fh.read(chunk_size)
                if not buf:
                    dec.decode(b"", final=True)
                    break
                dec.decode(buf, final=False)
            return "utf-8-sig" if has_utf8_bom else "utf-8"
        except UnicodeDecodeError:
            return "latin-1"


def list_excel_sheets_calamine(path: Path) -> list[str]:
    """List workbook sheet names using python-calamine only (never openpyxl/xlrd)."""
    with pd.ExcelFile(Path(path), engine="calamine") as xf:
        return [str(s) for s in xf.sheet_names]


def read_excel_calamine(
    path: Path,
    *,
    sheet_name: str | int = 0,
    header: int | Sequence[int] | None = 0,
    skiprows: int | Sequence[int] | None = None,
    dtype: Any = None,
) -> pd.DataFrame:
    """Read an `.xlsx`/`.xls`/`.xlsm`/`.xlsb`/`.ods` sheet via `calamine` closing its handle."""
    with pd.ExcelFile(Path(path), engine="calamine") as xf:
        return pd.read_excel(
            xf,
            sheet_name=sheet_name,
            header=header,
            skiprows=skiprows,
            dtype=dtype,
        )


def forward_fill_ssrs_headers(df: pd.DataFrame, group_cols: Sequence[str]) -> pd.DataFrame:
    """Forward-fill blank merged-cell group labels emitted by SSRS / Crystal Reports exports."""
    out = df.copy()
    for col in group_cols:
        if col not in out.columns:
            continue
        ser = out[col].astype("string").str.strip()
        ser = ser.mask(ser == "", pd.NA).ffill()
        out[col] = ser
    return out


def parse_int_or_redacted(series: pd.Series) -> tuple[pd.Series, pd.Series]:
    """Parse integer counts while flagging suppressed/redacted cells (`REDACTED`, `*`, `<5`)."""
    vals: list[int | None] = []
    redacted: list[bool] = []
    for raw in series.tolist():
        if raw is None or pd.isna(raw):
            vals.append(None)
            redacted.append(False)
            continue
        text = str(raw).strip()
        if not text:
            vals.append(None)
            redacted.append(False)
            continue
        up = text.upper()
        if up in _REDACTED_TOKENS or up.startswith("<"):
            vals.append(None)
            redacted.append(True)
            continue
        cleaned = text.replace(",", "").replace("$", "").strip()
        try:
            fval = float(cleaned)
        except ValueError as exc:
            raise ValueError(f"Unparseable numeric cell {raw!r} (not redacted token).") from exc
        if not fval.is_integer():
            raise ValueError(f"Non-integer value {raw!r} in integer count column.")
        vals.append(int(fval))
        redacted.append(False)
    return (
        pd.Series(vals, index=series.index, dtype=pd.ArrowDtype(pa.int64())),
        pd.Series(redacted, index=series.index, dtype=pd.ArrowDtype(pa.bool_())),
    )


def normalize_county_name(name: str | None, *, state_abbr: str | None = None) -> str:
    """Normalize county/parish/borough names while preserving independent-city distinctions."""
    if name is None or pd.isna(name):
        return ""
    text = str(name).strip().upper()
    text = re.sub(r"[.'`’]", "", text)
    text = re.sub(r"[-/]", " ", text)
    text = re.sub(r"\s+", " ", text).strip()
    text = _COUNTY_SUFFIX_RE.sub("", text).strip()
    st = (state_abbr or "").strip().upper()
    if st and st not in _INDEPENDENT_CITY_STATES and text.endswith(" CITY"):
        # Keep NYC / Carson / Kansas City intact unless caller maps them explicitly
        pass
    return text


def load_eavs_county_lookup(
    data_dir: Path | None = None,
    *,
    bridge_df: pd.DataFrame | None = None,
) -> dict[tuple[str, str], str]:
    """Build `(State_Abbr, normalized_county_name) -> county_fips_2022` from `eavs_geo_bridge`."""
    df = bridge_df
    if df is None:
        if data_dir is None:
            return {}
        bridge_path = Path(data_dir) / "cleaned" / "eavs_geo_bridge.parquet"
        if not bridge_path.is_file():
            return {}
        df = pd.read_parquet(bridge_path)
    if df.empty:
        return {}

    # Prefer latest cycle (2024 spine covers 2026 fallback cleanly)
    work = df.copy()
    if "Year" in work.columns:
        work = work.sort_values("Year", ascending=False, kind="mergesort")

    lookup: dict[tuple[str, str], str] = {}
    name_col = (
        "Jurisdiction_Name"
        if "Jurisdiction_Name" in work.columns
        else ("county_name" if "county_name" in work.columns else None)
    )
    fips_col = (
        "county_fips_2022"
        if "county_fips_2022" in work.columns
        else ("county_fips_2020" if "county_fips_2020" in work.columns else None)
    )
    if name_col is None or fips_col is None or "State_Abbr" not in work.columns:
        return {}

    for st_raw, nm_raw, fp_raw in zip(
        work["State_Abbr"].tolist(),
        work[name_col].tolist(),
        work[fips_col].tolist(),
        strict=True,
    ):
        if st_raw is None or pd.isna(st_raw) or fp_raw is None or pd.isna(fp_raw):
            continue
        st = str(st_raw).strip().upper()
        fp = str(fp_raw).strip().zfill(5)
        if len(fp) != 5 or not fp.isdigit():
            continue
        norm_nm = normalize_county_name(str(nm_raw or ""), state_abbr=st)
        if norm_nm and (st, norm_nm) not in lookup:
            lookup[(st, norm_nm)] = fp
    return lookup


def strip_staff_pii_columns(
    df: pd.DataFrame,
    *,
    keep_columns: Sequence[str] = (),
) -> pd.DataFrame:
    """Drop staff/voter/candidate PII columns (`email`, `phone`, `contact`, `dob`, `voter_id`)."""
    keep = {str(c).strip().lower() for c in keep_columns}
    drop_cols = [
        c for c in df.columns if str(c).strip().lower() not in keep and _STAFF_PII_COL_RE.search(c)
    ]
    return df.drop(columns=drop_cols) if drop_cols else df.copy()


def scrub_free_text_pii(series: pd.Series) -> pd.Series:
    """Redact emails and North-American phone numbers embedded in free-text note fields."""
    cleaned: list[str | None] = []
    for raw in series.tolist():
        if raw is None or pd.isna(raw):
            cleaned.append(None)
            continue
        txt = _EMAIL_RE.sub("[REDACTED_EMAIL]", str(raw))
        txt = _PHONE_RE.sub("[REDACTED_PHONE]", txt)
        cleaned.append(txt)
    return pd.Series(cleaned, index=series.index, dtype=pd.ArrowDtype(pa.string()))


def safe_shred_raw_file(
    path: Path,
    *,
    allowed_root: Path,
    overwrite: bool = True,
) -> bool:
    """Zero-overwrite (optional) and unlink ``path`` strictly inside ``allowed_root``.

    Resolves symlinks and relative segments before verifying containment. Refuses symlinks,
    ``allowed_root`` itself, and any path resolving outside ``allowed_root`` with ``ValueError``.
    Returns ``True`` if an existing regular file was removed, else ``False``.
    """
    raw_path = Path(path)
    root = Path(allowed_root).resolve(strict=False)
    resolved_parent = raw_path.parent.resolve(strict=False)
    target = raw_path.resolve(strict=False)
    if raw_path.is_symlink():
        raise ValueError(f"Refusing to shred symlink {raw_path} (allowed_root={root}).")
    if (
        not resolved_parent.is_relative_to(root)
        or target == root
        or not target.is_relative_to(root)
    ):
        raise ValueError(
            f"Refusing to shred path outside allowed_root: {raw_path} "
            f"(resolved={target}, allowed_root={root})."
        )
    if not target.exists():
        return False
    if not target.is_file():
        raise ValueError(f"Refusing to shred non-regular file: {target}.")
    try:
        if overwrite:
            size = target.stat().st_size
            if size > 0:
                with target.open("r+b") as fh:
                    remaining = size
                    zero_buf = b"\x00" * min(size, 65_536)
                    while remaining > 0:
                        chunk = zero_buf if remaining >= len(zero_buf) else b"\x00" * remaining
                        fh.write(chunk)
                        remaining -= len(chunk)
                    fh.flush()
                    os.fsync(fh.fileno())
    finally:
        target.unlink(missing_ok=True)
    return not target.exists()


def assert_no_forbidden_protected_tokens(
    df: pd.DataFrame,
    *,
    table_name: str,
    skip_cols: frozenset[str] = frozenset({"State_Abbr", "county_fips_2022"}),
) -> None:
    """Fail closed if any string column contains Utah MN2 or protected-voter tokens."""
    for col in df.columns:
        if col in skip_cols:
            continue
        dtype = df[col].dtype
        is_str = pd.api.types.is_string_dtype(dtype) or (
            isinstance(dtype, pd.ArrowDtype)
            and (
                pa.types.is_string(dtype.pyarrow_dtype)
                or pa.types.is_large_string(dtype.pyarrow_dtype)
            )
        )
        if not is_str:
            continue
        vals = df[col].dropna().astype(str).str.lower()
        for tok in FORBIDDEN_PROTECTED_TOKENS:
            if vals.str.contains(tok, regex=False).any():
                raise ValueError(
                    f"{table_name}.{col}: Utah MN2 / protected-voter guardrail blocked "
                    f"forbidden token {tok!r}."
                )


def validate_k11_suppression(
    df: pd.DataFrame,
    *,
    flag_col: str = "is_k11_suppressed",
    k_min: int = MIN_K11_CELL_THRESHOLD,
    count_cols: Sequence[str] = (),
    masked_cols: Sequence[str] = (),
    suppression_reason_col: str | None = None,
    allowed_suppressed_reasons: frozenset[str] = frozenset({"k11_suppressed"}),
    table_name: str = "",
) -> np.ndarray:
    """Fail closed on null suppression flags, small unsuppressed cells, and leaked values.

    Returns the validated non-nullable boolean suppression mask as a NumPy ``bool`` array.
    """
    prefix = f"{table_name}: " if table_name else ""
    if k_min < MIN_K11_CELL_THRESHOLD:
        raise ValueError(
            f"{prefix}k_min cannot be lowered below {MIN_K11_CELL_THRESHOLD} (got {k_min})."
        )
    if flag_col not in df.columns:
        raise ValueError(f"{prefix}missing suppression flag column {flag_col!r}.")

    flag_raw = df[flag_col]
    if flag_raw.isna().any():
        raise ValueError(f"{prefix}{flag_col} must not contain nulls.")
    flag_bool = flag_raw.astype("boolean")
    if flag_bool.isna().any():
        raise ValueError(f"{prefix}{flag_col} must not contain nulls.")
    sup = flag_bool.to_numpy(dtype=bool)

    if suppression_reason_col is not None:
        if suppression_reason_col not in df.columns:
            raise ValueError(
                f"{prefix}missing suppression reason column {suppression_reason_col!r}."
            )
        rsn_raw = df[suppression_reason_col]
        if rsn_raw.isna().any():
            raise ValueError(f"{prefix}{suppression_reason_col} must not contain nulls.")
        rsn = rsn_raw.astype(str).to_numpy()
        allowed_supp = sorted(allowed_suppressed_reasons)
        bad_unsupp = (~sup) & (rsn != "none")
        bad_supp = sup & (~np.isin(rsn, allowed_supp))
        if np.any(bad_unsupp) or np.any(bad_supp):
            bad_vals = sorted({str(v) for v in rsn[bad_unsupp | bad_supp].tolist()})
            raise ValueError(
                f"{prefix}invalid or mismatched {suppression_reason_col} values {bad_vals!r}; "
                f"expected 'none' when {flag_col}=False and one of {allowed_supp!r} when True."
            )

    for ccol in count_cols:
        vals = pd.to_numeric(df[ccol], errors="coerce").to_numpy(dtype=float, na_value=np.nan)
        if np.any(np.isfinite(vals) & (vals < 0.0)):
            raise ValueError(f"{prefix}Negative count in {ccol}.")
        if np.any((~sup) & np.isfinite(vals) & (vals > 0.0) & (vals < k_min)):
            raise ValueError(f"{prefix}Unsuppressed {ccol} < {k_min}.")
        if np.any(sup & np.isfinite(vals)):
            raise ValueError(f"{prefix}Suppressed row leaks non-null {ccol}.")

    for mcol in masked_cols:
        if np.any(sup & df[mcol].notna().to_numpy(dtype=bool)):
            raise ValueError(f"{prefix}Suppressed row leaks non-null {mcol}.")

    return sup


def build_state_admin_spec(
    *,
    dataset_id: str,
    table_name: str,
    tier: ConnectorTier,
    origin: ContractOrigin = "publisher",
    entity_grain: EntityGrain = "voter_aggregate",
    primary_key: tuple[str, ...] = (),
    unique_keys: tuple[tuple[str, ...], ...] = (),
    relationships: tuple[RelationshipSpec, ...] = (),
    concept_tags: Mapping[str, str] | None = None,
    skip_auto_links: tuple[str, ...] = (),
    caveats: tuple[str, ...] = (),
    description: str = "",
) -> DatasetSpec:
    """Create a canonical `DatasetSpec` for a Wave 3 state-admin / protocol / CVR table."""
    return DatasetSpec(
        dataset_id=dataset_id,
        table_name=table_name,
        tier=tier,
        origin=origin,
        entity_grain=entity_grain,
        primary_key=primary_key,
        unique_keys=unique_keys,
        relationships=relationships,
        concept_tags=dict(concept_tags or {}),
        skip_auto_links=skip_auto_links,
        caveats=caveats,
        description=description,
    )
