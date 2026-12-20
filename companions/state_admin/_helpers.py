"""Shared encoding, calamine Excel, redaction, PII-scrub, and geo-bridge helpers for Wave 3."""

from __future__ import annotations

import codecs
from collections.abc import Mapping, Sequence
from pathlib import Path
import re
from typing import Any

import pandas as pd
import pyarrow as pa

from companions.common import ConnectorTier, EntityGrain
from companions.odcs import ContractOrigin, DatasetSpec, RelationshipSpec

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
