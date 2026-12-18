"""Clean USDA ERS RUCC (2023), UIC (2024), and ERSCT (2025) tables and join to EAVS.

Key geography and vintage rules:
- **Connecticut dual-vintage coalescing:** In the real USDA ERS 2025 County Typology Codes
  workbook, ``metro_2023`` is populated on both Connecticut geographies (OMB 2023 CBSA
  designations on the 9 modern 2022+ Planning Regions ``09110–09190`` and ERS-assigned values
  on the 8 legacy counties ``09001–09015``), while 3 ACS-based indicators
  (``low_postsecondary_ed_2025``, ``low_employment_2025``, ``housing_stress_2025``) are
  published only on the 9 Planning Regions and 10 industry/poverty/retirement/population-loss
  indicators are published only on the 8 legacy counties, with ``99`` sentinels on the
  complementary rows (``clean_ersct_2025`` masks ``99`` across ``metro_2023`` and all 13
  typology columns, plus ``-1`` on ``persistent_poverty_1721``). :func:`merge_ERS_to_EAVS`
  joins primarily on ``county_fips_2022`` (falling back to ``county_fips``) and coalesces any
  ``<NA>`` ERS fields from ``county_fips_2020`` when the two vintages differ, populating all
  14 ERSCT 2025 fields on every CT town.
- **Vintage applicability & pre-2020 masking:** 2023 RUCC, 2024 UIC, and 2025 ERSCT reflect
  modern (2020+ Census / 2023 OMB) county classifications. ``ers_vintage_applicable`` flags
  ``Year >= 2020``, and by default (``mask_pre_2020=True``) all joined ERS value columns are
  masked to ``<NA>`` on rows where ``ers_vintage_applicable == False`` (``Year < 2020``) so
  2023–2025 classifications are not silently projected onto 2004–2018 elections while preserving
  all EAVS rows. Pass ``mask_pre_2020=False`` to opt in to historical projections.
- **Slim join output by default:** ``include_all_eavs_cols=False`` emits a compact join table
  (EAVS + geo-bridge keys, ``ers_vintage_applicable``, ``ers_fips_shift_erratum_flag``, and ERS
  fields) matching ``sec203_eavs_2024.parquet`` / ``openfema_pre_election_2024.parquet`` hygiene.
- **Upstream FIPS-shift erratum flag:** ``ers_fips_shift_erratum_flag`` flags state-year rows
  affected by multi-jurisdiction/statewide ``FIPSCode``-shift errata from
  ``eavs/assets/upstream_errata.csv`` (e.g., ``VT_S_TOWN_FIPS_SHIFT`` in 2014, 2016, 2020, 2024).
"""

from __future__ import annotations

import argparse
from collections.abc import Callable, Sequence
from functools import lru_cache
import json
from pathlib import Path

from loguru import logger
import numpy as np
import pandas as pd
import pyarrow as pa
from yaml import safe_load

from eavs.fips import derive_county_fips, normalize_fips_series
from eavs.geo_bridge import align_eavs_geo_bridge, load_or_build_geo_bridge
from eavs.io import write_parquet_atomic
from eavs.provenance import load_upstream_errata
from usda_ers.config import (
    CLEANED_DATA_DIR,
    ENRICHED_DATA_DIR,
    PROC_DATA_DIR,
    RAW_DATA_DIR,
)
from usda_ers.download import MANIFEST_PATH

COLUMN_METADATA_DIR = Path(__file__).parent / "assets" / "column_mappings"
DEFAULT_OUT_PATH: Path = ENRICHED_DATA_DIR / "enr_eavs.parquet"
ERSCT_2025_SHEET = "2025 ERS County Typology Codes"
ERSCT_2025_NOT_AVAILABLE = 99
ERSCT_2025_NOT_DETERMINED = -1
ERS_VINTAGE_MIN_YEAR = 2020
ERSCT_2025_TYPOLOGY_COLS = (
    "high_farming_2025",
    "high_mining_2025",
    "high_manufacturing_2025",
    "high_government_2025",
    "high_recreation_2025",
    "nonspecialized_2025",
    "industry_dependence_2025",
    "low_postsecondary_ed_2025",
    "low_employment_2025",
    "population_loss_2025",
    "housing_stress_2025",
    "retirement_destination_2025",
    "persistent_poverty_1721",
)
_EAVS_BRIDGE_ID_COLS = frozenset({"Year", "State_Abbr", "FIPSCode", "Jurisdiction_Name"})
_BRIDGE_COLS: tuple[str, ...] = (
    "canonical_geo_id",
    "county_fips_2020",
    "county_fips_2022",
    "geo_resolution",
)
_SLIM_EAVS_ID_COLS: tuple[str, ...] = (
    "eavs_row_id",
    "Year",
    "year",
    "State_Abbr",
    "state_abbr",
    "FIPSCode",
    "fips_code",
    "Jurisdiction_Name",
    "jurisdiction_name",
    "county_fips",
    "canonical_geo_id",
    "county_fips_2020",
    "county_fips_2022",
    "geo_resolution",
)


@lru_cache(maxsize=8)
def _load_manifest_versions(manifest_path: Path = MANIFEST_PATH) -> dict[tuple[str, int], str]:
    entries = json.loads(Path(manifest_path).read_text(encoding="utf-8"))
    versions: dict[tuple[str, int], str] = {}
    for row in entries:
        key = (str(row["measure"]).strip().upper(), int(row["year"]))
        if key in versions:
            raise ValueError(f"Duplicate USDA ERS manifest entry for {key} in {manifest_path}.")
        versions[key] = str(row["version"]).strip()
    return versions


def get_manifest_version(
    measure: str,
    year: int,
    *,
    manifest_path: Path = MANIFEST_PATH,
) -> str:
    """Resolve the pinned version date for `(measure, year)` from `assets/manifest.json`."""
    versions = _load_manifest_versions(Path(manifest_path))
    key = (measure.strip().upper(), int(year))
    if key not in versions:
        raise ValueError(
            f"No manifest version found for USDA ERS {measure} {year} in {manifest_path}."
        )
    return versions[key]


def load_column_mapping(measure: str, year: int, version: str) -> list[dict]:
    path = COLUMN_METADATA_DIR / measure / f"{year}.yaml"
    with path.open("r", encoding="utf-8") as f:
        data = safe_load(f)
    for dataset in data:
        if dataset["version"] == version:
            return dataset["columns"]
    raise ValueError(f"No column mapping for {measure} {year} version {version!r} in {path}.")


def find_file(
    measure: str,
    year: int,
    version: str,
    ext: str,
    *,
    raw_data_dir: Path = RAW_DATA_DIR,
) -> Path:
    data_dir = raw_data_dir / measure / str(year) / version
    data_files = sorted(data_dir.glob(ext))
    if len(data_files) != 1:
        raise ValueError(
            f'Expected exactly 1 file matching "{ext}" in "{data_dir}", '
            f"found {len(data_files)}: {data_files}"
        )
    return data_files[0]


def _normalize_county_fips(series: pd.Series) -> pd.Series:
    """Normalize integer or string county FIPS codes to 5-digit nullable Arrow strings."""
    norm = normalize_fips_series(series)
    padded = [
        None if (val is None or pd.isna(val)) else (val.zfill(5) if val.isdigit() else val)
        for val in norm.tolist()
    ]
    return pd.Series(padded, index=series.index, dtype=pd.ArrowDtype(pa.string()))


def _load_ers_workbook(
    measure: str,
    year: int,
    version: str | None = None,
    *,
    sheet_name: str | int = 0,
    data_file: Path | None = None,
    raw_data_dir: Path = RAW_DATA_DIR,
    manifest_path: Path = MANIFEST_PATH,
) -> pd.DataFrame:
    resolved_version = (
        version
        if version is not None
        else get_manifest_version(measure, year, manifest_path=manifest_path)
    )
    metadata = load_column_mapping(measure, year, resolved_version)
    dtypes = {col["raw_name"]: f"{col['dtype']}[pyarrow]" for col in metadata}
    mapping = {col["raw_name"]: col["name"] for col in metadata}

    resolved_file = (
        Path(data_file)
        if data_file is not None
        else find_file(measure, year, resolved_version, "*.xls*", raw_data_dir=raw_data_dir)
    )
    df = pd.read_excel(
        resolved_file,
        sheet_name=sheet_name,
        engine="calamine",
        dtype_backend="pyarrow",
        dtype=dtypes,
    )
    for col, dtype in dtypes.items():
        if dtype == "string[pyarrow]":
            df[col] = df[col].astype(pd.ArrowDtype(pa.string()))

    df = df.loc[:, list(mapping.keys())].rename(columns=mapping)
    fips = _normalize_county_fips(df["ers_fips_code"])
    df["ers_fips_code"] = fips
    df.insert(0, "county_fips", fips)
    df["jurisdiction_name"] = df["jurisdiction_name"].str.strip().str.upper()
    return df


PROCESSING_FNS: dict[tuple[str, int], Callable[..., pd.DataFrame]] = {}


def register_cleaning_function(measure: str, year: int):
    def decorator(func: Callable[..., pd.DataFrame]) -> Callable[..., pd.DataFrame]:
        PROCESSING_FNS[(measure, year)] = func
        return func

    return decorator


@register_cleaning_function("RUCC", 2023)
def clean_rucc_2023(
    data_file: Path | None = None,
    *,
    raw_data_dir: Path = RAW_DATA_DIR,
) -> pd.DataFrame:
    df = _load_ers_workbook("RUCC", 2023, data_file=data_file, raw_data_dir=raw_data_dir)
    df["is_in_metro_2023"] = (
        df["rural_urban_continuum_desc_2023"]
        .str.startswith("Metro")
        .where(df["rural_urban_continuum_code_2023"].notna())
    )
    return df


@register_cleaning_function("UIC", 2024)
def clean_uic_2024(
    data_file: Path | None = None,
    *,
    raw_data_dir: Path = RAW_DATA_DIR,
) -> pd.DataFrame:
    return _load_ers_workbook("UIC", 2024, data_file=data_file, raw_data_dir=raw_data_dir)


@register_cleaning_function("ERSCT", 2025)
def clean_ersct_2025(
    data_file: Path | None = None,
    *,
    raw_data_dir: Path = RAW_DATA_DIR,
) -> pd.DataFrame:
    """Clean 2025 USDA ERS County Typology Codes (preserves CT legacy & Planning Region rows)."""
    df = _load_ers_workbook(
        "ERSCT",
        2025,
        sheet_name=ERSCT_2025_SHEET,
        data_file=data_file,
        raw_data_dir=raw_data_dir,
    )
    for col in ("metro_2023", *ERSCT_2025_TYPOLOGY_COLS):
        if col in df.columns:
            df[col] = df[col].mask(df[col] == ERSCT_2025_NOT_AVAILABLE, pd.NA)
    if "persistent_poverty_1721" in df.columns:
        df["persistent_poverty_1721"] = df["persistent_poverty_1721"].mask(
            df["persistent_poverty_1721"] == ERSCT_2025_NOT_DETERMINED, pd.NA
        )
    return df


def _validate_ers_county_fips(df: pd.DataFrame, *, label: str) -> pd.DataFrame:
    """Normalize and enforce non-null, unique `county_fips` keys on an ERS DataFrame."""
    out = df.copy()
    if "county_fips" in out.columns:
        key_col = "county_fips"
    elif "ers_fips_code" in out.columns:
        key_col = "ers_fips_code"
    else:
        raise ValueError(f"{label} missing required 'county_fips' or 'ers_fips_code' column.")
    norm = _normalize_county_fips(out[key_col])
    null_or_blank = norm.isna() | norm.str.strip().eq("").fillna(True)
    if null_or_blank.any():
        raise ValueError(
            f"{label} contains {int(null_or_blank.sum())} null or blank county_fips key(s)."
        )
    if norm.duplicated().any():
        dups = sorted(norm.loc[norm.duplicated()].unique().tolist())[:5]
        raise ValueError(f"{label} contains duplicate county_fips key(s): {dups}")
    out["county_fips"] = norm
    return out


def combine_ers_datasets(frames: Sequence[pd.DataFrame]) -> pd.DataFrame:
    """Outer-join cleaned ERS measure tables on validated unique 5-digit `county_fips`."""
    if not frames:
        raise ValueError("combine_ers_datasets requires at least one ERS DataFrame.")

    meta_cols = ("ers_fips_code", "jurisdiction_name", "state_abbr")
    combined = _validate_ers_county_fips(frames[0], label="ERS frame 0")

    for idx, frame in enumerate(frames[1:], start=1):
        right = _validate_ers_county_fips(frame, label=f"ERS frame {idx}")
        value_cols = [c for c in right.columns if c not in (*meta_cols, "county_fips")]
        right_meta = right[[c for c in ("county_fips", *meta_cols) if c in right.columns]]
        combined = combined.merge(
            right[["county_fips", *value_cols]],
            on="county_fips",
            how="outer",
            validate="one_to_one",
        )
        # Backfill metadata columns for counties only present in later measures (e.g. CT legacy).
        meta_lookup = right_meta.set_index("county_fips")
        for mcol in meta_cols:
            if mcol in combined.columns and mcol in meta_lookup.columns:
                mapped = combined["county_fips"].map(meta_lookup[mcol])
                combined[mcol] = combined[mcol].fillna(mapped).astype(pd.ArrowDtype(pa.string()))

    combined = combined.sort_values("county_fips", kind="mergesort").reset_index(drop=True)
    if not combined["county_fips"].is_unique:
        raise ValueError("Combined ERS dataset has duplicate county_fips.")
    return combined


def _compute_vintage_applicable(df: pd.DataFrame) -> pd.Series:
    """Flag rows where modern 2023–2025 ERS classifications apply (``Year >= 2020``)."""
    year_col = "Year" if "Year" in df.columns else ("year" if "year" in df.columns else None)
    if year_col is None:
        return pd.Series([pd.NA] * len(df), index=df.index, dtype=pd.ArrowDtype(pa.bool_()))
    years = pd.to_numeric(df[year_col], errors="coerce").astype("Int64")
    return years.ge(ERS_VINTAGE_MIN_YEAR).astype(pd.ArrowDtype(pa.bool_()))


def _extract_fips_shift_state_years(errata_df: pd.DataFrame) -> set[tuple[str, int]]:
    """Return `(State_Abbr, Year)` pairs with multi-unit/statewide `FIPSCode`-shift errata."""
    if errata_df.empty:
        return set()
    flagged: set[tuple[str, int]] = set()
    for row in errata_df.itertuples(index=False):
        scope = str(getattr(row, "scope", "")).strip().lower()
        if scope in {"jurisdiction", "single_jurisdiction"}:
            continue
        affected = {c.strip() for c in str(row.affected_columns).split(";") if c.strip()}
        if "FIPSCode" not in affected:
            continue
        state = str(row.state_abbr).strip().upper()
        for yr_tok in str(row.years).split(";"):
            yr_str = yr_tok.strip()
            if yr_str.isdigit():
                flagged.add((state, int(yr_str)))
    return flagged


def _compute_fips_shift_erratum_flag(
    df: pd.DataFrame,
    *,
    errata_df: pd.DataFrame | None = None,
) -> pd.Series:
    """Flag EAVS rows matching a multi-jurisdiction/statewide `FIPSCode`-shift erratum."""
    year_col = "Year" if "Year" in df.columns else ("year" if "year" in df.columns else None)
    state_col = (
        "State_Abbr"
        if "State_Abbr" in df.columns
        else ("state_abbr" if "state_abbr" in df.columns else None)
    )
    if year_col is None or state_col is None or df.empty:
        return pd.Series([False] * len(df), index=df.index, dtype=pd.ArrowDtype(pa.bool_()))

    active_errata = load_upstream_errata() if errata_df is None else errata_df
    flagged_pairs = _extract_fips_shift_state_years(active_errata)
    if not flagged_pairs:
        return pd.Series([False] * len(df), index=df.index, dtype=pd.ArrowDtype(pa.bool_()))

    years = pd.to_numeric(df[year_col], errors="coerce").astype("Int64")
    states = df[state_col].astype("string").str.strip().str.upper()
    flags = [
        (str(st), int(yr)) in flagged_pairs
        if (st is not None and not pd.isna(st) and yr is not None and not pd.isna(yr))
        else False
        for st, yr in zip(states.tolist(), years.tolist(), strict=True)
    ]
    return pd.Series(flags, index=df.index, dtype=pd.ArrowDtype(pa.bool_()))


def _mask_series_nullable(series: pd.Series, mask: np.ndarray) -> pd.Series:
    """Mask entries where ``mask`` is True to NA while preserving nullable dtypes."""
    if isinstance(series.dtype, pd.ArrowDtype) or pd.api.types.is_extension_array_dtype(
        series.dtype
    ):
        return series.mask(mask, pd.NA)
    if pd.api.types.is_bool_dtype(series.dtype):
        return series.astype(pd.ArrowDtype(pa.bool_())).mask(mask, pd.NA)
    if pd.api.types.is_integer_dtype(series.dtype):
        return series.astype(pd.ArrowDtype(pa.int64())).mask(mask, pd.NA)
    return series.mask(mask, np.nan)


def merge_ERS_to_EAVS(
    ers_df: pd.DataFrame,
    eavs_df: pd.DataFrame,
    *,
    geo_bridge_df: pd.DataFrame | None = None,
    include_all_eavs_cols: bool = False,
    mask_pre_2020: bool = True,
    errata_df: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Left-join county-level ERS metadata onto EAVS rows with bitemporal vintage coalescing.

    When ``geo_bridge_df`` is provided—or auto-built in memory when ``geo_bridge_df is None``,
    ``county_fips_2020`` / ``county_fips_2022`` are absent, and the 4 EAVS identifier columns
    (``Year``, ``State_Abbr``, ``FIPSCode``, ``Jurisdiction_Name``) exist—joins primarily on
    ``county_fips_2022`` (falling back to ``county_fips``) and coalesces any ``<NA>`` ERS
    columns from ``county_fips_2020`` where the two vintages differ, ensuring Connecticut's
    169 towns receive all 14 ERSCT 2025 metrics across both Planning Region (``09110–09190``)
    and legacy county (``09001–09015``) rows.

    Fails closed (``ValueError``) if ``ers_df`` contains null/blank or duplicate ``county_fips``
    keys and validates ``many_to_one`` join cardinality on both primary and fallback merges.

    When ``mask_pre_2020=True`` (default), masks all joined ERS value columns to ``<NA>`` on
    rows where ``ers_vintage_applicable == False`` (``Year < 2020``) so modern 2023–2025
    classifications are never silently projected onto 2004–2018 elections while preserving every
    EAVS row. Pass ``mask_pre_2020=False`` to opt in to pre-2020 projections.

    Emits ``ers_fips_shift_erratum_flag`` (Arrow boolean) flagging state-year rows affected by
    upstream multi-jurisdiction/statewide ``FIPSCode``-shift errata from
    ``eavs/assets/upstream_errata.csv`` (such as ``VT_S_TOWN_FIPS_SHIFT`` in 2014/2016/2020/2024).

    Emits a slim join table by default (``include_all_eavs_cols=False``) containing EAVS and
    geo-bridge identifier columns, ``ers_vintage_applicable`` (``Year >= 2020``),
    ``ers_fips_shift_erratum_flag``, and all ERS value columns. Pass ``include_all_eavs_cols=True``
    to retain all input EAVS columns.
    """
    index_name = eavs_df.index.name
    working = eavs_df.reset_index() if index_name is not None else eavs_df.reset_index(drop=True)

    if geo_bridge_df is not None:
        working = align_eavs_geo_bridge(working, geo_bridge_df, bridge_cols=_BRIDGE_COLS)
    elif (
        "county_fips_2020" not in working.columns
        and "county_fips_2022" not in working.columns
        and _EAVS_BRIDGE_ID_COLS.issubset(working.columns)
    ):
        working = align_eavs_geo_bridge(working, None, bridge_cols=_BRIDGE_COLS)

    fips_col = "FIPSCode" if "FIPSCode" in working.columns else "fips_code"
    state_col = "State_Abbr" if "State_Abbr" in working.columns else "state_abbr"
    jname_col = (
        "Jurisdiction_Name" if "Jurisdiction_Name" in working.columns else "jurisdiction_name"
    )

    if "county_fips_2022" in working.columns:
        working["county_fips_2022"] = _normalize_county_fips(working["county_fips_2022"])
    if "county_fips_2020" in working.columns:
        working["county_fips_2020"] = _normalize_county_fips(working["county_fips_2020"])

    if "county_fips" not in working.columns:
        if "county_fips_2022" in working.columns:
            working["county_fips"] = working["county_fips_2022"]
        else:
            state_series = working[state_col] if state_col in working.columns else None
            jname_series = working[jname_col] if jname_col in working.columns else None
            working["county_fips"] = derive_county_fips(
                working[fips_col], state_series, jname_series
            )
    else:
        working["county_fips"] = _normalize_county_fips(working["county_fips"])

    primary_key = (
        working["county_fips_2022"].fillna(working["county_fips"])
        if "county_fips_2022" in working.columns
        else working["county_fips"]
    )
    fips_2020 = working["county_fips_2020"] if "county_fips_2020" in working.columns else None

    ers_clean = _validate_ers_county_fips(ers_df, label="ers_df")
    drop_cols = [c for c in ("ers_fips_code", "jurisdiction_name", "state_abbr") if c in ers_clean]
    ers_clean = ers_clean.drop(columns=drop_cols)
    ers_value_cols = [c for c in ers_clean.columns if c != "county_fips"]

    ers_keyed = ers_clean.rename(columns={"county_fips": "_ers_join_key"})
    merged = (
        working.assign(_ers_join_key=primary_key)
        .merge(ers_keyed, on="_ers_join_key", how="left", validate="many_to_one")
        .drop(columns=["_ers_join_key"])
    )
    if len(merged) != len(working):
        raise ValueError(f"ERS merge changed row count: {len(working)}->{len(merged)}")

    if fips_2020 is not None and ers_value_cols:
        need_fallback = fips_2020.notna() & fips_2020.ne(primary_key).fillna(True)
        if need_fallback.any():
            fb_idx = merged.index[need_fallback]
            fb_frame = pd.DataFrame(
                {
                    "_ers_join_key": pd.Series(
                        fips_2020.loc[need_fallback].to_numpy(),
                        index=fb_idx,
                        dtype=pd.ArrowDtype(pa.string()),
                    )
                },
                index=fb_idx,
            )
            fb_joined = fb_frame.merge(
                ers_keyed, on="_ers_join_key", how="left", validate="many_to_one"
            )
            fb_joined.index = fb_idx
            for col in ers_value_cols:
                fb_vals = fb_joined[col]
                fill_mask = merged.loc[fb_idx, col].isna() & fb_vals.notna()
                if fill_mask.any():
                    merged.loc[fb_idx[fill_mask.to_numpy(dtype=bool)], col] = fb_vals.loc[fill_mask]

    merged["ers_vintage_applicable"] = _compute_vintage_applicable(merged)
    merged["ers_fips_shift_erratum_flag"] = _compute_fips_shift_erratum_flag(
        merged, errata_df=errata_df
    )
    if mask_pre_2020 and ers_value_cols:
        pre_2020_mask = (
            merged["ers_vintage_applicable"].eq(False).fillna(False).to_numpy(dtype=bool)
        )
        if pre_2020_mask.any():
            for col in ers_value_cols:
                merged[col] = _mask_series_nullable(merged[col], pre_2020_mask)

    if not include_all_eavs_cols:
        slim_ids = [c for c in _SLIM_EAVS_ID_COLS if c in merged.columns]
        if index_name and index_name in merged.columns and index_name not in slim_ids:
            slim_ids.insert(0, index_name)
        keep_cols = list(
            dict.fromkeys(
                [
                    *slim_ids,
                    "ers_vintage_applicable",
                    "ers_fips_shift_erratum_flag",
                    *ers_value_cols,
                ]
            )
        )
        merged = merged.loc[:, keep_cols]

    return merged.set_index(index_name) if index_name and index_name in merged.columns else merged


def run_ers_clean(
    *,
    raw_data_dir: Path = RAW_DATA_DIR,
    proc_data_dir: Path = PROC_DATA_DIR,
    timeseries_path: Path | None = None,
    geo_bridge_path: Path | None = None,
    out_path: Path | None = None,
    include_all_eavs_cols: bool = False,
    mask_pre_2020: bool = True,
) -> pd.DataFrame:
    """Clean all registered USDA ERS workbooks and write enriched EAVS Parquet atomically."""
    cleaned_frames: list[pd.DataFrame] = []
    for (measure, year), fn in PROCESSING_FNS.items():
        logger.info(f"Cleaning {measure} data for {year}")
        cleaned_df = fn(raw_data_dir=raw_data_dir)

        interim_output_path = Path(proc_data_dir) / measure / f"{year}.parquet"
        write_parquet_atomic(cleaned_df, interim_output_path, single_row_group=True)
        cleaned_frames.append(cleaned_df)

    ers_df = combine_ers_datasets(cleaned_frames)
    source_eavs_path = (
        Path(timeseries_path)
        if timeseries_path is not None
        else CLEANED_DATA_DIR / "timeseries.parquet"
    )
    eavs_df = pd.read_parquet(source_eavs_path)
    bridge_df = load_or_build_geo_bridge(
        eavs_df,
        ts_path=source_eavs_path,
        geo_bridge_path=geo_bridge_path,
    )

    enriched_df = merge_ERS_to_EAVS(
        ers_df,
        eavs_df,
        geo_bridge_df=bridge_df,
        include_all_eavs_cols=include_all_eavs_cols,
        mask_pre_2020=mask_pre_2020,
    )

    target_out = Path(out_path) if out_path is not None else DEFAULT_OUT_PATH
    write_parquet_atomic(enriched_df, target_out, single_row_group=True)
    logger.info(
        f"Saved enriched EAVS parquet ({len(enriched_df):,} rows, "
        f"{len(enriched_df.columns)} cols): {target_out}"
    )
    return enriched_df


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Clean USDA ERS RUCC/UIC/ERSCT workbooks and join to EAVS timeseries."
    )
    parser.add_argument(
        "--timeseries-path",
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
        "--out-path",
        type=Path,
        default=DEFAULT_OUT_PATH,
        help="Output enriched EAVS Parquet path (defaults to data/enriched/enr_eavs.parquet).",
    )
    parser.add_argument(
        "--raw-dir",
        type=Path,
        default=RAW_DATA_DIR,
        help="Input root directory containing raw USDA ERS Excel workbooks.",
    )
    parser.add_argument(
        "--proc-dir",
        type=Path,
        default=PROC_DATA_DIR,
        help="Output directory for per-measure processed USDA ERS Parquet files.",
    )
    parser.add_argument(
        "--include-all-eavs-cols",
        action="store_true",
        help="Retain all input EAVS columns instead of emitting the slim join table.",
    )
    parser.add_argument(
        "--no-mask-pre-2020",
        action="store_true",
        help="Project 2023-2025 ERS columns onto pre-2020 EAVS rows instead of masking to NA.",
    )
    args = parser.parse_args(argv)
    run_ers_clean(
        raw_data_dir=args.raw_dir,
        proc_data_dir=args.proc_dir,
        timeseries_path=args.timeseries_path,
        geo_bridge_path=args.geo_bridge_path,
        out_path=args.out_path,
        include_all_eavs_cols=args.include_all_eavs_cols,
        mask_pre_2020=not args.no_mask_pre_2020,
    )


if __name__ == "__main__":
    main()
