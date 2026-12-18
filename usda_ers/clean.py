"""Clean USDA ERS RUCC (2023), UIC (2024), and ERSCT (2025) tables and join to EAVS.

Key geography and vintage rules:
- **Connecticut dual-vintage coalescing:** USDA ERS 2025 County Typology Codes split
  Connecticut metrics across two FIPS vintages — 3 ACS-based indicators
  (``low_postsecondary_ed_2025``, ``low_employment_2025``, ``housing_stress_2025``) plus
  ``metro_2023`` are published on the 9 modern 2022+ Planning Regions (``09110–09190``),
  while 10 industry/poverty/retirement/population-loss indicators are published only on the
  8 legacy Connecticut counties (``09001–09015``), with ``99`` sentinels on the complementary
  rows. :func:`merge_ERS_to_EAVS` joins primarily on ``county_fips_2022`` (falling back to
  ``county_fips``) and coalesces any ``<NA>`` ERS fields from ``county_fips_2020`` when the
  two vintages differ, populating all 14 ERSCT 2025 fields on every CT town.
- **Vintage applicability:** 2023 RUCC, 2024 UIC, and 2025 ERSCT reflect modern (2020+
  Census / 2023 OMB) county classifications. ``ers_vintage_applicable`` flags ``Year >= 2020``
  so analysts do not project 2023–2025 classifications uncritically onto 2004–2016 elections.
- **Slim join output by default:** ``include_all_eavs_cols=False`` emits a compact join table
  (EAVS + geo-bridge keys, ``ers_vintage_applicable``, and ERS fields) matching
  ``sec203_eavs_2024.parquet`` / ``openfema_pre_election_2024.parquet`` hygiene.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from pathlib import Path

from loguru import logger
import pandas as pd
import pyarrow as pa
from yaml import safe_load

from eavs.fips import derive_county_fips, normalize_fips_series
from eavs.geo_bridge import align_eavs_geo_bridge
from eavs.io import write_parquet_atomic
from usda_ers.config import (
    PROC_DATA_DIR,
    PROJ_CLEANED_DATA_DIR,
    PROJ_ENRICHED_DATA_DIR,
    RAW_DATA_DIR,
)

COLUMN_METADATA_DIR = Path(__file__).parent / "assets" / "column_mappings"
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
    version: str,
    *,
    sheet_name: str | int = 0,
    data_file: Path | None = None,
    raw_data_dir: Path = RAW_DATA_DIR,
) -> pd.DataFrame:
    metadata = load_column_mapping(measure, year, version)
    dtypes = {col["raw_name"]: f"{col['dtype']}[pyarrow]" for col in metadata}
    mapping = {col["raw_name"]: col["name"] for col in metadata}

    resolved_file = (
        Path(data_file)
        if data_file is not None
        else find_file(measure, year, version, "*.xls*", raw_data_dir=raw_data_dir)
    )
    df = pd.read_excel(
        resolved_file,
        sheet_name=sheet_name,
        engine="calamine",
        dtype_backend="pyarrow",
        dtype=dtypes,
        na_values=["Does not apply", "Data not available", "Valid skip"],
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
    df = _load_ers_workbook(
        "RUCC", 2023, "2024-01-22", data_file=data_file, raw_data_dir=raw_data_dir
    )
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
    return _load_ers_workbook(
        "UIC", 2024, "2024-12-13", data_file=data_file, raw_data_dir=raw_data_dir
    )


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
        "2025-04-11",
        sheet_name=ERSCT_2025_SHEET,
        data_file=data_file,
        raw_data_dir=raw_data_dir,
    )
    for col in ERSCT_2025_TYPOLOGY_COLS:
        if col in df.columns:
            df[col] = df[col].mask(df[col] == ERSCT_2025_NOT_AVAILABLE, pd.NA)
    if "persistent_poverty_1721" in df.columns:
        df["persistent_poverty_1721"] = df["persistent_poverty_1721"].mask(
            df["persistent_poverty_1721"] == ERSCT_2025_NOT_DETERMINED, pd.NA
        )
    return df


def combine_ers_datasets(frames: Sequence[pd.DataFrame]) -> pd.DataFrame:
    """Outer-join cleaned ERS measure tables on 5-digit `county_fips`."""
    if not frames:
        raise ValueError("combine_ers_datasets requires at least one ERS DataFrame.")

    meta_cols = ("ers_fips_code", "jurisdiction_name", "state_abbr")
    combined = frames[0].copy()
    if "county_fips" not in combined.columns:
        combined["county_fips"] = _normalize_county_fips(combined["ers_fips_code"])
    combined = combined.drop_duplicates(subset=["county_fips"])

    for frame in frames[1:]:
        right = frame.copy()
        if "county_fips" not in right.columns:
            right["county_fips"] = _normalize_county_fips(right["ers_fips_code"])
        right = right.drop_duplicates(subset=["county_fips"])
        value_cols = [c for c in right.columns if c not in (*meta_cols, "county_fips")]
        right_meta = right[[c for c in ("county_fips", *meta_cols) if c in right.columns]]
        combined = combined.merge(
            right[["county_fips", *value_cols]], on="county_fips", how="outer"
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


def merge_ERS_to_EAVS(
    ers_df: pd.DataFrame,
    eavs_df: pd.DataFrame,
    *,
    geo_bridge_df: pd.DataFrame | None = None,
    include_all_eavs_cols: bool = False,
) -> pd.DataFrame:
    """Left-join county-level ERS metadata onto EAVS rows with bitemporal vintage coalescing.

    When ``geo_bridge_df`` is provided (or ``county_fips_2020`` / ``county_fips_2022`` are
    already attached), joins primarily on ``county_fips_2022`` (falling back to ``county_fips``)
    and coalesces any ``<NA>`` ERS columns from ``county_fips_2020`` where the two vintages
    differ — ensuring Connecticut's 169 towns receive all 14 ERSCT 2025 metrics across both
    Planning Region (``09110–09190``) and legacy county (``09001–09015``) rows.

    Emits a slim join table by default (``include_all_eavs_cols=False``) containing EAVS and
    geo-bridge identifier columns, ``ers_vintage_applicable`` (``Year >= 2020``), and all ERS
    value columns. Pass ``include_all_eavs_cols=True`` to retain all input EAVS columns.
    """
    index_name = eavs_df.index.name
    working = eavs_df.reset_index() if index_name is not None else eavs_df.reset_index(drop=True)

    if geo_bridge_df is not None:
        working = align_eavs_geo_bridge(working, geo_bridge_df, bridge_cols=_BRIDGE_COLS)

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

    ers_clean = ers_df.copy()
    key_col = "county_fips" if "county_fips" in ers_clean.columns else "ers_fips_code"
    ers_clean["county_fips"] = _normalize_county_fips(ers_clean[key_col])
    drop_cols = [c for c in ("ers_fips_code", "jurisdiction_name", "state_abbr") if c in ers_clean]
    ers_clean = (
        ers_clean.drop(columns=drop_cols)
        .dropna(subset=["county_fips"])
        .drop_duplicates(subset=["county_fips"])
    )
    ers_value_cols = [c for c in ers_clean.columns if c != "county_fips"]

    ers_keyed = ers_clean.rename(columns={"county_fips": "_ers_join_key"})
    merged = (
        working.assign(_ers_join_key=primary_key)
        .merge(ers_keyed, on="_ers_join_key", how="left")
        .drop(columns=["_ers_join_key"])
    )
    if len(merged) != len(working):
        raise ValueError(f"ERS merge changed row count: {len(working)}->{len(merged)}")

    if fips_2020 is not None and ers_value_cols:
        need_fallback = fips_2020.notna() & fips_2020.ne(primary_key).fillna(True)
        if need_fallback.any():
            fb_idx = merged.index[need_fallback]
            fb_frame = pd.DataFrame(
                {"_ers_join_key": fips_2020.loc[need_fallback].to_numpy()}, index=fb_idx
            )
            fb_joined = fb_frame.merge(ers_keyed, on="_ers_join_key", how="left")
            fb_joined.index = fb_idx
            for col in ers_value_cols:
                fb_vals = fb_joined[col]
                fill_mask = merged.loc[fb_idx, col].isna() & fb_vals.notna()
                if fill_mask.any():
                    merged.loc[fb_idx[fill_mask.to_numpy(dtype=bool)], col] = fb_vals.loc[fill_mask]

    merged["ers_vintage_applicable"] = _compute_vintage_applicable(merged)

    if not include_all_eavs_cols:
        slim_ids = [c for c in _SLIM_EAVS_ID_COLS if c in merged.columns]
        if index_name and index_name in merged.columns and index_name not in slim_ids:
            slim_ids.insert(0, index_name)
        keep_cols = list(dict.fromkeys([*slim_ids, "ers_vintage_applicable", *ers_value_cols]))
        merged = merged.loc[:, keep_cols]

    return merged.set_index(index_name) if index_name and index_name in merged.columns else merged


def main(
    *,
    raw_data_dir: Path = RAW_DATA_DIR,
    proc_data_dir: Path = PROC_DATA_DIR,
    eavs_path: Path | None = None,
    geo_bridge_path: Path | None = None,
    out_dir: Path = PROJ_ENRICHED_DATA_DIR,
    include_all_eavs_cols: bool = False,
) -> pd.DataFrame:
    cleaned_frames: list[pd.DataFrame] = []
    for (measure, year), fn in PROCESSING_FNS.items():
        logger.info(f"Cleaning {measure} data for {year}")
        cleaned_df = fn(raw_data_dir=raw_data_dir)

        interim_output_path = proc_data_dir / measure / f"{year}.parquet"
        write_parquet_atomic(cleaned_df, interim_output_path, single_row_group=True)
        cleaned_frames.append(cleaned_df)

    ers_df = combine_ers_datasets(cleaned_frames)
    source_eavs_path = (
        Path(eavs_path) if eavs_path is not None else PROJ_CLEANED_DATA_DIR / "timeseries.parquet"
    )
    eavs_df = pd.read_parquet(source_eavs_path)

    if geo_bridge_path is not None:
        bridge_df = pd.read_parquet(Path(geo_bridge_path))
    else:
        candidate_bridge = source_eavs_path.parent / "eavs_geo_bridge.parquet"
        bridge_df = pd.read_parquet(candidate_bridge) if candidate_bridge.exists() else None

    enriched_df = merge_ERS_to_EAVS(
        ers_df,
        eavs_df,
        geo_bridge_df=bridge_df,
        include_all_eavs_cols=include_all_eavs_cols,
    )

    out_path = out_dir / "enr_eavs.parquet"
    write_parquet_atomic(enriched_df, out_path, single_row_group=True)
    logger.info(
        f"Saved enriched EAVS parquet ({len(enriched_df):,} rows, "
        f"{len(enriched_df.columns)} cols): {out_path}"
    )
    return enriched_df


if __name__ == "__main__":
    main()
