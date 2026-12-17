from __future__ import annotations

from collections.abc import Callable, Sequence
from pathlib import Path

from loguru import logger
import pandas as pd
import pyarrow as pa
from yaml import safe_load

from eavs.fips import derive_county_fips, normalize_fips_series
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
PARQUET_KWARGS = {
    "index": False,
    "engine": "pyarrow",
    "compression": "zstd",
    "compression_level": 3,
    "write_statistics": True,
}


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
    assert len(data_files) == 1, (
        f'Expected only 1 file with extension "{ext}" in "{data_dir}" but found:\n{data_files}'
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
    assert combined["county_fips"].is_unique, "Combined ERS dataset has duplicate county_fips."
    return combined


def merge_ERS_to_EAVS(ers_df: pd.DataFrame, eavs_df: pd.DataFrame) -> pd.DataFrame:
    """Left-join county-level ERS metadata onto EAVS rows via 5-digit county_fips."""
    index_name = eavs_df.index.name
    working = eavs_df.reset_index() if index_name is not None else eavs_df.copy()
    fips_col = "FIPSCode" if "FIPSCode" in working.columns else "fips_code"
    state_col = "State_Abbr" if "State_Abbr" in working.columns else "state_abbr"

    if "county_fips" not in working.columns:
        state_series = working[state_col] if state_col in working.columns else None
        working["county_fips"] = derive_county_fips(working[fips_col], state_series)
    else:
        working["county_fips"] = _normalize_county_fips(working["county_fips"])

    ers_clean = ers_df.copy()
    key_col = "county_fips" if "county_fips" in ers_clean.columns else "ers_fips_code"
    ers_clean["county_fips"] = _normalize_county_fips(ers_clean[key_col])
    drop_cols = [c for c in ("ers_fips_code", "jurisdiction_name", "state_abbr") if c in ers_clean]
    ers_clean = (
        ers_clean.drop(columns=drop_cols)
        .dropna(subset=["county_fips"])
        .drop_duplicates(subset=["county_fips"])
    )

    merged = working.merge(ers_clean, on="county_fips", how="left")
    assert len(merged) == len(working), (
        f"ERS merge changed row count: {len(working)}->{len(merged)}"
    )
    return merged.set_index(index_name) if index_name and index_name in merged.columns else merged


def main(
    *,
    raw_data_dir: Path = RAW_DATA_DIR,
    proc_data_dir: Path = PROC_DATA_DIR,
    eavs_path: Path | None = None,
    out_dir: Path = PROJ_ENRICHED_DATA_DIR,
) -> pd.DataFrame:
    cleaned_frames: list[pd.DataFrame] = []
    for (measure, year), fn in PROCESSING_FNS.items():
        logger.info(f"Cleaning {measure} data for {year}")
        cleaned_df = fn(raw_data_dir=raw_data_dir)

        interim_output_dir = proc_data_dir / measure
        interim_output_dir.mkdir(parents=True, exist_ok=True)
        interim_output_path_base = interim_output_dir / f"{year}"
        cleaned_df.to_csv(interim_output_path_base.with_suffix(".csv"), index=False)
        cleaned_df.to_parquet(interim_output_path_base.with_suffix(".parquet"), **PARQUET_KWARGS)
        cleaned_frames.append(cleaned_df)

    ers_df = combine_ers_datasets(cleaned_frames)
    source_eavs_path = (
        Path(eavs_path) if eavs_path is not None else PROJ_CLEANED_DATA_DIR / "timeseries.parquet"
    )
    eavs_df = pd.read_parquet(source_eavs_path)
    enriched_df = merge_ERS_to_EAVS(ers_df, eavs_df)

    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / "enr_eavs.parquet"
    enriched_df.to_parquet(out_path, **PARQUET_KWARGS)
    logger.info(f"Saved enriched EAVS parquet ({len(enriched_df):,} rows): {out_path}")
    return enriched_df


if __name__ == "__main__":
    main()
