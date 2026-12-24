from pathlib import Path

from loguru import logger
import pandas as pd
import pyarrow as pa
from yaml import safe_load

from eavs.fips import derive_county_fips, normalize_fips_series
from eavs.io import write_parquet_atomic
from usda_ers.config import (
    PROC_DATA_DIR,
    PROJ_CLEANED_DATA_DIR,
    PROJ_ENRICHED_DATA_DIR,
    RAW_DATA_DIR,
)

COLUMN_METADATA_DIR = Path(__file__).parent / "assets" / "column_mappings"


def load_column_mapping(measure: str, year: int, version: str) -> dict:
    with (COLUMN_METADATA_DIR / measure / f"{year}.yaml").open("r") as f:
        data = safe_load(f)
    for dataset in data:
        if dataset["version"] == version:
            return dataset["columns"]


def find_file(measure: str, year: int, version: str, ext: str) -> Path:
    data_dir = RAW_DATA_DIR / measure / str(year) / version
    data_file = list(data_dir.glob(ext))
    assert len(data_file) == 1, (
        f'Expected only 1 file with extension "{ext}" in "{data_dir}" but found:\n{data_file}'
    )
    data_file = data_file[0]
    return data_file


PROCESSING_FNS: dict[(str, int), callable] = {}


def register_cleaning_function(measure, year):
    def decorator(func):
        PROCESSING_FNS[(measure, year)] = func
        return func

    return decorator


def load_ers_workbook(measure: str, year: int, version: str, sheet: str | int = 0) -> pd.DataFrame:
    """Read a USDA ERS workbook, keeping and renaming the columns in its mapping file."""
    metadata = load_column_mapping(measure, year, version)
    dtypes = {col["raw_name"]: f"{col['dtype']}[pyarrow]" for col in metadata}
    mapping = {col["raw_name"]: col["name"] for col in metadata}

    df = pd.read_excel(
        find_file(measure, year, version, "*.xls*"),
        sheet_name=sheet,
        engine="calamine",
        dtype_backend="pyarrow",
        dtype=dtypes,
        na_values=["Does not apply", "Data not available", "Valid skip"],
    )
    for col, dtype in dtypes.items():
        if dtype == "string[pyarrow]":
            df[col] = df[col].astype(pd.ArrowDtype(pa.string()))

    df = df.loc[:, mapping.keys()].rename(columns=mapping)
    df["jurisdiction_name"] = df["jurisdiction_name"].str.strip().str.upper()
    return df


@register_cleaning_function("RUCC", 2023)
def clean_rucc_2023() -> pd.DataFrame:
    df = load_ers_workbook("RUCC", 2023, "2024-01-22")
    df["is_in_metro_2023"] = df["rural_urban_continuum_desc_2023"].str.startswith("Metro")
    return df


@register_cleaning_function("UIC", 2024)
def clean_uic_2024() -> pd.DataFrame:
    return load_ers_workbook("UIC", 2024, "2024-12-13")


@register_cleaning_function("ERSCT", 2025)
def clean_ersct_2025() -> pd.DataFrame:
    """County types: main industry, and measures such as housing stress and population loss.

    The workbook uses 99 for "not available" and, for persistent poverty, -1 for "not
    determined". Connecticut is listed twice: its 9 planning regions have the 3 measures based
    on the American Community Survey, and its 8 former counties have the other 10.
    """
    df = load_ers_workbook("ERSCT", 2025, "2025-04-11", sheet="2025 ERS County Typology Codes")
    codes = df.columns.difference(["ers_fips_code", "state_abbr", "jurisdiction_name"], sort=False)
    df[codes] = df[codes].mask(df[codes].isin([99, -1]))
    return df


def combine_ers(cleaned: dict[tuple[str, int], pd.DataFrame]) -> pd.DataFrame:
    """Combine the USDA tables into one row per county."""
    # Keep only counties that have both a rural-urban code and an urban influence code.
    ers_df = cleaned["RUCC", 2023].merge(cleaned["UIC", 2024], how="inner").dropna(how="any")
    # Join county types by code alone. They may be empty, as for Connecticut's planning regions.
    types = cleaned["ERSCT", 2025].drop(columns=["jurisdiction_name", "state_abbr"])
    return ers_df.merge(types, on="ers_fips_code", how="left", validate="one_to_one")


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
        working["county_fips"] = working["county_fips"].astype(pd.ArrowDtype(pa.string()))

    ers_clean = ers_df.copy()
    ers_clean["county_fips"] = normalize_fips_series(ers_clean["ers_fips_code"])
    drop_cols = [c for c in ("ers_fips_code", "jurisdiction_name", "state_abbr") if c in ers_clean]
    ers_clean = ers_clean.drop(columns=drop_cols).drop_duplicates(subset=["county_fips"])

    merged = working.merge(ers_clean, on="county_fips", how="left")
    assert len(merged) == len(working), (
        f"ERS merge changed row count: {len(working)}->{len(merged)}"
    )
    return merged.set_index(index_name) if index_name and index_name in merged.columns else merged


def main():
    cleaned = {}
    for (measure, year), fn in PROCESSING_FNS.items():
        logger.info(f"Cleaning {measure} data for {year}")
        cleaned[measure, year] = fn()

        # Write out intermediate
        path = PROC_DATA_DIR / measure / f"{year}.parquet"
        write_parquet_atomic(cleaned[measure, year], path)
        cleaned[measure, year].to_csv(path.with_suffix(".csv"), index=False)

    ers_df = combine_ers(cleaned)

    # These county codes describe 2020 and later, so earlier elections are left out.
    eavs_df = pd.read_parquet(
        PROJ_CLEANED_DATA_DIR / "timeseries.parquet", filters=[("Year", ">=", 2020)]
    )

    # Merge data
    eavs_df = merge_ERS_to_EAVS(ers_df, eavs_df)

    # Save data
    out_path = PROJ_ENRICHED_DATA_DIR / "enr_eavs.parquet"
    write_parquet_atomic(eavs_df, out_path)
    eavs_df.to_csv(out_path.with_suffix(".csv"), index=False)


if __name__ == "__main__":
    main()
