from __future__ import annotations

import argparse
from collections.abc import Sequence
from pathlib import Path

from loguru import logger
import pandas as pd
from pandera.io import from_yaml
import pyarrow as pa
from yaml import safe_load

from eavs.changed_values import COLUMNS, changed_values
from eavs.config import CLEANED_DATA_DIR, RAW_DATA_DIR
from eavs.fips import (
    assign_eavs_row_id,
    derive_county_fips,
    normalize_fips_series,
    normalize_state_full,
)
from eavs.io import to_arrow_string, write_parquet_atomic
from eavs.moved_rows import load_moved_rows, load_sums, move_rows
from eavs.sentinels import ID_COLUMNS, clean_sentinels_and_summarize
from eavs.zeros_2006 import fix_zeros_2006, load_zeros_2006

COLUMN_METADATA_DIR = Path(__file__).parent / "assets" / "column_mappings"


def _to_nullable_str(val: object) -> str | None:
    if val is None or pd.isna(val) or val == "":
        return None
    return str(val)


def load_column_mapping(year: str, version: str) -> list:
    """Load column mapping for `year` at `version` from the corresponding YAML.

    Returns a list of dicts with `raw_name` and `dtype` keys.
    Raises RuntimeError if the file exists but no entry matches the requested version.
    Returns an empty list only if the file does not exist at all.
    """
    config_file = COLUMN_METADATA_DIR / f"{year}.yaml"
    if not config_file.exists():
        logger.warning(f"Mapping file not found: {config_file}")
        return []
    with config_file.open("r") as f:
        data = safe_load(f)
    if isinstance(data, dict) and "columns" in data and data.get("version") == version:
        return data.get("columns", [])
    raise RuntimeError(
        f"Mapping file {config_file} exists but contains no entry for version '{version}'. "
        "Check that the YAML has a matching `version:` key."
    )


def clean_timeseries(
    raw_path: Path | None = None,
    out_path: Path | None = None,
    *,
    raw_dir: Path | None = None,
) -> pd.DataFrame:
    """Clean the EAVS timeseries dataset (version 2.0, covering 2004–2024).

    Reads column mappings from `eavs/assets/column_mappings/timeseries.yaml`,
    checks that all expected EAC column names are present in the raw file, and
    writes `data/cleaned/timeseries.parquet`. Columns are kept as EAC stem names;
    no renaming is done.

    Pandera schema validation runs fail-fast against
    `eavs/assets/timeseries_process_schema.yaml` before writing outputs.
    """
    year = "timeseries"
    version = "2.0"

    metadata = load_column_mapping(year, version)
    if not metadata:
        raise RuntimeError(
            f"No column mapping entries found in timeseries.yaml for version '{version}'. "
            "The mapping file must exist and contain at least one column entry."
        )

    # Only enforce string dtype at read time; numeric columns are cast after loading
    # to avoid ArrowInvalid truncation errors on older survey-year rows that stored
    # fractional aggregates.
    string_raw_names = {
        col["raw_name"] for col in metadata if col.get("dtype", "").startswith("str")
    }
    read_converters = {raw: _to_nullable_str for raw in string_raw_names}

    if raw_path is not None:
        data_path = Path(raw_path)
    else:
        # Find raw file — exactly one spreadsheet must be present in the version folder.
        raw_root = RAW_DATA_DIR if raw_dir is None else Path(raw_dir)
        raw_ts_dir = raw_root / "timeseries" / version
        # Exclude _Appended_Labels variants — same data, different column-naming convention,
        # not used by this pipeline.
        files = (
            [
                f
                for f in raw_ts_dir.glob("*")
                if f.suffix.lower() in (".csv", ".xls", ".xlsx")
                and "_Appended_Labels" not in f.name
                and not f.name.startswith("~$")
            ]
            if raw_ts_dir.exists()
            else []
        )
        if not files:
            raise RuntimeError(f"No timeseries raw file found in {raw_ts_dir}")
        if len(files) > 1:
            raise RuntimeError(
                f"Multiple raw files found in {raw_ts_dir}: {[f.name for f in files]}. "
                "Remove all but the canonical file to avoid silently loading the wrong one."
            )
        data_path = files[0]
    logger.info(f"Loading timeseries raw file: {data_path}")

    try:
        if data_path.suffix.lower() == ".csv":
            df = pd.read_csv(
                data_path,
                converters=read_converters or None,
                dtype_backend="pyarrow",
            )
        else:
            df = pd.read_excel(
                data_path,
                engine="calamine",
                dtype_backend="pyarrow",
                converters=read_converters or None,
            )
    except Exception as e:
        raise RuntimeError(f"Failed to load timeseries file {data_path}") from e

    # Post-load type enforcement for string columns (Arrow compatibility fix).
    for raw_col in string_raw_names:
        if raw_col in df.columns:
            df[raw_col] = to_arrow_string(df[raw_col])

    # Load-time check: every column listed in the YAML must exist in the file.
    all_raw_names = [col["raw_name"] for col in metadata]
    missing = [raw for raw in all_raw_names if raw not in df.columns]
    if missing:
        raise RuntimeError(
            f"{len(missing)} expected column(s) are absent from the raw file: "
            f"{sorted(missing)}. "
            "Check that the timeseries.yaml raw_name values match the actual file columns."
        )

    # Use Arrow int64 for Year before county_fips / eavs_row_id so overrides match cleanly.
    if "Year" in df.columns:
        df["Year"] = pd.to_numeric(df["Year"], errors="coerce").astype(pd.ArrowDtype(pa.int64()))

    # Preserve full jurisdiction FIPS codes and derive 5-digit county_fips for joins.
    if "FIPSCode" in df.columns:
        df["FIPSCode"] = normalize_fips_series(df["FIPSCode"])
        county_fips = derive_county_fips(
            df["FIPSCode"],
            df["State_Abbr"] if "State_Abbr" in df.columns else None,
            df["Jurisdiction_Name"] if "Jurisdiction_Name" in df.columns else None,
            year=df["Year"] if "Year" in df.columns else None,
        )
        df.insert(df.columns.get_loc("FIPSCode") + 1, "county_fips", county_fips)

    df = normalize_state_full(df)

    # Assign deterministic intra-build eavs_row_id BEFORE sentinel/anomaly extraction so
    # timeseries.parquet and sidecar ledgers share an exact 1:1 row key.
    if {"Year", "State_Abbr", "FIPSCode", "Jurisdiction_Name"}.issubset(df.columns):
        df.insert(0, "eavs_row_id", assign_eavs_row_id(df))
        filed = df
        df, source_rows = move_rows(df, load_moved_rows(), load_sums())

    tracked_numeric = [
        c["raw_name"]
        for c in metadata
        if not c.get("dtype", "").startswith("str") and c["raw_name"] != "Year"
    ]
    df, missingness_df, anomalies_df, sentinel_ledger_df = clean_sentinels_and_summarize(
        df, summary_cols=None, numeric_hint_cols=tracked_numeric
    )
    changed_df = pd.DataFrame(columns=list(COLUMNS)).astype(COLUMNS)
    if "eavs_row_id" in df.columns:
        df = fix_zeros_2006(df, load_zeros_2006())
        changed_df = changed_values(filed, df, source_rows)
    if not anomalies_df.empty:
        logger.warning(f"Quarantined {len(anomalies_df)} non-sentinel negative value(s).")

    sort_cols = [c for c in ("Year", "State_Abbr", "FIPSCode", "Jurisdiction_Name") if c in df]
    if sort_cols:
        order = (
            df.reset_index(drop=True)
            .sort_values(sort_cols, kind="mergesort", na_position="last")
            .index.to_numpy()
        )
        df = df.iloc[order].reset_index(drop=True)
        sentinel_ledger_df = sentinel_ledger_df.iloc[order].reset_index(drop=True)

    # Fail fast on any surviving negative numeric values or Pandera schema errors.
    neg_cols = {
        c: int((df[c] < 0).fillna(False).sum())
        for c in df.columns
        if c not in ID_COLUMNS
        and pd.api.types.is_numeric_dtype(df[c])
        and not pd.api.types.is_bool_dtype(df[c])
        and (df[c] < 0).fillna(False).any()
    }
    if neg_cols:
        raise ValueError(f"Negative values remain after sentinel cleaning: {neg_cols}")

    schema_path = Path(__file__).parent / "assets" / "timeseries_process_schema.yaml"
    from_yaml(schema_path).validate(df)
    logger.info("Timeseries schema validation passed.")

    target_path = (
        Path(out_path) if out_path is not None else CLEANED_DATA_DIR / "timeseries.parquet"
    )
    write_parquet_atomic(df, target_path, single_row_group=True)
    write_parquet_atomic(
        missingness_df,
        target_path.with_name(f"{target_path.stem}_missingness.parquet"),
        single_row_group=True,
    )
    write_parquet_atomic(
        sentinel_ledger_df,
        target_path.with_name(f"{target_path.stem}_sentinels.parquet"),
        single_row_group=True,
    )
    write_parquet_atomic(
        anomalies_df,
        target_path.with_name(f"{target_path.stem}_negative_anomalies.parquet"),
        single_row_group=True,
    )
    write_parquet_atomic(
        changed_df,
        target_path.with_name(f"{target_path.stem}_changed_values.parquet"),
        single_row_group=True,
    )
    logger.info(f"Saved ZSTD timeseries parquet + missingness/sentinel/anomaly logs: {target_path}")

    return df


def main(argv: Sequence[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Clean EAVS timeseries v2.0 workbook into ZSTD Parquet + sidecar logs."
    )
    parser.add_argument(
        "--raw-path",
        type=Path,
        default=None,
        help="Optional local raw EAVS timeseries .xlsx/.csv file path.",
    )
    parser.add_argument(
        "--raw-dir",
        type=Path,
        default=None,
        help=(
            "Root raw data directory containing timeseries/2.0/ "
            f"(default: {RAW_DATA_DIR}; mutually exclusive with --raw-path)."
        ),
    )
    parser.add_argument(
        "--out-path",
        type=Path,
        default=None,
        help=(f"Output cleaned Parquet path (default: {CLEANED_DATA_DIR / 'timeseries.parquet'})."),
    )
    args = parser.parse_args(argv)
    if args.raw_path is not None and args.raw_dir is not None:
        parser.error("--raw-path and --raw-dir are mutually exclusive.")
    logger.info("Starting timeseries cleaning")
    if args.raw_dir is not None:
        df = clean_timeseries(raw_path=args.raw_path, out_path=args.out_path, raw_dir=args.raw_dir)
    else:
        df = clean_timeseries(raw_path=args.raw_path, out_path=args.out_path)
    logger.info(f"Timeseries cleaned: {len(df)} rows, {len(df.columns)} cols")


if __name__ == "__main__":
    main()
